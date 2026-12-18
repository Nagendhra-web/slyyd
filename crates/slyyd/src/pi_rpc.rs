//! Client for pi's RPC mode, the only way slyyd drives pi (ADR 0012, slyyd P3,
//! P4).
//!
//! One `Pi` owns one `pi --mode rpc` child. Commands go out on stdin with an id
//! this side picks. A reader thread takes stdout record by record, hands each
//! `response` to whoever is waiting on its id, and queues everything else
//! (events, responses without an id, extension UI requests) in arrival order
//! for `next_event`. stdout is drained even when nobody asks for events,
//! because pi stalls once the pipe fills.
//!
//! This is the transport and nothing more. Starting the child the right way
//! (uid `pi`, the profile's flags, `PI_CODING_AGENT_DIR`: slyyd P1) belongs to
//! the `Command` the caller passes in, and deciding which RACP operation maps
//! to which call belongs to the supervisor (slyyd P4).
//!
//! Protocol reference: pi `packages/coding-agent/docs/rpc.md`,
//! `rpc-commands.md` and `json.md`. `tests/pi_contract.rs` checks the parts
//! slyyd relies on against a real pi.

use std::collections::HashMap;
use std::fmt;
use std::io::{self, Read};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use haven_core::json::{self, Value};

use crate::jsonl;

/// Deadline for an answer to an ordinary command. Generous because `abort`
/// only answers once pi has gone idle.
pub const REPLY_TIMEOUT: Duration = Duration::from_secs(30);

/// `compact` answers after the model has written the summary.
pub const COMPACT_TIMEOUT: Duration = Duration::from_secs(300);

/// How much of pi's stderr is kept for a crash report. It is never logged as
/// is, since it can quote prompts or tool output (slyyd Q2).
const STDERR_TAIL: usize = 4 << 10;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    /// No answer before the deadline. If pi answers later, the answer is
    /// dropped.
    Timeout,
    /// pi's stdout or stdin is closed: the process exited or was killed.
    Exited,
    /// pi answered `success: false`; this is its `error` text.
    Rejected(String),
    /// pi answered with something this client does not know how to read.
    Protocol(&'static str),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "pi i/o: {e}"),
            Error::Timeout => f.write_str("pi did not answer in time"),
            Error::Exited => f.write_str("pi has exited"),
            Error::Rejected(why) => write!(f, "pi refused the command: {why}"),
            Error::Protocol(what) => write!(f, "unexpected pi response: {what}"),
        }
    }
}

impl std::error::Error for Error {}

/// What pi did with a prompt (`data.disposition`). Only `Started` means an
/// `agent_settled` will follow for it; `Handled` means no run starts at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    Started,
    Queued,
    Handled,
}

/// How a prompt sent during a run is queued. pi refuses a prompt during a run
/// unless it is told which.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhenBusy {
    /// Delivered after the current turn's tool calls, before the next model
    /// call.
    Steer,
    /// Delivered once the agent has nothing else to do.
    FollowUp,
}

/// Messages taken off pi's queue by `clear_queue`, so a client can hand the
/// text back to the user.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Cleared {
    pub steering: Vec<String>,
    pub follow_up: Vec<String>,
}

/// Callers waiting for a response, by command id. `None` once stdout has
/// closed, so a late caller fails at once instead of waiting out its deadline.
type Waiters = Mutex<Option<HashMap<String, Sender<Value>>>>;

pub struct Pi {
    child: Child,
    stdin: Mutex<Option<ChildStdin>>,
    waiters: Arc<Waiters>,
    events: Mutex<Receiver<Value>>,
    next_id: AtomicU64,
    dropped: Arc<AtomicU64>,
    stderr_tail: Arc<Mutex<Vec<u8>>>,
}

impl Pi {
    /// Start pi with stdio piped. `cmd` carries the program, its arguments and
    /// environment; whatever stdio it had set is replaced.
    pub fn spawn(mut cmd: Command) -> io::Result<Pi> {
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = cmd.spawn()?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let (tx, rx) = mpsc::channel();
        let pi = Pi {
            child,
            stdin: Mutex::new(stdin),
            waiters: Arc::new(Mutex::new(Some(HashMap::new()))),
            events: Mutex::new(rx),
            next_id: AtomicU64::new(1),
            dropped: Arc::default(),
            stderr_tail: Arc::default(),
        };
        // From here on an early return drops `pi`, and Drop kills the child.
        let (Some(stdout), Some(stderr)) = (stdout, stderr) else {
            return Err(io::Error::other("pi started without piped stdio"));
        };
        let (waiters, dropped) = (pi.waiters.clone(), pi.dropped.clone());
        thread::Builder::new()
            .name("pi-stdout".into())
            .spawn(move || route(stdout, &waiters, &tx, &dropped))?;
        let tail = pi.stderr_tail.clone();
        thread::Builder::new()
            .name("pi-stderr".into())
            .spawn(move || keep_tail(stderr, &tail))?;
        Ok(pi)
    }

    /// Send a command and wait for its response. The command gets a fresh id,
    /// replacing any it had. Returns the response's `data`, or `Null` when
    /// there is none.
    pub fn request(&self, command: Value, timeout: Duration) -> Result<Value, Error> {
        let Value::Obj(mut members) = command else {
            return Err(Error::Protocol("command is not a JSON object"));
        };
        let id = self.next_id.fetch_add(1, Ordering::Relaxed).to_string();
        members.retain(|(k, _)| k != "id");
        members.insert(0, ("id".to_string(), Value::str(id.as_str())));

        let (tx, rx) = mpsc::channel();
        match lock(&self.waiters).as_mut() {
            Some(waiting) => waiting.insert(id.clone(), tx),
            None => return Err(Error::Exited),
        };
        if let Err(e) = self.send(&Value::Obj(members)) {
            self.forget(&id);
            return Err(e);
        }
        let mut response = match rx.recv_timeout(timeout) {
            Ok(response) => response,
            Err(RecvTimeoutError::Timeout) => {
                self.forget(&id);
                return Err(Error::Timeout);
            }
            Err(RecvTimeoutError::Disconnected) => return Err(Error::Exited),
        };
        match response.get("success").and_then(Value::as_bool) {
            Some(true) => Ok(response.take("data").unwrap_or(Value::Null)),
            Some(false) => Err(Error::Rejected(match response.take("error") {
                Some(Value::Str(why)) => why,
                _ => String::new(),
            })),
            None => Err(Error::Protocol("response without success")),
        }
    }

    /// Write one record and return without waiting, for records that get no
    /// response of their own, such as `extension_ui_response`. If it is a
    /// command without an id, its response arrives through `next_event`.
    pub fn send(&self, record: &Value) -> Result<(), Error> {
        let mut stdin = lock(&self.stdin);
        let pipe = stdin.as_mut().ok_or(Error::Exited)?;
        jsonl::write_record(pipe, &record.to_json()).map_err(|e| match e.kind() {
            io::ErrorKind::BrokenPipe => Error::Exited,
            _ => Error::Io(e),
        })
    }

    /// The next event (or other record that is not an answer to `request`),
    /// in the order pi wrote them.
    pub fn next_event(&self, timeout: Duration) -> Result<Value, Error> {
        lock(&self.events)
            .recv_timeout(timeout)
            .map_err(|e| match e {
                RecvTimeoutError::Timeout => Error::Timeout,
                RecvTimeoutError::Disconnected => Error::Exited,
            })
    }

    /// Start a run, or queue the message on the running one. RACP `turn/start`.
    pub fn prompt(&self, message: &str, when_busy: Option<WhenBusy>) -> Result<Disposition, Error> {
        let mut command = Value::obj([
            ("type", Value::str("prompt")),
            ("message", Value::str(message)),
        ]);
        if let (Some(when), Value::Obj(members)) = (when_busy, &mut command) {
            let behavior = match when {
                WhenBusy::Steer => "steer",
                WhenBusy::FollowUp => "followUp",
            };
            members.push(("streamingBehavior".to_string(), Value::str(behavior)));
        }
        disposition(&self.request(command, REPLY_TIMEOUT)?)
    }

    /// Redirect the running agent. RACP `turn/interrupt`.
    pub fn steer(&self, message: &str) -> Result<Disposition, Error> {
        let command = Value::obj([
            ("type", Value::str("steer")),
            ("message", Value::str(message)),
        ]);
        disposition(&self.request(command, REPLY_TIMEOUT)?)
    }

    /// Stop the current run. pi answers once it is idle. Queued messages stay
    /// queued and go to the model with the next prompt; `cancel` also drops
    /// them.
    pub fn abort(&self) -> Result<(), Error> {
        self.request(Value::obj([("type", Value::str("abort"))]), REPLY_TIMEOUT)
            .map(drop)
    }

    pub fn clear_queue(&self) -> Result<Cleared, Error> {
        let data = self.request(
            Value::obj([("type", Value::str("clear_queue"))]),
            REPLY_TIMEOUT,
        )?;
        Ok(Cleared {
            steering: strings(data.get("steering")),
            follow_up: strings(data.get("followUp")),
        })
    }

    /// RACP `turn/cancel`: empty the queue, then abort. With `abort` alone, a
    /// follow-up queued in the cancelled turn would reach the model with the
    /// user's next one (`abort_alone_leaves_the_queue_for_the_next_turn` in
    /// tests/pi_contract.rs). These are two commands, so a prompt queued from
    /// another thread in between survives: the supervisor must not queue
    /// while it cancels.
    pub fn cancel(&self) -> Result<Cleared, Error> {
        let cleared = self.clear_queue()?;
        self.abort()?;
        Ok(cleared)
    }

    /// RACP `session/compact`. Returns pi's compaction result.
    pub fn compact(&self, instructions: Option<&str>) -> Result<Value, Error> {
        let mut command = Value::obj([("type", Value::str("compact"))]);
        if let (Some(text), Value::Obj(members)) = (instructions, &mut command) {
            members.push(("customInstructions".to_string(), Value::str(text)));
        }
        self.request(command, COMPACT_TIMEOUT)
    }

    /// RACP `session/fork` from a user message's entry id. Returns that
    /// message's text, or `None` when an extension cancelled the fork.
    pub fn fork(&self, entry_id: &str) -> Result<Option<String>, Error> {
        let command = Value::obj([
            ("type", Value::str("fork")),
            ("entryId", Value::str(entry_id)),
        ]);
        let data = self.request(command, REPLY_TIMEOUT)?;
        if data.get("cancelled").and_then(Value::as_bool) == Some(true) {
            return Ok(None);
        }
        match data.get("text").and_then(Value::as_str) {
            Some(text) => Ok(Some(text.to_string())),
            None => Err(Error::Protocol("fork response without text")),
        }
    }

    /// RACP `session/rename`.
    pub fn set_session_name(&self, name: &str) -> Result<(), Error> {
        let command = Value::obj([
            ("type", Value::str("set_session_name")),
            ("name", Value::str(name)),
        ]);
        self.request(command, REPLY_TIMEOUT).map(drop)
    }

    pub fn get_state(&self) -> Result<Value, Error> {
        self.request(
            Value::obj([("type", Value::str("get_state"))]),
            REPLY_TIMEOUT,
        )
    }

    /// stdout records thrown away because they were too long, not UTF-8, not
    /// JSON, or cut off. Content-free, so fit for metrics (slyyd R3).
    pub fn dropped_records(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// The last few KB pi wrote to stderr. May quote content: keep it out of
    /// logs (slyyd Q2).
    pub fn stderr_tail(&self) -> String {
        String::from_utf8_lossy(&lock(&self.stderr_tail)).into_owned()
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Close stdin, which asks pi to finish what it is doing and exit, and
    /// wait up to `grace` for that. Past the grace period the process is
    /// killed.
    pub fn shutdown(mut self, grace: Duration) -> io::Result<ExitStatus> {
        lock(&self.stdin).take();
        let deadline = Instant::now() + grace;
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            if Instant::now() >= deadline {
                self.child.kill()?;
                return self.child.wait();
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn forget(&self, id: &str) {
        if let Some(waiting) = lock(&self.waiters).as_mut() {
            waiting.remove(id);
        }
    }
}

impl Drop for Pi {
    /// A `Pi` dropped without `shutdown` must not leave pi running on its
    /// own. Killing an already reaped child does nothing.
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The record's `type`, or "" if it has none.
pub fn record_type(record: &Value) -> &str {
    record.get("type").and_then(Value::as_str).unwrap_or("")
}

/// `Some(aborted)` for `agent_settled`, the event that ends a turn (slyyd P4).
/// `agent_end` does not: retries, compaction or queued messages can follow it.
pub fn settled(record: &Value) -> Option<bool> {
    if record_type(record) != "agent_settled" {
        return None;
    }
    Some(
        record
            .get("aborted")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    )
}

fn disposition(data: &Value) -> Result<Disposition, Error> {
    match data.get("disposition").and_then(Value::as_str) {
        Some("started") => Ok(Disposition::Started),
        Some("queued") => Ok(Disposition::Queued),
        Some("handled") => Ok(Disposition::Handled),
        _ => Err(Error::Protocol(
            "prompt response without a known disposition",
        )),
    }
}

fn strings(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_arr)
        .unwrap_or_default()
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect()
}

/// The stdout loop. Runs until pi closes stdout, then fails every caller still
/// waiting for a response.
fn route(stdout: impl Read, waiters: &Waiters, events: &Sender<Value>, dropped: &AtomicU64) {
    let mut reader = jsonl::Reader::new(stdout);
    loop {
        let record = match reader.next_record() {
            Ok(Some(line)) => json::parse(&line).ok(),
            Ok(None) | Err(jsonl::Error::Io(_)) => break,
            Err(_) => None,
        };
        let Some(record) = record else {
            dropped.fetch_add(1, Ordering::Relaxed);
            continue;
        };
        if record_type(&record) == "response" {
            if let Some(id) = record.get("id").and_then(Value::as_str) {
                let waiter = lock(waiters).as_mut().and_then(|w| w.remove(id));
                if let Some(waiter) = waiter {
                    let _ = waiter.send(record);
                }
                // Nobody waiting means the caller gave up on it already.
                continue;
            }
        }
        // If the `Pi` is gone there is nobody to tell, but pi still needs its
        // stdout drained until it exits.
        let _ = events.send(record);
    }
    lock(waiters).take();
}

fn keep_tail(mut stderr: impl Read, tail: &Mutex<Vec<u8>>) {
    let mut chunk = [0u8; 4096];
    loop {
        match stderr.read(&mut chunk) {
            Ok(0) => return,
            Ok(n) => {
                let mut tail = lock(tail);
                tail.extend_from_slice(&chunk[..n]);
                if tail.len() > STDERR_TAIL {
                    let cut = tail.len() - STDERR_TAIL;
                    tail.drain(..cut);
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return,
        }
    }
}

/// A panic on another thread must not take the whole client down with it.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run_route(
        stdout: &[u8],
        waiting_on: &[&str],
    ) -> (Vec<(String, Value)>, Vec<Value>, u64, bool) {
        let waiters: Waiters = Mutex::new(Some(HashMap::new()));
        let mut answers = Vec::new();
        for id in waiting_on {
            let (tx, rx) = mpsc::channel();
            lock(&waiters).as_mut().unwrap().insert(id.to_string(), tx);
            answers.push((id.to_string(), rx));
        }
        let (tx, rx) = mpsc::channel();
        let dropped = AtomicU64::new(0);
        route(stdout, &waiters, &tx, &dropped);
        drop(tx);
        let answered = answers
            .into_iter()
            .filter_map(|(id, rx)| rx.try_recv().ok().map(|v| (id, v)))
            .collect();
        let closed = lock(&waiters).is_none();
        (answered, rx.iter().collect(), dropped.into_inner(), closed)
    }

    #[test]
    fn responses_go_to_their_caller_and_events_keep_their_order() {
        let stdout = concat!(
            r#"{"type":"agent_start"}"#,
            "\n",
            r#"{"id":"2","type":"response","command":"get_state","success":true}"#,
            "\n",
            r#"{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"hi"}}"#,
            "\n",
            r#"{"id":"1","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}"#,
            "\n",
            r#"{"type":"agent_settled","aborted":false}"#,
            "\n",
        );
        let (answered, events, dropped, closed) = run_route(stdout.as_bytes(), &["1", "2"]);
        let ids: Vec<&str> = answered.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, ["1", "2"]);
        assert_eq!(
            answered[0].1.get("command").and_then(Value::as_str),
            Some("prompt")
        );
        let kinds: Vec<&str> = events.iter().map(record_type).collect();
        assert_eq!(kinds, ["agent_start", "message_update", "agent_settled"]);
        assert_eq!(settled(&events[2]), Some(false));
        assert_eq!(dropped, 0);
        assert!(closed, "waiters must be closed once stdout ends");
    }

    #[test]
    fn a_response_without_an_id_is_an_event() {
        // pi's answer to a line it could not parse carries no id.
        let stdout = br#"{"type":"response","command":"parse","success":false,"error":"Failed to parse command"}
"#;
        let (answered, events, _, _) = run_route(stdout, &["1"]);
        assert!(answered.is_empty());
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].get("command").and_then(Value::as_str),
            Some("parse")
        );
    }

    #[test]
    fn a_late_response_is_dropped_quietly() {
        let stdout = br#"{"id":"9","type":"response","command":"abort","success":true}
"#;
        let (answered, events, dropped, _) = run_route(stdout, &[]);
        assert!(answered.is_empty() && events.is_empty());
        assert_eq!(dropped, 0, "a late answer is not a bad record");
    }

    #[test]
    fn bad_records_are_counted_and_skipped() {
        let stdout = b"\nnot json\n\xff\n{\"type\":\"turn_start\"}\n{\"cut";
        let (_, events, dropped, _) = run_route(stdout, &[]);
        assert_eq!(
            events.iter().map(record_type).collect::<Vec<_>>(),
            ["turn_start"]
        );
        // The empty line, the text, the bad UTF-8 and the truncated tail.
        assert_eq!(dropped, 4);
    }

    #[test]
    fn line_separators_stay_inside_the_record() {
        let stdout = "{\"type\":\"message_update\",\"assistantMessageEvent\":{\"type\":\"text_delta\",\"delta\":\"a\u{2028}b\u{2029}c\"}}\n";
        let (_, events, dropped, _) = run_route(stdout.as_bytes(), &[]);
        assert_eq!(dropped, 0);
        let delta = events[0]
            .get("assistantMessageEvent")
            .and_then(|e| e.get("delta"))
            .and_then(Value::as_str);
        assert_eq!(delta, Some("a\u{2028}b\u{2029}c"));
    }

    #[test]
    fn settled_reads_aborted_and_ignores_agent_end() {
        let end = json::parse(r#"{"type":"agent_end","messages":[]}"#).unwrap();
        let aborted = json::parse(r#"{"type":"agent_settled","aborted":true}"#).unwrap();
        assert_eq!(settled(&end), None);
        assert_eq!(settled(&aborted), Some(true));
    }

    #[test]
    fn dispositions() {
        let read = |s: &str| disposition(&json::parse(s).unwrap());
        assert_eq!(
            read(r#"{"disposition":"started"}"#).unwrap(),
            Disposition::Started
        );
        assert_eq!(
            read(r#"{"disposition":"queued"}"#).unwrap(),
            Disposition::Queued
        );
        assert_eq!(
            read(r#"{"disposition":"handled"}"#).unwrap(),
            Disposition::Handled
        );
        assert!(matches!(
            read(r#"{"disposition":"later"}"#),
            Err(Error::Protocol(_))
        ));
        assert!(matches!(read("null"), Err(Error::Protocol(_))));
    }
}

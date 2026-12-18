//! pi RPC contract test (slyyd P5): the parts of pi's RPC mode slyyd builds on,
//! checked against a real pi before a pi upgrade ships.
//!
//! Set SLYYD_PI_BIN to the pi to test: a `pi` executable, or the package's
//! `dist/bundle/cli.js`, which is run with node. Without it every test here
//! passes without doing anything, so `cargo test` stays offline and Node-free.
//!
//! pi talks to a stand-in model server on loopback, set up through
//! `models.json` the way slyyd will set up the real one (slyyd P1), so no
//! provider key or network is involved. The stand-in streams a fixed reply in
//! the OpenAI chat-completions format; a user message containing `[slow]` gets
//! a reply that trickles for a few seconds, long enough to abort or steer.

use std::ffi::OsString;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use haven_core::json::{self, Value};
use slyyd::jsonl;
use slyyd::pi_rpc::{self, Disposition, Error, Pi, WhenBusy};

/// The stand-in's reply. Raw U+2028 and U+2029 in it, because pi writes them
/// unescaped and a reader that splits on them breaks the record.
const REPLY: &str = "Line one\u{2028}line two\u{2029}line three.";

const SLOW_TICKS: usize = 40;
const SLOW_TICK: Duration = Duration::from_millis(100);
const EVENT_WAIT: Duration = Duration::from_secs(30);

fn pi_program() -> Option<(OsString, Vec<OsString>)> {
    let bin = std::env::var_os("SLYYD_PI_BIN")?;
    if bin.to_string_lossy().ends_with(".js") {
        Some(("node".into(), vec![bin]))
    } else {
        Some((bin, Vec::new()))
    }
}

macro_rules! require_pi {
    () => {
        match pi_program() {
            Some(program) => program,
            None => {
                eprintln!("SLYYD_PI_BIN is not set, skipping the pi contract test");
                return;
            }
        }
    };
}

/// A chat-completions endpoint that never calls anyone. Keeps every request
/// body so a test can see what pi sent the model.
struct Model {
    port: u16,
    bodies: Arc<Mutex<Vec<String>>>,
}

impl Model {
    fn start() -> Model {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind model");
        let port = listener.local_addr().expect("model addr").port();
        let bodies: Arc<Mutex<Vec<String>>> = Arc::default();
        let seen = bodies.clone();
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let seen = seen.clone();
                thread::spawn(move || serve(stream, &seen));
            }
        });
        Model { port, bodies }
    }

    fn bodies(&self) -> Vec<String> {
        self.bodies.lock().unwrap().clone()
    }
}

fn serve(stream: TcpStream, seen: &Mutex<Vec<String>>) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).is_err() {
        return;
    }
    let mut length = 0usize;
    let mut chunked = false;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':').unwrap_or((line, ""));
        match name.trim().to_ascii_lowercase().as_str() {
            "content-length" => length = value.trim().parse().unwrap_or(0),
            "transfer-encoding" => chunked = value.to_ascii_lowercase().contains("chunked"),
            _ => {}
        }
    }
    let body = if chunked {
        read_chunked(&mut reader)
    } else {
        let mut body = vec![0u8; length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        body
    };
    let body = String::from_utf8_lossy(&body).into_owned();

    let mut out = stream;
    if !request_line.starts_with("POST ") || !request_line.contains("/chat/completions") {
        let _ = out
            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        return;
    }
    let slow = last_user_message(&body).contains("[slow]");
    seen.lock().unwrap().push(body);

    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n";
    if out.write_all(head.as_bytes()).is_err() {
        return;
    }
    let pieces: Vec<String> = if slow {
        (0..SLOW_TICKS).map(|i| format!("tick {i} ")).collect()
    } else {
        // Split so the separators fall inside deltas, not between them.
        let mut cuts = REPLY.char_indices().map(|(i, _)| i).filter(|i| i % 7 == 0);
        let mut pieces = Vec::new();
        let mut from = cuts.next().unwrap_or(0);
        for to in cuts.chain([REPLY.len()]) {
            pieces.push(REPLY[from..to].to_string());
            from = to;
        }
        pieces
    };
    for piece in pieces {
        let delta = Value::obj([("content", Value::str(piece))]);
        if send_chunk(&mut out, delta, Value::Null).is_err() {
            // pi hung up: an abort.
            return;
        }
        if slow {
            thread::sleep(SLOW_TICK);
        }
    }
    let _ = send_chunk(&mut out, Value::obj([]), Value::str("stop"));
    let _ = out.write_all(b"data: [DONE]\n\n");
    let _ = out.flush();
}

fn send_chunk(out: &mut TcpStream, delta: Value, finish: Value) -> std::io::Result<()> {
    let usage = Value::obj([
        ("prompt_tokens", Value::Num(10.0)),
        ("completion_tokens", Value::Num(5.0)),
        ("total_tokens", Value::Num(15.0)),
    ]);
    let mut chunk = Value::obj([
        ("id", Value::str("chatcmpl-stand-in")),
        ("object", Value::str("chat.completion.chunk")),
        ("created", Value::Num(0.0)),
        ("model", Value::str("stand-in")),
        (
            "choices",
            Value::Arr(vec![Value::obj([
                ("index", Value::Num(0.0)),
                ("delta", delta),
                ("finish_reason", finish.clone()),
            ])]),
        ),
    ]);
    if finish != Value::Null {
        if let Value::Obj(members) = &mut chunk {
            members.push(("usage".into(), usage));
        }
    }
    out.write_all(format!("data: {}\n\n", chunk.to_json()).as_bytes())?;
    out.flush()
}

fn read_chunked(reader: &mut impl BufRead) -> Vec<u8> {
    let mut body = Vec::new();
    loop {
        let mut size = String::new();
        if reader.read_line(&mut size).unwrap_or(0) == 0 {
            return body;
        }
        let size = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
        let mut chunk = vec![0u8; size + 2];
        if reader.read_exact(&mut chunk).is_err() || size == 0 {
            return body;
        }
        body.extend_from_slice(&chunk[..size]);
    }
}

/// The text of the last user message in a chat-completions request body.
fn last_user_message(body: &str) -> String {
    let Ok(request) = json::parse(body) else {
        return String::new();
    };
    let messages = request
        .get("messages")
        .and_then(Value::as_arr)
        .unwrap_or_default();
    let Some(last) = messages
        .iter()
        .rev()
        .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
    else {
        return String::new();
    };
    match last.get("content") {
        Some(Value::Str(text)) => text.clone(),
        Some(Value::Arr(parts)) => parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect(),
        _ => String::new(),
    }
}

static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

/// One pi process with its own agent dir, session dir and working dir, all
/// thrown away afterwards.
struct Session {
    pi: Option<Pi>,
    model: Model,
    root: PathBuf,
}

impl Session {
    fn start(program: &(OsString, Vec<OsString>)) -> Session {
        let model = Model::start();
        let root = std::env::temp_dir().join(format!(
            "slyyd-pi-contract-{}-{}",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        let (agent, sessions, work) =
            (root.join("agent"), root.join("sessions"), root.join("work"));
        for dir in [&agent, &sessions, &work] {
            fs::create_dir_all(dir).expect("temp dir");
        }
        let models = format!(
            r#"{{"providers":{{"stand-in":{{"baseUrl":"http://127.0.0.1:{}/v1","api":"openai-completions","apiKey":"unused","models":[{{"id":"stand-in","contextWindow":32000,"maxTokens":1024}}]}}}}}}"#,
            model.port
        );
        fs::write(agent.join("models.json"), models).expect("models.json");
        // Lets `compact` work on a two-turn session instead of needing 20k
        // tokens of history first.
        fs::write(
            agent.join("settings.json"),
            r#"{"compaction":{"keepRecentTokens":1}}"#,
        )
        .expect("settings.json");

        let mut cmd = Command::new(&program.0);
        cmd.args(&program.1)
            .args([
                "--mode",
                "rpc",
                "--provider",
                "stand-in",
                "--model",
                "stand-in",
            ])
            .args([
                "--no-tools",
                "--no-extensions",
                "--no-skills",
                "--no-prompt-templates",
            ])
            .args(["--no-context-files", "--offline", "--session-dir"])
            .arg(&sessions)
            .env("PI_CODING_AGENT_DIR", &agent)
            .current_dir(&work);
        let pi = Pi::spawn(cmd).expect("start pi");
        Session {
            pi: Some(pi),
            model,
            root,
        }
    }

    fn pi(&self) -> &Pi {
        self.pi.as_ref().expect("pi")
    }

    /// Events until `stop` returns true for one, which is included. Panics
    /// with what was seen if that takes too long.
    fn events_until(&self, stop: impl Fn(&Value) -> bool) -> Vec<Value> {
        let deadline = Instant::now() + EVENT_WAIT;
        let mut seen = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.pi().next_event(left) {
                Ok(event) => {
                    let done = stop(&event);
                    seen.push(event);
                    if done {
                        return seen;
                    }
                }
                Err(e) => panic!(
                    "{e} while waiting; saw {:?}; pi stderr: {}",
                    seen.iter().map(pi_rpc::record_type).collect::<Vec<_>>(),
                    self.pi().stderr_tail()
                ),
            }
        }
    }

    fn until_settled(&self) -> Vec<Value> {
        self.events_until(|e| pi_rpc::settled(e).is_some())
    }

    fn until_text(&self) -> Vec<Value> {
        self.events_until(|e| text_delta(e).is_some())
    }

    /// A full turn on an idle session.
    fn turn(&self, message: &str) -> Vec<Value> {
        assert_eq!(
            self.pi().prompt(message, None).expect("prompt"),
            Disposition::Started
        );
        self.until_settled()
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if let Some(pi) = self.pi.take() {
            let _ = pi.shutdown(Duration::from_secs(5));
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn text_delta(event: &Value) -> Option<&str> {
    let update = event.get("assistantMessageEvent")?;
    if update.get("type").and_then(Value::as_str) != Some("text_delta") {
        return None;
    }
    update.get("delta").and_then(Value::as_str)
}

/// The text of a `message_end` for the given role.
fn final_text(events: &[Value], role: &str) -> Option<String> {
    let message = events
        .iter()
        .rev()
        .filter(|e| pi_rpc::record_type(e) == "message_end")
        .filter_map(|e| e.get("message"))
        .find(|m| m.get("role").and_then(Value::as_str) == Some(role))?;
    Some(match message.get("content")? {
        Value::Str(text) => text.clone(),
        Value::Arr(parts) => parts
            .iter()
            .filter(|p| p.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect(),
        _ => return None,
    })
}

fn kinds(events: &[Value]) -> Vec<&str> {
    events.iter().map(pi_rpc::record_type).collect()
}

fn position(events: &[Value], kind: &str) -> Option<usize> {
    events.iter().position(|e| pi_rpc::record_type(e) == kind)
}

#[test]
fn a_turn_ends_at_agent_settled_not_agent_end() {
    let program = require_pi!();
    let s = Session::start(&program);
    let events = s.turn("Say something.");

    let end = position(&events, "agent_end").expect("agent_end");
    let settled = events.len() - 1;
    assert!(
        end < settled,
        "agent_end must come before agent_settled: {:?}",
        kinds(&events)
    );
    assert_eq!(pi_rpc::settled(&events[settled]), Some(false));
    assert_eq!(final_text(&events, "assistant").as_deref(), Some(REPLY));
    let streamed: String = events.iter().filter_map(text_delta).collect();
    assert_eq!(streamed, REPLY, "deltas must add up to the final text");
    assert_eq!(s.pi().dropped_records(), 0);
}

#[test]
fn line_separators_do_not_split_records_either_way() {
    let program = require_pi!();
    let s = Session::start(&program);
    let prompt = "first\u{2028}second\u{2029}third";
    let events = s.turn(prompt);

    // Our stdin record reached pi whole, and pi's stdout records reached us
    // whole: the user message comes back as sent, the reply as the model
    // streamed it, and nothing was thrown away on the way.
    assert_eq!(final_text(&events, "user").as_deref(), Some(prompt));
    assert_eq!(final_text(&events, "assistant").as_deref(), Some(REPLY));
    assert_eq!(s.pi().dropped_records(), 0);
}

#[test]
fn abort_settles_the_turn_as_aborted() {
    let program = require_pi!();
    let s = Session::start(&program);
    assert_eq!(
        s.pi().prompt("[slow] count", None).unwrap(),
        Disposition::Started
    );
    s.until_text();

    s.pi().abort().expect("abort");
    let events = s.until_settled();
    assert_eq!(pi_rpc::settled(events.last().unwrap()), Some(true));
}

#[test]
fn a_prompt_during_a_run_must_say_how_to_queue() {
    let program = require_pi!();
    let s = Session::start(&program);
    assert_eq!(
        s.pi().prompt("[slow] count", None).unwrap(),
        Disposition::Started
    );
    s.until_text();

    match s.pi().prompt("again", None) {
        Err(Error::Rejected(_)) => {}
        other => panic!("a bare prompt during a run must be refused, got {other:?}"),
    }
    assert_eq!(
        s.pi().prompt("again", Some(WhenBusy::FollowUp)).unwrap(),
        Disposition::Queued
    );
    s.pi().cancel().expect("cancel");
    s.until_settled();
}

#[test]
fn cancel_clears_the_queue_so_nothing_runs_after_it() {
    let program = require_pi!();
    let s = Session::start(&program);
    assert_eq!(
        s.pi().prompt("[slow] count", None).unwrap(),
        Disposition::Started
    );
    s.until_text();
    assert_eq!(
        s.pi()
            .prompt("queued one", Some(WhenBusy::FollowUp))
            .unwrap(),
        Disposition::Queued
    );

    let cleared = s.pi().cancel().expect("cancel");
    assert_eq!(cleared.follow_up, ["queued one"]);
    assert!(cleared.steering.is_empty());
    let events = s.until_settled();
    assert_eq!(pi_rpc::settled(events.last().unwrap()), Some(true));

    // Idle with an empty queue: nothing is left that could start a run.
    let state = s.pi().get_state().expect("get_state");
    assert_eq!(
        state.get("isStreaming").and_then(Value::as_bool),
        Some(false)
    );
    assert_eq!(
        state.get("pendingMessageCount").and_then(Value::as_f64),
        Some(0.0)
    );
    s.turn("a new question");
    let leaked = s.model.bodies().iter().any(|b| b.contains("queued one"));
    assert!(
        !leaked,
        "the cancelled follow-up must never reach the model"
    );
}

#[test]
fn abort_alone_leaves_the_queue_for_the_next_turn() {
    // Why `Pi::cancel` clears the queue first. A bare `abort` (RACP
    // turn/cancel as slyyd P4 words it) stops the run but keeps the queued
    // message, and the next turn the user starts carries it to the model.
    let program = require_pi!();
    let s = Session::start(&program);
    assert_eq!(
        s.pi().prompt("[slow] count", None).unwrap(),
        Disposition::Started
    );
    s.until_text();
    assert_eq!(
        s.pi()
            .prompt("queued one", Some(WhenBusy::FollowUp))
            .unwrap(),
        Disposition::Queued
    );

    s.pi().abort().expect("abort");
    let events = s.until_settled();
    assert_eq!(pi_rpc::settled(events.last().unwrap()), Some(true));
    let state = s.pi().get_state().expect("get_state");
    assert_eq!(
        state.get("isStreaming").and_then(Value::as_bool),
        Some(false)
    );
    assert_eq!(
        state.get("pendingMessageCount").and_then(Value::as_f64),
        Some(1.0)
    );

    s.turn("a new question");
    let leaked = s.model.bodies().iter().any(|b| b.contains("queued one"));
    assert!(
        leaked,
        "the message queued before the abort should reach the model with the next turn"
    );
}

#[test]
fn steer_reaches_the_model_before_the_turn_settles() {
    let program = require_pi!();
    let s = Session::start(&program);
    assert_eq!(
        s.pi().prompt("[slow] count", None).unwrap(),
        Disposition::Started
    );
    s.until_text();

    assert_eq!(s.pi().steer("change course").unwrap(), Disposition::Queued);
    let events = s.until_settled();
    assert_eq!(pi_rpc::settled(events.last().unwrap()), Some(false));
    let bodies = s.model.bodies();
    assert!(
        bodies
            .iter()
            .any(|b| last_user_message(b) == "change course"),
        "the steering message must reach the model within the same turn; {} model calls",
        bodies.len()
    );
}

#[test]
fn compact_answers_with_a_summary() {
    let program = require_pi!();
    let s = Session::start(&program);
    s.turn("Remember the number 7.");
    s.turn("And the number 9.");

    let data = s.pi().compact(None).expect("compact");
    let summary = data.get("summary").and_then(Value::as_str).unwrap_or("");
    assert!(
        !summary.is_empty(),
        "compact must return the summary: {}",
        data.to_json()
    );
    assert!(data.get("tokensBefore").and_then(Value::as_f64).is_some());
}

#[test]
fn fork_and_rename_round_trip() {
    let program = require_pi!();
    let s = Session::start(&program);
    s.turn("The first question.");

    let forkable = s
        .pi()
        .request(
            Value::obj([("type", Value::str("get_fork_messages"))]),
            pi_rpc::REPLY_TIMEOUT,
        )
        .expect("get_fork_messages");
    let entry = forkable
        .get("messages")
        .and_then(Value::as_arr)
        .and_then(|m| {
            m.iter()
                .find(|m| m.get("text").and_then(Value::as_str) == Some("The first question."))
        })
        .and_then(|m| m.get("entryId"))
        .and_then(Value::as_str)
        .expect("the user message is forkable")
        .to_string();
    assert_eq!(
        s.pi().fork(&entry).expect("fork").as_deref(),
        Some("The first question.")
    );

    s.pi().set_session_name("contract check").expect("rename");
    let state = s.pi().get_state().expect("get_state");
    assert_eq!(
        state.get("sessionName").and_then(Value::as_str),
        Some("contract check")
    );
}

#[test]
fn an_unknown_command_is_refused() {
    let program = require_pi!();
    let s = Session::start(&program);
    let command = Value::obj([("type", Value::str("slyyd_no_such_command"))]);
    match s.pi().request(command, pi_rpc::REPLY_TIMEOUT) {
        // The refusal is the contract; its wording is pi's to change.
        Err(Error::Rejected(_)) => {}
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn a_line_that_is_not_json_gets_a_parse_response_without_an_id() {
    let program = require_pi!();
    // Straight to the pipes: `Pi` only ever writes valid JSON.
    let mut child = Command::new(&program.0)
        .args(&program.1)
        .args([
            "--mode",
            "rpc",
            "--no-session",
            "--offline",
            "--no-extensions",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("start pi");
    let mut stdin = child.stdin.take().unwrap();
    jsonl::write_record(&mut stdin, "{\"type\":\"get_state\",").unwrap();
    let mut reader = jsonl::Reader::new(child.stdout.take().unwrap());
    let line = reader.next_record().expect("read").expect("a response");
    drop(stdin);
    let _ = child.wait();

    let response = json::parse(&line).expect("pi writes JSON");
    assert_eq!(pi_rpc::record_type(&response), "response");
    assert_eq!(
        response.get("command").and_then(Value::as_str),
        Some("parse")
    );
    assert_eq!(
        response.get("success").and_then(Value::as_bool),
        Some(false)
    );
    assert_eq!(response.get("id"), None);
}

#[test]
fn closing_stdin_shuts_pi_down_cleanly() {
    let program = require_pi!();
    let mut s = Session::start(&program);
    s.turn("Say something.");

    let grace = Duration::from_secs(10);
    let started = Instant::now();
    let status = s.pi.take().unwrap().shutdown(grace).expect("shutdown");
    assert!(started.elapsed() < grace, "pi had to be killed");
    assert!(status.success(), "pi exited with {status}");
}

//! JSONL framing for pi's stdio (slyyd P3).
//!
//! A record ends at LF and nowhere else. U+2028 and U+2029 are legal, unescaped,
//! inside a JSON string, and pi writes them that way; a reader that also splits
//! on them (Node's readline does) cuts the record in two. A CR right before the
//! LF is dropped so CRLF input reads the same.
//!
//! The reader does not parse JSON. It hands back one record's text and leaves
//! the decoding to the caller, so this file is the whole framing contract.

use std::fmt;
use std::io::{self, Read, Write};

/// Records longer than this are dropped. pi puts a whole message or tool
/// result in one record, so this is about the largest tool output we accept.
pub const MAX_RECORD_BYTES: usize = 8 << 20;

const CHUNK: usize = 16 << 10;

#[derive(Debug)]
pub enum Error {
    /// A record went over the limit. Its bytes up to the next LF were thrown
    /// away, so the next call starts on a record boundary again.
    TooLong,
    /// A record was not valid UTF-8. Dropped, the stream stays in sync.
    NotUtf8,
    /// The stream ended part way through a record: the writer died mid-line.
    Truncated,
    Io(io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::TooLong => f.write_str("record over the size limit"),
            Error::NotUtf8 => f.write_str("record is not UTF-8"),
            Error::Truncated => f.write_str("stream ended inside a record"),
            Error::Io(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for Error {}

pub struct Reader<R> {
    inner: R,
    max: usize,
    buf: Vec<u8>,
    /// How much of `buf` is known to hold no LF, so a long record is scanned
    /// once and not again on every read.
    scanned: usize,
    /// Inside an oversized record, discarding until its LF.
    skipping: bool,
    eof: bool,
}

impl<R: Read> Reader<R> {
    pub fn new(inner: R) -> Self {
        Self::with_limit(inner, MAX_RECORD_BYTES)
    }

    pub fn with_limit(inner: R, max: usize) -> Self {
        Reader {
            inner,
            max,
            buf: Vec::new(),
            scanned: 0,
            skipping: false,
            eof: false,
        }
    }

    /// The next record without its line ending, or `None` once the stream has
    /// ended cleanly. An error drops one record and the reader can be called
    /// again; only `Io` means the stream itself is broken.
    pub fn next_record(&mut self) -> Result<Option<String>, Error> {
        loop {
            if let Some(at) = self.buf[self.scanned..].iter().position(|&b| b == b'\n') {
                let end = self.scanned + at;
                let rest = self.buf.split_off(end + 1);
                let mut line = std::mem::replace(&mut self.buf, rest);
                self.scanned = 0;
                line.pop();
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                if std::mem::take(&mut self.skipping) || line.len() > self.max {
                    return Err(Error::TooLong);
                }
                return String::from_utf8(line)
                    .map(Some)
                    .map_err(|_| Error::NotUtf8);
            }
            self.scanned = self.buf.len();
            // One byte of slack: a record of exactly `max` bytes may still be
            // waiting for the LF after its CR.
            if self.buf.len() > self.max + 1 {
                self.buf.clear();
                self.scanned = 0;
                self.skipping = true;
            }
            if self.eof {
                if self.buf.is_empty() && !self.skipping {
                    return Ok(None);
                }
                self.buf.clear();
                self.scanned = 0;
                self.skipping = false;
                return Err(Error::Truncated);
            }
            let mut chunk = [0u8; CHUNK];
            match self.inner.read(&mut chunk) {
                Ok(0) => self.eof = true,
                Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(Error::Io(e)),
            }
        }
    }
}

/// Write one record and flush it. A raw LF inside `json` would end the record
/// early and hand pi two broken halves, so it is refused rather than sent.
/// An encoder that escapes control characters, as haven-core's does, never
/// produces one.
pub fn write_record(out: &mut impl Write, json: &str) -> io::Result<()> {
    if json.contains('\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "raw LF inside a JSONL record",
        ));
    }
    let mut line = Vec::with_capacity(json.len() + 1);
    line.extend_from_slice(json.as_bytes());
    line.push(b'\n');
    out.write_all(&line)?;
    out.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Hands out its bytes a few at a time, the way a pipe does under load.
    struct Trickle<'a> {
        data: &'a [u8],
        step: usize,
    }

    impl Read for Trickle<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.step.min(self.data.len()).min(buf.len());
            buf[..n].copy_from_slice(&self.data[..n]);
            self.data = &self.data[n..];
            Ok(n)
        }
    }

    fn all(input: &[u8], step: usize, max: usize) -> Vec<Result<String, String>> {
        let mut r = Reader::with_limit(Trickle { data: input, step }, max);
        let mut out = Vec::new();
        loop {
            match r.next_record() {
                Ok(Some(s)) => out.push(Ok(s)),
                Ok(None) => return out,
                Err(Error::Io(e)) => panic!("io: {e}"),
                Err(e) => out.push(Err(e.to_string())),
            }
        }
    }

    #[test]
    fn splits_on_lf_only() {
        // U+2028 and U+2029 as raw UTF-8, the way JSON.stringify leaves them.
        let input = "{\"t\":\"a\u{2028}b\u{2029}c\"}\n{\"t\":\"d\"}\n";
        let got = all(input.as_bytes(), 1 << 10, 1 << 10);
        assert_eq!(
            got,
            vec![
                Ok("{\"t\":\"a\u{2028}b\u{2029}c\"}".to_string()),
                Ok("{\"t\":\"d\"}".to_string()),
            ]
        );
    }

    #[test]
    fn crlf_reads_like_lf_but_a_lone_cr_is_data() {
        let got = all(b"{}\r\n{\"a\":\"x\ry\"}\n", 64, 64);
        assert_eq!(got, vec![Ok("{}".into()), Ok("{\"a\":\"x\ry\"}".into())]);
    }

    #[test]
    fn one_byte_reads_split_a_multibyte_character_and_still_join() {
        let input = "{\"t\":\"\u{2028}\u{1F600}\"}\n";
        let got = all(input.as_bytes(), 1, 64);
        assert_eq!(got, vec![Ok(input.trim_end().to_string())]);
    }

    #[test]
    fn empty_lines_come_back_empty() {
        // pi never writes one; the caller's JSON parser rejects it, not us.
        assert_eq!(
            all(b"\n\n", 8, 8),
            vec![Ok(String::new()), Ok(String::new())]
        );
    }

    #[test]
    fn oversized_record_is_dropped_and_the_next_one_survives() {
        let mut input = vec![b'x'; 100];
        input.extend_from_slice(b"\n{}\n");
        // Large reads: the LF arrives in the same chunk as the overflow.
        assert_eq!(
            all(&input, 1 << 10, 16),
            vec![Err("record over the size limit".into()), Ok("{}".into())]
        );
        // Small reads: the limit trips before the LF is seen.
        assert_eq!(
            all(&input, 7, 16),
            vec![Err("record over the size limit".into()), Ok("{}".into())]
        );
    }

    #[test]
    fn a_record_at_the_limit_is_kept() {
        let mut input = vec![b'y'; 16];
        input.push(b'\n');
        assert_eq!(all(&input, 3, 16), vec![Ok("y".repeat(16))]);
    }

    #[test]
    fn crlf_at_the_limit_does_not_depend_on_how_reads_are_split() {
        let mut input = vec![b'y'; 16];
        input.extend_from_slice(b"\r\n");
        for step in [1, 3, 16, 17, 18, 64] {
            assert_eq!(
                all(&input, step, 16),
                vec![Ok("y".repeat(16))],
                "step {step}"
            );
        }
        let mut input = vec![b'y'; 17];
        input.extend_from_slice(b"\r\n");
        for step in [1, 3, 16, 17, 18, 64] {
            assert_eq!(
                all(&input, step, 16),
                vec![Err("record over the size limit".into())],
                "step {step}"
            );
        }
    }

    #[test]
    fn invalid_utf8_drops_one_record() {
        let got = all(b"\xff\xfe\n{}\n", 64, 64);
        assert_eq!(
            got,
            vec![Err("record is not UTF-8".into()), Ok("{}".into())]
        );
    }

    #[test]
    fn eof_inside_a_record_is_reported_once() {
        let got = all(b"{}\n{\"half\":", 4, 64);
        assert_eq!(
            got,
            vec![Ok("{}".into()), Err("stream ended inside a record".into())]
        );
    }

    #[test]
    fn eof_while_skipping_an_oversized_record_is_truncated() {
        let got = all(&[b'z'; 40], 8, 16);
        assert_eq!(got, vec![Err("stream ended inside a record".into())]);
    }

    /// The obvious model of the reader: split on LF, drop one CR before it,
    /// judge each piece on its own. fuzz/fuzz_targets/jsonl.rs checks the same
    /// thing with libFuzzer; this keeps a cheap version in `cargo test`.
    fn model(input: &[u8], max: usize) -> Vec<Result<String, String>> {
        let mut pieces: Vec<&[u8]> = input.split(|&b| b == b'\n').collect();
        let tail = pieces.pop().unwrap_or_default();
        let mut out: Vec<Result<String, String>> = pieces
            .into_iter()
            .map(|p| {
                let p = p.strip_suffix(b"\r").unwrap_or(p);
                if p.len() > max {
                    Err(Error::TooLong.to_string())
                } else {
                    String::from_utf8(p.to_vec()).map_err(|_| Error::NotUtf8.to_string())
                }
            })
            .collect();
        if !tail.is_empty() {
            out.push(Err(Error::Truncated.to_string()));
        }
        out
    }

    #[test]
    fn agrees_with_the_model_on_random_input() {
        // Bytes that matter to framing, a split U+2028 among them.
        const ALPHABET: &[u8] = b"a\n\r\xe2\x80\xa8\xff{";
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..20_000 {
            let len = (next() % 80) as usize;
            let input: Vec<u8> = (0..len)
                .map(|_| ALPHABET[(next() % ALPHABET.len() as u64) as usize])
                .collect();
            let step = 1 + (next() % 24) as usize;
            let max = (next() % 20) as usize;
            assert_eq!(
                all(&input, step, max),
                model(&input, max),
                "{input:?} step {step} max {max}"
            );
        }
    }

    #[test]
    fn writer_terminates_with_lf_and_keeps_separators_raw() {
        let mut out = Vec::new();
        write_record(&mut out, "{\"m\":\"a\u{2028}b\"}").unwrap();
        assert_eq!(out, "{\"m\":\"a\u{2028}b\"}\n".as_bytes());
    }

    #[test]
    fn writer_refuses_a_raw_lf() {
        let mut out = Vec::new();
        let err = write_record(&mut out, "{\"m\":\"a\nb\"}").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(out.is_empty());
    }
}

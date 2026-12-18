#![no_main]
//! The JSONL reader on pi's stdout (slyyd P3) against the obvious model of
//! it: split on LF, drop one CR before it, judge each piece on its own. The
//! first bytes of the input pick the read sizes, so record boundaries land at
//! every offset of a read.

use std::io::{self, Read};

use libfuzzer_sys::fuzz_target;
use slyyd::jsonl::{Error, Reader};

const MAX: usize = 64;

struct Chunked<'a> {
    data: &'a [u8],
    sizes: &'a [u8],
    at: usize,
}

impl Read for Chunked<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let step = usize::from(self.sizes[self.at % self.sizes.len()]).max(1);
        self.at += 1;
        let n = step.min(self.data.len()).min(buf.len());
        buf[..n].copy_from_slice(&self.data[..n]);
        self.data = &self.data[n..];
        Ok(n)
    }
}

fn model(input: &[u8]) -> Vec<Result<String, String>> {
    let mut pieces: Vec<&[u8]> = input.split(|&b| b == b'\n').collect();
    let tail = pieces.pop().unwrap_or_default();
    let mut out: Vec<Result<String, String>> = pieces
        .into_iter()
        .map(|p| {
            let p = p.strip_suffix(b"\r").unwrap_or(p);
            if p.len() > MAX {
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

fuzz_target!(|data: &[u8]| {
    if data.len() < 4 {
        return;
    }
    let (sizes, input) = data.split_at(4);
    let mut reader = Reader::with_limit(Chunked { data: input, sizes, at: 0 }, MAX);
    let mut got = Vec::new();
    loop {
        match reader.next_record() {
            Ok(Some(record)) => got.push(Ok(record)),
            Ok(None) => break,
            Err(Error::Io(e)) => panic!("in-memory reads cannot fail: {e}"),
            Err(e) => got.push(Err(e.to_string())),
        }
    }
    assert_eq!(got, model(input));
});

use tokio::sync::mpsc;

use super::{FakeResult, Invocation, OnOutput, Output, OutputKind, ProcessResult, ProcessTimedOut};
use crate::Result;

#[cfg(unix)]
pub(super) use crate::console::Signal;
#[cfg(not(unix))]
pub(super) type Signal = std::convert::Infallible;

pub(super) enum Control {
    #[cfg_attr(
        any(not(unix), target_os = "emscripten"),
        expect(dead_code, reason = "only native Unix child processes receive signals")
    )]
    Signal(Signal),
    Kill,
}

pub(super) struct Sink {
    quietly: bool,
    on_output: Option<OnOutput>,
    chunks: Option<mpsc::UnboundedSender<Output>>,
    output: Vec<u8>,
    error_output: Vec<u8>,
    pending: [Vec<u8>; 2],
}

impl Sink {
    pub(super) fn new(
        quietly: bool,
        on_output: Option<OnOutput>,
        chunks: Option<mpsc::UnboundedSender<Output>>,
    ) -> Self {
        Self {
            quietly,
            on_output,
            chunks,
            output: Vec::new(),
            error_output: Vec::new(),
            pending: [Vec::new(), Vec::new()],
        }
    }

    pub(super) fn push(&mut self, kind: OutputKind, bytes: &[u8]) {
        if !self.quietly {
            match kind {
                OutputKind::Stdout => self.output.extend_from_slice(bytes),
                OutputKind::Stderr => self.error_output.extend_from_slice(bytes),
            }
        }
        if self.on_output.is_none() && self.chunks.is_none() {
            return;
        }

        let pending = &mut self.pending[kind as usize];
        pending.extend_from_slice(bytes);
        let complete = pending.len() - incomplete_character(pending);
        if complete > 0 {
            let chunk: Vec<u8> = pending.drain(..complete).collect();
            self.emit(Output::new(kind, chunk));
        }
    }

    pub(super) fn finish(&mut self, kind: OutputKind) {
        let rest = std::mem::take(&mut self.pending[kind as usize]);
        if !rest.is_empty() {
            self.emit(Output::new(kind, rest));
        }
    }

    fn emit(&mut self, output: Output) {
        if let Some(on_output) = &mut self.on_output {
            on_output(&output);
        }
        if let Some(chunks) = &self.chunks
            && chunks.send(output).is_err()
        {
            self.chunks = None;
        }
    }

    pub(super) fn replay(mut self, process: &Invocation, faked: &FakeResult) -> Result<ProcessResult> {
        for (kind, output) in [
            (OutputKind::Stdout, &faked.output),
            (OutputKind::Stderr, &faked.error_output),
        ] {
            for line in output.split_inclusive(|byte| *byte == b'\n') {
                self.push(kind, line);
            }
            self.finish(kind);
        }

        if !faked.times_out() {
            return Ok(self.into_result(process.command.clone(), Some(faked.exit_code)));
        }
        let idle = process.timeout.is_none() && process.idle_timeout.is_some();

        Err(ProcessTimedOut {
            result: Box::new(self.into_result(process.command.clone(), None)),
            timeout: process.timeout.or(process.idle_timeout).unwrap_or_default(),
            idle,
        }
        .into())
    }

    pub(super) fn into_result(self, command: String, exit_code: Option<i32>) -> ProcessResult {
        ProcessResult {
            command,
            exit_code,
            output: self.output,
            error_output: self.error_output,
        }
    }
}

fn incomplete_character(bytes: &[u8]) -> usize {
    for back in 1..=bytes.len().min(3) {
        let byte = bytes[bytes.len() - back];
        if byte & 0b1100_0000 != 0b1000_0000 {
            let width = match byte {
                0xC0..=0xDF => 2,
                0xE0..=0xEF => 3,
                0xF0..=0xF7 => 4,
                _ => 1,
            };
            return if width > back { back } else { 0 };
        }
    }

    0
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    fn collecting() -> (Sink, Arc<Mutex<Vec<Output>>>) {
        let chunks = Arc::new(Mutex::new(Vec::new()));
        let collected = Arc::clone(&chunks);
        let sink = Sink::new(
            false,
            Some(Box::new(move |output: &Output| {
                collected.lock().unwrap().push(output.clone())
            })),
            None,
        );

        (sink, chunks)
    }

    fn chunk(kind: OutputKind, text: &str) -> Output {
        Output::new(kind, text)
    }

    #[test]
    fn chunks_are_passed_on_as_they_were_read() {
        let (mut sink, chunks) = collecting();

        sink.push(OutputKind::Stdout, b"first li");
        sink.push(OutputKind::Stderr, b"warning\r\n");
        sink.push(OutputKind::Stdout, b"ne\nsecond\n\rprogress");
        sink.finish(OutputKind::Stdout);
        sink.finish(OutputKind::Stderr);

        assert_eq!(
            *chunks.lock().unwrap(),
            [
                chunk(OutputKind::Stdout, "first li"),
                chunk(OutputKind::Stderr, "warning\r\n"),
                chunk(OutputKind::Stdout, "ne\nsecond\n\rprogress"),
            ]
        );
        let result = sink.into_result("example".into(), Some(0));
        assert_eq!(result.output(), "first line\nsecond\n\rprogress");
    }

    #[test]
    fn chunks_never_split_a_character() {
        let (mut sink, chunks) = collecting();
        let text = "café ✓ 🎉".as_bytes();

        for byte in text {
            sink.push(OutputKind::Stdout, &[*byte]);
        }
        sink.push(OutputKind::Stderr, &[0xE2, 0x9C]);
        sink.finish(OutputKind::Stdout);
        sink.finish(OutputKind::Stderr);

        let chunks = chunks.lock().unwrap();
        let stdout: String = chunks
            .iter()
            .filter(|output| output.kind() == OutputKind::Stdout)
            .map(|output| {
                assert!(std::str::from_utf8(output.bytes()).is_ok());
                output.text().into_owned()
            })
            .collect();
        assert_eq!(stdout, "café ✓ 🎉");
        assert_eq!(chunks.last().unwrap().bytes(), [0xE2, 0x9C]);
    }

    #[test]
    fn fakes_replay_one_line_per_chunk() {
        let (sink, chunks) = collecting();
        let faked = super::super::result().output("one\ntwo\nthree").error_output("oops\n");

        let invocation = super::super::Process::new(["example"]).invocation;

        let result = sink.replay(&invocation, &faked).unwrap();

        assert_eq!(
            *chunks.lock().unwrap(),
            [
                chunk(OutputKind::Stdout, "one\n"),
                chunk(OutputKind::Stdout, "two\n"),
                chunk(OutputKind::Stdout, "three"),
                chunk(OutputKind::Stderr, "oops\n"),
            ]
        );
        assert_eq!(result.output(), "one\ntwo\nthree");
    }
}

use std::future::pending;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::Child;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until};

use super::driver::{Control, Signal, Sink};
use super::{Invocation, OutputKind, ProcessResult, ProcessTimedOut};
use crate::{ErrorContext as _, Result};

const DRAIN: Duration = Duration::from_millis(100);

pub(super) async fn drive(
    child: Child,
    invocation: Invocation,
    mut sink: Sink,
    mut controls: Option<mpsc::UnboundedReceiver<Control>>,
) -> Result<ProcessResult> {
    let Invocation {
        command,
        program,
        timeout,
        idle_timeout,
        input,
        ..
    } = invocation;
    let mut child = ProcessGroup(child);
    let started = Instant::now();
    let deadline = timeout.and_then(|timeout| started.checked_add(timeout));
    let mut idle_deadline = idle_timeout.and_then(|timeout| started.checked_add(timeout));
    let mut stdout = child.0.stdout.take();
    let mut stderr = child.0.stderr.take();
    let mut stdout_buffer = vec![0; 8192];
    let mut stderr_buffer = vec![0; 8192];

    let stdin = child.0.stdin.take();
    let write_input = async move {
        if let (Some(mut stdin), Some(input)) = (stdin, input) {
            // A process may exit without reading all its input, which isn't an error...
            let _ = stdin.write_all(&input).await;
        }
    };
    tokio::pin!(write_input);
    let mut writing = true;
    let mut status = None;

    while status.is_none() {
        tokio::select! {
            read = read(&mut stdout, &mut stdout_buffer), if stdout.is_some() => {
                let read = read.with_context(|| format!("failed to read the output of `{command}`"))?;
                if received(&mut sink, OutputKind::Stdout, &mut stdout, &stdout_buffer[..read]) {
                    idle_deadline = idle_timeout.and_then(|timeout| Instant::now().checked_add(timeout));
                }
            }
            read = read(&mut stderr, &mut stderr_buffer), if stderr.is_some() => {
                let read = read.with_context(|| format!("failed to read the error output of `{command}`"))?;
                if received(&mut sink, OutputKind::Stderr, &mut stderr, &stderr_buffer[..read]) {
                    idle_deadline = idle_timeout.and_then(|timeout| Instant::now().checked_add(timeout));
                }
            }
            () = &mut write_input, if writing => writing = false,
            exited = child.0.wait() => {
                status = Some(exited.with_context(|| format!("failed to wait for `{command}`"))?);
            }
            control = receive(&mut controls), if controls.is_some() => match control {
                Some(Control::Signal(signal)) => send(&child, signal),
                Some(Control::Kill) => child.kill(),
                None => controls = None,
            },
            () = sleep_until(deadline.unwrap_or(started)), if deadline.is_some() => {
                let timeout = timeout.unwrap_or_default();
                return Err(kill(child, sink, command, timeout, false).await.into());
            }
            () = sleep_until(idle_deadline.unwrap_or(started)), if idle_deadline.is_some() => {
                let timeout = idle_timeout.unwrap_or_default();
                return Err(kill(child, sink, command, timeout, true).await.into());
            }
        }
    }
    // The process has been reaped, so later signals fail rather than go nowhere...
    drop(controls);

    let drained = Instant::now() + DRAIN;
    while (stdout.is_some() || stderr.is_some()) && Instant::now() < drained {
        tokio::select! {
            biased;
            read = read(&mut stdout, &mut stdout_buffer), if stdout.is_some() => {
                let read = read.with_context(|| format!("failed to read the output of `{command}`"))?;
                received(&mut sink, OutputKind::Stdout, &mut stdout, &stdout_buffer[..read]);
            }
            read = read(&mut stderr, &mut stderr_buffer), if stderr.is_some() => {
                let read = read.with_context(|| format!("failed to read the error output of `{command}`"))?;
                received(&mut sink, OutputKind::Stderr, &mut stderr, &stderr_buffer[..read]);
            }
            () = sleep_until(drained) => {}
        }
    }
    sink.finish(OutputKind::Stdout);
    sink.finish(OutputKind::Stderr);

    // Arguments may hold secrets, so the log names only the program...
    let exit_code = status.and_then(|status| status.code());
    let program = program.to_string_lossy();
    tracing::debug!(program = &*program, exit_code, elapsed = ?started.elapsed(), "Process finished");

    Ok(sink.into_result(command, exit_code))
}

fn received<T>(sink: &mut Sink, kind: OutputKind, pipe: &mut Option<T>, bytes: &[u8]) -> bool {
    if bytes.is_empty() {
        *pipe = None;
        sink.finish(kind);
        return false;
    }

    sink.push(kind, bytes);
    true
}

async fn kill(
    mut child: ProcessGroup,
    mut sink: Sink,
    command: String,
    timeout: Duration,
    idle: bool,
) -> ProcessTimedOut {
    child.kill();
    let _ = child.0.wait().await;
    sink.finish(OutputKind::Stdout);
    sink.finish(OutputKind::Stderr);

    ProcessTimedOut {
        result: Box::new(sink.into_result(command, None)),
        timeout,
        idle,
    }
}

async fn read(pipe: &mut Option<impl AsyncRead + Unpin>, buffer: &mut [u8]) -> std::io::Result<usize> {
    match pipe {
        Some(pipe) => pipe.read(buffer).await,
        None => pending().await,
    }
}

async fn receive(controls: &mut Option<mpsc::UnboundedReceiver<Control>>) -> Option<Control> {
    match controls {
        Some(controls) => controls.recv().await,
        None => pending().await,
    }
}

/// A process leading its own process group, so signals reach everything it started.
///
/// Dropping it while the process runs kills the whole group. Once the process has exited and
/// been reaped, programs it left running in the background are left alone.
struct ProcessGroup(Child);

impl ProcessGroup {
    fn kill(&mut self) {
        #[cfg(unix)]
        self.signal(libc::SIGKILL);
        // Killing fails only when the process has already exited, which is fine...
        let _ = self.0.start_kill();
    }

    /// Signal the group unless the process has been reaped. A reaped process's ID may name another group.
    #[cfg(unix)]
    fn signal(&self, signal: i32) {
        if let Some(id) = self.0.id().and_then(|id| i32::try_from(id).ok()) {
            // SAFETY: `killpg` takes plain integers, and the ID is our unreaped child's, which leads its group...
            unsafe {
                libc::killpg(id, signal);
            }
        }
    }
}

#[cfg(unix)]
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.signal(libc::SIGKILL);
    }
}

#[cfg(unix)]
fn send(child: &ProcessGroup, signal: Signal) {
    child.signal(signal.number());
}

#[cfg(not(unix))]
fn send(_: &ProcessGroup, signal: Signal) {
    match signal {}
}

use std::{
    io::{self, BufRead, BufReader, Read, Write},
    path::Path,
    process::{Child, ChildStdin, Command, ExitStatus, Stdio},
    sync::mpsc::{self, Receiver, RecvTimeoutError},
    thread,
    time::{Duration, Instant},
};

use crate::worker::Event;

const MAX_EVENT_BYTES: usize = 16 * 1024;

pub(crate) struct WorkerProcess {
    child: Child,
    input: ChildStdin,
    events: Receiver<io::Result<Event>>,
    timeout: Duration,
}

impl WorkerProcess {
    pub(crate) fn start(
        binary: &Path,
        mode: &str,
        dir: &Path,
        timeout: Duration,
    ) -> io::Result<Self> {
        let mut child = Command::new(binary)
            .args(["__wal-worker", mode])
            .arg(dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let input = child.stdin.take().expect("worker stdin was piped");
        let output = child.stdout.take().expect("worker stdout was piped");
        let (send, events) = mpsc::sync_channel(1);
        let process = Self {
            child,
            input,
            events,
            timeout,
        };

        thread::Builder::new()
            .name("wal-worker-output".into())
            .spawn(move || {
                let mut reader = BufReader::new(output);
                loop {
                    match read_event(&mut reader) {
                        Ok(Some(event)) => {
                            if send.send(Ok(event)).is_err() {
                                break;
                            }
                        }
                        Ok(None) => break,
                        Err(error) => {
                            let _ = send.send(Err(error));
                            break;
                        }
                    }
                }
            })?;
        Ok(process)
    }

    pub(crate) fn next(&self) -> io::Result<Event> {
        match self.events.recv_timeout(self.timeout) {
            Ok(event) => event,
            Err(RecvTimeoutError::Timeout) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "timed out waiting for a worker event",
            )),
            Err(RecvTimeoutError::Disconnected) => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "worker stdout closed before the expected event",
            )),
        }
    }

    pub(crate) fn resume(&mut self) -> io::Result<()> {
        self.input.write_all(b"continue\n")?;
        self.input.flush()
    }

    pub(crate) fn kill(mut self) -> io::Result<()> {
        if let Some(status) = self.child.try_wait()? {
            return Err(io::Error::other(format!(
                "worker exited before the crash: {status}"
            )));
        }
        self.child.kill()?;
        let status = self.wait()?;
        if !terminated_by_kill(status) {
            return Err(io::Error::other(format!("worker was not killed: {status}")));
        }
        self.expect_closed()
    }

    pub(crate) fn finish(mut self) -> io::Result<()> {
        let status = self.wait()?;
        if !status.success() {
            return Err(io::Error::other(format!("worker exited with {status}")));
        }
        self.expect_closed()
    }

    fn expect_closed(&self) -> io::Result<()> {
        match self.events.recv_timeout(self.timeout) {
            Err(RecvTimeoutError::Disconnected) => Ok(()),
            Err(RecvTimeoutError::Timeout) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "timed out waiting for worker stdout to close",
            )),
            Ok(extra) => Err(io::Error::other(format!(
                "unexpected worker output: {extra:?}"
            ))),
        }
    }

    fn wait(&mut self) -> io::Result<ExitStatus> {
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            if started.elapsed() >= self.timeout {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out waiting for worker exit",
                ));
            }
            thread::sleep(
                Duration::from_millis(5).min(self.timeout.saturating_sub(started.elapsed())),
            );
        }
    }
}

impl Drop for WorkerProcess {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn read_event(reader: &mut impl BufRead) -> io::Result<Option<Event>> {
    let mut line = Vec::new();
    let count = reader
        .take((MAX_EVENT_BYTES + 1) as u64)
        .read_until(b'\n', &mut line)?;
    if count == 0 {
        return Ok(None);
    }
    if count > MAX_EVENT_BYTES || line.last() != Some(&b'\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "oversized or incomplete worker event",
        ));
    }
    serde_json::from_slice(&line)
        .map(Some)
        .map_err(io::Error::other)
}

fn terminated_by_kill(status: ExitStatus) -> bool {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use std::os::unix::process::ExitStatusExt;
        // Child::kill uses SIGKILL. Its signal number is 9 on Linux and macOS.
        status.signal() == Some(9)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        !status.success()
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn event_reader_rejects_oversized_or_unterminated_output() {
        for line in [
            vec![b'x'; MAX_EVENT_BYTES + 1],
            b"{\"event\":\"corrupt\"}".to_vec(),
        ] {
            assert_eq!(
                read_event(&mut Cursor::new(line)).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
    }
}

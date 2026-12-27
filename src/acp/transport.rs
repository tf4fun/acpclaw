//! Stdio transport for one agent child process.
//!
//! Follows the `ConnectTo<Client>` pattern from `attyd/src/agent_process.rs`:
//! bridge UTF-8 NDJSON with the SDK's [`Lines`], flush every line, and drive
//! the protocol, the stdout reader, the stderr drain and the child wait
//! together so a natural child exit still drains every accepted frame.

use std::path::Path;
use std::pin::pin;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_client_protocol::{BoxFuture, Channel, Client, ConnectTo, Error, Lines};
use futures::channel::mpsc;
use futures::future::{Either, select};
use futures::stream;
use futures::{Stream, StreamExt};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio_util::sync::CancellationToken;

pub(crate) const SHUTDOWN_GRACE_PERIOD: Duration = Duration::from_secs(1);

/// A spawnable stdio ACP agent: one configured command in one workspace.
pub(crate) struct StdioTransport {
    agent_name: String,
    command: Command,
    /// Filled with the child's pid as soon as it is spawned so the worker
    /// status can report a live pid even while `initialize` is in flight.
    pid_slot: Arc<Mutex<Option<u32>>>,
    close_stdin: CancellationToken,
}

impl StdioTransport {
    pub(crate) fn new(
        agent: &crate::config::AgentConfig,
        scrub_env: &[String],
        cwd: &Path,
        pid_slot: Arc<Mutex<Option<u32>>>,
        close_stdin: CancellationToken,
    ) -> Self {
        let mut command = Command::new(&agent.command[0]);
        for key in scrub_env {
            command.env_remove(key);
        }
        command
            .args(&agent.command[1..])
            .current_dir(cwd)
            .envs(&agent.env);
        Self {
            agent_name: agent.name.clone(),
            command,
            pid_slot,
            close_stdin,
        }
    }
}

impl ConnectTo<Client> for StdioTransport {
    async fn connect_to(
        self,
        client: impl ConnectTo<agent_client_protocol::Agent>,
    ) -> Result<(), Error> {
        let (channel, transport) = self.into_channel_and_future();
        futures::try_join!(transport, ConnectTo::<Client>::connect_to(channel, client))?;
        Ok(())
    }

    fn into_channel_and_future(self) -> (Channel, BoxFuture<'static, Result<(), Error>>) {
        match self.spawn_channel() {
            Ok(connection) => connection,
            Err(error) => {
                let (channel, peer) = Channel::duplex();
                drop(peer);
                (channel, Box::pin(async move { Err(error) }))
            }
        }
    }
}

impl StdioTransport {
    fn spawn_channel(self) -> Result<(Channel, BoxFuture<'static, Result<(), Error>>), Error> {
        let mut command = self.command;
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .process_group(0);
        let mut child = command.spawn().map_err(Error::into_internal_error)?;
        if let Some(pid) = child.id()
            && let Ok(mut slot) = self.pid_slot.lock()
        {
            *slot = Some(pid);
        }
        let child_stdin = child
            .stdin
            .take()
            .ok_or_else(|| Error::internal_error().data("Failed to open Agent stdin"))?;
        let child_stdout = child
            .stdout
            .take()
            .ok_or_else(|| Error::internal_error().data("Failed to open Agent stdout"))?;
        let child_stderr = child
            .stderr
            .take()
            .ok_or_else(|| Error::internal_error().data("Failed to open Agent stderr"))?;
        let mut child = ProcessGuard(child);

        let agent_name = self.agent_name.clone();
        let stderr_future = async move {
            drain_stderr(agent_name, child_stderr).await;
        };

        let (incoming_tx, incoming) = mpsc::unbounded::<std::io::Result<String>>();
        let stdout_future = async move {
            let lines = ndjson_lines(BufReader::new(child_stdout));
            let mut lines = pin!(lines);
            while let Some(line) = lines.next().await {
                match line {
                    Ok(line) => incoming_tx
                        .unbounded_send(Ok(line))
                        .map_err(Error::into_internal_error)?,
                    Err(error) => return Err(Error::into_internal_error(error)),
                }
            }
            Ok(())
        };
        let outgoing = futures::sink::unfold(child_stdin, |mut writer, line: String| async move {
            writer.write_all(line.as_bytes()).await?;
            writer.write_all(b"\n").await?;
            writer.flush().await?;
            Ok::<_, std::io::Error>(writer)
        });
        let (channel, protocol) =
            ConnectTo::<Client>::into_channel_and_future(Lines::new(outgoing, incoming));
        let output = channel.tx.clone();
        let protocol = async move {
            let protocol = async move {
                tokio::pin!(protocol);
                tokio::select! {
                    result = &mut protocol => return result,
                    _ = self.close_stdin.cancelled() => output.close_channel(),
                }
                // Drain queued frames and drop the stdin sink while the SDK
                // still processes the child's final responses.
                protocol.await
            };
            let protocol = pin!(protocol);
            let stdout_future = pin!(stdout_future);
            match select(protocol, stdout_future).await {
                Either::Left((result, _)) => result,
                Either::Right((stdout_result, protocol)) => {
                    stdout_result?;
                    // EOF seals the input; let every accepted frame drain.
                    protocol.await
                }
            }
        };

        let future = Box::pin(async move {
            let stderr_future = pin!(stderr_future);
            let protocol = pin!(protocol);
            let child_wait = pin!(async move { child.wait().await });
            let main = async {
                match select(protocol, child_wait).await {
                    Either::Left((result, child_wait)) => {
                        result?;
                        match tokio::time::timeout(SHUTDOWN_GRACE_PERIOD, child_wait).await {
                            Ok(status) => {
                                validate_exit(status.map_err(Error::into_internal_error)?)
                            }
                            Err(_) => Ok(()),
                        }
                    }
                    Either::Right((status, protocol)) => {
                        validate_exit(status.map_err(Error::into_internal_error)?)?;
                        // Natural process exit must not time out accepted output.
                        protocol.await
                    }
                }
            };
            let main = pin!(main);
            match select(main, stderr_future).await {
                Either::Left((result, _)) => result,
                Either::Right(((), main)) => main.await,
            }
        });
        Ok((channel, future))
    }
}

/// Drain the child's stderr independently so a chatty agent never blocks on
/// a full pipe, logging each line instead of treating it as protocol data.
async fn drain_stderr(agent_name: String, stderr: tokio::process::ChildStderr) {
    let mut reader = BufReader::new(stderr);
    let mut line: Vec<u8> = Vec::new();
    loop {
        line.clear();
        match reader.read_until(b'\n', &mut line).await {
            Ok(0) => break,
            Ok(_) => {
                let text = String::from_utf8_lossy(&line);
                let text = text.trim_end_matches(['\n', '\r']);
                if !text.is_empty() {
                    tracing::warn!(agent = %agent_name, "agent stderr: {text}");
                }
            }
            Err(error) => {
                tracing::debug!(agent = %agent_name, error = %error, "agent stderr drain ended");
                break;
            }
        }
    }
}

struct ProcessGuard(Child);

impl ProcessGuard {
    async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.0.wait().await
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        if let Some(id) = self.0.id()
            && let Some(pid) = rustix::process::Pid::from_raw(id.cast_signed())
        {
            let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
        }
        let _ = self.0.start_kill();
    }
}

fn validate_exit(status: std::process::ExitStatus) -> Result<(), Error> {
    if status.success() {
        Ok(())
    } else {
        Err(Error::new(
            -32_000,
            format!("Agent process exited with status {status}"),
        ))
    }
}

/// Split a byte stream into NDJSON lines.
///
/// Bytes are buffered until a newline (or EOF) before decoding as UTF-8, so
/// a multi-byte character split across two pipe reads is preserved instead
/// of producing replacement characters.
fn ndjson_lines<R>(reader: R) -> impl Stream<Item = std::io::Result<String>> + Send
where
    R: AsyncBufRead + Send + Unpin + 'static,
{
    stream::unfold(Some(reader.split(b'\n')), |reader| async move {
        let mut reader = reader?;
        match reader.next_segment().await {
            Ok(Some(line)) => Some((decode_line(line), Some(reader))),
            Ok(None) => None,
            Err(error) => Some((Err(error), None)),
        }
    })
}

fn decode_line(mut line: Vec<u8>) -> std::io::Result<String> {
    if line.ends_with(b"\r") {
        line.pop();
    }
    String::from_utf8(line)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    #[tokio::test]
    async fn malformed_frame_is_local_but_mid_frame_read_error_ends_stream() {
        struct Broken;
        impl tokio::io::AsyncRead for Broken {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
                _: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()))
            }
        }
        use std::io::ErrorKind::{BrokenPipe, InvalidData};
        let input = tokio::io::AsyncReadExt::chain(&b"\xff\n\r\nok\npartial"[..], Broken);
        let lines = ndjson_lines(BufReader::new(input))
            .take(5)
            .map(|line| line.map_err(|e| e.kind()))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(
            lines,
            [
                Err(InvalidData),
                Ok("".into()),
                Ok("ok".into()),
                Err(BrokenPipe)
            ]
        );
    }

    #[tokio::test]
    async fn preserves_large_utf8_lines_and_resets_at_newlines() {
        let large = "你好".repeat(1_400_000);
        let input = format!("{large}\r\nnext\nlast");
        let lines = ndjson_lines(BufReader::new(std::io::Cursor::new(input.into_bytes())))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0].as_ref().unwrap().len(), large.len());
        assert_eq!(lines[0].as_ref().unwrap(), &large);
        assert_eq!(lines[1].as_ref().unwrap(), "next");
        assert_eq!(lines[2].as_ref().unwrap(), "last");
    }

    #[tokio::test]
    async fn chunked_reader_preserves_split_multibyte_characters() {
        // Feed the reader one byte at a time so multi-byte characters in
        // "héllo🌍" are split across fill_buf boundaries.
        struct OneByteAtATime {
            data: Vec<u8>,
            pos: usize,
        }
        impl tokio::io::AsyncRead for OneByteAtATime {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                let this = self.get_mut();
                if this.pos < this.data.len() && buf.remaining() > 0 {
                    buf.put_slice(&this.data[this.pos..this.pos + 1]);
                    this.pos += 1;
                }
                std::task::Poll::Ready(Ok(()))
            }
        }

        let text = "héllo🌍world";
        let input = format!("{text}\nsecond\n");
        let reader = BufReader::new(OneByteAtATime {
            data: input.into_bytes(),
            pos: 0,
        });
        let lines = ndjson_lines(reader).collect::<Vec<_>>().await;
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].as_ref().unwrap(), text);
        assert_eq!(lines[1].as_ref().unwrap(), "second");
    }
}

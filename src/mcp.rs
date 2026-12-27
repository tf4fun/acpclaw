//! One bounded request per private Unix connection. The stdio subprocess
//! forwards each line once and reports transport failures to that caller.
//! Authentication and routing stay in the daemon.
mod protocol;
use crate::types::TurnKey;
use agent_client_protocol::schema::v1::{EnvVariable, McpServer, McpServerStdio};
use anyhow::{Context, Result, ensure};
use futures::future::BoxFuture;
pub(crate) use protocol::{Action, Kind, Tool, When};
use protocol::{Parsed, error, parse, tool_response};
use serde_json::Value;
use std::os::unix::fs::MetadataExt;
use std::{
    collections::HashMap,
    fs,
    io::{BufRead, Read, Write},
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

const TOKEN: &str = "ACPCLAW_MCP_TOKEN";
const SOCKET: &str = "ACPCLAW_MCP_SOCKET";
const LIMIT: usize = 64 * 1024;
const CAPACITY: usize = 16;
const TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) type Handler = Arc<
    dyn Fn(Tool, CancellationToken) -> BoxFuture<'static, Result<String, &'static str>>
        + Send
        + Sync,
>;

pub(crate) fn path(dir: &Path) -> Result<PathBuf> {
    let path = dir.join("mcp.sock");
    ensure!(
        path.as_os_str().len() <= 103 && path.to_str().is_some(),
        "state_dir: MCP socket path must fit in 103 UTF-8 bytes, choose a shorter state_dir"
    );
    Ok(path)
}

/// Invoked as a dedicated stdio subprocess, with no config or logging.
pub fn forward() -> Result<()> {
    let token = std::env::var(TOKEN).context("MCP session token missing")?;
    ensure!(
        token.len() <= 128 && !token.contains(['\r', '\n']),
        "invalid MCP session token"
    );
    let socket = std::env::var_os(SOCKET).context("MCP socket missing")?;
    let mut input = std::io::stdin().lock();
    let mut output = std::io::stdout().lock();
    let mut bytes = Vec::new();
    loop {
        bytes.clear();
        if input
            .by_ref()
            .take((LIMIT + 1) as u64)
            .read_until(b'\n', &mut bytes)?
            == 0
        {
            return Ok(());
        }
        let failure = if bytes.len() > LIMIT {
            if !bytes.ends_with(b"\n") {
                input.skip_until(b'\n')?;
            }
            error(Value::Null, -32000, "MCP request exceeds 64 KiB")
        } else {
            match forward_one(Path::new(&socket), &token, &bytes) {
                Ok(reply) => {
                    output.write_all(&reply)?;
                    output.flush()?;
                    continue;
                }
                Err(_) => {
                    // The daemon may have applied the action before the
                    // connection was lost. Never replay a tool call here.
                    let id = match parse(&bytes) {
                        Parsed::Notification => continue,
                        Parsed::Reply(v) => v["id"].clone(),
                        Parsed::Call(id, _) => id,
                    };
                    error(
                        id,
                        -32000,
                        "MCP connection failed. Check the outcome before retrying.",
                    )
                }
            }
        };
        writeln!(output, "{failure}")?;
        output.flush()?;
    }
}

fn forward_one(socket: &Path, token: &str, request: &[u8]) -> Result<Vec<u8>> {
    let mut stream = std::os::unix::net::UnixStream::connect(socket)?;
    stream.set_read_timeout(Some(TIMEOUT + Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    writeln!(stream, "{token}")?;
    stream.write_all(request)?;
    stream.shutdown(std::net::Shutdown::Write)?;
    let mut bytes = Vec::new();
    stream.take((LIMIT + 1) as u64).read_to_end(&mut bytes)?;
    // Notifications deliberately get EOF without a reply. The caller
    // distinguishes them from a lost reply using the original request.
    ensure!(
        bytes.len() <= LIMIT && bytes.ends_with(b"\n"),
        "incomplete MCP response"
    );
    Ok(bytes)
}

#[derive(Clone)]
struct Active {
    handler: Handler,
    end: CancellationToken,
}

struct Entry {
    key: TurnKey,
    active: Option<Active>,
}

pub(crate) struct Hub {
    command: PathBuf,
    socket: PathBuf,
    entries: Mutex<HashMap<String, Entry>>,
}

pub(crate) struct Session {
    token: String,
    hub: Arc<Hub>,
}

impl Hub {
    pub(crate) fn issue(self: &Arc<Self>, key: TurnKey) -> Session {
        let token = uuid::Uuid::new_v4().simple().to_string();
        self.entries
            .lock()
            .unwrap()
            .insert(token.clone(), Entry { key, active: None });
        Session {
            hub: self.clone(),
            token,
        }
    }

    async fn request(&self, token: &str, bytes: &[u8]) -> Option<Value> {
        let parsed = parse(bytes);
        if matches!(parsed, Parsed::Notification) {
            return None;
        }
        let active = {
            let entries = self.entries.lock().unwrap();
            let Some(entry) = entries.get(token) else {
                let id = match parsed {
                    Parsed::Call(id, _) => id,
                    Parsed::Reply(v) => v["id"].clone(),
                    _ => Value::Null,
                };
                return Some(error(id, -32001, "Unknown or expired session"));
            };
            entry.active.clone()
        };
        let (id, tool) = match parsed {
            Parsed::Reply(v) => return Some(v),
            Parsed::Notification => return None,
            Parsed::Call(id, tool) => (id, tool),
        };
        let result = if let Some(Active { handler, end }) = active {
            let request = end.child_token();
            let _scope = request.clone().drop_guard();
            tokio::select! {
                biased;
                _=end.cancelled()=>Err("No active turn"),
                result=tokio::time::timeout(TIMEOUT,handler(tool,request))=>result.unwrap_or(Err("Tool timed out")),
            }
        } else {
            Err("No active turn")
        };
        Some(tool_response(id, result))
    }
}

impl Session {
    pub(crate) fn server(&self) -> McpServer {
        McpServer::Stdio(
            McpServerStdio::new("acpclaw", self.hub.command.clone())
                .args(vec!["mcp".into()])
                .env(vec![
                    EnvVariable::new(SOCKET, self.hub.socket.to_string_lossy().into_owned()),
                    EnvVariable::new(TOKEN, self.token.clone()),
                ]),
        )
    }

    pub(crate) fn activate(
        &self,
        key: &TurnKey,
        handler: Handler,
        end: CancellationToken,
    ) -> Lease {
        let mut entries = self.hub.entries.lock().unwrap();
        if let Some(entry) = entries.get_mut(&self.token)
            && &entry.key == key
        {
            entry.active = Some(Active { handler, end });
        }
        Lease {
            token: self.token.clone(),
            hub: self.hub.clone(),
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if let Some(entry) = self.hub.entries.lock().unwrap().remove(&self.token)
            && let Some(active) = entry.active
        {
            active.end.cancel();
        }
    }
}

pub(crate) struct Lease {
    token: String,
    hub: Arc<Hub>,
}
impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(entry) = self.hub.entries.lock().unwrap().get_mut(&self.token) {
            entry.active = None;
        }
    }
}

async fn serve(stream: UnixStream, hub: Arc<Hub>) -> Result<()> {
    let mut reader = tokio::io::BufReader::new(stream);
    let mut token = String::new();
    let mut bytes = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        (&mut reader).take(130).read_line(&mut token).await?;
        ensure!(
            token.ends_with('\n') && token.len() <= 129,
            "invalid session"
        );
        (&mut reader)
            .take((LIMIT + 1) as u64)
            .read_until(b'\n', &mut bytes)
            .await?;
        ensure!(bytes.len() <= LIMIT, "oversize request");
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    if let Some(response) = hub.request(token.trim_end(), &bytes).await {
        let mut json = serde_json::to_vec(&response)?;
        if json.len() >= LIMIT {
            json = serde_json::to_vec(&error(Value::Null, -32000, "Response too large"))?;
        }
        json.push(b'\n');
        tokio::time::timeout(Duration::from_secs(5), reader.get_mut().write_all(&json)).await??;
    }
    Ok(())
}

pub(crate) struct Server {
    inode: u64,
    pub hub: Arc<Hub>,
    task: tokio::task::JoinHandle<()>,
}

impl Server {
    pub(crate) fn start(dir: &Path, command: PathBuf) -> Result<Self> {
        let socket = path(dir)?;
        match fs::symlink_metadata(&socket) {
            Ok(meta) => {
                ensure!(
                    meta.file_type().is_socket(),
                    "state_dir/mcp.sock is not a socket"
                );
                fs::remove_file(&socket)?;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
        let listener = UnixListener::bind(&socket).context("cannot bind private MCP socket")?;
        fs::set_permissions(&socket, fs::Permissions::from_mode(0o600))?;
        let inode = fs::symlink_metadata(&socket)?.ino();
        let hub = Arc::new(Hub {
            command,
            socket,
            entries: Mutex::default(),
        });
        let clients = hub.clone();
        let task = tokio::spawn(async move {
            let mut tasks = JoinSet::new();
            loop {
                tokio::select! {
                    Some(_) = tasks.join_next(),if !tasks.is_empty()=>{},
                    incoming=listener.accept(), if tasks.len()<CAPACITY=>match incoming{
                        Ok((stream,_))=>{
                            let hub=clients.clone();
                            tasks.spawn(async move{
                                if serve(stream,hub).await.is_err(){tracing::debug!("MCP connection closed");}
                            });
                        }
                        Err(err)=>{
                            tracing::warn!(%err,"MCP accept failed");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
            }
        });
        Ok(Self { hub, task, inode })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
        self.hub.entries.lock().unwrap().clear();
        if fs::symlink_metadata(&self.hub.socket)
            .is_ok_and(|m| m.file_type().is_socket() && m.ino() == self.inode)
        {
            let _ = fs::remove_file(&self.hub.socket);
        }
    }
}

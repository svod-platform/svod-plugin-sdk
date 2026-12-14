use std::{
    fmt,
    fs::Permissions,
    io::{self, Write},
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use prost::Message;
use serde_json::Value;
use svod_plugin_protocol::{
    MAX_MESSAGE_BYTES, PROTOCOL_VERSION, SOCKET_ENV,
    v1::{
        ConfigureRequest, HandshakeRequest, HandshakeResponse, HealthRequest, QueryRequest,
        SettingsSchemaRequest, object_store_client::ObjectStoreClient, plugin_client::PluginClient,
    },
};
use tempfile::TempDir;
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tonic::{
    Code, Request, Response, Status,
    transport::{Channel, Endpoint},
};

pub mod server;

const SOCKET_NAME: &str = "rpc.sock";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const RPC_TIMEOUT: Duration = Duration::from_secs(5);
const HEALTH_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReloadError {
    /// This request did not change settings.
    Rejected,
    /// The update could have been applied. Restore the previous settings if needed.
    Uncertain,
}

impl fmt::Display for ReloadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Rejected => "plugin settings update rejected",
            Self::Uncertain => "plugin settings update outcome unknown",
        })
    }
}

impl std::error::Error for ReloadError {}

pub struct Client {
    rpc: PluginClient<Channel>,
    channel: Channel,
    hot_reload: bool,
    sequence: AtomicU64,
    rpc_timeout: Duration,
    _process: PluginProcess,
}

impl Client {
    pub async fn launch(
        executable: &Path,
        package: &str,
        version: &str,
        connection: &str,
        config: &Value,
    ) -> Result<Self> {
        let configure = configuration_request(connection, config, 0)?;
        let process = PluginProcess::launch(executable)?;
        Self::start(process, package, version, configure, STARTUP_TIMEOUT).await
    }

    async fn start(
        mut process: PluginProcess,
        package: &str,
        version: &str,
        configure: ConfigureRequest,
        startup_timeout: Duration,
    ) -> Result<Self> {
        // One deadline covers connection and all three RPCs; expiry drops the process.
        let deadline = Instant::now() + startup_timeout;
        let remaining = || deadline.saturating_duration_since(Instant::now());
        let started = timeout_at(deadline, async {
            let channel = process.connect().await?;
            let mut rpc = PluginClient::new(channel.clone())
                .max_encoding_message_size(MAX_MESSAGE_BYTES)
                .max_decoding_message_size(MAX_MESSAGE_BYTES);
            let identity = rpc_result(
                rpc.handshake(request(HandshakeRequest {}, remaining()))
                    .await,
            )
            .context("plugin handshake failed")?;
            validate_identity(&identity, package, version)?;
            rpc_result(rpc.configure(request(configure, remaining())).await)
                .context("plugin configuration failed")?;
            let health = rpc_result(rpc.health(request(HealthRequest {}, remaining())).await)
                .context("plugin readiness check failed")?;
            ensure!(health.ready, "plugin is not ready after configuration");
            Ok::<_, anyhow::Error>((rpc, channel, identity.hot_reload))
        })
        .await;
        // Tonic can report its own deadline before timeout_at polls the timer.
        ensure!(Instant::now() < deadline, "plugin startup timed out");
        let (rpc, channel, hot_reload) = started.context("plugin startup timed out")??;
        Ok(Self {
            rpc,
            channel,
            hot_reload,
            sequence: AtomicU64::new(0),
            rpc_timeout: RPC_TIMEOUT,
            _process: process,
        })
    }

    pub fn object_store(&self) -> ObjectStoreClient<Channel> {
        ObjectStoreClient::new(self.channel.clone())
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
    }

    pub fn hot_reload(&self) -> bool {
        self.hot_reload
    }

    pub async fn reconfigure(&self, connection: &str, config: &Value) -> Result<(), ReloadError> {
        if !self.hot_reload {
            return Err(ReloadError::Rejected);
        }
        let sequence = self
            .sequence
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |sequence| {
                sequence.checked_add(1)
            })
            .map_err(|_| ReloadError::Rejected)?
            + 1;
        let configure = configuration_request(connection, config, sequence)
            .map_err(|_| ReloadError::Rejected)?;
        let mut rpc = self.rpc.clone();
        match timeout(
            self.rpc_timeout,
            rpc.reconfigure(request(configure, self.rpc_timeout)),
        )
        .await
        {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(status)) if status.code() == Code::InvalidArgument => Err(ReloadError::Rejected),
            _ => Err(ReloadError::Uncertain),
        }
    }

    pub async fn settings_schema(&self) -> Result<Value> {
        let mut rpc = self.rpc.clone();
        let response = timeout(
            self.rpc_timeout,
            rpc.settings_schema(request(SettingsSchemaRequest {}, self.rpc_timeout)),
        )
        .await
        .context("plugin settings schema request timed out")?;
        let response = rpc_result(response)?;
        let schema: Value = serde_json::from_slice(&response.schema_json)
            .map_err(|_| anyhow!("plugin settings schema must be a JSON object"))?;
        ensure!(
            schema.is_object(),
            "plugin settings schema must be a JSON object"
        );
        Ok(schema)
    }

    pub async fn query(
        &self,
        name: &str,
        variant: &str,
        version: u32,
        args: &Value,
    ) -> Result<Vec<Value>> {
        ensure!(
            args.is_object(),
            "plugin query arguments must be a JSON object"
        );
        let query = QueryRequest {
            name: name.into(),
            variant: variant.into(),
            version,
            args_json: encode_json(args)?,
        };
        ensure!(
            query.encoded_len() <= MAX_MESSAGE_BYTES,
            "plugin query exceeds message limit"
        );
        let mut rpc = self.rpc.clone();
        let response = timeout(
            self.rpc_timeout,
            rpc.query(request(query, self.rpc_timeout)),
        )
        .await
        .context("plugin query timed out")?;
        let response = rpc_result(response)?;
        let rows: Vec<Value> = serde_json::from_slice(&response.rows_json)
            .map_err(|_| anyhow!("plugin query reply must be a JSON array"))?;
        ensure!(
            rows.iter().all(Value::is_object),
            "plugin query rows must be JSON objects"
        );
        Ok(rows)
    }

    pub async fn healthy(&self) -> bool {
        let mut rpc = self.rpc.clone();
        matches!(
            timeout(HEALTH_TIMEOUT, rpc.health(request(HealthRequest {}, HEALTH_TIMEOUT))).await,
            Ok(Ok(response)) if response.get_ref().ready
        )
    }
}

struct PluginProcess {
    child: Child,
    dir: TempDir,
}

impl PluginProcess {
    fn launch(executable: &Path) -> Result<Self> {
        let executable = executable
            .canonicalize()
            .context("resolve plugin executable")?;
        // Unix socket paths are short, and the inherited TMPDIR may be long.
        let dir = tempfile::Builder::new()
            .prefix("asoc-plugin-")
            .permissions(Permissions::from_mode(0o700))
            .tempdir_in("/tmp")
            .context("create private plugin socket directory")?;
        let child = Command::new(executable)
            .env_clear()
            .env(SOCKET_ENV, dir.path().join(SOCKET_NAME))
            .current_dir(dir.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("spawn plugin process")?;
        Ok(Self { child, dir })
    }

    async fn connect(&mut self) -> Result<Channel> {
        let socket = self.dir.path().join(SOCKET_NAME);
        let endpoint = Endpoint::from_shared(format!("unix://{}", socket.display()))?
            .connect_timeout(Duration::from_millis(250));
        loop {
            if let Some(status) = self.child.try_wait().context("check plugin process")? {
                bail!("plugin exited before opening its socket ({status})");
            }
            if let Ok(channel) = endpoint.connect().await {
                return Ok(channel);
            }
            sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for PluginProcess {
    fn drop(&mut self) {
        // Reap here even if startup was cancelled or the Tokio runtime is shutting down.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn validate_identity(identity: &HandshakeResponse, package: &str, version: &str) -> Result<()> {
    ensure!(
        identity.protocol_version == PROTOCOL_VERSION,
        "plugin protocol version mismatch (expected {PROTOCOL_VERSION}, got {})",
        identity.protocol_version
    );
    ensure!(
        identity.package == package,
        "plugin package mismatch (expected {package})"
    );
    ensure!(
        identity.version == version,
        "plugin version mismatch (expected {version})"
    );
    Ok(())
}

fn configuration_request(
    connection: &str,
    config: &Value,
    sequence: u64,
) -> Result<ConfigureRequest> {
    let configure = ConfigureRequest {
        connection: connection.into(),
        config_json: encode_json(config)?,
        sequence,
    };
    ensure!(
        configure.encoded_len() <= MAX_MESSAGE_BYTES,
        "plugin configuration exceeds message limit"
    );
    Ok(configure)
}

fn request<T>(message: T, deadline: Duration) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(deadline);
    request
}

fn rpc_result<T>(result: Result<Response<T>, Status>) -> Result<T> {
    // Plugin error messages can include configuration values; only expose the code.
    result
        .map(Response::into_inner)
        .map_err(|status| anyhow!("plugin RPC failed ({:?})", status.code()))
}

fn encode_json(value: &Value) -> Result<Vec<u8>> {
    #[derive(Default)]
    struct Bounded(Vec<u8>);
    impl Write for Bounded {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            if data.len() > MAX_MESSAGE_BYTES - self.0.len() {
                return Err(io::Error::other("plugin JSON exceeds message limit"));
            }
            self.0.write(data)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut bytes = Bounded::default();
    serde_json::to_writer(&mut bytes, value)?;
    Ok(bytes.0)
}

#[cfg(test)]
mod tests;

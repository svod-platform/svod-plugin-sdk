use std::{
    fmt,
    io::{self, Write},
    path::Path,
    process::Child,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use prost::Message;
use serde_json::Value;
use svod_plugin_protocol::{
    MAX_EMBEDDED_UI_BYTES, MAX_MESSAGE_BYTES, MAX_QUERY_BATCH_SIZE, PROTOCOL_VERSION,
    v3::{
        BatchQueryRequest, ConfigureRequest, Delivery, DescribeHandlersRequest, HandlerList,
        HandshakeRequest, HandshakeResponse, HealthRequest, QueryRequest, SettingsSchemaRequest,
        batch_query_result::Outcome, delivery::Kind, handlers_client::HandlersClient,
        host_server::Host, object_store_client::ObjectStoreClient, plugin_client::PluginClient,
        query_batch_client::QueryBatchClient,
    },
};
use tempfile::TempDir;
use tokio::time::{Instant, timeout, timeout_at};
use tonic::{Code, Request, Response, Status, transport::Channel};

mod host;
mod process;
mod rpc_trace;
pub mod server;

pub use host::HostClient;
use host::{CallToken, HostTask, call_token, scoped_request};
use process::Process;
pub use process::ProcessHealth;
pub use svod_tracing as trace;

#[cfg(test)]
use std::process::Command;

const SOCKET_NAME: &str = "rpc.sock";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const RPC_TIMEOUT: Duration = Duration::from_secs(5);
const HEALTH_TIMEOUT: Duration = Duration::from_secs(1);

tokio::task_local! { static INVOCATION_TIMEOUT: Duration; }

/// Scope the deadline to one invocation, including all of its bounded batch RPCs.
pub async fn with_rpc_timeout<T>(limit: Duration, call: impl Future<Output = T>) -> T {
    INVOCATION_TIMEOUT.scope(limit, call).await
}

/// Correlate plugin requests with an originating `x-request-id`.
pub async fn with_trace_id<T>(id: Option<String>, call: impl Future<Output = T>) -> T {
    trace::with_request_id(
        trace::parse_request_id(id.as_deref().map(str::as_bytes).into_iter()),
        call,
    )
    .await
}

fn traced_request<T>(message: T, deadline: Duration, token: Option<&CallToken>) -> Request<T> {
    let mut request = scoped_request(message, deadline, token);
    rpc_trace::inject(request.metadata_mut());
    request
}

/// Only a server-side throttle carries this metadata. A gRPC size limit does not.
pub fn rate_limited(retry_secs: u32) -> Status {
    let mut status = Status::resource_exhausted("upstream rate limited");
    status
        .metadata_mut()
        .insert("retry-after", retry_secs.max(1).into());
    status
}

pub fn retry_after(status: &Status) -> Option<u32> {
    if status.code() != Code::ResourceExhausted {
        return None;
    }
    status
        .metadata()
        .get("retry-after")?
        .to_str()
        .ok()?
        .parse::<u32>()
        .ok()
        .map(|delay| delay.max(1))
}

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

fn valid_embedded_ui(html: &str) -> bool {
    html.len() <= MAX_EMBEDDED_UI_BYTES && !html.trim().is_empty()
}

pub struct Client {
    rpc: PluginClient<Channel>,
    channel: Channel,
    hot_reload: bool,
    embedded_ui: Option<String>,
    sequence: AtomicU64,
    rpc_timeout: Duration,
    process: Process,
}

impl Client {
    fn deadline(&self) -> Duration {
        INVOCATION_TIMEOUT
            .try_with(|limit| *limit)
            .unwrap_or(self.rpc_timeout)
    }

    pub async fn launch(
        executable: &Path,
        package: &str,
        version: &str,
        connection: &str,
        config: &Value,
    ) -> Result<Self> {
        let configure = configuration_request(connection, config, 0)?;
        let process = Process::launch(executable, |_| Ok(None))?;
        Self::connect(process, package, version, configure, STARTUP_TIMEOUT).await
    }

    pub async fn launch_with_host(
        executable: &Path,
        package: &str,
        version: &str,
        connection: &str,
        config: &Value,
        host: impl Host,
    ) -> Result<Self> {
        let configure = configuration_request(connection, config, 0)?;
        let process = Process::launch(executable, |dir| HostTask::bind(dir, host).map(Some))?;
        Self::connect(process, package, version, configure, STARTUP_TIMEOUT).await
    }

    #[cfg(test)]
    async fn start(
        process: PluginProcess,
        package: &str,
        version: &str,
        configure: ConfigureRequest,
        startup_timeout: Duration,
    ) -> Result<Self> {
        Self::connect(
            Process::test(process),
            package,
            version,
            configure,
            startup_timeout,
        )
        .await
    }

    async fn connect(
        process: Process,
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
            ensure!(
                identity
                    .embedded_ui
                    .as_deref()
                    .is_none_or(valid_embedded_ui),
                "embedded plugin UI must be nonempty and at most 512 KiB"
            );
            rpc_result(rpc.configure(request(configure, remaining())).await)
                .context("plugin configuration failed")?;
            let health = rpc_result(rpc.health(request(HealthRequest {}, remaining())).await)
                .context("plugin readiness check failed")?;
            ensure!(health.ready, "plugin is not ready after configuration");
            Ok::<_, anyhow::Error>((rpc, channel, identity.hot_reload, identity.embedded_ui))
        })
        .await;
        // Tonic can report its own deadline before timeout_at polls the timer.
        ensure!(Instant::now() < deadline, "plugin startup timed out");
        let (rpc, channel, hot_reload, embedded_ui) =
            started.context("plugin startup timed out")??;
        Ok(Self {
            rpc,
            channel,
            hot_reload,
            embedded_ui,
            sequence: AtomicU64::new(0),
            rpc_timeout: RPC_TIMEOUT,
            process,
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

    pub fn embedded_ui(&self) -> Option<&str> {
        self.embedded_ui.as_deref()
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

    /// Runs a query without callback rights. Use `query_scoped` to grant an invocation scope.
    pub async fn query(
        &self,
        name: &str,
        variant: &str,
        version: u32,
        args: &Value,
    ) -> Result<Vec<Value>> {
        self.query_impl(name, variant, version, args, None).await
    }

    pub async fn query_scoped(
        &self,
        name: &str,
        variant: &str,
        version: u32,
        args: &Value,
        token: &str,
    ) -> Result<Vec<Value>> {
        let token = call_token(token)?;
        self.query_impl(name, variant, version, args, Some(&token))
            .await
    }

    async fn query_impl(
        &self,
        name: &str,
        variant: &str,
        version: u32,
        args: &Value,
        token: Option<&CallToken>,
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
        trace::TraceContext::start(trace::current())
            .run(
                "grpc.client.query",
                async {
                    let mut rpc = self.rpc.clone();
                    let deadline = self.deadline();
                    let response =
                        timeout(deadline, rpc.query(traced_request(query, deadline, token)))
                            .await
                            .context("plugin query timed out")?;
                    let response = scoped_rpc_result(response)?;
                    decode_rows(&response.rows_json)
                },
                trace::result_outcome,
            )
            .await
    }

    /// Sends bounded batches; returns one result per input in the same order.
    /// Runs a batch without callback rights. Use `query_batch_scoped` to grant an invocation scope.
    pub async fn query_batch(
        &self,
        name: &str,
        variant: &str,
        version: u32,
        args: &[&Value],
    ) -> Result<Vec<Result<Vec<Value>>>> {
        self.query_batch_impl(name, variant, version, args, None)
            .await
    }

    pub async fn query_batch_scoped(
        &self,
        name: &str,
        variant: &str,
        version: u32,
        args: &[&Value],
        token: &str,
    ) -> Result<Vec<Result<Vec<Value>>>> {
        let token = call_token(token)?;
        self.query_batch_impl(name, variant, version, args, Some(&token))
            .await
    }

    async fn query_batch_impl(
        &self,
        name: &str,
        variant: &str,
        version: u32,
        args: &[&Value],
        token: Option<&CallToken>,
    ) -> Result<Vec<Result<Vec<Value>>>> {
        ensure!(
            args.len() <= MAX_QUERY_BATCH_SIZE,
            "plugin query batch exceeds key limit"
        );
        let mut batch = BatchQueryRequest {
            name: name.into(),
            variant: variant.into(),
            version,
            args_json: Vec::new(),
        };
        let header_len = batch.encoded_len();
        let mut batch_len = header_len;
        let mut results = Vec::with_capacity(args.len());
        for arg in args {
            let encoded = arg.is_object().then(|| encode_json(arg)).transpose();
            let (json, len) = match encoded {
                Ok(Some(json)) => {
                    let len = 1 + prost::length_delimiter_len(json.len()) + json.len();
                    (json, len)
                }
                _ => (Vec::new(), MAX_MESSAGE_BYTES + 1),
            };
            if batch_len + len > MAX_MESSAGE_BYTES {
                self.flush_query_batch(&mut batch, &mut results, token)
                    .await;
                batch_len = header_len;
            }
            if batch_len + len > MAX_MESSAGE_BYTES {
                results.push(Err(anyhow!(
                    "plugin query must be a JSON object within the message limit"
                )));
            } else {
                batch_len += len;
                batch.args_json.push(json);
            }
        }
        self.flush_query_batch(&mut batch, &mut results, token)
            .await;
        Ok(results)
    }

    async fn flush_query_batch(
        &self,
        batch: &mut BatchQueryRequest,
        results: &mut Vec<Result<Vec<Value>>>,
        token: Option<&CallToken>,
    ) {
        let count = batch.args_json.len();
        if count == 0 {
            return;
        }
        let query = BatchQueryRequest {
            name: batch.name.clone(),
            variant: batch.variant.clone(),
            version: batch.version,
            args_json: std::mem::take(&mut batch.args_json),
        };
        let reply = timeout(self.deadline(), self.read_query_batch(query, count, token)).await;
        match reply {
            Ok(Ok(items)) => results.extend(items),
            failed => {
                let status = match &failed {
                    Ok(Err(error)) => error.downcast_ref::<Status>(),
                    _ => None,
                };
                results.extend((0..count).map(|_| {
                    Err(match status {
                        Some(status) => scoped_rpc_error(status),
                        None => anyhow!("plugin query batch failed"),
                    })
                }));
            }
        }
    }

    async fn read_query_batch(
        &self,
        query: BatchQueryRequest,
        count: usize,
        token: Option<&CallToken>,
    ) -> Result<Vec<Result<Vec<Value>>>> {
        trace::TraceContext::start(trace::current())
            .run(
                "grpc.client.query_many",
                self.read_query_batch_rpc(query, count, token),
                trace::result_outcome,
            )
            .await
    }

    async fn read_query_batch_rpc(
        &self,
        query: BatchQueryRequest,
        count: usize,
        token: Option<&CallToken>,
    ) -> Result<Vec<Result<Vec<Value>>>> {
        let mut rpc = QueryBatchClient::new(self.channel.clone())
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
            .max_decoding_message_size(MAX_MESSAGE_BYTES);
        let response = rpc
            .query_many(traced_request(query, self.deadline(), token))
            .await;
        let mut stream = scoped_rpc_result(response)?;
        let mut results = Vec::with_capacity(count);
        while let Some(item) = stream.message().await? {
            ensure!(
                results.len() < count,
                "plugin returned excess batch results"
            );
            results.push(match item.outcome {
                Some(Outcome::RowsJson(json)) => decode_rows(&json),
                Some(Outcome::Failed(true)) => Err(anyhow!("plugin query failed")),
                _ => Err(anyhow!("plugin query batch entry has no outcome")),
            });
        }
        ensure!(results.len() == count, "plugin omitted batch results");
        Ok(results)
    }

    fn handlers(&self) -> HandlersClient<Channel> {
        HandlersClient::new(self.channel.clone())
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
    }

    pub async fn describe_handlers(&self) -> Result<HandlerList> {
        let response = timeout(
            self.rpc_timeout,
            self.handlers()
                .describe(request(DescribeHandlersRequest {}, self.rpc_timeout)),
        )
        .await
        .context("plugin handler discovery timed out")?;
        rpc_result(response)
    }

    pub async fn deliver(&self, delivery: Delivery, token: &str) -> Result<Value> {
        let token = call_token(token)?;
        validate_delivery(&delivery)?;
        ensure!(
            delivery.encoded_len() <= MAX_MESSAGE_BYTES,
            "plugin delivery exceeds message limit"
        );
        trace::TraceContext::start(trace::current())
            .run(
                "grpc.client.handle",
                async {
                    let mut rpc = self.handlers();
                    let deadline = self.deadline();
                    let response = timeout(
                        deadline,
                        rpc.handle(traced_request(delivery, deadline, Some(&token))),
                    )
                    .await
                    .context("plugin delivery timed out")?;
                    let response = scoped_rpc_result(response)?;
                    serde_json::from_slice(&response.result_json)
                        .map_err(|_| anyhow!("plugin delivery reply must be JSON"))
                },
                trace::result_outcome,
            )
            .await
    }

    pub async fn healthy(&self) -> bool {
        self.process_health().await == ProcessHealth::Ready
    }

    pub fn process_exited(&self) -> bool {
        self.process.exited()
    }

    pub async fn process_health(&self) -> ProcessHealth {
        if self.process_exited() {
            return ProcessHealth::Exited;
        }
        let mut rpc = self.rpc.clone();
        let reply = timeout(
            HEALTH_TIMEOUT,
            rpc.health(request(HealthRequest {}, HEALTH_TIMEOUT)),
        )
        .await;
        if self.process.exited() {
            return ProcessHealth::Exited;
        }
        match reply {
            Ok(Ok(response)) if response.get_ref().ready => ProcessHealth::Ready,
            Ok(Ok(_)) => ProcessHealth::NotReady,
            _ => ProcessHealth::Unresponsive,
        }
    }

    pub async fn stop(&self, grace: Duration) -> bool {
        self.process.stop(grace).await
    }
}

struct PluginProcess {
    child: Child,
    dir: TempDir,
    host: Option<HostTask>,
}

#[cfg(test)]
impl PluginProcess {
    fn launch(
        executable: &Path,
        bind_host: impl FnOnce(&Path) -> Result<Option<HostTask>>,
    ) -> Result<process::Fixture> {
        Process::launch(executable, bind_host)?.into_fixture()
    }
}

fn validate_delivery(delivery: &Delivery) -> Result<(), Status> {
    if delivery.kind == Kind::Event as i32
        && (delivery.version == 0 || delivery.topic.trim().is_empty())
    {
        return Err(Status::invalid_argument(
            "event delivery requires a topic and a positive version",
        ));
    }
    Ok(())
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

fn scoped_rpc_result<T>(result: Result<Response<T>, Status>) -> Result<T> {
    result
        .map(Response::into_inner)
        .map_err(|status| scoped_rpc_error(&status))
}

fn scoped_rpc_error(status: &Status) -> anyhow::Error {
    let code = status.code();
    let safe = retry_after(status)
        .map(rate_limited)
        .unwrap_or_else(|| Status::new(code, ""));
    anyhow::Error::new(safe).context(format!("plugin RPC failed ({code:?})"))
}

fn decode_rows(json: &[u8]) -> Result<Vec<Value>> {
    let rows: Vec<Value> = serde_json::from_slice(json)
        .map_err(|_| anyhow!("plugin query reply must be a JSON array"))?;
    ensure!(
        rows.iter().all(Value::is_object),
        "plugin query rows must be JSON objects"
    );
    Ok(rows)
}

fn encode_json(value: &(impl serde::Serialize + ?Sized)) -> Result<Vec<u8>> {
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

#[cfg(test)]
#[tokio::test]
async fn plugin_trace_headers_are_scoped_to_the_originating_request() {
    let request = || traced_request((), RPC_TIMEOUT, None);
    let id = "550e8400e29b41d4a716446655440000";
    let traceparent = trace::TraceContext::start(None);
    let traced = with_trace_id(
        Some(id.into()),
        traceparent.run("test.rpc", async { request() }, |_| "ok"),
    )
    .await;
    assert_eq!(
        traced
            .metadata()
            .get(trace::REQUEST_ID)
            .and_then(|value| value.to_str().ok()),
        Some(id)
    );
    assert_eq!(
        rpc_trace::incoming_context(traced.metadata()).map(|context| context.to_string()),
        Some(traceparent.to_string())
    );
    assert!(!request().metadata().contains_key(trace::REQUEST_ID));
    assert!(!request().metadata().contains_key(trace::TRACEPARENT));
}

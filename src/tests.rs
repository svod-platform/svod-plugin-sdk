use std::{
    future::pending,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64},
    },
};

use anyhow::bail;
use serde_json::json;
use svod_plugin_protocol::v3::{
    BatchQueryResult, ConfigureResponse, DeliveryResult, HealthResponse, QueryResponse,
    SettingsSchemaResponse,
    handlers_server::Handlers,
    plugin_server::{Plugin, PluginServer},
    query_batch_server::QueryBatch,
};
use tokio::{net::UnixListener, sync::oneshot};
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::{Server, server::Router};

use super::*;

const PRIVATE_DETAIL: &str = "private configuration detail";
const TEST_TOKEN: &str = "test-call-token";

fn check_scope<T>(request: &Request<T>, variant: &str) -> Result<(), Status> {
    let token = request.metadata().get("x-svod-call");
    match variant {
        "scoped" if token.and_then(|token| token.to_str().ok()) != Some(TEST_TOKEN) => {
            Err(Status::permission_denied(PRIVATE_DETAIL))
        }
        "query-only" if token.is_some() => Err(Status::invalid_argument(
            "query-only request carried callback metadata",
        )),
        _ => Ok(()),
    }
}

#[derive(Default)]
struct Observed {
    configured: AtomicBool,
    sequence: AtomicU64,
}

struct Peer {
    fail_handshake: bool,
    embedded_ui: Option<String>,
    state: Arc<Observed>,
}

fn check_deadline<T>(request: &Request<T>) -> Result<(), Status> {
    if request.metadata().contains_key("grpc-timeout") {
        Ok(())
    } else {
        Err(Status::failed_precondition("missing deadline"))
    }
}

#[tonic::async_trait]
impl Plugin for Peer {
    async fn handshake(
        &self,
        request: Request<HandshakeRequest>,
    ) -> Result<Response<HandshakeResponse>, Status> {
        check_deadline(&request)?;
        if self.fail_handshake {
            return Err(Status::permission_denied(PRIVATE_DETAIL));
        }
        let mut response = server::handshake("demo", "0.1.0", true);
        response.get_mut().embedded_ui.clone_from(&self.embedded_ui);
        Ok(response)
    }

    async fn configure(
        &self,
        request: Request<ConfigureRequest>,
    ) -> Result<Response<ConfigureResponse>, Status> {
        check_deadline(&request)?;
        self.state.configured.store(true, Ordering::Relaxed);
        Ok(Response::new(ConfigureResponse {}))
    }

    async fn reconfigure(
        &self,
        request: Request<ConfigureRequest>,
    ) -> Result<Response<ConfigureResponse>, Status> {
        check_deadline(&request)?;
        let update = request.into_inner();
        self.state
            .sequence
            .store(update.sequence, Ordering::Relaxed);
        match update.config_json.as_slice() {
            b"{\"delay\":true}" => pending().await,
            b"{\"reject\":true}" => Err(Status::invalid_argument(PRIVATE_DETAIL)),
            _ => Ok(Response::new(ConfigureResponse {})),
        }
    }

    async fn settings_schema(
        &self,
        _: Request<SettingsSchemaRequest>,
    ) -> Result<Response<SettingsSchemaResponse>, Status> {
        Ok(Response::new(SettingsSchemaResponse {
            schema_json: b"[]".to_vec(),
        }))
    }

    async fn health(
        &self,
        request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        check_deadline(&request)?;
        Ok(Response::new(HealthResponse {
            ready: self.state.configured.load(Ordering::Relaxed),
        }))
    }

    async fn query(
        &self,
        request: Request<QueryRequest>,
    ) -> Result<Response<QueryResponse>, Status> {
        check_deadline(&request)?;
        check_scope(&request, &request.get_ref().variant)?;
        if request.get_ref().name == "trace_context" {
            return Ok(Response::new(QueryResponse {
                rows_json: serde_json::to_vec(&json!([{
                    "wire": rpc_trace::incoming_context(request.metadata()).map(|context| context.to_string()),
                    "service": trace::current().map(|context| context.to_string()),
                    "request_id": trace::request_id().map(|id| id.simple().to_string())
                }])).map_err(|_| Status::internal("serialize test trace"))?,
            }));
        }
        let query = request.into_inner();
        let rows_json = match query.name.as_str() {
            "echo" => {
                let mut rows = Vec::with_capacity(query.args_json.len() + 2);
                rows.push(b'[');
                rows.extend(query.args_json);
                rows.push(b']');
                rows
            }
            "status" => return Err(Status::permission_denied(PRIVATE_DETAIL)),
            "delay" => return pending().await,
            "non_array" => b"{}".to_vec(),
            "non_object" => b"[null]".to_vec(),
            "at_limit" | "over_limit" => {
                let tag_and_length = 1 + prost::length_delimiter_len(MAX_MESSAGE_BYTES);
                let json_size =
                    MAX_MESSAGE_BYTES - tag_and_length + usize::from(query.name == "over_limit");
                let end = b"\"}]";
                let mut rows = Vec::with_capacity(json_size);
                rows.extend_from_slice(br#"[{"pad":""#);
                rows.resize(json_size - end.len(), b'x');
                rows.extend_from_slice(end);
                rows
            }
            _ => return Err(Status::not_found("unknown query")),
        };
        Ok(Response::new(QueryResponse { rows_json }))
    }
}

struct BatchPeer;

#[tonic::async_trait]
impl QueryBatch for BatchPeer {
    type QueryManyStream = tonic::codegen::BoxStream<BatchQueryResult>;

    async fn query_many(
        &self,
        request: Request<BatchQueryRequest>,
    ) -> Result<Response<Self::QueryManyStream>, Status> {
        check_deadline(&request)?;
        check_scope(&request, &request.get_ref().variant)?;
        let query = request.into_inner();
        let size = query.args_json.len();
        let mut results = Vec::new();
        for args in query.args_json {
            let args: Value = serde_json::from_slice(&args)
                .map_err(|_| Status::invalid_argument("invalid JSON"))?;
            let outcome = match args["key"].as_i64() {
                Some(0) => Outcome::Failed(true),
                Some(-1) => Outcome::RowsJson(b"[null]".to_vec()),
                _ => Outcome::RowsJson(
                    serde_json::to_vec(&json!([{"key":args["key"],"size":size}]))
                        .map_err(|_| Status::internal("encoding error"))?,
                ),
            };
            results.push(Ok(BatchQueryResult {
                outcome: Some(outcome),
            }));
        }
        match query.variant.as_str() {
            "short" => {
                results.pop();
            }
            "extra" => results.push(Ok(BatchQueryResult {
                outcome: Some(Outcome::RowsJson(b"[]".to_vec())),
            })),
            _ => {}
        }
        Ok(Response::new(Box::pin(tokio_stream::iter(results))))
    }
}

struct HandlerPeer;

#[tonic::async_trait]
impl Handlers for HandlerPeer {
    async fn describe(
        &self,
        request: Request<DescribeHandlersRequest>,
    ) -> Result<Response<HandlerList>, Status> {
        check_deadline(&request)?;
        check_scope(&request, "query-only")?;
        Ok(Response::new(HandlerList {
            commands: vec!["run".into()],
            topics: vec!["on_indexed".into()],
            ..Default::default()
        }))
    }

    async fn handle(&self, request: Request<Delivery>) -> Result<Response<DeliveryResult>, Status> {
        check_deadline(&request)?;
        check_scope(&request, "scoped")?;
        let delivery = request.into_inner();
        let payload = serde_json::from_slice::<Value>(&delivery.payload_json)
            .map_err(|_| Status::invalid_argument("invalid delivery payload"))?;
        let result_json = encode_json(&json!({
            "kind": delivery.kind, "id": delivery.id, "source": delivery.source,
            "handler": delivery.name, "version": delivery.version, "topic": delivery.topic,
            "depth": delivery.depth, "payload": payload
        }))
        .map_err(|_| Status::resource_exhausted("delivery result too large"))?;
        Ok(Response::new(DeliveryResult { result_json }))
    }
}

#[tokio::test]
async fn scoped_calls_send_callback_metadata_and_query_only_calls_do_not() -> Result<()> {
    let (process, _, _shutdown) = peer_with(false, |peer| {
        server::plugin(peer)
            .add_service(server::query_batch(BatchPeer))
            .add_service(server::handlers(HandlerPeer))
    })
    .await?;
    let client = start(process).await?;
    let handlers = client.describe_handlers().await?;
    assert_eq!(handlers.commands, ["run"]);
    assert_eq!(handlers.topics, ["on_indexed"]);
    let args = json!({"key": 1});
    assert_eq!(
        client.query("echo", "query-only", 1, &args).await?,
        std::slice::from_ref(&args)
    );
    assert_eq!(
        client
            .query_scoped("echo", "scoped", 1, &args, TEST_TOKEN)
            .await?,
        std::slice::from_ref(&args)
    );

    for result in [
        client
            .query_batch("echo", "query-only", 1, &[&args])
            .await?,
        client
            .query_batch_scoped("echo", "scoped", 1, &[&args], TEST_TOKEN)
            .await?,
    ] {
        let rows = result.into_iter().collect::<Result<Vec<_>>>()?;
        assert_eq!(rows, [vec![json!({"key": 1, "size": 1})]]);
    }

    let delivery = Delivery {
        kind: Kind::Event as i32,
        id: "event-1".into(),
        source: "demo".into(),
        name: "on_indexed".into(),
        payload_json: encode_json(&args)?,
        version: 3,
        topic: "user.indexed".into(),
        depth: 2,
    };
    assert_eq!(
        client.deliver(delivery.clone(), TEST_TOKEN).await?,
        json!({
            "kind": 2, "id": "event-1", "source": "demo", "handler": "on_indexed",
            "version": 3, "topic": "user.indexed", "depth": 2, "payload": args
        })
    );
    let token = call_token(TEST_TOKEN)?;
    for (version, topic) in [(0, "user.indexed"), (3, ""), (3, "  ")] {
        let invalid = Delivery {
            version,
            topic: topic.into(),
            ..delivery.clone()
        };
        assert!(
            matches!(client.deliver(invalid.clone(), TEST_TOKEN).await, Err(error)
                if error.downcast_ref::<Status>().map(Status::code) == Some(Code::InvalidArgument))
        );
        let raw = scoped_request(invalid, RPC_TIMEOUT, Some(&token));
        assert!(matches!(client.handlers().handle(raw).await, Err(status)
                if status.code() == Code::InvalidArgument));
    }
    let unscoped = request(delivery.clone(), RPC_TIMEOUT);
    assert!(
        matches!(client.handlers().handle(unscoped).await, Err(status)
            if status.code() == Code::Unauthenticated)
    );
    let expired = "expired-test-call";
    let batch = client
        .query_batch_scoped("echo", "scoped", 1, &[&args], expired)
        .await?;
    let Err(query_error) = client
        .query_scoped("echo", "scoped", 1, &args, expired)
        .await
    else {
        bail!("an expired query unexpectedly succeeded");
    };
    let Err(batch_error) = batch.into_iter().collect::<Result<Vec<_>>>() else {
        bail!("an expired batch unexpectedly succeeded");
    };
    let Err(delivery_error) = client.deliver(delivery, expired).await else {
        bail!("an expired delivery unexpectedly succeeded");
    };
    for error in [query_error, batch_error, delivery_error] {
        assert_eq!(
            error.downcast_ref::<Status>().map(Status::code),
            Some(Code::PermissionDenied)
        );
        assert!(!format!("{error:#}").contains(PRIVATE_DETAIL));
    }
    Ok(())
}

#[test]
fn throttle_remains_distinct_from_message_limits_and_drops_private_detail() -> Result<()> {
    let mut status = Status::resource_exhausted(PRIVATE_DETAIL);
    assert_eq!(retry_after(&status), None);
    status.metadata_mut().insert("retry-after", 17u32.into());
    status.metadata_mut().insert("secret", "private".parse()?);
    let error = scoped_rpc_error(&status);
    let safe = error
        .downcast_ref::<Status>()
        .context("missing gRPC error")?;
    assert_eq!(retry_after(safe), Some(17));
    assert!(!safe.metadata().contains_key("secret"));
    assert!(!format!("{error:#}").contains(PRIVATE_DETAIL));
    Ok(())
}

#[tokio::test]
async fn wire_batch_demultiplexes_and_rejects_bad_stream_cardinality() -> Result<()> {
    let (process, _, _shutdown) = peer_with(false, |peer| {
        server::plugin(peer).add_service(server::query_batch(BatchPeer))
    })
    .await?;
    let client = start(process).await?;
    let args = [
        json!({"key":2}),
        json!({"key":0}),
        json!({"key":-1}),
        json!({"key":1}),
    ];
    let refs = args.each_ref();
    let mut replies = client
        .query_batch("echo", "bulk", 1, &refs)
        .await?
        .into_iter();
    assert_eq!(
        replies.next().context("missing key 2")??,
        vec![json!({"key":2,"size":4})]
    );
    assert!(replies.next().context("missing failed key")?.is_err());
    assert!(replies.next().context("missing malformed key")?.is_err());
    assert_eq!(
        replies.next().context("missing key 1")??,
        vec![json!({"key":1,"size":4})]
    );
    assert!(replies.next().is_none());

    for variant in ["short", "extra"] {
        let replies = client.query_batch("echo", variant, 1, &refs).await?;
        assert_eq!(replies.len(), refs.len());
        assert!(replies.into_iter().all(|result| result.is_err()));
    }

    let pad = "a".repeat(MAX_MESSAGE_BYTES * 3 / 5);
    let args = [json!({"key":7, "pad":pad}), json!({"key":8, "pad":pad})];
    let replies = client
        .query_batch("echo", "bulk", 1, &args.each_ref())
        .await?
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        replies,
        vec![
            vec![json!({"key":7,"size":1})],
            vec![json!({"key":8,"size":1})]
        ]
    );
    Ok(())
}

#[tokio::test]
async fn plugin_query_continues_the_trace_across_the_unix_socket() -> Result<()> {
    const ID: &str = "550e8400e29b41d4a716446655440000";
    let (process, _, _shutdown) = peer_with(false, server::plugin).await?;
    let client = start(process).await?;
    let origin = trace::TraceContext::start(None);
    let rows = with_trace_id(
        Some(ID.into()),
        origin.run(
            "test.origin",
            client.query("trace_context", "query-only", 1, &json!({})),
            trace::result_outcome,
        ),
    )
    .await?;
    let origin = origin.to_string();
    let wire = rows[0]["wire"]
        .as_str()
        .context("missing gRPC trace context")?;
    let service = rows[0]["service"]
        .as_str()
        .context("missing service trace context")?;
    assert_eq!(wire.split('-').nth(1), origin.split('-').nth(1));
    assert_eq!(service.split('-').nth(1), wire.split('-').nth(1));
    assert_ne!(wire.split('-').nth(2), origin.split('-').nth(2));
    assert_ne!(service.split('-').nth(2), wire.split('-').nth(2));
    assert_eq!(rows[0]["request_id"], ID);
    Ok(())
}

async fn peer(fail_handshake: bool) -> Result<(PluginProcess, Arc<Observed>, oneshot::Sender<()>)> {
    peer_with(fail_handshake, |peer| {
        Server::builder().add_service(
            PluginServer::new(peer)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES + 1),
        )
    })
    .await
}

async fn peer_with(
    fail_handshake: bool,
    route: impl FnOnce(Peer) -> Router,
) -> Result<(PluginProcess, Arc<Observed>, oneshot::Sender<()>)> {
    let dir = tempfile::tempdir_in("/tmp")?;
    let listener = UnixListener::bind(dir.path().join(SOCKET_NAME))?;
    let child = Command::new("/bin/sleep").arg("30").spawn()?;
    let state = Arc::new(Observed::default());
    let router = route(Peer {
        fail_handshake,
        embedded_ui: None,
        state: Arc::clone(&state),
    });
    let (shutdown, stopped) = oneshot::channel();
    let _server = tokio::spawn(router.serve_with_incoming_shutdown(
        UnixListenerStream::new(listener),
        async {
            let _ = stopped.await;
        },
    ));
    Ok((
        PluginProcess {
            child,
            dir,
            host: None,
        },
        state,
        shutdown,
    ))
}

async fn start(process: PluginProcess) -> Result<Client> {
    Client::start(
        process,
        "demo",
        "0.1.0",
        configuration_request("primary", &json!({}), 0)?,
        STARTUP_TIMEOUT,
    )
    .await
}

#[test]
fn rejects_each_incompatible_handshake_field() {
    for (protocol_version, package, version, expected) in [
        (0, "demo", "0.1.0", "protocol version mismatch"),
        (1, "demo", "0.1.0", "protocol version mismatch"),
        (2, "demo", "0.1.0", "protocol version mismatch"),
        (PROTOCOL_VERSION, "other", "0.1.0", "package mismatch"),
        (PROTOCOL_VERSION, "demo", "0.2.0", "version mismatch"),
    ] {
        let reply = HandshakeResponse {
            protocol_version,
            package: package.into(),
            version: version.into(),
            hot_reload: false,
            embedded_ui: None,
        };
        let result = validate_identity(&reply, "demo", "0.1.0");
        assert!(
            matches!(&result, Err(error) if error.to_string().contains(expected)),
            "{result:?}"
        );
    }
}

#[tokio::test]
async fn startup_keeps_optional_html_at_the_byte_limit() -> Result<()> {
    let html = format!("<p>{}</p>\n", "é".repeat((MAX_EMBEDDED_UI_BYTES - 8) / 2));
    for expected in [None, Some(html)] {
        let (process, state, _shutdown) = peer_with(false, |mut peer| {
            peer.embedded_ui.clone_from(&expected);
            server::plugin(peer)
        })
        .await?;
        let client = start(process).await?;
        assert_eq!(client.embedded_ui(), expected.as_deref());
        assert!(state.configured.load(Ordering::Relaxed));
    }
    Ok(())
}

#[tokio::test]
async fn startup_rejects_empty_or_oversized_html_before_configuring() -> Result<()> {
    for invalid in [String::new(), "é".repeat(MAX_EMBEDDED_UI_BYTES / 2 + 1)] {
        let (process, state, _shutdown) = peer_with(false, |mut peer| {
            peer.embedded_ui = Some(invalid);
            server::plugin(peer)
        })
        .await?;
        let Err(error) = start(process).await else {
            bail!("invalid embedded UI unexpectedly allowed startup");
        };
        assert!(error.to_string().contains("embedded plugin UI"));
        assert!(!state.configured.load(Ordering::Relaxed));
    }
    Ok(())
}

#[test]
fn rejects_json_exceeding_limit_after_escaping() {
    let value = Value::String("\n".repeat(MAX_MESSAGE_BYTES / 2));
    assert!(encode_json(&value).is_err());
}

#[tokio::test]
async fn startup_timeout_removes_socket_even_if_peer_never_replies() -> Result<()> {
    let dir = tempfile::tempdir_in("/tmp")?;
    let path = dir.path().to_owned();
    let _socket = tokio::net::UnixListener::bind(path.join(SOCKET_NAME))?;
    let child = Command::new("/bin/sleep").arg("30").spawn()?;
    let process = PluginProcess {
        child,
        dir,
        host: None,
    };
    let result = Client::start(
        process,
        "demo",
        "0.1.0",
        ConfigureRequest::default(),
        Duration::from_millis(80),
    )
    .await;
    assert!(matches!(result, Err(error) if error.to_string() == "plugin startup timed out"));
    assert!(!path.exists());
    Ok(())
}

#[tokio::test]
async fn failed_handshake_is_redacted_and_does_not_configure_the_peer() -> Result<()> {
    let (process, state, _shutdown) = peer(true).await?;
    let dir = process.dir.path().to_owned();
    let Err(error) = start(process).await else {
        bail!("an RPC handshake error unexpectedly allowed startup");
    };
    let error = format!("{error:#}");
    assert!(error.contains("plugin handshake failed"));
    assert!(error.contains("PermissionDenied"));
    assert!(!error.contains(PRIVATE_DETAIL));
    assert!(!state.configured.load(Ordering::Relaxed));
    assert!(!dir.exists());
    Ok(())
}

#[tokio::test]
async fn server_limits_both_directions_at_the_protobuf_boundary() -> Result<()> {
    let (process, _, _shutdown) = peer_with(false, server::plugin).await?;
    let client = start(process).await?;
    // Give the client a larger limit so only the server can reject these messages.
    let mut rpc = PluginClient::new(client.channel.clone())
        .max_encoding_message_size(MAX_MESSAGE_BYTES + 1)
        .max_decoding_message_size(MAX_MESSAGE_BYTES + 1);
    let mut query = QueryRequest {
        name: "at_limit".into(),
        ..Default::default()
    };
    let padding = MAX_MESSAGE_BYTES
        - query.encoded_len()
        - 1
        - prost::length_delimiter_len(MAX_MESSAGE_BYTES);
    query.args_json.resize(padding, b' ');
    assert_eq!(query.encoded_len(), MAX_MESSAGE_BYTES);
    let reply = rpc
        .query(request(query.clone(), RPC_TIMEOUT))
        .await?
        .into_inner();
    assert_eq!(reply.encoded_len(), MAX_MESSAGE_BYTES);

    query.args_json.push(b' ');
    assert!(rpc.query(request(query, RPC_TIMEOUT)).await.is_err());
    let query = QueryRequest {
        name: "over_limit".into(),
        ..Default::default()
    };
    assert!(rpc.query(request(query, RPC_TIMEOUT)).await.is_err());
    Ok(())
}

#[tokio::test]
async fn query_checks_protobuf_boundaries_and_reply_shapes_on_a_real_channel() -> Result<()> {
    let (process, _, _shutdown) = peer(false).await?;
    let client = start(process).await?;
    assert!(client.healthy().await);
    let schema = client.settings_schema().await;
    assert!(
        matches!(schema, Err(error) if error.to_string() == "plugin settings schema must be a JSON object")
    );
    let base_size = QueryRequest {
        name: "echo".into(),
        variant: "current".into(),
        version: 1,
        args_json: Vec::new(),
    }
    .encoded_len();
    let padding = MAX_MESSAGE_BYTES
        - base_size
        - 1
        - prost::length_delimiter_len(MAX_MESSAGE_BYTES)
        - br#"{"pad":""}"#.len();
    let args = json!({"pad": "x".repeat(padding)});
    let rows = client.query("echo", "current", 1, &args).await?;
    assert_eq!(rows, [args]);

    let oversized = json!({"pad": "x".repeat(padding + 1)});
    let result = client.query("echo", "current", 1, &oversized).await;
    assert!(
        matches!(result, Err(error) if error.to_string() == "plugin query exceeds message limit")
    );

    let empty = json!({});
    let replies = client.query("at_limit", "current", 1, &empty).await?;
    let response_bytes = MAX_MESSAGE_BYTES - 1 - prost::length_delimiter_len(MAX_MESSAGE_BYTES);
    assert_eq!(
        replies
            .first()
            .and_then(|row| row["pad"].as_str())
            .map(str::len),
        Some(response_bytes - br#"[{"pad":""}]"#.len())
    );
    for (name, expected) in [
        ("over_limit", "plugin RPC failed"),
        ("status", "PermissionDenied"),
        ("non_array", "reply must be a JSON array"),
        ("non_object", "rows must be JSON objects"),
    ] {
        let Err(error) = client.query(name, "current", 1, &empty).await else {
            bail!("accepted invalid reply for {name}");
        };
        let error = format!("{error:#}");
        assert!(error.contains(expected), "{name}: {error}");
        assert!(!error.contains(PRIVATE_DETAIL));
    }
    Ok(())
}

#[tokio::test]
async fn update_deadline_is_uncertain_and_the_next_update_has_a_newer_sequence() -> Result<()> {
    let (process, state, _shutdown) = peer(false).await?;
    let mut client = start(process).await?;
    client.rpc_timeout = Duration::from_millis(250);
    assert_eq!(
        client
            .reconfigure("primary", &json!({"reject": true}))
            .await,
        Err(ReloadError::Rejected)
    );
    assert_eq!(
        client.reconfigure("primary", &json!({"delay": true})).await,
        Err(ReloadError::Uncertain)
    );
    let timed_out_sequence = state.sequence.load(Ordering::Relaxed);
    assert_eq!(timed_out_sequence, 2);
    client.reconfigure("primary", &json!({})).await?;
    assert!(state.sequence.load(Ordering::Relaxed) > timed_out_sequence);
    let result = client.query("delay", "current", 1, &json!({})).await;
    assert!(matches!(result, Err(error) if matches!(
        error.to_string().as_str(),
        "plugin query timed out" | "plugin RPC failed (Cancelled)" | "plugin RPC failed (DeadlineExceeded)"
    )));
    Ok(())
}

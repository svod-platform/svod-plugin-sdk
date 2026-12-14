use std::{
    future::pending,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64},
    },
};

use serde_json::json;
use svod_plugin_protocol::v1::{
    ConfigureResponse, HealthResponse, QueryResponse, SettingsSchemaResponse,
    plugin_server::{Plugin, PluginServer},
};
use tokio::{net::UnixListener, sync::oneshot};
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::{Server, server::Router};

use super::*;

const PRIVATE_DETAIL: &str = "private configuration detail";

#[derive(Default)]
struct Observed {
    configured: AtomicBool,
    sequence: AtomicU64,
}

struct Peer {
    fail_handshake: bool,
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
        Ok(server::handshake("demo", "0.1.0", true))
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
        state: Arc::clone(&state),
    });
    let (shutdown, stopped) = oneshot::channel();
    let _server = tokio::spawn(router.serve_with_incoming_shutdown(
        UnixListenerStream::new(listener),
        async {
            let _ = stopped.await;
        },
    ));
    Ok((PluginProcess { child, dir }, state, shutdown))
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
        (2, "demo", "0.1.0", "protocol version mismatch"),
        (1, "other", "0.1.0", "package mismatch"),
        (1, "demo", "0.2.0", "version mismatch"),
    ] {
        let reply = HandshakeResponse {
            protocol_version,
            package: package.into(),
            version: version.into(),
            hot_reload: false,
        };
        let result = validate_identity(&reply, "demo", "0.1.0");
        assert!(
            matches!(&result, Err(error) if error.to_string().contains(expected)),
            "{result:?}"
        );
    }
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
    let process = PluginProcess { child, dir };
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
    let padding =
        MAX_MESSAGE_BYTES - query.encoded_len() - 1 - prost::length_delimiter_len(MAX_MESSAGE_BYTES);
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

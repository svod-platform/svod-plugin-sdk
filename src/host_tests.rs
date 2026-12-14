use std::{
    cell::Cell,
    fs,
    os::unix::fs::PermissionsExt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use serde_json::json;
use svod_plugin_protocol::v2::StoreRecord;
use tokio::{sync::Notify, time::timeout};
use tonic::Code;

use super::*;
use crate::PluginProcess;

const TOKEN: &str = "live-test-call";

#[derive(Default)]
struct Peer {
    expired: AtomicBool,
    entered: Notify,
    exited: Notify,
}

impl Peer {
    fn authorize<T>(&self, request: &Request<T>) -> Result<(), Status> {
        if request
            .metadata()
            .get(CALL_HEADER)
            .and_then(|token| token.to_str().ok())
            != Some(TOKEN)
            || self.expired.load(Ordering::Relaxed)
        {
            return Err(Status::unauthenticated("expired test call"));
        }
        if !request.metadata().contains_key("grpc-timeout") {
            return Err(Status::failed_precondition("missing request deadline"));
        }
        Ok(())
    }
}

struct HostPeer(Arc<Peer>);

#[tonic::async_trait]
impl Host for HostPeer {
    async fn invoke(
        &self,
        request: Request<InvokeRequest>,
    ) -> Result<Response<QueryResponse>, Status> {
        self.0.authorize(&request)?;
        let InvokeRequest { connection, query } = request.into_inner();
        let query = query.ok_or_else(|| Status::invalid_argument("missing query"))?;
        if query.name == "pending" {
            struct NotifyOnDrop<'a>(&'a Notify);
            impl Drop for NotifyOnDrop<'_> {
                fn drop(&mut self) {
                    self.0.notify_one();
                }
            }
            let _guard = NotifyOnDrop(&self.0.exited);
            self.0.entered.notify_one();
            return std::future::pending().await;
        }
        let rows = json!([{"connection": connection, "name": query.name, "variant": query.variant,
            "version": query.version, "args": json_value(&query.args_json)?}]);
        Ok(Response::new(QueryResponse {
            rows_json: json_bytes(&rows)?,
        }))
    }

    async fn store(
        &self,
        request: Request<StoreRequest>,
    ) -> Result<Response<StoreResponse>, Status> {
        self.0.authorize(&request)?;
        let request = request.into_inner();
        if request.collection != "records" {
            return Err(Status::not_found("unknown collection"));
        }
        let action = Action::try_from(request.action)
            .map_err(|_| Status::invalid_argument("invalid action"))?;
        let record = StoreRecord {
            key: "present".into(),
            value_json: b"null".to_vec(),
        };
        let response = match action {
            Action::Get if request.key == "present" => StoreResponse {
                records: vec![record],
                next_after: String::new(),
            },
            Action::Get if request.key == "missing" => StoreResponse::default(),
            Action::Put if request.key == "present" && request.value_json.as_slice() == b"123" => {
                StoreResponse::default()
            }
            Action::Delete if request.key == "present" => StoreResponse::default(),
            Action::List if request.after == "prior" && request.limit == 1 => StoreResponse {
                records: vec![record],
                next_after: "present".into(),
            },
            _ => return Err(Status::invalid_argument("unexpected store request")),
        };
        Ok(Response::new(response))
    }

    async fn enqueue(&self, request: Request<SubmitRequest>) -> Result<Response<Receipt>, Status> {
        self.0.authorize(&request)?;
        let request = request.into_inner();
        if request.name != "job"
            || request.payload_json.as_slice() != b"true"
            || request.version != 0
            || !request.idempotency_key.is_empty()
        {
            return Err(Status::invalid_argument("unexpected job"));
        }
        Ok(Response::new(Receipt {
            id: "accepted-job".into(),
        }))
    }

    async fn publish(&self, request: Request<SubmitRequest>) -> Result<Response<Receipt>, Status> {
        self.0.authorize(&request)?;
        let SubmitRequest {
            name,
            payload_json,
            version,
            idempotency_key,
        } = request.into_inner();
        if (name.as_str(), version, idempotency_key.as_str()) != ("user.indexed", 2, "delivery-1")
            || json_value(&payload_json)? != json!({"uid": "user-1"})
        {
            return Err(Status::failed_precondition("unexpected typed publication"));
        }
        Ok(Response::new(Receipt {
            id: "accepted-typed-event".into(),
        }))
    }
}

#[tokio::test]
async fn callbacks_use_the_inbound_token_and_reject_it_after_expiry() -> Result<()> {
    let peer = Arc::new(Peer::default());
    let dir = tempfile::tempdir_in("/tmp")?;
    let _task = HostTask::bind(dir.path(), HostPeer(Arc::clone(&peer)))?;
    let mut inbound = Request::new(Cell::new(0));
    let missing = tokio::spawn(HostClient::from_request(&inbound)).await?;
    assert!(matches!(missing, Err(status) if status.code() == Code::Unauthenticated));
    inbound.metadata_mut().insert(CALL_HEADER, TOKEN.parse()?);
    let client = HostClient::connect(
        &dir.path().join(HOST_SOCKET_NAME),
        token_from_request(&inbound)?,
    )
    .await?;
    assert_eq!(
        client
            .invoke("foreign", "items", "detail", 2, &json!({"key": 1}))
            .await?,
        [
            json!({"connection": "foreign", "name": "items", "variant": "detail", "version": 2, "args": {"key": 1}})
        ]
    );
    assert_eq!(client.get("records", "present").await?, Some(Value::Null));
    assert_eq!(client.get("records", "missing").await?, None);
    client.put("records", "present", &json!(123)).await?;
    client.delete("records", "present").await?;
    assert_eq!(
        client.list("records", "prior", 1).await?,
        (
            vec![("present".into(), Value::Null)],
            Some("present".into())
        )
    );
    assert_eq!(client.enqueue("job", &json!(true)).await?, "accepted-job");

    let payload = json!({"uid": "user-1"});
    assert_eq!(
        client
            .publish_event("user.indexed", 2, "delivery-1", &payload)
            .await?,
        "accepted-typed-event"
    );

    // Keep the established channel; reauthorization happens on every callback.
    peer.expired.store(true, Ordering::Relaxed);
    assert!(
        matches!(client.get("records", "present").await, Err(status) if status.code() == Code::Unauthenticated)
    );
    assert!(
        matches!(client.publish_event("user.indexed", 2, "delivery-1", &payload).await, Err(status) if status.code() == Code::Unauthenticated)
    );
    for (name, version, key) in [
        ("indexed", 2, "delivery-1"),
        ("user..indexed", 2, "delivery-1"),
        ("user.indexed", 0, "delivery-1"),
        ("user.indexed", 2, ""),
        ("user.indexed", 2, " \t"),
        ("user.indexed", 2, "delivery\n1"),
        ("user.indexed", 2, &"é".repeat(129)),
    ] {
        assert!(
            matches!(client.publish_event(name, version, key, &payload).await, Err(status) if status.code() == Code::InvalidArgument)
        );
    }
    assert!(
        matches!(client.list(&"x".repeat(MAX_MESSAGE_BYTES), "", 1).await, Err(status) if status.code() == Code::ResourceExhausted)
    );
    Ok(())
}

#[tokio::test]
async fn process_drop_removes_the_private_socket_and_cancels_in_flight_host_work() -> Result<()> {
    let peer = Arc::new(Peer::default());
    let dir = tempfile::tempdir_in("/tmp")?;
    let executable = dir.path().join("check-socket-env");
    fs::write(&executable, b"#!/bin/sh\n[ -S \"$ASOC_HOST_SOCKET\" ]\n")?;
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700))?;
    let mut process = PluginProcess::launch(&executable, |dir| {
        HostTask::bind(dir, HostPeer(Arc::clone(&peer))).map(Some)
    })?;
    assert!(process.child.wait()?.success());
    let process_dir = process.dir.path().to_owned();
    assert_eq!(
        fs::metadata(&process_dir)?.permissions().mode() & 0o777,
        0o700
    );
    let socket = process_dir.join(HOST_SOCKET_NAME);
    let client = HostClient::connect(&socket, call_token(TOKEN)?).await?;
    let call = tokio::spawn(async move {
        client
            .invoke("foreign", "pending", "detail", 2, &json!({}))
            .await
    });
    timeout(Duration::from_secs(1), peer.entered.notified()).await?;
    drop(process);
    assert!(!socket.exists());
    timeout(Duration::from_secs(1), peer.exited.notified()).await?;
    assert!(timeout(Duration::from_secs(1), call).await??.is_err());

    fs::write(
        &executable,
        b"#!/bin/sh\n[ \"${ASOC_HOST_SOCKET+x}\" != x ]\n",
    )?;
    let mut query_only = PluginProcess::launch(&executable, |_| Ok(None))?;
    assert!(query_only.child.wait()?.success());
    Ok(())
}

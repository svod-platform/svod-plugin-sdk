use std::{env, future::Future, path::Path, time::Duration};

use anyhow::{Context, Result};
use prost::Message;
use serde_json::Value;
use svod_plugin_protocol::{
    MAX_MESSAGE_BYTES,
    v2::{
        InvokeRequest, QueryRequest, QueryResponse, Receipt, StoreRequest, StoreResponse,
        SubmitRequest,
        host_client::HostClient as RpcClient,
        host_server::{Host, HostServer},
        store_request::Action,
    },
};
use tokio::{net::UnixListener, sync::watch, task::AbortHandle};
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{
    Request, Response, Status,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};

use crate::{RPC_TIMEOUT, decode_rows, encode_json, request};

pub(crate) const HOST_SOCKET_ENV: &str = "ASOC_HOST_SOCKET";
pub(crate) const HOST_SOCKET_NAME: &str = "host.sock";
const CALL_HEADER: &str = "x-asoc-call";
pub(crate) type CallToken = MetadataValue<Ascii>;

pub(crate) fn call_token(token: &str) -> Result<CallToken, Status> {
    if token.is_empty() {
        return Err(Status::unauthenticated("missing host call token"));
    }
    let mut token: CallToken = token
        .parse()
        .map_err(|_| Status::unauthenticated("invalid host call token"))?;
    token.set_sensitive(true);
    Ok(token)
}

pub(crate) fn scoped_request<T>(
    message: T,
    deadline: Duration,
    token: Option<&CallToken>,
) -> Request<T> {
    let mut request = request(message, deadline);
    if let Some(token) = token {
        request.metadata_mut().insert(CALL_HEADER, token.clone());
    }
    request
}

pub(crate) struct HostTask {
    abort: AbortHandle,
    _stop: watch::Sender<()>,
}

impl HostTask {
    pub(crate) fn bind(dir: &Path, host: impl Host) -> Result<Self> {
        let listener =
            UnixListener::bind(dir.join(HOST_SOCKET_NAME)).context("bind host socket")?;
        let (stop, stopped) = watch::channel(());
        let service = HostServer::new(ScopedHost { host, stopped })
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        let task = tokio::spawn(
            Server::builder()
                .timeout(RPC_TIMEOUT)
                .add_service(service)
                // Enable Tonic's connection shutdown signal when the serving task is dropped.
                .serve_with_incoming_shutdown(
                    UnixListenerStream::new(listener),
                    std::future::pending(),
                ),
        );
        Ok(Self {
            abort: task.abort_handle(),
            _stop: stop,
        })
    }
}

impl Drop for HostTask {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

struct ScopedHost<T> {
    host: T,
    stopped: watch::Receiver<()>,
}

impl<T> ScopedHost<T> {
    async fn dispatch<R>(
        &self,
        handle: impl Future<Output = Result<R, Status>>,
    ) -> Result<R, Status> {
        let mut stopped = self.stopped.clone();
        // Tonic serves each connection in its own task; abort their in-flight handlers too.
        tokio::select! {
            biased;
            _ = stopped.changed() => Err(Status::unavailable("host socket closed")),
            result = handle => result,
        }
    }
}

#[tonic::async_trait]
impl<T: Host> Host for ScopedHost<T> {
    async fn invoke(
        &self,
        request: Request<InvokeRequest>,
    ) -> Result<Response<QueryResponse>, Status> {
        self.dispatch(self.host.invoke(request)).await
    }

    async fn store(
        &self,
        request: Request<StoreRequest>,
    ) -> Result<Response<StoreResponse>, Status> {
        self.dispatch(self.host.store(request)).await
    }

    async fn enqueue(&self, request: Request<SubmitRequest>) -> Result<Response<Receipt>, Status> {
        self.dispatch(self.host.enqueue(request)).await
    }

    async fn publish(&self, request: Request<SubmitRequest>) -> Result<Response<Receipt>, Status> {
        self.dispatch(self.host.publish(request)).await
    }
}

/// Calls back into the host with the scope of one plugin invocation.
pub struct HostClient {
    rpc: RpcClient<Channel>,
    token: CallToken,
}

impl HostClient {
    /// Copy the scope before returning a future, so the inbound request need not be `Sync`.
    pub fn from_request<T>(
        request: &Request<T>,
    ) -> impl Future<Output = Result<Self, Status>> + Send + use<T> {
        let token = token_from_request(request);
        async move {
            let token = token?;
            let path = env::var_os(HOST_SOCKET_ENV)
                .ok_or_else(|| Status::unavailable("host socket is not configured"))?;
            Self::connect(Path::new(&path), token).await
        }
    }

    async fn connect(path: &Path, token: CallToken) -> Result<Self, Status> {
        let channel = Endpoint::from_shared(format!("unix://{}", path.display()))
            .map_err(|_| Status::unavailable("invalid host socket"))?
            .timeout(RPC_TIMEOUT)
            .connect_timeout(RPC_TIMEOUT)
            .connect()
            .await
            .map_err(|_| Status::unavailable("cannot connect to host socket"))?;
        let rpc = RpcClient::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        Ok(Self { rpc, token })
    }

    pub async fn invoke(
        &self,
        connection: &str,
        name: &str,
        variant: &str,
        version: u32,
        args: &Value,
    ) -> Result<Vec<Value>, Status> {
        if !args.is_object() {
            return Err(Status::invalid_argument(
                "host query arguments must be a JSON object",
            ));
        }
        let request = self.request(InvokeRequest {
            connection: connection.into(),
            query: Some(QueryRequest {
                name: name.into(),
                variant: variant.into(),
                version,
                args_json: json_bytes(args)?,
            }),
        })?;
        let response = self.rpc.clone().invoke(request).await?.into_inner();
        decode_rows(&response.rows_json)
            .map_err(|_| Status::data_loss("invalid host query response"))
    }

    pub async fn get(&self, collection: &str, key: &str) -> Result<Option<Value>, Status> {
        let response = self
            .store(StoreRequest {
                action: Action::Get as i32,
                collection: collection.into(),
                key: key.into(),
                ..Default::default()
            })
            .await?;
        response
            .records
            .into_iter()
            .next()
            .map(|record| json_value(&record.value_json))
            .transpose()
    }

    pub async fn put(&self, collection: &str, key: &str, value: &Value) -> Result<(), Status> {
        self.store(StoreRequest {
            action: Action::Put as i32,
            collection: collection.into(),
            key: key.into(),
            value_json: json_bytes(value)?,
            ..Default::default()
        })
        .await?;
        Ok(())
    }

    pub async fn delete(&self, collection: &str, key: &str) -> Result<(), Status> {
        self.store(StoreRequest {
            action: Action::Delete as i32,
            collection: collection.into(),
            key: key.into(),
            ..Default::default()
        })
        .await?;
        Ok(())
    }

    pub async fn list(
        &self,
        collection: &str,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<(String, Value)>, Option<String>), Status> {
        let response = self
            .store(StoreRequest {
                action: Action::List as i32,
                collection: collection.into(),
                after: after.into(),
                limit,
                ..Default::default()
            })
            .await?;
        let records = response
            .records
            .into_iter()
            .map(|record| Ok((record.key, json_value(&record.value_json)?)))
            .collect::<Result<_, Status>>()?;
        let next = (!response.next_after.is_empty()).then_some(response.next_after);
        Ok((records, next))
    }

    pub async fn enqueue(&self, name: &str, payload: &Value) -> Result<String, Status> {
        let request = self.submission(name, 0, "", payload)?;
        Ok(self.rpc.clone().enqueue(request).await?.into_inner().id)
    }

    /// Publishes an event declared in `events.publishes`; the host validates its payload.
    pub async fn publish_event(
        &self,
        name: &str,
        version: u32,
        idempotency_key: &str,
        payload: &Value,
    ) -> Result<String, Status> {
        if version == 0
            || name.len() > 128
            || !name.contains('.')
            || !name.split('.').all(|part| {
                !part.is_empty()
                    && part.len() <= 64
                    && !part.starts_with("__")
                    && !part.as_bytes()[0].is_ascii_digit()
                    && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            })
        {
            return Err(Status::invalid_argument("invalid event type or version"));
        }
        if idempotency_key.trim().is_empty()
            || idempotency_key.len() > 256
            || idempotency_key.chars().any(char::is_control)
        {
            return Err(Status::invalid_argument("invalid event idempotency key"));
        }
        let request = self.submission(name, version, idempotency_key, payload)?;
        Ok(self.rpc.clone().publish(request).await?.into_inner().id)
    }

    async fn store(&self, message: StoreRequest) -> Result<StoreResponse, Status> {
        Ok(self
            .rpc
            .clone()
            .store(self.request(message)?)
            .await?
            .into_inner())
    }

    fn submission(
        &self,
        name: &str,
        version: u32,
        idempotency_key: &str,
        payload: &Value,
    ) -> Result<Request<SubmitRequest>, Status> {
        self.request(SubmitRequest {
            name: name.into(),
            payload_json: json_bytes(payload)?,
            version,
            idempotency_key: idempotency_key.into(),
        })
    }

    fn request<T: Message>(&self, message: T) -> Result<Request<T>, Status> {
        if message.encoded_len() > MAX_MESSAGE_BYTES {
            return Err(Status::resource_exhausted(
                "host call exceeds message limit",
            ));
        }
        Ok(scoped_request(message, RPC_TIMEOUT, Some(&self.token)))
    }
}

fn token_from_request<T>(request: &Request<T>) -> Result<CallToken, Status> {
    call_token(request_token(request)?)
}

pub(crate) fn request_token<T>(request: &Request<T>) -> Result<&str, Status> {
    request
        .metadata()
        .get(CALL_HEADER)
        .filter(|token| !token.as_bytes().is_empty())
        .ok_or_else(|| Status::unauthenticated("missing host call token"))?
        .to_str()
        .map_err(|_| Status::unauthenticated("invalid host call token"))
}

fn json_bytes(value: &Value) -> Result<Vec<u8>, Status> {
    encode_json(value).map_err(|_| Status::resource_exhausted("host JSON exceeds message limit"))
}

fn json_value(bytes: &[u8]) -> Result<Value, Status> {
    serde_json::from_slice(bytes).map_err(|_| Status::data_loss("invalid host storage response"))
}

#[cfg(test)]
#[path = "host_tests.rs"]
mod tests;

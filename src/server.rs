use std::{env, sync::OnceLock};

use anyhow::{Context, Result};
use svod_plugin_protocol::{
    MAX_MESSAGE_BYTES, PROTOCOL_VERSION, SOCKET_ENV,
    v3::{
        BatchQueryRequest, ConfigureRequest, ConfigureResponse, Delivery, DeliveryResult,
        DescribeHandlersRequest, HandlerList, HandshakeRequest, HandshakeResponse, HealthRequest,
        HealthResponse, QueryRequest, QueryResponse, SettingsSchemaRequest, SettingsSchemaResponse,
        handlers_server::{Handlers, HandlersServer},
        object_store_server::{ObjectStore, ObjectStoreServer},
        plugin_server::{Plugin, PluginServer},
        query_batch_server::{QueryBatch, QueryBatchServer},
    },
};
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{
    Request, Response, Status,
    transport::{Server, server::Router},
};

use crate::{host::request_token, rpc_trace, valid_embedded_ui, validate_delivery};

pub fn handshake(package: &str, version: &str, hot_reload: bool) -> Response<HandshakeResponse> {
    Response::new(HandshakeResponse {
        protocol_version: PROTOCOL_VERSION,
        package: package.into(),
        version: version.into(),
        hot_reload,
        embedded_ui: None,
    })
}

/// Advertise a self-contained HTML document compiled into the plugin.
pub fn handshake_with_ui(
    package: &str,
    version: &str,
    hot_reload: bool,
    html: &'static str,
) -> Result<Response<HandshakeResponse>, Status> {
    if !valid_embedded_ui(html) {
        return Err(Status::invalid_argument(
            "embedded plugin UI must be nonempty and at most 512 KiB",
        ));
    }
    let mut response = handshake(package, version, hot_reload);
    response.get_mut().embedded_ui = Some(html.into());
    Ok(response)
}

pub fn plugin(service: impl Plugin) -> Router {
    Server::builder().add_service(
        PluginServer::new(ScopedPlugin(service))
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES),
    )
}

pub fn query_batch<T: QueryBatch>(service: T) -> QueryBatchServer<impl QueryBatch> {
    QueryBatchServer::new(ScopedQueryBatch(service))
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}

pub fn object_store<T: ObjectStore>(service: T) -> ObjectStoreServer<T> {
    ObjectStoreServer::new(service)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}

pub fn handlers<T: Handlers>(service: T) -> HandlersServer<impl Handlers> {
    HandlersServer::new(ScopedHandlers(service))
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}

struct ScopedPlugin<T>(T);

#[tonic::async_trait]
impl<T: Plugin> Plugin for ScopedPlugin<T> {
    async fn handshake(
        &self,
        request: Request<HandshakeRequest>,
    ) -> Result<Response<HandshakeResponse>, Status> {
        self.0.handshake(request).await
    }

    async fn configure(
        &self,
        request: Request<ConfigureRequest>,
    ) -> Result<Response<ConfigureResponse>, Status> {
        self.0.configure(request).await
    }

    async fn reconfigure(
        &self,
        request: Request<ConfigureRequest>,
    ) -> Result<Response<ConfigureResponse>, Status> {
        self.0.reconfigure(request).await
    }

    async fn settings_schema(
        &self,
        request: Request<SettingsSchemaRequest>,
    ) -> Result<Response<SettingsSchemaResponse>, Status> {
        self.0.settings_schema(request).await
    }

    async fn health(
        &self,
        request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        self.0.health(request).await
    }

    async fn query(
        &self,
        request: Request<QueryRequest>,
    ) -> Result<Response<QueryResponse>, Status> {
        rpc_trace::receive("grpc.server.query", request, |request| {
            self.0.query(request)
        })
        .await
    }
}

struct ScopedQueryBatch<T>(T);

#[tonic::async_trait]
impl<T: QueryBatch> QueryBatch for ScopedQueryBatch<T> {
    type QueryManyStream = T::QueryManyStream;

    async fn query_many(
        &self,
        request: Request<BatchQueryRequest>,
    ) -> Result<Response<Self::QueryManyStream>, Status> {
        rpc_trace::receive("grpc.server.query_many", request, |request| {
            self.0.query_many(request)
        })
        .await
    }
}

struct ScopedHandlers<T>(T);

#[tonic::async_trait]
impl<T: Handlers> Handlers for ScopedHandlers<T> {
    async fn describe(
        &self,
        request: Request<DescribeHandlersRequest>,
    ) -> Result<Response<HandlerList>, Status> {
        self.0.describe(request).await
    }

    async fn handle(&self, request: Request<Delivery>) -> Result<Response<DeliveryResult>, Status> {
        rpc_trace::receive("grpc.server.handle", request, |request| async {
            request_token(&request)?;
            validate_delivery(request.get_ref())?;
            self.0.handle(request).await
        })
        .await
    }
}

pub async fn serve(router: Router) -> Result<()> {
    let socket = env::var_os(SOCKET_ENV).context("SVOD_PLUGIN_SOCKET is required")?;
    let listener = UnixListener::bind(socket).context("bind plugin socket")?;
    router
        .serve_with_incoming(UnixListenerStream::new(listener))
        .await?;
    Ok(())
}

pub fn validate_connection_id(id: &str) -> Result<(), Status> {
    if id.is_empty() || id.len() > 64 {
        return Err(Status::invalid_argument("connection ID must be 1–64 bytes"));
    }
    Ok(())
}

pub struct ConnectionSlot<T>(OnceLock<Connection<T>>);

impl<T> Default for ConnectionSlot<T> {
    fn default() -> Self {
        Self(OnceLock::new())
    }
}

impl<T> ConnectionSlot<T> {
    pub fn get(&self) -> Option<&Connection<T>> {
        self.0.get()
    }

    pub fn require(&self) -> Result<&Connection<T>, Status> {
        self.get()
            .ok_or_else(|| Status::failed_precondition("connection has not been configured"))
    }

    pub fn matching(&self, id: &str) -> Result<&Connection<T>, Status> {
        let connection = self.get().ok_or_else(connection_mismatch)?;
        connection.check_id(id)?;
        Ok(connection)
    }

    pub fn check_unconfigured(&self) -> Result<(), Status> {
        if self.get().is_some() {
            return Err(already_configured());
        }
        Ok(())
    }

    /// Publish settings after successful initial validation. Validate the ID first.
    pub fn configure(&self, id: String, state: T) -> Result<Response<ConfigureResponse>, Status> {
        self.0
            .set(Connection { id, state })
            .map_err(|_| already_configured())?;
        Ok(Response::new(ConfigureResponse {}))
    }
}

pub struct Connection<T> {
    id: String,
    pub state: T,
}

impl<T> Connection<T> {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn check_id(&self, id: &str) -> Result<(), Status> {
        if self.id != id {
            return Err(connection_mismatch());
        }
        Ok(())
    }
}

fn connection_mismatch() -> Status {
    Status::invalid_argument("connection ID does not match")
}

fn already_configured() -> Status {
    Status::already_exists("connection is already configured")
}

/// Keep this value under the same lock as the active settings.
pub struct Sequenced<T> {
    sequence: u64,
    pub value: T,
}

impl<T> Sequenced<T> {
    pub fn initial(value: T) -> Self {
        Self { sequence: 0, value }
    }

    pub fn check_sequence(&self, sequence: u64) -> Result<(), Status> {
        if sequence <= self.sequence {
            return Err(Status::invalid_argument("stale settings sequence"));
        }
        Ok(())
    }

    /// Recheck under the write lock so a newer update can win while validation runs.
    pub fn replace(
        &mut self,
        sequence: u64,
        value: T,
    ) -> Result<Response<ConfigureResponse>, Status> {
        self.check_sequence(sequence)?;
        *self = Self { sequence, value };
        Ok(Response::new(ConfigureResponse {}))
    }
}

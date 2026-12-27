# Build a Rust dynamic plugin

## Minimal read-only implementation

Create a binary crate called `example`, version `0.1.0`, edition 2024, adjacent to the SDK and protocol. Use the following dependencies:

```toml
[dependencies]
svod-plugin-sdk = { version = "0.2", path = "../svod-plugin-sdk" }
svod-plugin-protocol = { version = "0.2", path = "../svod-plugin-protocol" }
tokio = { version = "1.55", features = ["macros", "rt-multi-thread"] }
tonic = "0.14"
serde_json = "1"
anyhow = "1"
```

`src/main.rs`:

```rust
use svod_plugin_sdk::server::{self, ConnectionSlot};
use svod_plugin_protocol::v3::{
    plugin_server::Plugin, ConfigureRequest, ConfigureResponse, HandshakeRequest,
    HandshakeResponse, HealthRequest, HealthResponse, QueryRequest, QueryResponse,
    SettingsSchemaRequest, SettingsSchemaResponse,
};
use tonic::{Request, Response, Status};

#[derive(Default)]
struct Example {
    configured: ConnectionSlot<()>,
}

#[tonic::async_trait]
impl Plugin for Example {
    async fn handshake(&self, _: Request<HandshakeRequest>)
        -> Result<Response<HandshakeResponse>, Status> {
        Ok(server::handshake("example", env!("CARGO_PKG_VERSION"), false))
    }

    async fn configure(&self, request: Request<ConfigureRequest>)
        -> Result<Response<ConfigureResponse>, Status> {
        let request = request.into_inner();
        server::validate_connection_id(&request.connection)?;
        self.configured.check_unconfigured()?;
        let settings: serde_json::Value = serde_json::from_slice(&request.config_json)
            .map_err(|_| Status::invalid_argument("invalid settings JSON"))?;
        if settings.as_object().is_none_or(|obj| !obj.is_empty()) {
            return Err(Status::invalid_argument("expected empty settings object"));
        }
        self.configured.configure(request.connection, ())
    }

    async fn reconfigure(&self, _: Request<ConfigureRequest>)
        -> Result<Response<ConfigureResponse>, Status> {
        Err(Status::unimplemented("hot reload is not supported"))
    }

    async fn settings_schema(&self, _: Request<SettingsSchemaRequest>)
        -> Result<Response<SettingsSchemaResponse>, Status> {
        Ok(Response::new(SettingsSchemaResponse {
            schema_json: br#"{"type":"object","additionalProperties":false}"#.to_vec(),
        }))
    }

    async fn health(&self, _: Request<HealthRequest>)
        -> Result<Response<HealthResponse>, Status> {
        Ok(Response::new(HealthResponse {
            ready: self.configured.get().is_some(),
        }))
    }

    async fn query(&self, request: Request<QueryRequest>)
        -> Result<Response<QueryResponse>, Status> {
        self.configured.require()?;
        let q = request.into_inner();
        if (q.name.as_str(), q.variant.as_str(), q.version) != ("records", "list", 1) {
            return Err(Status::not_found("unknown query"));
        }
        let args: serde_json::Value = serde_json::from_slice(&q.args_json)
            .map_err(|_| Status::invalid_argument("invalid arguments"))?;
        if args.as_object().is_none_or(|obj| !obj.is_empty()) {
            return Err(Status::invalid_argument("expected empty arguments"));
        }
        Ok(Response::new(QueryResponse {
            rows_json: br#"[{"label":"Sample"}]"#.to_vec(),
        }))
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    server::serve(server::plugin(Example::default())).await
}
```

Build with `cargo build --release` in your application crate. Use `target/release/example` as the package executable named `plugin`. The [host guide](https://github.com/svod-platform/svod-plugin-host/blob/main/docs/guide.md) describes the matching manifest; here is the complete minimal declaration:

```json
{"package":"example","version":"0.1.0","protocol":3,"queries":[{"name":"records","variant":"list","version":1,"inputs":{},"fields":{"label":"string"},"publish":true}]}
```

For direct SDK-level testing without the application host, a Rust client with these dependencies can use:

```rust
let client = svod_plugin_sdk::Client::launch(
    std::path::Path::new("target/release/example"),
    "example", "0.1.0", "demo", &serde_json::json!({}),
).await?;
let rows = client.query("records", "list", 1, &serde_json::json!({})).await?;
assert_eq!(rows, vec![serde_json::json!({"label": "Sample"})]);
```

This exercise validates the process contract, not the full product's HTTP or RBAC configuration.

## Process and configuration reference

| Variable | Meaning |
|---|---|
| `SVOD_PLUGIN_SOCKET` | Private socket for the plugin's gRPC service; supplied by the launcher. |
| `SVOD_HOST_SOCKET` | Private callback service socket, supplied by `launch_with_host` only. |
| `SVOD_PLUGIN_CGROUP_ROOT` | Optional host-side delegated Linux cgroups v2 path; unset means no SDK cgroup. |
| `SVOD_PLUGIN_MEMORY_BYTES` | Memory limit, default 536870912, with cgroups enabled. |
| `SVOD_PLUGIN_PIDS_MAX` | Task limit, default 128, with cgroups enabled. |
| `SVOD_PLUGIN_CPU_QUOTA_US` | CPU quota per 100000 μs period, default 200000, minimum 1000, with cgroups enabled. |

The launcher clears inherited environment variables, runs in a private temporary directory and redirects child stdin/stdout/stderr to null. The default startup and RPC deadlines are five seconds, and the health check uses one second. A product can scope the RPC timeout via `with_rpc_timeout`. Return a positive retry delay with `rate_limited` for explicitly rate-limited upstream calls. Avoid exposing upstream credentials in returned errors.

The cgroup limits resource use but does not sandbox file/network access. Ship only trusted code. Check settings before publishing a connection with `ConnectionSlot`; for hot reload store `Sequenced<T>` behind the same lock as active settings and call `replace` only after successful validation. Never advertise hot reload without implementing the sequencing contract.

See [server.rs](../src/server.rs), [lib.rs](../src/lib.rs), [host.rs](../src/host.rs), and [process resources](../src/process/resources.rs). The reference below describes the callback and service registration APIs.

## Reference

SVOD dynamic plugin client and server for Rust.

`Client::launch` starts a process on a private Unix socket and checks that it is ready. `query` passes the name, variant, version, and arguments. `reconfigure` and `settings_schema` are provided for changing a running process. The source `.proto` files and server types are in the sibling crate `svod-plugin-protocol`.

The plugin passes the package identifier, `env!("CARGO_PKG_VERSION")`, and the `Reconfigure` support flag to `server::handshake`. `server::serve(server::plugin(service))` listens on the Unix socket from `SVOD_PLUGIN_SOCKET`. For `ObjectStore`, add `server::object_store(service)` to the same router. Both services limit incoming and outgoing protobuf messages to one MiB.

Check the identifier with `server::validate_connection_id` before parsing settings. `ConnectionSlot` publishes the connection once, after settings have been successfully validated. `Sequenced` starts at version zero and rejects repeated or stale updates. Call `replace` under a write lock after validating the new settings: if a higher-numbered update is applied in the meantime, the active settings are preserved. Settings parsing, availability checks, and the contents of `SettingsSchema` remain the plugin's responsibility.

To ship a UI with a plugin, return `server::handshake_with_ui(package, version, hot_reload, include_str!("../ui/index.html"))` from `Handshake`. Keep scripts and styles in that document; do not reference files or network assets. The HTML must be nonblank and at most 512 KiB. Ship the compiled binary, not a separate UI directory. Plugins without a UI continue to use `server::handshake`.

## Host calls

The SDK uses `svod_plugin_protocol::v3`. For plugins without callbacks, use `Client::launch`, `query`, and `query_batch`, which do not issue a token. `Client::launch_with_host` adds the private Unix socket `SVOD_HOST_SOCKET`. For a request with callback permissions, explicitly pass the token to `query_scoped` or `query_batch_scoped`.

In a `Query`, `QueryMany`, or `Handle` handler, obtain `HostClient::from_request(&request).await?` before `request.into_inner()`. The SDK passes the current call's token. The host checks the token and permissions on every request: do not store the client in plugin state or pass it to background tasks.

- `invoke` calls a declared request on another connection and returns rows.
- `operation(svod_plugin_protocol::v3::operation_request::Action::Describe, &json!({"connection":"processor","name":"apply","version":1}))` returns the authorized command schema. `connection` is an import alias. Use `Validate` with `payload` to check the input locally at the host. For `Execute` or `Submit`, send the same data with the returned `revision` and a stable `idempotency_key`. `Submit` returns an `id` for `GetRun` and `Cancel`. A handler cannot approve its own sensitive operations.
- `workflow("describe", &json!({"connection":"local","name":"runtime","variant":"current","version":1}))` returns the available contract. For `query`, add `args`. The `validate_graphql` and `graphql` operations accept `query`, `variables`, and `operationName`. The former does not call sources. To prepare and publish a snapshot, use `check_sink`, then `write` with a valid `access` from `scope`. These operations are available to the orchestrator that declared `services.workflow`.
- `get`, `put`, `delete`, and `list` work with collections on the current connection. `get` returns `None` if the key does not exist. Pass an empty string in `after` for the first `list` page; then pass the returned cursor until it becomes `None`.
- `enqueue(name, payload)` queues a job and returns its ID.
- `publish_event(name, version, idempotency_key, payload)` sends an event from `events.publishes`. For example, `host.publish_event("user.indexed", 1, &delivery.id, &payload).await?`. The version must be greater than zero. The key cannot be empty, consist only of whitespace, contain control characters, or exceed 256 bytes. The host validates the data against the schema. For the same installation, type, version, and key, a retry with the same data returns the previous ID; a retry with different data results in a conflict.

For commands, jobs, and events, add `server::handlers(service)` to the same router as `server::plugin(service)` using `add_service`. In `describe`, return commands in `HandlerList.commands`, jobs in `jobs`, and handler names from `events.subscribes` in `topics`.

In `handle`, select a handler by `Delivery.kind` and `Delivery.name`. The SDK rejects a call without a token and an event without a non-empty `Delivery.topic` or a positive `Delivery.version`. On redelivery, `Delivery.id` does not change: use it as the key if the handler publishes a subsequent event. Return JSON in `DeliveryResult.result_json` (`null` if there is no result). Handler calls do not go through `Query` or `QueryMany`.

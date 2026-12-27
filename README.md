# svod-plugin-sdk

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

## Build

Use Rust stable (edition 2024) and install `protoc`. Check out `svod-plugin-protocol` and `svod-tracing` next to the SDK from [svod-platform](https://github.com/svod-platform). If the crates are submodules, run `git submodule update --init --recursive` from the application repository.

```sh
cargo test --locked
```

Product integration from a sibling directory:

```toml
svod-plugin-sdk = { version = "0.2", path = "../svod-plugin-sdk" }
```

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.

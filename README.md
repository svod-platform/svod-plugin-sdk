# SVOD Plugin SDK

Build native Rust integration plugins for [SVOD](https://github.com/svod-platform), or launch a plugin process from a host. The SDK pairs with [Protocol](https://github.com/svod-platform/svod-plugin-protocol) v0.2 and implements the wire contract `svod.plugin.v3`.

## What it provides

- A Unix-domain socket client that launches a native executable, validates its identity, configures it and waits for readiness.
- Server helpers that register gRPC services, enforce message limits and provide connection/settings state helpers.
- Typed callback access to authorized queries, commands, storage, jobs and events through the host.
- Query batching, object storage, opt-in hot settings reload and embedded UI support.

## Get started

Check out the repository, `svod-plugin-protocol` and `svod-tracing` as siblings at compatible revisions. In your plugin crate's manifest, use:

```toml
svod-plugin-sdk = { version = "0.2", path = "../svod-plugin-sdk" }
svod-plugin-protocol = { version = "0.2", path = "../svod-plugin-protocol" }
```

Implement the generated `v3::plugin_server::Plugin` trait. Return the package identity in `Handshake`, validate connection settings in `Configure`, report readiness in `Health`, and return JSON rows in `Query`. Add the services your manifest actually declares and serve them with `server::serve`.

See the [complete minimal Rust plugin and API guide](docs/guide.md), including a matching package manifest and caller-scoped callbacks. The SDK is not a standalone server executable: your application owns the service implementation.

## Develop

Rust stable (edition 2024), `protoc`, a Unix-compatible build environment for the SDK's Unix sockets, and compatible adjacent checkouts are required.

```sh
cargo test --manifest-path svod-plugin-sdk/Cargo.toml --locked
```

The SDK's native binaries execute with the host's OS privileges. Read the [process isolation and deployment notes](docs/guide.md) before deploying.

See the [SVOD workspace setup and dependency map](https://github.com/svod-platform/.github/blob/main/docs/workspace.md) for the full source checkout.

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.

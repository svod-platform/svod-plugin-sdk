# svod-plugin-sdk

Клиент динамических плагинов СВОД для Rust.

`Client::launch` поднимает процесс на приватном Unix-сокете и проверяет его готовность. `query` передаёт имя, вариант, версию и аргументы. Для изменения работающего процесса предусмотрены `reconfigure` и `settings_schema`. Исходные `.proto` и типы сервера находятся в `svod-plugin-protocol`.

## Сборка

Rust stable, редакция 2024, `protoc`. Рядом с каталогом этого крейта разместите репозитории организации [svod-platform](https://github.com/svod-platform): `svod-plugin-protocol`.

```sh
cargo test --locked
```

Подключение в продукте из соседнего каталога:

```toml
svod-plugin-sdk = { version = "0.1", path = "../svod-plugin-sdk" }
```

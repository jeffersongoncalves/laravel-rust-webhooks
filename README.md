![Laravel Rust Webhooks](banners/laravel-rust-webhooks.png)

# Laravel Rust Webhooks

[![Release](https://img.shields.io/github/v/release/jeffersongoncalves/laravel-rust-webhooks?style=flat-square)](https://github.com/jeffersongoncalves/laravel-rust-webhooks/releases)
[![Tests](https://img.shields.io/github/actions/workflow/status/jeffersongoncalves/laravel-rust-webhooks/tests.yml?branch=main&label=tests&style=flat-square)](https://github.com/jeffersongoncalves/laravel-rust-webhooks/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/jeffersongoncalves/laravel-rust-webhooks?style=flat-square)](LICENSE.md)

Outgoing webhooks for a [Laravel for Rust](https://laravel.com/rust/docs) app: endpoints stored in a `webhooks` table, each listening to created/updated/deleted events of one model or of every model, HMAC-signed JSON calls on the queue with retries, and a delivery log.

A Rust take on [jeffersongoncalves/laravel-webhooks](https://github.com/jeffersongoncalves/laravel-webhooks), the base of [filament-webhooks](https://github.com/jeffersongoncalves/filament-webhooks). Its own signed delivery replaces spatie/laravel-webhook-server, with the same `Signature` header. Same design as [laravel-go-webhooks](https://github.com/jeffersongoncalves/laravel-go-webhooks).

> Laravel for Rust is in beta (0.x). This crate follows it and may break with it until 1.0.

## Installation

```toml
[dependencies]
jeffersongoncalves-laravel-rust-webhooks = "0.1"
```

```rust
providers.add(laravel_rust_webhooks::WebhooksServiceProvider);
```

The provider adds the `webhooks` and `webhook_logs` migration.

| Env | Default | |
|---|---|---|
| `WEBHOOKS_ENABLED` | `true` | off = `dispatch` sends nothing |
| `WEBHOOKS_QUEUE` | `true` | off = `dispatch` sends inline, one attempt |
| `WEBHOOKS_LOGGING_ENABLED` | `true` | store every attempt in `webhook_logs` |
| `WEBHOOKS_QUEUE_CONNECTION` | default | connection of the delivery jobs |
| `WEBHOOKS_QUEUE_NAME` | default | queue of the delivery jobs |

Calls time out after 3 seconds and carry `Signature: hex(HMAC-SHA256(body, secret))` when the webhook has a secret.

## Usage

```rust
use laravel_rust_webhooks::*;

// Webhook rows: name, url, secret, events ["created", "deleted"], model (None = every model), is_active.

// After saving a model:
dispatch("users", Event::Created, &user).await?;
```

Each matching webhook gets a `Call` job (`webhooks.call`, 3 tries, 10 s / 100 s / 1000 s apart). The body is `{"event": "created", "model": "users", "data": {..}}`. Every attempt is logged (`Log`), then `CallSucceeded { delivery }` or `CallFailed { delivery, last }` is dispatched. A job whose webhook was deleted is dropped.

```rust
let delivery = test(&webhook).await?;            // inline test call
verify(body, secret, signature_header);          // in the receiving app
sign(body, secret);
matching("users", Event::Updated).await?;        // active webhooks for a model and event
```

## Errors

A failed call (non-2xx, timeout, no connection) is not an error: it is logged with `success = false`, fails the job attempt so the queue retries it, and dispatches `CallFailed`. `dispatch` returns `Err` only when the database, the encoding or the queue fails.

## Testing

```bash
cargo test
```

## License

MIT. See [LICENSE.md](LICENSE.md).

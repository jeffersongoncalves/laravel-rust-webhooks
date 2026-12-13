//! Outgoing webhooks for a Laravel for Rust app: endpoints stored in a `webhooks` table, each
//! listening to created/updated/deleted events of one model or of every model, HMAC-signed JSON
//! calls on the queue with retries, and a delivery log.
//!
//! A Rust take on jeffersongoncalves/laravel-webhooks. Its own signed delivery replaces
//! spatie/laravel-webhook-server, with the same `Signature` header. The app calls [`dispatch`]
//! after it creates, updates or deletes a model.

use std::fmt;
use std::time::Duration;

use hmac::{Hmac, KeyInit, Mac};
use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::db::Json;
use laravel::foundation::ServiceProvider;
use laravel::http::client::PendingRequest;
use laravel::model::{create, model};
use laravel::queue::{Attempt, Queueable, job};
use laravel::time::Timestamp;
use serde::Serialize;
use serde_json::{Value, json};
use sha2::Sha256;

/// A model lifecycle event a webhook listens to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Created,
    Updated,
    Deleted,
}

impl Event {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Updated => "updated",
            Self::Deleted => "deleted",
        }
    }
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An endpoint. `model: None` listens to every model.
#[model(table = "webhooks")]
pub struct Webhook {
    pub id: i64,
    pub name: String,
    pub url: String,
    pub secret: Option<String>,
    pub events: Json<Vec<String>>,
    pub model: Option<String>,
    #[default]
    pub is_active: bool,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

impl Webhook {
    /// Whether the webhook listens to `event`.
    #[must_use]
    pub fn listens_to(&self, event: Event) -> bool {
        self.events.0.iter().any(|e| e == event.as_str())
    }

    fn matches(&self, model: &str, event: Event) -> bool {
        self.listens_to(event)
            && self
                .model
                .as_deref()
                .is_none_or(|m| m.is_empty() || m == model)
    }
}

/// One delivery attempt.
#[model(table = "webhook_logs")]
pub struct Log {
    pub id: i64,
    pub webhook_id: Option<i64>,
    pub event: Option<String>,
    pub url: String,
    pub payload: Option<Json<Value>>,
    pub response_code: Option<i64>,
    pub response_body: Option<String>,
    pub success: bool,
    pub error_message: Option<String>,
    pub attempt: i64,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

/// The webhooks configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhooksConfig {
    /// `WEBHOOKS_ENABLED`, default true: off = [`dispatch`] sends nothing.
    pub enabled: bool,
    /// `WEBHOOKS_QUEUE`, default true: off = [`dispatch`] sends inline, one attempt.
    pub queue: bool,
    /// `WEBHOOKS_LOGGING_ENABLED`, default true: store every attempt.
    pub logging: bool,
    /// Per call, default 3 s (spatie's).
    pub timeout: Duration,
    /// `WEBHOOKS_QUEUE_CONNECTION`.
    pub connection: Option<String>,
    /// `WEBHOOKS_QUEUE_NAME`.
    pub queue_name: Option<String>,
    /// Carries the HMAC-SHA256 of the body, default `Signature` (spatie's).
    pub signature_header: String,
    /// `APP_NAME`, used by [`test`].
    pub app_name: String,
}

impl Default for WebhooksConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            queue: true,
            logging: true,
            timeout: Duration::from_secs(3),
            connection: None,
            queue_name: None,
            signature_header: "Signature".to_owned(),
            app_name: "Laravel".to_owned(),
        }
    }
}

fn config() -> WebhooksConfig {
    laravel::config::config()
        .section::<WebhooksConfig>()
        .clone()
}

/// The active webhooks for `model` and `event`.
///
/// # Errors
///
/// Fails when the query fails.
pub async fn matching(model: &str, event: Event) -> laravel::Result<Vec<Webhook>> {
    Ok(Webhook::query()
        .filter(Webhook::is_active.eq(true))
        .order_by(Webhook::id)
        .get()
        .await?
        .into_iter()
        .filter(|w| w.matches(model, event))
        .collect())
}

/// Sends `data` to every active webhook listening to `event` on `model` (`App\Models\User` or
/// `users`: any name the webhooks store), on the queue or inline per
/// [`WebhooksConfig::queue`]. Call it after the model is saved.
///
/// # Errors
///
/// Fails when the query, the encoding or the queue fails. A failed call isn't an error: it is
/// logged and retried.
pub async fn dispatch(model: &str, event: Event, data: impl Serialize) -> laravel::Result<()> {
    let config = config();
    if !config.enabled {
        return Ok(());
    }
    let hooks = matching(model, event).await?;
    if hooks.is_empty() {
        return Ok(());
    }
    let body =
        serde_json::to_string(&json!({ "event": event.as_str(), "model": model, "data": data }))?;
    for hook in hooks {
        let call = Call {
            webhook_id: hook.id,
            event: event.as_str().to_owned(),
            body: body.clone(),
        };
        if !config.queue {
            deliver(&call, 1, true).await?;
            continue;
        }
        let mut pending = laravel::queue::dispatch(call);
        if let Some(connection) = &config.connection {
            pending = pending.on_connection(connection.clone());
        }
        if let Some(queue) = &config.queue_name {
            pending = pending.on_queue(queue.clone());
        }
        pending.await?;
    }
    Ok(())
}

/// Sends a test call to `webhook` inline and returns how it went (logged when logging is on).
///
/// # Errors
///
/// Fails when the webhook is gone or the database fails.
pub async fn test(webhook: &Webhook) -> laravel::Result<Delivery> {
    let body = serde_json::to_string(&json!({
        "event": "created",
        "model": webhook.model.clone().unwrap_or_default(),
        "data": {
            "message": format!("This is a test webhook dispatched from {}.", config().app_name),
            "timestamp": laravel::now().strftime("%Y-%m-%d %H:%M:%S").to_string(),
        },
    }))?;
    let call = Call {
        webhook_id: webhook.id,
        event: "created".to_owned(),
        body,
    };
    deliver(&call, 1, true)
        .await?
        .ok_or_else(|| laravel::abort(404))
}

/// The hex HMAC-SHA256 of `body` with `secret`: the `Signature` header.
#[must_use]
pub fn sign(body: &[u8], secret: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC takes any key");
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

/// Checks a received body against its `Signature` header, for the receiving app.
#[must_use]
pub fn verify(body: &[u8], secret: &str, signature: &str) -> bool {
    let Ok(signature) = hex::decode(signature) else {
        return false;
    };
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC takes any key");
    mac.update(body);
    mac.verify_slice(&signature).is_ok()
}

/// How many attempts a queued call gets; retries wait 10 s, 100 s, then 1000 s (spatie's
/// exponential backoff).
pub const TRIES: u32 = 3;

/// The queued delivery of one payload to one webhook.
#[derive(Queueable)]
pub struct Call {
    pub webhook_id: i64,
    pub event: String,
    /// The JSON body.
    pub body: String,
}

#[job(name = "webhooks.call", tries = 3, backoff = [10.seconds(), 100.seconds(), 1000.seconds()])]
impl Call {
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        let number = attempt.number();
        match deliver(&self, number, number >= TRIES).await? {
            None => attempt.delete(), // the webhook was deleted meanwhile
            Some(log) if !log.success => {
                return Err(laravel::Error::msg(format!(
                    "webhooks: call to {} failed: {}",
                    log.url,
                    log.error_message.unwrap_or_default()
                )));
            }
            Some(_) => {}
        }
        Ok(())
    }
}

/// The outcome of one attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    /// The stored [`Log`], `None` with logging off.
    pub log_id: Option<i64>,
    pub webhook_id: i64,
    pub event: String,
    pub url: String,
    pub response_code: Option<i64>,
    pub response_body: Option<String>,
    pub success: bool,
    pub error_message: Option<String>,
    pub attempt: u32,
}

/// Dispatched after a call got a 2xx answer.
#[derive(Debug, Clone)]
pub struct CallSucceeded {
    pub delivery: Delivery,
}

/// Dispatched after a failed attempt; `last` when no retry follows.
#[derive(Debug, Clone)]
pub struct CallFailed {
    pub delivery: Delivery,
    pub last: bool,
}

/// Bodies longer than this are cut in the log.
const MAX_LOGGED_BODY: usize = 1 << 20;

/// Sends one attempt, logs it and dispatches its event. `None` when the webhook is gone; a
/// failed call comes back as `success: false`.
async fn deliver(call: &Call, attempt: u32, last: bool) -> laravel::Result<Option<Delivery>> {
    let Some(hook) = Webhook::find(call.webhook_id).await? else {
        return Ok(None);
    };
    let config = config();
    let mut request = PendingRequest::new()
        .timeout(config.timeout)
        .body(call.body.clone(), "application/json");
    if let Some(secret) = hook.secret.as_deref().filter(|s| !s.is_empty()) {
        request = request.header(&config.signature_header, sign(call.body.as_bytes(), secret));
    }
    let (mut code, mut text, mut error) = (None, None, None);
    match request.post(hook.url.clone()).send().await {
        Ok(response) => {
            let status = response.status().as_u16();
            let mut body = response.text().into_owned();
            if body.len() > MAX_LOGGED_BODY {
                body.truncate(body.floor_char_boundary(MAX_LOGGED_BODY));
            }
            code = Some(i64::from(status));
            text = Some(body);
            if !response.successful() {
                error = Some(format!("HTTP {status}"));
            }
        }
        Err(e) => error = Some(e.to_string()),
    }
    let mut delivery = Delivery {
        log_id: None,
        webhook_id: hook.id,
        event: call.event.clone(),
        url: hook.url.clone(),
        response_code: code,
        response_body: text,
        success: error.is_none(),
        error_message: error,
        attempt,
    };
    if config.logging {
        let log = create!(Log {
            webhook_id: Some(delivery.webhook_id),
            event: Some(delivery.event.clone()),
            url: delivery.url.clone(),
            payload: serde_json::from_str(&call.body).ok().map(Json),
            response_code: delivery.response_code,
            response_body: delivery.response_body.clone(),
            success: delivery.success,
            error_message: delivery.error_message.clone(),
            attempt: i64::from(attempt),
        })
        .await?;
        delivery.log_id = Some(log.id);
    }
    if delivery.success {
        laravel::event::dispatch(CallSucceeded {
            delivery: delivery.clone(),
        })
        .await?;
    } else {
        laravel::event::dispatch(CallFailed {
            delivery: delivery.clone(),
            last,
        })
        .await?;
    }
    Ok(Some(delivery))
}

/// Registers the tables and reads `WEBHOOKS_*`.
#[derive(Default)]
pub struct WebhooksServiceProvider;

impl ServiceProvider for WebhooksServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        let defaults = WebhooksConfig::default();
        config.set(WebhooksConfig {
            enabled: env.get("WEBHOOKS_ENABLED").unwrap_or(defaults.enabled),
            queue: env.get("WEBHOOKS_QUEUE").unwrap_or(defaults.queue),
            logging: env
                .get("WEBHOOKS_LOGGING_ENABLED")
                .unwrap_or(defaults.logging),
            connection: env.get("WEBHOOKS_QUEUE_CONNECTION"),
            queue_name: env.get("WEBHOOKS_QUEUE_NAME"),
            app_name: env.get("APP_NAME").unwrap_or(defaults.app_name),
            ..defaults
        });
    }

    fn register(&self, app: &mut Registrar) {
        app.migrations().add(migrations());
    }
}

laravel::db::migrations!(fn migrations = "database/migrations");

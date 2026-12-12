use laravel::config::Env;
use laravel::db::Json;
use laravel::http::client;
use laravel::model::create;
use laravel::testing::RunsJobs;
use laravel::testing::prelude::*;
use laravel_rust_webhooks::{
    Call, CallFailed, CallSucceeded, Event, Log, Webhook, WebhooksServiceProvider, dispatch, test,
    verify,
};
use serde_json::{Value, json};

fn new_app(db: &str, extra: &[(&str, &str)]) -> Application {
    let database = format!("sqlite://target/webhooks-{db}.sqlite?mode=rwc");
    let mut env = vec![
        ("APP_ENV", "testing"),
        ("APP_NAME", "Shop"),
        ("DB_CONNECTION", "primary"),
        ("DATABASE_URL", database.as_str()),
    ];
    env.extend_from_slice(extra);
    Application::configure()
        .replace_env(Env::from_iter(env))
        .with_providers(|providers| {
            providers.add(WebhooksServiceProvider);
        })
        .refresh_database()
        .create()
}

async fn hook(
    url: &str,
    model: Option<&str>,
    secret: Option<&str>,
    events: &[&str],
) -> laravel::Result<Webhook> {
    create!(Webhook {
        name: "h".to_owned(),
        url: url.to_owned(),
        secret: secret.map(str::to_owned),
        events: Json(events.iter().map(|e| (*e).to_owned()).collect()),
        model: model.map(str::to_owned),
        is_active: true,
    })
    .await
}

#[tokio::test]
async fn inline_dispatch_signs_filters_and_logs() -> laravel::Result<()> {
    let app = new_app("inline", &[("WEBHOOKS_QUEUE", "false")]);
    app.scope(async || {
        let http = client::fake().with("*", "ok");
        hook(
            "https://a.test/users",
            Some("users"),
            Some("s3cret"),
            &["created"],
        )
        .await?;
        hook("https://a.test/all", None, None, &["created", "deleted"]).await?;
        hook("https://a.test/orders", Some("orders"), None, &["created"]).await?;
        let off = hook("https://a.test/off", None, None, &["created"]).await?;
        Webhook::query()
            .filter(Webhook::id.eq(off.id))
            .update()
            .is_active(false)
            .await?;

        dispatch("users", Event::Created, json!({ "id": 1 })).await?;
        let sent = http.sent();
        assert_eq!(sent.len(), 2);
        let signed = &sent[0];
        assert!(verify(
            signed.body(),
            "s3cret",
            signed.header("signature").unwrap()
        ));
        assert_eq!(sent[1].header("signature"), None);
        let body: Value = signed.json()?;
        assert_eq!(
            body,
            json!({ "event": "created", "model": "users", "data": { "id": 1 } })
        );
        let logs = Log::query().order_by(Log::id).get().await?;
        assert_eq!(logs.len(), 2);
        assert!(logs[0].success);
        assert_eq!(logs[0].response_code, Some(200));

        dispatch("users", Event::Updated, Value::Null).await?;
        assert_eq!(http.sent().len(), 2);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn queued_call_retries_and_events() -> laravel::Result<()> {
    let app = new_app("queued", &[]);
    let (_http, events, hook_id) = app
        .scope(async || {
            let http = client::fake().with("*", client::sequence().push(500).push(204));
            let events = laravel::event::fake();
            let w = hook("https://a.test/hook", None, None, &["deleted"]).await?;
            let queue = laravel::queue::fake();
            dispatch("posts", Event::Deleted, json!({ "id": 9 })).await?;
            queue.assert_pushed_where::<Call>(|j| j.webhook_id == w.id && j.event == "deleted");
            assert!(http.sent().is_empty(), "sent before the worker ran");
            Ok::<_, laravel::Error>((http, events, w.id))
        })
        .await?;
    let call = || Call {
        webhook_id: hook_id,
        event: "deleted".to_owned(),
        body: json!({ "event": "deleted", "model": "posts", "data": { "id": 9 } }).to_string(),
    };

    app.job(call()).await.assert_failed();
    events.assert_dispatched_where::<CallFailed>(|e| {
        !e.last && e.delivery.response_code == Some(500)
    });
    app.job(call()).attempt(2).await.assert_succeeded();
    events.assert_dispatched_where::<CallSucceeded>(|e| e.delivery.success);
    app.scope(async || {
        assert_eq!(Log::query().count().await?, 2);
        Webhook::query()
            .filter(Webhook::id.eq(hook_id))
            .delete()
            .await?;
        Ok::<_, laravel::Error>(())
    })
    .await?;
    // The webhook is gone: the job is dropped.
    app.job(call()).await.assert_deleted();
    Ok(())
}

#[tokio::test]
async fn test_call_and_switches() -> laravel::Result<()> {
    let app = new_app("switches", &[("WEBHOOKS_LOGGING_ENABLED", "false")]);
    app.scope(async || {
        let http = client::fake().with("*", "ok");
        let w = hook("https://a.test/k", None, Some("k"), &["created"]).await?;
        let delivery = test(&w).await?;
        assert!(delivery.success);
        assert_eq!(delivery.log_id, None);
        let body: Value = http.sent()[0].json()?;
        assert_eq!(
            body["data"]["message"],
            "This is a test webhook dispatched from Shop."
        );
        assert_eq!(Log::query().count().await?, 0);
        Ok::<_, laravel::Error>(())
    })
    .await?;

    let off = new_app("off", &[("WEBHOOKS_ENABLED", "false")]);
    off.scope(async || {
        let queue = laravel::queue::fake();
        hook("https://a.test/x", None, None, &["created"]).await?;
        dispatch("users", Event::Created, Value::Null).await?;
        queue.assert_nothing_pushed();
        Ok(())
    })
    .await
}

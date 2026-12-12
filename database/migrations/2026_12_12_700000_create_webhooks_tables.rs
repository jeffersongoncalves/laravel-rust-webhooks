use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("webhooks", |table| {
            table.id();
            table.string("name");
            table.string("url");
            table.string("secret").nullable();
            table.json("events");
            table.string("model").nullable().index();
            table.boolean("is_active").default(true).index();
            table.timestamp("created_at");
            table.timestamp("updated_at");
        })
        .await?;
    tx.schema()
        .create("webhook_logs", |table| {
            table.id();
            table
                .foreign_id("webhook_id")
                .nullable()
                .references("webhooks")
                .null_on_delete();
            table.string("event").nullable().index();
            table.string("url");
            table.json("payload").nullable();
            table.integer("response_code").nullable();
            table.long_text("response_body").nullable();
            table.boolean("success").default(false).index();
            table.text("error_message").nullable();
            table.integer("attempt").default(1);
            table.timestamp("created_at");
            table.timestamp("updated_at");
        })
        .await
}

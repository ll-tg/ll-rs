use ll_rust::{Context, NativeBot, Result};

fn build_bot(token: String) -> NativeBot {
    NativeBot::new(token)
        .command("start", |ctx: &Context<'_>| {
            ctx.reply_current("Welcome to Lazygram")?;
            Ok(())
        })
        .text("ping", |ctx| {
            ctx.reply_current("pong")?;
            Ok(())
        })
        .text("echo", |ctx| {
            let text = ctx.interpolate("You said: {text}")?;
            ctx.reply_current(&text)?;
            Ok(())
        })
        .event("callback_query", |ctx| {
            let query_id = ctx.field("callback_query_id").unwrap_or_default();
            let body =
                serde_json::json!({"callback_query_id": query_id, "text": "Received"}).to_string();
            ctx.api.call("answerCallbackQuery", &body)?;
            Ok(())
        })
        .event_payload("callback_query", "approve", |ctx| {
            let chat_id = ctx.chat_id().unwrap_or_else(|| "0".to_owned());
            let body = serde_json::json!({"chat_id": chat_id, "text": "Approved"}).to_string();
            ctx.api.call("sendMessage", &body)?;
            Ok(())
        })
}

fn main() {
    let _bot = build_bot("BOT_TOKEN_FROM_SECRET_MANAGER".to_owned());
    let _: Result<()> = Ok(());
}

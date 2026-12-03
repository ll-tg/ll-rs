use ll_rust::{Context, NativeBot};

fn build_bot(token: String) -> NativeBot {
    NativeBot::new(token)
        .command("start", |ctx: &Context<'_>| {
            ctx.reply("123", "Welcome to Lazygram")?;
            Ok(())
        })
        .text("ping", |ctx| ctx.send_message("123", "pong").map(|_| ()))
        .callback_query(|ctx| {
            let _ = ctx.update;
            Ok(())
        })
}

fn main() {
    let bot = build_bot("BOT_TOKEN_FROM_SECRET_MANAGER".into());
    let _ = bot;
}

use ll_rust::{Context, NativeBot};
use serde_json::json;

fn build_bot(token: String) -> NativeBot {
    NativeBot::new(token).any_text(|ctx: &Context<'_>| {
        let payload = json!({"echo": ctx.text().unwrap_or_default()});
        ctx.send(payload["echo"].as_str().unwrap_or_default())?;
        Ok(())
    })
}

fn main() {
    // This example is compiled by Cargo, which resolves imports from Cargo.toml.
    let bot = build_bot("BOT_TOKEN_FROM_SECRET_MANAGER".into());
    let _ = bot;
}

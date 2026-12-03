//! Compatibility aliases documented by Telegram, kept outside the canonical
//! ll-tg/api schema. These aliases normalize old source names to current names.

pub fn method(name: &str) -> &str {
    match name {
        "kickChatMember" => "banChatMember",
        "getChatMembersCount" => "getChatMemberCount",
        other => other,
    }
}

pub fn type_name(name: &str) -> &str {
    match name {
        "KeyboardButtonRequestUser" => "KeyboardButtonRequestUsers",
        other => other,
    }
}

/// Legacy object-field aliases that Telegram explicitly documents as still
/// accepted. Nested object serialization remains the responsibility of the
/// language/runtime adapter; this table is exposed for that boundary.
pub fn field<'a>(owner: &str, name: &'a str) -> (&'a str, bool) {
    match (owner, name) {
        ("KeyboardButton", "request_user") => ("request_users", true),
        _ => (name, false),
    }
}

//! lazygram Rust compiler, verifier, and deterministic bytecode VM.
use std::collections::{HashMap, VecDeque};

mod api_schema {
    include!("api_methods.rs");
}

mod compat;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Token {
    Route(String, String),
    BlockStart(String, String),
    BlockEnd,
    Text(String),
    Ident(String),
    Arrow,
    Newline,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Route {
    pub pattern: String,
    pub target: Target,
    pub reply: String,
    pub line: usize,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Inline(String),
    Block {
        language: String,
        name: String,
    },
    Api {
        method: String,
        params: Vec<(String, String)>,
    },
    Batch(Vec<(String, Vec<(String, String)>)>),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Block {
    pub language: String,
    pub name: String,
    pub dependencies: Vec<String>,
    pub source: String,
    pub line: usize,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Program {
    pub routes: Vec<Route>,
    pub blocks: Vec<Block>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    pub line: usize,
    pub message: String,
}

/// Normalize a Telegram type name through lazygram's compatibility layer.
/// The canonical ll-tg/api schema remains unchanged.
pub fn normalize_telegram_type_name(name: &str) -> &str {
    compat::type_name(name)
}

/// Normalize a documented legacy Telegram object field.
pub fn normalize_telegram_field_name<'a>(owner: &str, name: &'a str) -> (&'a str, bool) {
    compat::field(owner, name)
}

/// Return the canonical generated Telegram type expression for a method parameter.
pub fn api_parameter_type(method: &str, parameter: &str) -> Option<&'static str> {
    api_schema::API_PARAMETER_TYPES
        .iter()
        .find_map(|(m, p, ty)| (*m == method && *p == parameter).then_some(*ty))
}

/// Number of canonical Telegram methods in the bundled generated schema.
pub fn api_method_count() -> usize {
    api_schema::API_METHODS.len()
}

/// Return the unique canonical method-free slash-route catalog (event replies are separate).
pub fn canonical_api_route_catalog() -> Vec<(String, &'static str)> {
    api_route_aliases()
}

/// Derive method-free slash routes from a current upstream schema without storing a snapshot.
pub fn api_route_catalog_from_schema(schema: &crate::SchemaIndex) -> Vec<(String, String)> {
    let preferred: HashMap<&str, &str> = PREFERRED_API_ROUTES.iter().copied().collect();
    let candidates: Vec<(String, String, bool)> = schema
        .methods
        .iter()
        .filter(|method| !matches!(method.as_str(), "answerCallbackQuery" | "answerInlineQuery"))
        .map(|method| {
            let full = kebab_case_api_method(method);
            let is_preferred = preferred.contains_key(method.as_str());
            let candidate = preferred
                .get(method.as_str())
                .map(|route| (*route).to_owned())
                .unwrap_or_else(|| shortened_api_method_route(method, &full));
            (method.clone(), candidate, is_preferred)
        })
        .collect();
    let mut counts = HashMap::new();
    for (_, candidate, _) in &candidates {
        *counts.entry(candidate.clone()).or_insert(0usize) += 1;
    }
    candidates
        .into_iter()
        .map(|(method, candidate, is_preferred)| {
            let alias = if is_preferred || counts[&candidate] == 1 {
                candidate
            } else {
                kebab_case_api_method(&method)
            };
            (alias, method)
        })
        .collect()
}

/// Parse using the bundled catalog for offline library consumers.
pub fn parse(source: &str) -> Result<Program, Vec<Diagnostic>> {
    parse_impl(source, None)
}

/// Parse with a canonical upstream schema. The schema is passed in-memory; no catalog is written.
pub fn parse_with_schema(
    source: &str,
    schema: &crate::SchemaIndex,
) -> Result<Program, Vec<Diagnostic>> {
    let routes: HashMap<String, String> =
        api_route_catalog_from_schema(schema).into_iter().collect();
    let mut program = parse_impl(source, Some(&routes))?;
    validate_program_schema(&mut program, schema)?;
    Ok(program)
}

fn validate_program_schema(
    program: &mut Program,
    schema: &crate::SchemaIndex,
) -> Result<(), Vec<Diagnostic>> {
    let mut errors = Vec::new();
    for route in &mut program.routes {
        match &mut route.target {
            Target::Api { method, params } => {
                validate_dynamic_action(method, params, route.line, schema, &mut errors)
            }
            Target::Batch(actions) => {
                for (method, params) in actions {
                    validate_dynamic_action(method, params, route.line, schema, &mut errors);
                }
            }
            _ => {}
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

fn validate_dynamic_action(
    method: &str,
    params: &mut [(String, String)],
    line: usize,
    schema: &crate::SchemaIndex,
    errors: &mut Vec<Diagnostic>,
) {
    let Some(fields) = schema.method_fields.get(method) else {
        errors.push(Diagnostic {
            line,
            message: format!("unknown Telegram API method: {method}"),
        });
        return;
    };
    for (name, _) in params.iter() {
        if !fields.iter().any(|field| field.name == *name) {
            errors.push(Diagnostic {
                line,
                message: format!("unknown parameter {name} for API method {method}"),
            });
        }
    }
    for field in fields
        .iter()
        .filter(|field| field.required && field.name != "chat_id")
    {
        if !params.iter().any(|(name, _)| name == &field.name) {
            errors.push(Diagnostic {
                line,
                message: format!(
                    "missing required parameter {} for API method {method}",
                    field.name
                ),
            });
        }
    }
    for (name, value) in params.iter() {
        if let Some(field) = fields.iter().find(|field| field.name == *name) {
            if !basic_schema_type_valid(value, &field.types) {
                errors.push(Diagnostic {
                    line,
                    message: format!("invalid basic value type for {method}.{name}"),
                });
            }
        }
    }
}

fn basic_schema_type_valid(value: &str, types: &[String]) -> bool {
    if value.starts_with("file(") || value.starts_with('{') || value.starts_with('[') {
        return true;
    }
    types.iter().any(|ty| match ty.as_str() {
        "Integer" | "Int" => value.parse::<i64>().is_ok(),
        "Float" | "Number" => value.parse::<f64>().is_ok_and(f64::is_finite),
        "Boolean" | "Bool" => matches!(value, "true" | "false"),
        _ => true,
    })
}

fn parse_impl(
    source: &str,
    api_routes: Option<&HashMap<String, String>>,
) -> Result<Program, Vec<Diagnostic>> {
    let mut routes = Vec::new();
    let blocks = Vec::new();
    let mut errors = Vec::new();
    let lines: Vec<&str> = source.lines().collect();
    let mut i = 0;
    while i < lines.len() {
        let raw = lines[i].trim();
        let line = i + 1;
        if raw.is_empty() || raw.starts_with("//") {
            i += 1;
            continue;
        }
        if raw.starts_with('@') {
            let declaration = lines[i];
            let Some(open) = find_unquoted(declaration, '{') else {
                errors.push(Diagnostic {
                    line,
                    message: "block must be @language name [requires package, ...] {".into(),
                });
                i += 1;
                continue;
            };
            let head = declaration[..open].trim();
            let parts: Vec<&str> = head.split_whitespace().collect();
            if parts.len() < 2 || !parts[0].starts_with('@') {
                errors.push(Diagnostic {
                    line,
                    message: "block must be @language name [requires package, ...] {".into(),
                });
                i += 1;
                continue;
            }
            let language = parts[0].strip_prefix('@').unwrap_or_default();
            let (_, next, _) = collect_block(&lines, i, open);
            errors.push(Diagnostic {
                line,
                message: format!(
                    "foreign-language blocks are unsupported in host-language-only ll-rs: @{language}"
                ),
            });
            i = next;
            continue;
        }
        let (route_raw, next) = collect_statement(&lines, i);
        let route_raw = route_raw.trim();
        if find_unquoted(route_raw, '>').is_some() {
            errors.push(Diagnostic {
                line,
                message: "the > and => separators are removed; use a shortest route form, a non-duplicative API action, or /route language:name".into(),
            });
            i = next;
            continue;
        }
        if let Some(reference) = foreign_block_reference(route_raw) {
            errors.push(Diagnostic {
                line,
                message: format!(
                    "foreign-language route targets are unsupported in host-language-only ll-rs: {reference}"
                ),
            });
            i = next;
            continue;
        }
        if let Some((pattern, target, reply)) = parse_compact_action_route(route_raw, api_routes) {
            if pattern.starts_with("event:") {
                errors.push(Diagnostic {
                    line,
                    message: "event: prefixes are removed; use the event name directly".into(),
                });
                i = next;
                continue;
            }
            if routes.iter().any(|route: &Route| route.pattern == pattern) {
                errors.push(Diagnostic {
                    line,
                    message: format!("duplicate route: {pattern}"),
                });
            }
            routes.push(Route {
                pattern,
                target,
                reply,
                line,
            });
            i = next;
            continue;
        }
        if let Some(open) = find_unquoted(route_raw, '"') {
            let raw_pattern = route_raw[..open].trim();
            let pattern = normalize_pattern(raw_pattern);
            if !raw_pattern.is_empty()
                && raw_pattern == pattern
                && !raw_pattern.chars().any(char::is_whitespace)
                && !pattern.is_empty()
            {
                if pattern.starts_with("event:") {
                    errors.push(Diagnostic {
                        line,
                        message: "event: prefixes are removed; use the event name directly".into(),
                    });
                    i = next;
                    continue;
                }
                if let Some((reply, options, pin)) = parse_reply_suffix(route_raw[open..].trim()) {
                    if routes.iter().any(|route: &Route| route.pattern == pattern) {
                        errors.push(Diagnostic {
                            line,
                            message: format!("duplicate route: {pattern}"),
                        });
                    }
                    let (target, reply) = if options.is_empty() && !pin {
                        (Target::Inline("reply".into()), reply)
                    } else {
                        let mut params = vec![("text".into(), reply)];
                        params.extend(options);
                        if pin {
                            let mut pin_params =
                                vec![("message_id".into(), "{last_message_id}".into())];
                            if let Some((_, notification)) = params
                                .iter()
                                .find(|(name, _)| name == "disable_notification")
                            {
                                pin_params
                                    .push(("disable_notification".into(), notification.clone()));
                            }
                            (
                                Target::Batch(vec![
                                    ("sendMessage".into(), params),
                                    ("pinChatMessage".into(), pin_params),
                                ]),
                                String::new(),
                            )
                        } else {
                            (
                                Target::Api {
                                    method: "sendMessage".into(),
                                    params,
                                },
                                String::new(),
                            )
                        }
                    };
                    routes.push(Route {
                        pattern,
                        target,
                        reply,
                        line,
                    });
                    i = next;
                    continue;
                }
            }
        }
        errors.push(Diagnostic {
            line,
            message: "expected route or language block".into(),
        });
        i = next;
    }
    if errors.is_empty() {
        Ok(Program { routes, blocks })
    } else {
        Err(errors)
    }
}

type ParsedReplySuffix = (String, Vec<(String, String)>, bool);

fn parse_reply_suffix(value: &str) -> Option<ParsedReplySuffix> {
    let value = value.trim();
    if !value.starts_with('"') {
        return None;
    }
    let mut escaped = false;
    let mut closing_quote = None;
    for (index, ch) in value.char_indices().skip(1) {
        if escaped {
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            closing_quote = Some(index);
            break;
        }
    }
    let closing_quote = closing_quote?;
    let reply = parse_quoted_value(&value[..=closing_quote])?;
    let suffix = value[closing_quote + 1..].trim();
    if suffix.is_empty() {
        return Some((reply, Vec::new(), false));
    }
    let suffix = suffix.strip_prefix(',').map(str::trim).unwrap_or(suffix);
    if suffix.starts_with('[') {
        if let Some(markup) = parse_short_inline_keyboard(suffix) {
            return Some((reply, vec![("reply_markup".into(), markup)], false));
        }
    }
    let options = if (suffix.starts_with('(') && suffix.ends_with(')'))
        || (suffix.starts_with('[') && suffix.ends_with(']'))
    {
        &suffix[1..suffix.len() - 1]
    } else {
        suffix
    };
    let (modifiers, pin) = parse_short_message_modifiers(options)?;
    Some((reply, modifiers, pin))
}

fn parse_short_message_modifiers(value: &str) -> Option<(Vec<(String, String)>, bool)> {
    let values = split_api_arguments(value)?;
    if values.is_empty() {
        return None;
    }
    let mut modifiers = Vec::with_capacity(values.len());
    let mut pin = false;
    for value in values {
        if value.trim().eq_ignore_ascii_case("pin") {
            if pin {
                return None;
            }
            pin = true;
            continue;
        }
        let (parameter, normalized) = compact_modifier("sendMessage", value.trim())?;
        if modifiers.iter().any(|(name, _)| name == parameter) {
            return None;
        }
        modifiers.push((parameter.to_owned(), normalized));
    }
    Some((modifiers, pin))
}

fn parse_short_inline_keyboard(value: &str) -> Option<String> {
    let entries = value.strip_prefix('[')?.strip_suffix(']')?.trim();
    let buttons = split_api_arguments(entries)?;
    if buttons.is_empty()
        || buttons.iter().any(|button| {
            let button = button.trim_start();
            button.starts_with('{') || button.starts_with('[')
        })
    {
        return None;
    }
    let mut serialized = Vec::with_capacity(buttons.len());
    for button in buttons {
        let colon = find_unquoted(&button, ':')?;
        let label = parse_short_button_component(&button[..colon])?;
        let callback = parse_short_button_component(&button[colon + 1..])?;
        serialized.push(format!(
            "{{\"text\":{},\"callback_data\":{}}}",
            json_quote(&label),
            json_quote(&callback)
        ));
    }
    Some(format!(
        "{{\"inline_keyboard\":[[{}]]}}",
        serialized.join(",")
    ))
}

fn parse_short_button_component(value: &str) -> Option<String> {
    let value = value.trim();
    if let Some(quoted) = parse_quoted_value(value) {
        return Some(quoted);
    }
    (!value.is_empty() && !value.chars().any(char::is_whitespace)).then(|| value.to_owned())
}

fn json_quote(value: &str) -> String {
    let mut output = String::from("\"");
    for ch in value.chars() {
        match ch {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            '\u{08}' => output.push_str("\\b"),
            '\u{0c}' => output.push_str("\\f"),
            ch if ch <= '\u{1f}' => output.push_str(&format!("\\u{:04x}", ch as u32)),
            ch => output.push(ch),
        }
    }
    output.push('"');
    output
}

fn foreign_block_reference(value: &str) -> Option<&str> {
    let (_, action) = value.split_once(char::is_whitespace)?;
    let reference = action.trim();
    let (language, name) = reference.split_once(':')?;
    if language.is_empty()
        || name.is_empty()
        || reference.chars().any(char::is_whitespace)
        || !language
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        || !name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return None;
    }
    Some(reference)
}

fn parse_block_reference(value: &str) -> Option<(String, String)> {
    let value = value.trim();
    let (language, name) = value.split_once(':').unwrap_or((value, "default"));
    if !matches!(
        language,
        "go" | "lua" | "rs" | "rb" | "py" | "cpp" | "js" | "ts"
    ) {
        return None;
    }
    if name.is_empty() || name.chars().any(char::is_whitespace) {
        return None;
    }
    Some((language.to_owned(), name.to_owned()))
}

fn parse_compact_action_route(
    value: &str,
    api_routes: Option<&HashMap<String, String>>,
) -> Option<(String, Target, String)> {
    let split = value
        .char_indices()
        .find(|(_, character)| character.is_whitespace())
        .map(|(index, _)| index);
    let (pattern, action) = match split {
        Some(index) => (
            normalize_pattern(value[..index].trim()),
            value[index..].trim(),
        ),
        None => (normalize_pattern(value.trim()), ""),
    };
    if pattern.is_empty() {
        return None;
    }
    if is_redundant_shortcut_api(&pattern, action, api_routes)
        || is_api_shorthand(action)
        || has_named_api_arguments(action)
    {
        return None;
    }
    if let Some(target) = parse_shortest_route_target(&pattern, action, api_routes) {
        return Some((pattern, target, String::new()));
    }
    if action.is_empty() || action.starts_with('"') {
        return None;
    }
    if let Some((language, name)) = parse_block_reference(action) {
        return Some((pattern, Target::Block { language, name }, String::new()));
    }
    None
}

fn parse_shortest_route_target(
    pattern: &str,
    action: &str,
    api_routes: Option<&HashMap<String, String>>,
) -> Option<Target> {
    if pattern == "callback_query" || pattern.starts_with("callback_query:") {
        if let Some((reply, suffix)) = parse_quoted_prefix(action) {
            let suffix = suffix.trim();
            let alert = if suffix.is_empty() {
                false
            } else if suffix.eq_ignore_ascii_case("alert") {
                true
            } else {
                return None;
            };
            let alert_parameter = if alert { " show_alert=true" } else { "" };
            return parse_api_action(&format!(
                "answerCallbackQuery(callback_query_id=\"{{callback_query_id}}\" text={reply}{alert_parameter})"
            ))
            .map(|(method, params)| Target::Api { method, params });
        }
    }
    if pattern == "inline_query" || pattern.starts_with("inline_query:") {
        let results = action.trim();
        if results.starts_with('[') && results.ends_with(']') {
            return parse_api_action(&format!(
                "answerInlineQuery(inline_query_id=\"{{inline_query_id}}\" results={results})"
            ))
            .map(|(method, params)| Target::Api { method, params });
        }
    }

    if action.contains('|') {
        let parts = split_shortest_sequence(action)?;
        if parts.len() < 2 {
            return None;
        }
        let mut actions = Vec::with_capacity(parts.len());
        for (index, part) in parts.iter().enumerate() {
            if index == 0 {
                actions.push(parse_api_action(&format!("sendMessage({part})"))?);
            } else {
                actions.push(parse_typed_media_action(part)?);
            }
        }
        return Some(Target::Batch(actions));
    }

    let command = pattern.strip_prefix('/')?;
    if command == "send" {
        if let Some((text, options, pin)) = parse_reply_suffix(action) {
            let mut params = vec![("text".into(), text)];
            params.extend(options);
            if pin {
                let mut pin_params = vec![("message_id".into(), "{last_message_id}".into())];
                if let Some((_, notification)) = params
                    .iter()
                    .find(|(name, _)| name == "disable_notification")
                {
                    pin_params.push(("disable_notification".into(), notification.clone()));
                }
                return Some(Target::Batch(vec![
                    ("sendMessage".into(), params),
                    ("pinChatMessage".into(), pin_params),
                ]));
            }
            return Some(Target::Api {
                method: "sendMessage".into(),
                params,
            });
        }
    }
    let method = match command {
        "photo" => "sendPhoto".to_owned(),
        "document" => "sendDocument".to_owned(),
        "location" => "sendLocation".to_owned(),
        "edit" => "editMessageText".to_owned(),
        "poll" => "sendPoll".to_owned(),
        "reply" => {
            let (method, mut params) = parse_api_action(&format!("sendMessage({action})"))?;
            params.push((
                "reply_parameters".into(),
                "{\"message_id\":{message_id}}".into(),
            ));
            return Some(Target::Api { method, params });
        }
        "forward" if action.is_empty() => {
            return parse_api_action(
                "forwardMessage(from_chat_id={chat_id} message_id={message_id})",
            )
            .map(|(method, params)| Target::Api { method, params });
        }
        "copy" if action.is_empty() => {
            return parse_api_action("copyMessage(from_chat_id={chat_id} message_id={message_id})")
                .map(|(method, params)| Target::Api { method, params });
        }
        "album" => "sendMediaGroup".to_owned(),
        "webhook" => "setWebhook".to_owned(),
        "off" if action.is_empty() => "deleteWebhook".to_owned(),
        "send" => "sendMessage".to_owned(),
        "ban" => "banChatMember".to_owned(),
        "count" => "getChatMemberCount".to_owned(),
        _ => api_method_for_route(command, api_routes)?,
    };
    let action = if is_media_method(&method) {
        normalize_caption_first_media_action(action)?
    } else {
        action.to_owned()
    };
    parse_api_action(&format!("{method}({action})"))
        .map(|(method, params)| Target::Api { method, params })
}

fn is_media_method(method: &str) -> bool {
    matches!(
        method,
        "sendPhoto" | "sendDocument" | "sendAudio" | "sendVideo" | "sendAnimation" | "sendVoice"
    )
}

fn normalize_caption_first_media_action(action: &str) -> Option<String> {
    let arguments = split_api_arguments(action)?;
    if arguments.len() < 2 {
        return Some(action.to_owned());
    }
    let first = parse_api_value(&arguments[0])?;
    let second = parse_api_value(&arguments[1])?;
    if looks_like_media_reference(&first) && !looks_like_media_reference(&second) {
        // The accepted form is caption first, media second; reject the old media-first spelling.
        return None;
    }
    Some(arguments.join(" "))
}

const PREFERRED_API_ROUTES: &[(&str, &str)] = &[
    ("sendMessage", "send"),
    ("sendPhoto", "photo"),
    ("sendDocument", "document"),
    ("sendLocation", "location"),
    ("sendPoll", "poll"),
    ("editMessageText", "edit"),
    ("sendMediaGroup", "album"),
    ("forwardMessage", "forward"),
    ("copyMessage", "copy"),
    ("getUpdates", "updates"),
    ("setWebhook", "webhook"),
    ("deleteWebhook", "off"),
    ("banChatMember", "ban"),
    ("getChatMemberCount", "count"),
];

fn api_method_for_route(
    route: &str,
    api_routes: Option<&HashMap<String, String>>,
) -> Option<String> {
    if let Some(api_routes) = api_routes {
        return api_routes.get(route).cloned();
    }
    api_route_aliases()
        .into_iter()
        .find_map(|(alias, method)| (alias == route).then_some(method.to_owned()))
}

fn api_route_aliases() -> Vec<(String, &'static str)> {
    let candidates: Vec<(&str, String, bool, String)> = api_schema::API_METHODS
        .iter()
        .filter(|method| !matches!(**method, "answerCallbackQuery" | "answerInlineQuery"))
        .map(|method| {
            let preferred = PREFERRED_API_ROUTES
                .iter()
                .find_map(|(candidate_method, route)| {
                    (*candidate_method == *method).then_some(*route)
                });
            let full = kebab_case_api_method(method);
            let candidate = preferred
                .map(str::to_owned)
                .unwrap_or_else(|| shortened_api_method_route(method, &full));
            (*method, candidate, preferred.is_some(), full)
        })
        .collect();
    let mut counts = HashMap::new();
    for (_, candidate, _, _) in &candidates {
        *counts.entry(candidate.clone()).or_insert(0usize) += 1;
    }
    candidates
        .into_iter()
        .map(|(method, candidate, preferred, full)| {
            let alias = if preferred || counts[&candidate] == 1 {
                candidate
            } else {
                full
            };
            (alias, method)
        })
        .collect()
}

fn kebab_case_api_method(method: &str) -> String {
    let mut route = String::with_capacity(method.len() + 8);
    let mut previous_was_lower_or_digit = false;
    for character in method.chars() {
        if character.is_ascii_uppercase() && previous_was_lower_or_digit {
            route.push('-');
        }
        route.push(character.to_ascii_lowercase());
        previous_was_lower_or_digit = character.is_ascii_lowercase() || character.is_ascii_digit();
    }
    route
}

fn shortened_api_method_route(method: &str, full: &str) -> String {
    const ACTION_PREFIXES: &[&str] = &[
        "add", "answer", "approve", "ban", "close", "convert", "copy", "create", "decline",
        "delete", "edit", "export", "forward", "get", "gift", "hide", "leave", "log", "open",
        "pin", "post", "promote", "read", "refund", "remove", "reopen", "replace", "repost",
        "restrict", "revoke", "save", "send", "set", "stop", "transfer", "unban", "unhide",
        "unpin", "upgrade", "upload", "verify",
    ];
    let Some((prefix, suffix)) = full.split_once('-') else {
        return full.to_owned();
    };
    if ACTION_PREFIXES.contains(&prefix) && !suffix.is_empty() {
        let original_prefix = method
            .chars()
            .take_while(|character| character.is_ascii_lowercase())
            .collect::<String>();
        if !original_prefix.is_empty() {
            return suffix.to_owned();
        }
    }
    full.to_owned()
}

fn is_redundant_shortcut_api(
    pattern: &str,
    action: &str,
    api_routes: Option<&HashMap<String, String>>,
) -> bool {
    if action.contains(';') {
        if let Some(parts) = split_api_sequence(action) {
            if parts.len() > 1 {
                let Some(actions) = parts
                    .iter()
                    .map(|part| parse_api_action(part))
                    .collect::<Option<Vec<_>>>()
                else {
                    return false;
                };
                return actions[0].0 == "sendMessage"
                    && actions[1..].iter().all(|(method, _)| {
                        matches!(
                            method.as_str(),
                            "sendPhoto" | "sendVideo" | "sendAudio" | "sendDocument"
                        )
                    });
            }
        }
    }

    if !is_api_shorthand(action) {
        return false;
    }
    let Some(open) = action.find('(') else {
        return false;
    };
    let requested_method = action[..open].trim();
    if matches!(
        requested_method,
        "reply"
            | "replyMessage"
            | "forward"
            | "copy"
            | "poll"
            | "webhook"
            | "unwebhook"
            | "send_message"
    ) {
        return true;
    }
    let method = normalize_api_method(requested_method);
    let command = pattern.strip_prefix('/').unwrap_or("");
    let methods: &[&str] = match command {
        "photo" => &["sendPhoto"],
        "document" => &["sendDocument"],
        "location" => &["sendLocation"],
        "edit" => &["editMessageText"],
        "poll" => &["poll", "getUpdates", "sendPoll"],
        "reply" => &["reply", "replyMessage", "sendMessage"],
        "forward" => &["forward", "forwardMessage"],
        "copy" => &["copy", "copyMessage"],
        "album" => &["sendMediaGroup"],
        "webhook" => &["webhook", "setWebhook"],
        "off" => &["unwebhook", "deleteWebhook"],
        "send" => &["send_message", "sendMessage"],
        "ban" => &["kickChatMember", "banChatMember"],
        "count" => &["getChatMembersCount", "getChatMemberCount"],
        _ if pattern == "callback_query" || pattern.starts_with("callback_query:") => {
            &["answerCallbackQuery"]
        }
        _ if pattern == "inline_query" || pattern.starts_with("inline_query:") => {
            &["answerInlineQuery"]
        }
        _ => &[],
    };
    if methods.contains(&requested_method) || methods.contains(&method.as_str()) {
        return true;
    }

    if let Some(command) = pattern.strip_prefix('/') {
        if api_method_for_route(command, api_routes).as_deref() == Some(method.as_str()) {
            return true;
        }
    }

    if method == "sendMessage" {
        if let Some((_, params)) = parse_api_action(action) {
            return params.iter().any(|(name, _)| name == "text")
                && params.iter().all(|(name, value)| match name.as_str() {
                    "text" => true,
                    "parse_mode" => matches!(
                        value.to_ascii_lowercase().as_str(),
                        "html" | "markdown" | "markdownv2"
                    ),
                    "disable_notification" => matches!(value.as_str(), "true" | "false"),
                    _ => false,
                });
        }
    }
    false
}

fn parse_quoted_prefix(value: &str) -> Option<(String, &str)> {
    let value = value.trim_start();
    if !value.starts_with('"') {
        return None;
    }
    let mut escaped = false;
    for (index, ch) in value.char_indices().skip(1) {
        if escaped {
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            let quoted = parse_quoted_value(&value[..=index])?;
            return Some((json_quote(&quoted), &value[index + 1..]));
        }
    }
    None
}

fn split_shortest_sequence(value: &str) -> Option<Vec<String>> {
    let mut parts = Vec::new();
    let mut quoted = false;
    let mut escaped = false;
    let mut nesting = 0i32;
    let mut start = 0;
    for (index, ch) in value.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if quoted {
            match ch {
                '\\' => escaped = true,
                '"' => quoted = false,
                _ => {}
            }
            continue;
        }
        match ch {
            '"' => quoted = true,
            '(' | '[' | '{' => nesting += 1,
            ')' | ']' | '}' => nesting -= 1,
            '|' if nesting == 0 => {
                let part = value[start..index].trim();
                if part.is_empty() {
                    return None;
                }
                parts.push(part.to_owned());
                start = index + ch.len_utf8();
            }
            _ => {}
        }
        if nesting < 0 {
            return None;
        }
    }
    if quoted || nesting != 0 {
        return None;
    }
    let last = value[start..].trim();
    if last.is_empty() {
        return None;
    }
    parts.push(last.to_owned());
    Some(parts)
}

fn parse_typed_media_action(value: &str) -> Option<(String, Vec<(String, String)>)> {
    let arguments = split_api_arguments(value)?;
    let (kind, media) = arguments.first()?.split_once(':')?;
    let method = match kind.trim() {
        "photo" => "sendPhoto",
        "video" => "sendVideo",
        "audio" => "sendAudio",
        "document" => "sendDocument",
        _ => return None,
    };
    let media = media.trim();
    if let Some(caption) = arguments.get(1) {
        // Typed sequence items use media first, caption second; the shared API
        // positional profile uses caption first, media second.
        let values = [caption.clone(), media.to_owned()]
            .into_iter()
            .chain(arguments.iter().skip(2).cloned())
            .collect::<Vec<_>>();
        return parse_api_action(&format!("{method}({})", values.join(", ")));
    }
    parse_api_action(&format!("{method}({media})"))
}

fn split_api_sequence(value: &str) -> Option<Vec<String>> {
    let mut parts = Vec::new();
    let mut quoted = false;
    let mut escaped = false;
    let mut nesting = 0i32;
    let mut start = 0;
    for (index, ch) in value.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if quoted {
            match ch {
                '\\' => escaped = true,
                '"' => quoted = false,
                _ => {}
            }
            continue;
        }
        match ch {
            '"' => quoted = true,
            '(' | '[' | '{' => nesting += 1,
            ')' | ']' | '}' => nesting -= 1,
            ';' if nesting == 0 => {
                let part = value[start..index].trim();
                if part.is_empty() {
                    return None;
                }
                parts.push(part.to_owned());
                start = index + ch.len_utf8();
            }
            _ => {}
        }
        if nesting < 0 {
            return None;
        }
    }
    if quoted || nesting != 0 {
        return None;
    }
    let last = value[start..].trim();
    if last.is_empty() {
        return None;
    }
    parts.push(last.to_owned());
    Some(parts)
}

fn collect_statement(lines: &[&str], start: usize) -> (String, usize) {
    let mut result = String::new();
    let mut quoted = false;
    let mut escaped = false;
    let mut nesting = 0i32;
    for (index, line) in lines.iter().enumerate().skip(start) {
        if !result.is_empty() {
            result.push('\n');
        }
        result.push_str(line);
        for ch in line.chars() {
            if escaped {
                escaped = false;
                continue;
            }
            match ch {
                '\\' if quoted => escaped = true,
                '"' => quoted = !quoted,
                '(' | '[' | '{' if !quoted => nesting += 1,
                ')' | ']' | '}' if !quoted => nesting -= 1,
                _ => {}
            }
        }
        if !quoted && nesting <= 0 {
            return (result, index + 1);
        }
    }
    (result, lines.len())
}

fn collect_block(lines: &[&str], start: usize, open: usize) -> (String, usize, bool) {
    let mut source = String::new();
    let mut depth = 1i32;
    let mut quote = None;
    let mut escaped = false;
    let mut block_comment = false;
    let mut first = true;
    for (index, line) in lines.iter().enumerate().skip(start) {
        let content = if first { &line[open + 1..] } else { *line };
        first = false;
        let mut close_at = None;
        let mut line_comment = false;
        let mut chars = content.char_indices().peekable();
        while let Some((offset, ch)) = chars.next() {
            if line_comment {
                break;
            }
            if block_comment {
                if ch == '*' && chars.peek().map(|(_, next)| *next) == Some('/') {
                    chars.next();
                    block_comment = false;
                }
                continue;
            }
            if let Some(current_quote) = quote {
                if escaped {
                    escaped = false;
                    continue;
                }
                if ch == '\\' {
                    escaped = true;
                } else if ch == current_quote {
                    quote = None;
                }
                continue;
            }
            if ch == '/' {
                match chars.peek().map(|(_, next)| *next) {
                    Some('/') => {
                        chars.next();
                        line_comment = true;
                        continue;
                    }
                    Some('*') => {
                        chars.next();
                        block_comment = true;
                        continue;
                    }
                    _ => {}
                }
            }
            if matches!(ch, '"' | '\'' | '`') {
                quote = Some(ch);
                continue;
            }
            if escaped {
                escaped = false;
                continue;
            }
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        close_at = Some(offset);
                        break;
                    }
                }
                _ => {}
            }
        }
        let before_close = close_at.map_or(content, |offset| &content[..offset]);
        if !before_close.is_empty() {
            if !source.is_empty() {
                source.push('\n');
            }
            source.push_str(before_close);
        }
        if let Some(close_offset) = close_at {
            let trailing = &content[close_offset + 1..].trim();
            if !trailing.is_empty() && !trailing.starts_with("//") && !trailing.starts_with('#') {
                return (source, index + 1, false);
            }
            return (source, index + 1, true);
        }
    }
    (source, lines.len(), false)
}

fn parse_api_action(value: &str) -> Option<(String, Vec<(String, String)>)> {
    let trimmed = value.trim();
    let open = trimmed.find('(')?;
    if !trimmed.ends_with(')') {
        return None;
    }
    let requested_method = trimmed[..open].trim();
    let method = normalize_api_method(requested_method);
    if method.is_empty()
        || !method
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return None;
    }
    let arguments = split_api_arguments(&trimmed[open + 1..trimmed.len() - 1])?;
    let mut positional = Vec::new();
    let mut params = Vec::new();
    for argument in arguments {
        let named_equal = find_unquoted(&argument, '=').filter(|equal| {
            let name = argument[..*equal].trim();
            !name.is_empty()
                && name
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        });
        if let Some(equal) = named_equal {
            let name = argument[..equal].trim();
            params.push((name.to_owned(), parse_api_value(&argument[equal + 1..])?));
        } else {
            let value = parse_api_value(&argument)?;
            positional.push((value, argument.trim().starts_with('"')));
        }
    }

    let positional_names = positional_api_parameters(&method);
    if positional.len() > positional_names.len() {
        return None;
    }
    params.extend(assign_positional_api_parameters(
        &method,
        &positional,
        &positional_names,
    )?);
    Some((method, params))
}

/// Split at commas or whitespace outside strings and nested API/JSON values.
/// This accepts both `method("text", id, 7)` and the compact
/// `method("text" id, 7)` spelling without breaking JSON arrays/objects.
fn split_api_arguments(args: &str) -> Option<Vec<String>> {
    let mut arguments = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut escaped = false;
    let mut nesting = Vec::new();
    let mut after_comma = false;
    let mut chars = args.chars().peekable();
    while let Some(ch) = chars.next() {
        if escaped {
            current.push(ch);
            escaped = false;
            continue;
        }
        if quoted {
            current.push(ch);
            match ch {
                '\\' => escaped = true,
                '"' => quoted = false,
                _ => {}
            }
            continue;
        }
        match ch {
            '"' => {
                quoted = true;
                current.push(ch);
            }
            '(' | '[' | '{' => {
                nesting.push(ch);
                current.push(ch);
            }
            ')' | ']' | '}' => {
                let expected = match ch {
                    ')' => '(',
                    ']' => '[',
                    _ => '{',
                };
                if nesting.pop() != Some(expected) {
                    return None;
                }
                current.push(ch);
            }
            ',' if nesting.is_empty() => {
                if current.trim().is_empty() {
                    if arguments.is_empty() || after_comma {
                        return None;
                    }
                } else {
                    arguments.push(current.trim().to_owned());
                    current.clear();
                }
                after_comma = true;
            }
            ch if ch.is_whitespace() && nesting.is_empty() => {
                let around_equals = current.trim_end().ends_with('=')
                    || chars.clone().find(|next| !next.is_whitespace()) == Some('=');
                if around_equals {
                    current.push(ch);
                } else if !current.trim().is_empty() {
                    arguments.push(current.trim().to_owned());
                    current.clear();
                }
            }
            _ => {
                current.push(ch);
                after_comma = false;
            }
        }
    }
    if quoted || escaped || !nesting.is_empty() {
        return None;
    }
    if !current.trim().is_empty() {
        arguments.push(current.trim().to_owned());
        after_comma = false;
    }
    if after_comma {
        return None;
    }
    Some(arguments)
}

fn positional_api_parameters(method: &str) -> Vec<&'static str> {
    let mut preferred: Vec<&'static str> = match method {
        "sendMessage" => vec!["text", "parse_mode", "disable_notification"],
        "sendPhoto" => vec!["photo", "caption"],
        "sendDocument" => vec!["document", "caption"],
        "sendAudio" => vec!["audio", "caption"],
        "sendVideo" => vec!["video", "caption"],
        "sendAnimation" => vec!["animation", "caption"],
        "sendVoice" => vec!["voice", "caption"],
        "sendPoll" => vec!["question", "options"],
        "sendLocation" | "editMessageLiveLocation" => vec!["latitude", "longitude"],
        "editMessageText" => vec!["text", "chat_id", "message_id"],
        "editMessageCaption" => vec!["caption", "chat_id", "message_id"],
        "editMessageReplyMarkup" => vec!["chat_id", "message_id", "reply_markup"],
        _ => Vec::new(),
    };
    let required: Vec<&str> = api_schema::API_REQUIRED_PARAMETERS
        .iter()
        .filter_map(|(name, parameter)| (*name == method).then_some(*parameter))
        .collect();
    for parameter in required.iter().copied().filter(|name| *name != "chat_id") {
        if !preferred.contains(&parameter) {
            preferred.push(parameter);
        }
    }
    if preferred.is_empty() && required.contains(&"chat_id") {
        preferred.push("chat_id");
    }
    let optional: Vec<&'static str> = api_schema::API_PARAMETERS
        .iter()
        .filter_map(|(name, parameter)| {
            (*name == method && *parameter != "chat_id" && !preferred.contains(parameter))
                .then_some(*parameter)
        })
        .collect();
    preferred.extend(optional);
    preferred
}

fn assign_positional_api_parameters(
    method: &str,
    arguments: &[(String, bool)],
    parameter_names: &[&str],
) -> Option<Vec<(String, String)>> {
    if arguments.is_empty() {
        return Some(Vec::new());
    }
    let mut assigned = Vec::new();
    let mut used = Vec::new();
    if method == "editMessageText" && arguments.len() >= 3 {
        let text = &arguments[0];
        let (first, second) = (&arguments[1].0, &arguments[2].0);
        let (chat_id, message_id) =
            if first == "{chat_id}" || first.starts_with('-') || first.starts_with('@') {
                (first, second)
            } else if second == "{chat_id}" || second.starts_with('-') || second.starts_with('@') {
                (second, first)
            } else if first.parse::<i64>().ok()? >= second.parse::<i64>().ok()? {
                (first, second)
            } else {
                (second, first)
            };
        assigned.push(("text".to_owned(), text.0.clone()));
        assigned.push(("chat_id".to_owned(), chat_id.clone()));
        assigned.push(("message_id".to_owned(), message_id.clone()));
        used.extend(["text", "chat_id", "message_id"]);
    }
    if method == "editMessageText" && arguments.len() == 2 {
        let target = &arguments[1].0;
        if target.parse::<i64>().is_err()
            && !target.starts_with('-')
            && !target.starts_with('@')
            && target != "{chat_id}"
        {
            assigned.push(("text".to_owned(), arguments[0].0.clone()));
            assigned.push(("inline_message_id".to_owned(), target.clone()));
            used.extend(["text", "inline_message_id"]);
        }
    }

    let media_parameter = match method {
        "sendPhoto" => Some("photo"),
        "sendDocument" => Some("document"),
        "sendAudio" => Some("audio"),
        "sendVideo" => Some("video"),
        "sendAnimation" => Some("animation"),
        "sendVoice" => Some("voice"),
        _ => None,
    };
    if let Some(media_parameter) = media_parameter {
        if arguments.len() >= 2 {
            let first_is_media = looks_like_media_reference(&arguments[0].0);
            let second_is_media = looks_like_media_reference(&arguments[1].0);
            if first_is_media && !second_is_media {
                return None;
            }
            let media_value = normalize_media_value(method, media_parameter, &arguments[1].0);
            assigned.push((media_parameter.to_owned(), media_value));
            assigned.push(("caption".to_owned(), arguments[0].0.clone()));
            used.extend([media_parameter, "caption"]);
        }
    }

    if method == "sendMessage" {
        assigned.push(("text".to_owned(), arguments[0].0.clone()));
        used.push("text");
        for (value, _) in arguments.iter().skip(1) {
            let lower = value.to_ascii_lowercase();
            let (parameter, normalized) = match lower.as_str() {
                "html" => ("parse_mode", "HTML".to_owned()),
                "markdown" => ("parse_mode", "Markdown".to_owned()),
                "markdownv2" => ("parse_mode", "MarkdownV2".to_owned()),
                "mute" | "silent" | "quiet" | "true" => ("disable_notification", "true".to_owned()),
                "unmute" | "notify" | "false" => ("disable_notification", "false".to_owned()),
                _ if value.trim_start().starts_with('{') => ("reply_markup", value.clone()),
                _ if value.trim_start().starts_with('[') => ("entities", value.clone()),
                _ => ("", String::new()),
            };
            if !parameter.is_empty() && !used.contains(&parameter) {
                assigned.push((parameter.to_owned(), normalized));
                used.push(parameter);
            } else if parameter.is_empty() {
                let next = parameter_names
                    .iter()
                    .copied()
                    .find(|name| !used.contains(name))?;
                assigned.push((next.to_owned(), value.clone()));
                used.push(next);
            }
        }
    }

    if method != "sendMessage" {
        let primary_count = positional_primary_count(method);
        for (value, _) in arguments.iter().skip(primary_count) {
            if let Some((parameter, normalized)) = compact_modifier(method, value) {
                if !used.contains(&parameter) {
                    assigned.push((parameter.to_owned(), normalized));
                    used.push(parameter);
                }
            }
        }
    }

    for (index, (value, _)) in arguments.iter().enumerate() {
        if assigned.len() == arguments.len() {
            break;
        }
        if method == "sendMessage" && index == 0 {
            continue;
        }
        if method == "editMessageText" && index < 3 {
            continue;
        }
        if method != "sendMessage"
            && index >= positional_primary_count(method)
            && compact_modifier(method, value).is_some()
        {
            continue;
        }
        if method.starts_with("send")
            && matches!(
                method,
                "sendPhoto"
                    | "sendDocument"
                    | "sendAudio"
                    | "sendVideo"
                    | "sendAnimation"
                    | "sendVoice"
            )
            && index < 2
            && !used.is_empty()
        {
            continue;
        }
        let name = parameter_names
            .iter()
            .copied()
            .find(|name| !used.contains(name))?;
        let value = normalize_positional_api_value(method, name, value);
        assigned.push((name.to_owned(), value));
        used.push(name);
    }
    Some(assigned)
}

fn media_parameter_for(method: &str) -> Option<&'static str> {
    match method {
        "sendPhoto" => Some("photo"),
        "sendDocument" => Some("document"),
        "sendAudio" => Some("audio"),
        "sendVideo" => Some("video"),
        "sendAnimation" => Some("animation"),
        "sendVoice" => Some("voice"),
        _ => None,
    }
}

fn normalize_media_value(method: &str, parameter: &str, value: &str) -> String {
    if media_parameter_for(method) == Some(parameter) && is_local_media_path(value) {
        format!(
            "file(\"{}\")",
            value.replace('\\', "\\\\").replace('"', "\\\"")
        )
    } else {
        value.to_owned()
    }
}

fn looks_like_media_reference(value: &str) -> bool {
    let lower = value.to_ascii_lowercase();
    lower.starts_with("http://")
        || lower.starts_with("https://")
        || lower.starts_with("file_id:")
        || lower.starts_with("attach://")
        || is_local_media_path(value)
}

fn normalize_positional_api_value(method: &str, parameter: &str, value: &str) -> String {
    let value = normalize_media_value(method, parameter, value);
    if method == "sendMediaGroup" && parameter == "media" {
        if let Some(media) = compact_media_group(&value) {
            return media;
        }
    }
    if method == "sendPoll" && parameter == "options" {
        if let Some(options) = compact_poll_options(&value) {
            return options;
        }
    }
    value
}

fn compact_media_group(value: &str) -> Option<String> {
    let inner = value.strip_prefix('[')?.strip_suffix(']')?.trim();
    let items = split_api_arguments(inner)?;
    if items.is_empty() {
        return None;
    }
    let mut result = Vec::with_capacity(items.len());
    for item in items {
        let (kind, media) = item.split_once(':')?;
        let kind = kind.trim();
        if !matches!(kind, "photo" | "video" | "audio" | "document") {
            return None;
        }
        let media = media.trim();
        if media.is_empty() || media.starts_with('{') || media.starts_with('[') {
            return None;
        }
        let media = parse_quoted_value(media).unwrap_or_else(|| media.to_owned());
        let media = if is_local_media_path(&media) {
            format!("file({media})")
        } else {
            media
        };
        result.push(format!(
            "{{\"type\":{},\"media\":{}}}",
            json_quote(kind),
            json_quote(&media)
        ));
    }
    Some(format!("[{}]", result.join(",")))
}

fn compact_poll_options(value: &str) -> Option<String> {
    let inner = value.strip_prefix('[')?.strip_suffix(']')?.trim();
    let values = split_api_arguments(inner)?;
    let mut options = Vec::with_capacity(values.len());
    for item in values {
        if item.starts_with('{') || item.starts_with('[') {
            return None;
        }
        let option = parse_quoted_value(&item).unwrap_or_else(|| item.trim().to_owned());
        if option.is_empty() || option.chars().any(char::is_whitespace) && !item.starts_with('"') {
            return None;
        }
        options.push(json_quote(&option));
    }
    Some(format!("[{}]", options.join(",")))
}

fn is_local_media_path(value: &str) -> bool {
    !value.contains("://")
        && (value.starts_with("./")
            || value.starts_with("../")
            || value.starts_with('/')
            || value.contains('/'))
}

fn positional_primary_count(method: &str) -> usize {
    match method {
        "sendMessage" => 1,
        "sendPhoto"
        | "sendDocument"
        | "sendAudio"
        | "sendVideo"
        | "sendAnimation"
        | "sendVoice"
        | "sendPoll"
        | "sendLocation"
        | "editMessageLiveLocation" => 2,
        "editMessageText" | "editMessageCaption" | "editMessageReplyMarkup" => 3,
        _ => api_schema::API_REQUIRED_PARAMETERS
            .iter()
            .filter(|(name, parameter)| *name == method && *parameter != "chat_id")
            .count(),
    }
}

fn compact_modifier(method: &str, value: &str) -> Option<(&'static str, String)> {
    let lower = value.to_ascii_lowercase();
    let (parameter, normalized) = match lower.as_str() {
        "html" => {
            let parameter = if api_schema::API_PARAMETERS.contains(&(method, "parse_mode")) {
                "parse_mode"
            } else if api_schema::API_PARAMETERS.contains(&(method, "question_parse_mode")) {
                "question_parse_mode"
            } else {
                return None;
            };
            (parameter, "HTML".to_owned())
        }
        "markdown" => {
            let parameter = if api_schema::API_PARAMETERS.contains(&(method, "parse_mode")) {
                "parse_mode"
            } else if api_schema::API_PARAMETERS.contains(&(method, "question_parse_mode")) {
                "question_parse_mode"
            } else {
                return None;
            };
            (parameter, "Markdown".to_owned())
        }
        "markdownv2" => {
            let parameter = if api_schema::API_PARAMETERS.contains(&(method, "parse_mode")) {
                "parse_mode"
            } else if api_schema::API_PARAMETERS.contains(&(method, "question_parse_mode")) {
                "question_parse_mode"
            } else {
                return None;
            };
            (parameter, "MarkdownV2".to_owned())
        }
        "mute" | "silent" | "quiet" => ("disable_notification", "true".to_owned()),
        "unmute" | "notify" => ("disable_notification", "false".to_owned()),
        _ => return None,
    };
    api_schema::API_PARAMETERS
        .contains(&(method, parameter))
        .then_some((parameter, normalized))
}

fn parse_api_value(value: &str) -> Option<String> {
    let value = value.trim();
    if value.starts_with("json(") && value.ends_with(')') {
        let json = value[5..value.len() - 1].trim();
        return (!json.is_empty()).then(|| json.to_owned());
    }
    if value.starts_with("file(") && value.ends_with(')') {
        let path = parse_quoted_value(&value[5..value.len() - 1])?;
        return Some(format!("file(\"{}\")", path.replace('"', "\\\"")));
    }
    if let Some(quoted) = parse_quoted_value(value) {
        return Some(quoted);
    }
    if (value.starts_with('[') && value.ends_with(']'))
        || (value.starts_with('{') && value.ends_with('}'))
    {
        return Some(value.to_owned());
    }
    if matches!(value, "true" | "false")
        || value.parse::<i64>().is_ok()
        || value.parse::<f64>().is_ok()
    {
        return Some(value.to_owned());
    }
    (!value.is_empty() && !value.chars().any(char::is_whitespace)).then(|| value.to_owned())
}

fn normalize_api_method(method: &str) -> String {
    compat::method(method).to_owned()
}

fn is_api_shorthand(value: &str) -> bool {
    let trimmed = value.trim();
    let Some(open) = trimmed.find('(') else {
        return false;
    };
    trimmed.ends_with(')')
        && !trimmed[..open].is_empty()
        && trimmed[..open]
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        && trimmed[..open]
            .chars()
            .next()
            .is_some_and(|ch| ch.is_ascii_alphabetic())
}

fn has_named_api_arguments(value: &str) -> bool {
    let Some(arguments) = split_api_arguments(value) else {
        return false;
    };
    arguments.iter().any(|argument| {
        find_unquoted(argument, '=').is_some_and(|equal| {
            let name = argument[..equal].trim();
            !name.is_empty()
                && name
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || character == '_')
        })
    })
}

fn normalize_pattern(value: &str) -> String {
    value.trim().to_owned()
}

fn find_unquoted(value: &str, wanted: char) -> Option<usize> {
    let mut quoted = false;
    let mut escaped = false;
    let mut nested = 0i32;
    for (index, ch) in value.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == wanted && !quoted && nested == 0 {
            return Some(index);
        }
        match ch {
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            '(' if !quoted => nested += 1,
            ')' if !quoted => nested -= 1,
            _ => {}
        }
    }
    None
}

fn parse_value(value: &str) -> Option<String> {
    if !value.starts_with('"') {
        return Some(value.to_string());
    }
    if !value.ends_with('"') {
        return None;
    }
    let mut result = String::new();
    let mut escaped = false;
    for ch in value[1..value.len() - 1].chars() {
        if escaped {
            result.push(match ch {
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '\\' => '\\',
                '"' => '"',
                other => other,
            });
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            return None;
        } else {
            result.push(ch);
        }
    }
    if escaped {
        return None;
    }
    Some(result)
}

fn parse_quoted_value(value: &str) -> Option<String> {
    let value = value.trim();
    value.starts_with('"').then(|| parse_value(value)).flatten()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Match(String),
    Call {
        language: String,
        name: String,
    },
    Reply(String),
    ApiCall {
        method: String,
        params: Vec<(String, String)>,
    },
    ApiBatch(Vec<(String, Vec<(String, String)>)>),
    Halt,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bytecode {
    pub ops: Vec<Op>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lir {
    pub blocks: Vec<LirBlock>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LirBlock {
    pub label: String,
    pub ops: Vec<Op>,
}
pub fn to_lir(bytecode: &Bytecode) -> Lir {
    Lir {
        blocks: vec![LirBlock {
            label: "entry".into(),
            ops: bytecode.ops.clone(),
        }],
    }
}
pub fn validate_bytecode(bytecode: &Bytecode) -> Result<(), Diagnostic> {
    if bytecode.ops.is_empty() {
        return Err(Diagnostic {
            line: 0,
            message: "empty bytecode".into(),
        });
    }
    for (index, op) in bytecode.ops.iter().enumerate() {
        if matches!(op, Op::Match(pattern) if pattern.is_empty()) {
            return Err(Diagnostic {
                line: index,
                message: "empty route match".into(),
            });
        }
    }
    Ok(())
}
#[derive(Debug, Default)]
pub struct Stack {
    values: Vec<String>,
}
impl Stack {
    pub fn push(&mut self, value: impl Into<String>) {
        self.values.push(value.into());
    }
    pub fn pop(&mut self) -> Option<String> {
        self.values.pop()
    }
    pub fn len(&self) -> usize {
        self.values.len()
    }
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}
#[derive(Debug, Default)]
pub struct Heap {
    values: HashMap<u64, String>,
    next: u64,
}
impl Heap {
    pub fn alloc(&mut self, value: impl Into<String>) -> u64 {
        self.next += 1;
        self.values.insert(self.next, value.into());
        self.next
    }
    pub fn get(&self, address: u64) -> Option<&str> {
        self.values.get(&address).map(String::as_str)
    }
    pub fn release(&mut self, address: u64) {
        self.values.remove(&address);
    }
}
pub fn compile(program: &Program) -> Result<Bytecode, Vec<Diagnostic>> {
    let mut ops = Vec::new();
    let mut errors = Vec::new();
    for (index, block) in program.blocks.iter().enumerate() {
        errors.push(Diagnostic {
            line: block.line,
            message: format!(
                "foreign-language blocks are unsupported in host-language-only ll-rs: @{}",
                block.language
            ),
        });
        if program.blocks[..index]
            .iter()
            .any(|previous| previous.language == block.language && previous.name == block.name)
        {
            errors.push(Diagnostic {
                line: block.line,
                message: format!(
                    "duplicate block declaration: {}:{}",
                    block.language, block.name
                ),
            });
        }
    }
    for (index, route) in program.routes.iter().enumerate() {
        if program.routes[..index]
            .iter()
            .any(|previous| previous.pattern == route.pattern)
        {
            errors.push(Diagnostic {
                line: route.line,
                message: format!("duplicate route: {}", route.pattern),
            });
        }
    }
    if program.routes.is_empty() {
        if program.blocks.len() != 1 {
            errors.push(Diagnostic {
                line: 0,
                message: "a block-only bot requires exactly one language block; use routes to combine multiple blocks".into(),
            });
        } else {
            // A single language block is a complete catch-all bot handler. The
            // block receives the incoming payload and its stdout becomes the
            // response, while routed .lz programs retain their explicit
            // dispatch behavior below.
            let block = &program.blocks[0];
            ops.push(Op::Match("__lazygram_any__".into()));
            ops.push(Op::Call {
                language: block.language.clone(),
                name: block.name.clone(),
            });
            ops.push(Op::Reply(String::new()));
            ops.push(Op::Halt);
        }
    }
    for r in &program.routes {
        if r.pattern.len() > 128 {
            errors.push(Diagnostic {
                line: 0,
                message: "route pattern too long".into(),
            });
        }
        ops.push(Op::Match(r.pattern.clone()));
        match &r.target {
            Target::Inline(_) => {}
            Target::Block { language, name } => {
                if !program
                    .blocks
                    .iter()
                    .any(|b| &b.language == language && &b.name == name)
                {
                    errors.push(Diagnostic {
                        line: r.line,
                        message: format!("unknown block {language}:{name}"),
                    });
                }
                ops.push(Op::Call {
                    language: language.clone(),
                    name: name.clone(),
                });
            }
            Target::Api { method, params } => {
                validate_api_action(method, params, r.line, &mut errors);
                ops.push(Op::ApiCall {
                    method: method.clone(),
                    params: params.clone(),
                });
            }
            Target::Batch(actions) => {
                for (method, params) in actions {
                    validate_api_action(method, params, r.line, &mut errors);
                }
                ops.push(Op::ApiBatch(actions.clone()));
            }
        }
        if !r.reply.is_empty() || matches!(&r.target, Target::Block { .. }) {
            ops.push(Op::Reply(r.reply.clone()));
        }
        ops.push(Op::Halt);
    }
    if errors.is_empty() {
        let bytecode = Bytecode { ops };
        validate_bytecode(&bytecode).map_err(|error| vec![error])?;
        Ok(bytecode)
    } else {
        Err(errors)
    }
}

fn validate_api_action(
    method: &str,
    params: &[(String, String)],
    line: usize,
    errors: &mut Vec<Diagnostic>,
) {
    if !api_schema::API_METHODS.contains(&method) {
        errors.push(Diagnostic {
            line,
            message: format!("unknown Telegram API method: {method}"),
        });
    }
    let mut seen = HashMap::new();
    for (name, _) in params {
        if !api_schema::API_PARAMETERS.contains(&(method, name.as_str())) {
            errors.push(Diagnostic {
                line,
                message: format!("unknown parameter {name} for API method {method}"),
            });
        }
        if seen.insert(name, true).is_some() {
            errors.push(Diagnostic {
                line,
                message: format!("duplicate API parameter {name} for API method {method}"),
            });
        }
    }
    for (required_method, required_name) in api_schema::API_REQUIRED_PARAMETERS {
        if *required_method == method
            && *required_name != "chat_id"
            && !params.iter().any(|(name, _)| name == required_name)
        {
            errors.push(Diagnostic {
                line,
                message: format!(
                    "missing required parameter {required_name} for API method {method}"
                ),
            });
        }
    }
}

/// Performs structural and capability checks before VM loading.
pub fn compile_with_permissions(
    program: &Program,
    _permissions: &PermissionSet,
) -> Result<Bytecode, Vec<Diagnostic>> {
    let mut errors = Vec::new();
    for block in &program.blocks {
        errors.push(Diagnostic {
            line: block.line,
            message: format!(
                "foreign-language blocks are unsupported in host-language-only ll-rs: @{}",
                block.language
            ),
        });
    }
    for index in 0..program.routes.len() {
        if program.routes[..index]
            .iter()
            .any(|route| route.pattern == program.routes[index].pattern)
        {
            errors.push(Diagnostic {
                line: program.routes[index].line,
                message: format!("duplicate route: {}", program.routes[index].pattern),
            });
        }
    }
    if errors.is_empty() {
        compile(program)
    } else {
        Err(errors)
    }
}

pub trait Bridge {
    fn call(&mut self, language: &str, name: &str, input: &str) -> Result<String, String>;
}

fn event_parts(input: &str) -> (Option<&str>, &str) {
    let Some(rest) = input.strip_prefix("event:") else {
        return (None, input);
    };
    let Some((kind, payload)) = rest.split_once(':') else {
        return (None, input);
    };
    (Some(kind), payload)
}

pub struct Vm<B: Bridge> {
    pub code: Bytecode,
    pub bridge: B,
    pub queue: VecDeque<String>,
}
impl<B: Bridge> Vm<B> {
    pub fn dispatch(&mut self, input: &str) -> Result<Option<String>, String> {
        let (event_kind, payload) = event_parts(input);
        let mut matched = false;
        let mut block_output = None;
        let mut i = 0;
        while i < self.code.ops.len() {
            match &self.code.ops[i] {
                Op::Match(p) => {
                    block_output = None;
                    matched = p == "__lazygram_any__"
                        || p == input
                        || (event_kind == Some("message") && p == payload)
                        || (p == "text"
                            && !payload.starts_with('/')
                            && (event_kind.is_none() || event_kind == Some("message")))
                        || event_kind == Some(p.as_str())
                        || p.split_once(':').is_some_and(|(kind, value)| {
                            event_kind == Some(kind) && payload == value
                        })
                        || (p.starts_with("event:") && p.strip_prefix("event:") == event_kind);
                }
                Op::Call { language, name } if matched => {
                    block_output = Some(self.bridge.call(language, name, payload)?);
                }
                Op::ApiCall { method, params } if matched => {
                    return Ok(Some(encode_api_action(method, params)));
                }
                Op::ApiBatch(actions) if matched => {
                    let encoded = actions
                        .iter()
                        .map(|(method, params)| hex_encode(&encode_api_action(method, params)))
                        .collect::<Vec<_>>();
                    return Ok(Some(format!("@batch|{}", encoded.join("|"))));
                }
                Op::Reply(msg) if matched => {
                    if msg.is_empty() {
                        return Ok(block_output.take());
                    }
                    return Ok(Some(msg.clone()));
                }
                Op::Halt => matched = false,
                _ => {}
            }
            i += 1;
        }
        Ok(None)
    }
}

fn encode_api_action(method: &str, params: &[(String, String)]) -> String {
    let mut action = format!("@api|{method}");
    for (key, value) in params {
        action.push('|');
        action.push_str(key);
        action.push('=');
        action.push_str(&hex_encode(value));
    }
    action
}

fn hex_encode(value: &str) -> String {
    value
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[derive(Default)]
pub struct PermissionSet {
    allowed: HashMap<String, bool>,
}
impl PermissionSet {
    pub fn allow(mut self, name: &str) -> Self {
        self.allowed.insert(name.into(), true);
        self
    }
    pub fn check(&self, name: &str) -> bool {
        *self.allowed.get(name).unwrap_or(&false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn bundled_schema_has_all_methods_and_192_unique_canonical_routes() {
        let routes = canonical_api_route_catalog();
        assert_eq!(api_method_count(), 194);
        assert_eq!(routes.len(), 192);
        assert_eq!(
            routes
                .iter()
                .map(|(route, _)| route)
                .collect::<HashSet<_>>()
                .len(),
            192
        );
        assert_eq!(
            routes
                .iter()
                .map(|(_, method)| method)
                .collect::<HashSet<_>>()
                .len(),
            192
        );
        assert_eq!(
            routes.iter().find(|(route, _)| route == "send").unwrap().1,
            "sendMessage"
        );
        assert_eq!(
            routes
                .iter()
                .find(|(route, _)| route == "location")
                .unwrap()
                .1,
            "sendLocation"
        );
    }

    #[test]
    fn upstream_schema_route_catalog_is_dynamic_and_collision_safe() {
        let schema = crate::SchemaIndex::parse(
            br#"{"version":"test","methods":{
                "sendMessage":{"name":"sendMessage","fields":[]},
                "sendPhoto":{"name":"sendPhoto","fields":[]},
                "getNewThing":{"name":"getNewThing","fields":[]},
                "getNewFeatureThing":{"name":"getNewFeatureThing","fields":[]},
                "answerCallbackQuery":{"name":"answerCallbackQuery","fields":[]}
            }}"#,
        )
        .unwrap();
        let routes = api_route_catalog_from_schema(&schema);
        assert!(routes.contains(&("send".into(), "sendMessage".into())));
        assert!(routes.contains(&("photo".into(), "sendPhoto".into())));
        assert!(routes.contains(&("new-thing".into(), "getNewThing".into())));
        assert!(routes.contains(&("new-feature-thing".into(), "getNewFeatureThing".into())));
        assert!(!routes
            .iter()
            .any(|(_, method)| method == "answerCallbackQuery"));
        let unique: HashSet<_> = routes.iter().map(|(route, _)| route).collect();
        assert_eq!(unique.len(), routes.len());
    }

    #[test]
    fn parse_with_schema_resolves_routes_from_the_supplied_catalog() {
        let schema = crate::SchemaIndex::parse(
            br#"{"version":"test","methods":{
                "sendMagicThing":{"name":"sendMagicThing","fields":[]}
            }}"#,
        )
        .unwrap();

        let program = parse_with_schema("/magic-thing\n", &schema).unwrap();
        assert!(matches!(
            &program.routes[0].target,
            Target::Api { method, .. } if method == "sendMagicThing"
        ));
        assert!(parse("/magic-thing\n").is_err());
    }

    #[test]
    fn supplied_schema_rejects_non_finite_numbers_and_checks_required_parameters() {
        let schema = crate::SchemaIndex::parse(
            br#"{"version":"test","methods":{
                "sendLocation":{"name":"sendLocation","fields":[
                    {"name":"latitude","types":["Float"],"required":true},
                    {"name":"longitude","types":["Float"],"required":true}
                ]}
            }}"#,
        )
        .unwrap();

        assert!(parse_with_schema("/location 16.25 96.5", &schema).is_ok());
        let non_finite = parse_with_schema("/location 16.25 NaN", &schema).unwrap_err();
        assert!(non_finite
            .iter()
            .any(|diagnostic| diagnostic.message.contains("invalid basic value type")));
        let missing = parse_with_schema("/location 16.25", &schema).unwrap_err();
        assert!(missing.iter().any(|diagnostic| diagnostic
            .message
            .contains("missing required parameter longitude")));
    }

    #[test]
    fn canonical_routes_support_multiline_quotes_events_json_modifiers_and_sequences() {
        let source = r#"/start "He said \"hello\""
/long "First line
Second line"
/location 16.8409 96.1735
/poll "Tea?" [Yes, No]
/send "Choose" mute HTML pin
/album [photo:https://example.com/a.jpg, video:BAACAg]
/welcome "Welcome" | photo:https://example.com/a.jpg "A photo"
callback_query "Received" alert
inline_query []
"#;
        let program = parse(source).unwrap();
        assert_eq!(program.routes.len(), 9);
        assert_eq!(program.routes[1].reply, "First line\nSecond line");
        assert!(compile(&program).is_ok());
    }

    #[test]
    fn media_shortcuts_normalize_caption_first_but_typed_sequence_is_media_first() {
        let photo = parse("/photo \"Photo\" https://example.com/photo.jpg").unwrap();
        let Target::Api { params, .. } = &photo.routes[0].target else {
            panic!("expected photo API action");
        };
        assert!(params.contains(&("photo".into(), "https://example.com/photo.jpg".into())));
        assert!(params.contains(&("caption".into(), "Photo".into())));
        assert!(parse("/photo https://example.com/photo.jpg \"Photo\"").is_err());

        let sequence =
            parse("/start \"Welcome\" | photo:https://example.com/photo.jpg \"A photo\"").unwrap();
        let Target::Batch(actions) = &sequence.routes[0].target else {
            panic!("expected a sequential message/media batch");
        };
        assert_eq!(
            actions[1].1,
            vec![
                ("photo".into(), "https://example.com/photo.jpg".into()),
                ("caption".into(), "A photo".into()),
            ]
        );
    }

    #[test]
    fn local_album_items_are_marked_for_safe_multipart_upload() {
        let program = parse("/album [photo:./a.jpg, video:assets/b.mp4]").unwrap();
        let Target::Api { params, .. } = &program.routes[0].target else {
            panic!("expected album API action");
        };
        let media = params
            .iter()
            .find(|(name, _)| name == "media")
            .unwrap()
            .1
            .clone();
        assert!(media.contains(r#""media":"file(./a.jpg)""#));
        assert!(media.contains(r#""media":"file(assets/b.mp4)""#));
    }

    #[test]
    fn schema_validation_rejects_unknown_excess_and_missing_arguments_with_lines() {
        let unknown = parse("/not-a-route 1").unwrap_err();
        assert!(unknown.iter().any(|error| error.line == 1));
        let too_many = parse("/me 1").unwrap_err();
        assert!(too_many.iter().any(|error| error.line == 1));
        let missing = parse("/send\n").unwrap().routes;
        let errors = compile(&Program {
            routes: missing,
            blocks: vec![],
        })
        .unwrap_err();
        assert!(errors.iter().any(|error| error.line == 1));
    }

    #[test]
    fn noncanonical_event_prefix_and_duplicate_routes_are_diagnostics() {
        let errors = parse("event:callback_query \"no\"").unwrap_err();
        assert!(errors
            .iter()
            .any(|error| error.message.contains("event: prefixes are removed")));
        let errors = parse("/start \"one\"\n/start \"two\"").unwrap_err();
        assert!(errors
            .iter()
            .any(|error| error.message.contains("duplicate route")));
    }

    #[test]
    fn foreign_language_blocks_and_route_targets_are_rejected() {
        let block = parse("@py bot requires httpx, requests {\nprint('ready')\n}\n").unwrap_err();
        assert!(block
            .iter()
            .any(|error| error.message.contains("foreign-language blocks")));
        assert!(!block
            .iter()
            .any(|error| error.message.contains("permission denied")));

        let route = parse("/start py:bot").unwrap_err();
        assert!(route
            .iter()
            .any(|error| error.message.contains("foreign-language route targets")));
    }

    #[test]
    fn host_language_routes_still_compile() {
        let program = parse("/start \"hello\"\ntext \"ping\"\n").unwrap();
        assert!(program.blocks.is_empty());
        assert!(compile_with_permissions(&program, &PermissionSet::default()).is_ok());
    }
}

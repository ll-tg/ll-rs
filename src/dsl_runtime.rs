use crate::action_progress::ActionProgressStore;
use crate::dsl::{self, Bridge, Bytecode, PermissionSet, Vm};
use crate::{run_config, Api, Bot, Config, Context, Error, Result, Store};
use serde_json::{Map, Value};
use std::{
    collections::{HashMap, VecDeque},
    fs,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Mutex,
};

struct NoBlockRuntime;
impl Bridge for NoBlockRuntime {
    fn call(
        &mut self,
        language: &str,
        name: &str,
        _input: &str,
    ) -> std::result::Result<String, String> {
        Err(format!(
            "native block execution is not available in ll-rs: {language}:{name}"
        ))
    }
}

pub fn is_dsl_source(_path: &Path, source: &str) -> bool {
    let first = source
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with("//"));
    let Some(first) = first else { return false };
    if first.starts_with('/') || first.starts_with('@') {
        return true;
    }
    if first.starts_with("event:") {
        return true;
    }
    if first == "text" || first.starts_with("text ") {
        return true;
    }
    const EVENTS: &[&str] = &[
        "message",
        "edited_message",
        "channel_post",
        "edited_channel_post",
        "business_message",
        "edited_business_message",
        "callback_query",
        "inline_query",
        "chosen_inline_result",
        "shipping_query",
        "pre_checkout_query",
        "my_chat_member",
        "chat_member",
        "chat_join_request",
        "poll",
        "poll_answer",
        "message_reaction",
        "message_reaction_count",
        "chat_boost",
        "removed_chat_boost",
        "business_connection",
        "purchased_paid_media",
        "deleted_business_messages",
        "guest_message",
        "widget_query",
        "shared_widget_query",
        "managed_bot",
        "subscription",
        "stopped_message_generation",
    ];
    EVENTS.iter().any(|name| {
        first == *name
            || first.starts_with(&format!("{name}:"))
            || first.starts_with(&format!("{name} \""))
    })
}

struct DslBot {
    api: Api,
    vm: Mutex<Vm<NoBlockRuntime>>,
    schema_types: HashMap<(String, String), Vec<String>>,
    action_progress: ActionProgressStore,
}
impl DslBot {
    fn new(
        token: String,
        code: Bytecode,
        schema_types: HashMap<(String, String), Vec<String>>,
        action_progress_path: PathBuf,
    ) -> Self {
        Self {
            api: Api::new(token),
            vm: Mutex::new(Vm {
                code,
                bridge: NoBlockRuntime,
                queue: VecDeque::new(),
            }),
            schema_types,
            action_progress: ActionProgressStore::new(action_progress_path),
        }
    }

    fn parameter_types(&self, method: &str, parameter: &str) -> Option<&[String]> {
        self.schema_types
            .get(&(method.to_owned(), parameter.to_owned()))
            .map(Vec::as_slice)
    }

    fn run_action(
        &self,
        encoded: &str,
        context: &Context<'_>,
        last_message_id: Option<&str>,
    ) -> Result<String> {
        let (method, mut body) = decode_action(encoded, &self.schema_types)?;
        for value in body.values_mut() {
            expand_json_placeholders(value, context, last_message_id)?;
        }
        let normalized = crate::normalize_telegram_request_body(&Value::Object(body).to_string())?;
        body = serde_json::from_str::<Value>(&normalized)?
            .as_object()
            .cloned()
            .ok_or_else(|| Error::Invalid("Telegram action body must be a JSON object".into()))?;
        if !body.contains_key("chat_id") && self.parameter_types(&method, "chat_id").is_some() {
            let chat = context.chat_id().ok_or_else(|| {
                Error::Invalid(format!("{method} requires chat_id but update has no chat"))
            })?;
            body.insert(
                "chat_id".into(),
                chat_id_value(self.parameter_types(&method, "chat_id"), &chat),
            );
        }
        if method == "sendMediaGroup" {
            let album = body
                .get_mut("media")
                .and_then(Value::as_array_mut)
                .map(|media| {
                    let mut files = Vec::new();
                    for (index, item) in media.iter_mut().enumerate() {
                        let Some(path) = item
                            .get("media")
                            .and_then(Value::as_str)
                            .and_then(local_file_value)
                            .map(str::to_owned)
                        else {
                            continue;
                        };
                        let field = format!("album_file_{index}");
                        item["media"] = Value::String(format!("attach://{field}"));
                        files.push((field, PathBuf::from(path)));
                    }
                    (Value::Array(media.clone()).to_string(), files)
                });
            if let Some((media, files)) = album.filter(|(_, files)| !files.is_empty()) {
                let fields: Vec<(String, String)> = body
                    .iter()
                    .filter(|(key, _)| key.as_str() != "media")
                    .map(|(key, value)| (key.clone(), form_value(value)))
                    .collect();
                let borrowed: Vec<(&str, &str)> = fields
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str()))
                    .collect();
                return self.api.upload_media_group_local(&borrowed, &media, &files);
            }
        }
        let upload = body.iter().find_map(|(key, value)| {
            let text = value.as_str()?;
            let is_input_file = self
                .parameter_types(&method, key)
                .is_some_and(|parameter_types| {
                    parameter_types.iter().any(|ty| ty.contains("InputFile"))
                });
            if !is_input_file && !text.starts_with("file(") {
                return None;
            }
            local_file_value(text).map(|path| (key.clone(), path.to_owned()))
        });
        if let Some((file_key, path)) = upload {
            let fields: Vec<(String, String)> = body
                .iter()
                .filter(|(key, _)| key.as_str() != file_key.as_str())
                .map(|(key, value)| (key.clone(), form_value(value)))
                .collect();
            let borrowed: Vec<(&str, &str)> = fields
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str()))
                .collect();
            return self.api.upload_local(&method, &borrowed, &file_key, path);
        }
        self.api.call(&method, &Value::Object(body).to_string())
    }

    fn execute(&self, output: &str, update: &[u8], store: &dyn Store) -> Result<()> {
        let context = Context::new(update, store, &self.api);
        if output.starts_with("@api|") {
            self.run_action(output, &context, None)?;
            return Ok(());
        }
        if let Some(batch) = output.strip_prefix("@batch|") {
            let actions = batch
                .split('|')
                .map(hex_decode)
                .collect::<Result<Vec<_>>>()?;
            let update_id = action_update_id(update)?;
            let fingerprint = action_batch_fingerprint(update, output);
            return self.action_progress.run(
                update_id,
                &fingerprint,
                &actions,
                |action, last_message_id| {
                    let response = self.run_action(action, &context, last_message_id)?;
                    Ok(response_message_id(&response))
                },
            );
        }
        let text = expand_template(output, &context, None)?;
        let chat_id = context
            .chat_id()
            .ok_or_else(|| Error::Invalid("inline reply needs an update with a chat_id".into()))?;
        let body = serde_json::json!({
            "chat_id": chat_id_value(self.parameter_types("sendMessage", "chat_id"), &chat_id),
            "text": text
        });
        self.api.call("sendMessage", &body.to_string())?;
        Ok(())
    }
}
impl Bot for DslBot {
    fn handle(&self, update: &[u8], store: &dyn Store) -> Result<()> {
        let input = route_input(update)?;
        let output = self
            .vm
            .lock()
            .map_err(|_| Error::Invalid("DSL VM lock poisoned".into()))?
            .dispatch(&input)
            .map_err(Error::Invalid)?;
        if let Some(output) = output {
            self.execute(&output, update, store)?;
        }
        Ok(())
    }
    fn on_ack(&self, update: &[u8]) -> Result<()> {
        let value: Value = serde_json::from_slice(update)?;
        if let Some(update_id) = value.get("update_id").and_then(Value::as_i64) {
            self.action_progress.ack(update_id)?;
        }
        Ok(())
    }
    fn configure(&mut self, config: &Config) -> Result<()> {
        self.api = if let Some(root) = &config.file_root {
            Api::new(config.telegram_token.clone())
                .with_file_root(root.clone())
                .with_request_interval(config.telegram_request_interval)
        } else {
            Api::new(config.telegram_token.clone())
                .with_request_interval(config.telegram_request_interval)
        };
        Ok(())
    }
}

fn action_update_id(update: &[u8]) -> Result<i64> {
    let value: Value = serde_json::from_slice(update)?;
    value
        .get("update_id")
        .and_then(Value::as_i64)
        .filter(|id| *id >= 0)
        .ok_or_else(|| Error::Invalid("action batch update has no valid update_id".into()))
}

fn action_batch_fingerprint(update: &[u8], output: &str) -> String {
    let mut context = ring::digest::Context::new(&ring::digest::SHA256);
    context.update(update);
    context.update(b"\0");
    context.update(output.as_bytes());
    context
        .finish()
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn response_message_id(response: &str) -> Option<String> {
    serde_json::from_str::<Value>(response)
        .ok()
        .and_then(|value| value.pointer("/result/message_id").cloned())
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string())
        })
}

fn action_progress_path(source_path: &Path, spool_path: &Path) -> Result<PathBuf> {
    let source = source_path.canonicalize()?;
    let source_digest =
        ring::digest::digest(&ring::digest::SHA256, source.to_string_lossy().as_bytes());
    let source_id: String = source_digest.as_ref()[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let spool = if spool_path.is_absolute() {
        spool_path.to_path_buf()
    } else {
        std::env::current_dir()?.join(spool_path)
    };
    let directory = spool
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(directory.join(format!("lazygram-action-progress-{source_id}.json")))
}

fn route_input(update: &[u8]) -> Result<String> {
    let value: Value = serde_json::from_slice(update)?;
    const EVENTS: &[&str] = &[
        "message",
        "edited_message",
        "channel_post",
        "edited_channel_post",
        "business_message",
        "edited_business_message",
        "callback_query",
        "inline_query",
        "chosen_inline_result",
        "shipping_query",
        "pre_checkout_query",
        "my_chat_member",
        "chat_member",
        "chat_join_request",
        "poll",
        "poll_answer",
        "message_reaction",
        "message_reaction_count",
        "chat_boost",
        "removed_chat_boost",
        "business_connection",
        "purchased_paid_media",
        "deleted_business_messages",
        "guest_message",
        "widget_query",
        "shared_widget_query",
        "managed_bot",
        "subscription",
        "stopped_message_generation",
    ];
    let Some((name, object)) = EVENTS
        .iter()
        .find_map(|name| value.get(*name).map(|object| (*name, object)))
    else {
        return Err(Error::Invalid(
            "telegram update has no routable event".into(),
        ));
    };
    let payload = if matches!(
        name,
        "message"
            | "edited_message"
            | "channel_post"
            | "edited_channel_post"
            | "business_message"
            | "edited_business_message"
    ) {
        object.get("text").and_then(scalar).unwrap_or_default()
    } else {
        [
            "data",
            "query",
            "id",
            "user_id",
            "chat_id",
            "invoice_payload",
        ]
        .iter()
        .find_map(|field| object.get(*field).and_then(scalar))
        .unwrap_or_default()
    };
    Ok(format!("event:{name}:{payload}"))
}

fn scalar(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}
fn chat_id_value(types: Option<&[String]>, chat: &str) -> Value {
    if types.is_some_and(|types| {
        types
            .iter()
            .any(|ty| ty.contains("Integer") && !ty.contains("String"))
    }) || chat.parse::<i64>().is_ok()
    {
        serde_json::from_str(chat).unwrap_or_else(|_| Value::String(chat.to_owned()))
    } else {
        Value::String(chat.to_owned())
    }
}

fn decode_action(
    encoded: &str,
    schema_types: &HashMap<(String, String), Vec<String>>,
) -> Result<(String, Map<String, Value>)> {
    let mut parts = encoded.split('|');
    if parts.next() != Some("@api") {
        return Err(Error::Invalid("malformed DSL API action".into()));
    }
    let method = parts
        .next()
        .ok_or_else(|| Error::Invalid("DSL API action lacks method".into()))?
        .to_owned();
    let mut body = Map::new();
    for entry in parts {
        let (key, hex) = entry
            .split_once('=')
            .ok_or_else(|| Error::Invalid("malformed DSL API parameter".into()))?;
        let value = hex_decode(hex)?;
        let parameter_types = schema_types
            .get(&(method.clone(), key.to_owned()))
            .map(Vec::as_slice)
            .unwrap_or_default();
        body.insert(key.to_owned(), parse_typed_value(&value, parameter_types)?);
    }
    Ok((method, body))
}
fn parse_typed_value(raw: &str, types: &[String]) -> Result<Value> {
    if raw.starts_with("file(\"") && raw.ends_with(')') {
        let path: String = serde_json::from_str(&raw[5..raw.len() - 1])
            .map_err(|e| Error::Invalid(format!("bad file path: {e}")))?;
        return Ok(Value::String(format!("file({path})")));
    }
    if raw.starts_with('{') || raw.starts_with('[') {
        let normalized = quote_bare_json_placeholders(raw);
        return serde_json::from_str(&normalized).map_err(Into::into);
    }
    let is_boolean = types.iter().any(|ty| ty.contains("Boolean"));
    let is_numeric = types
        .iter()
        .any(|ty| ty.contains("Integer") || ty.contains("Float") || ty.contains("Double"));
    if is_boolean && !types.iter().any(|ty| ty.contains("String")) {
        return serde_json::from_str(raw).map_err(Into::into);
    }
    if is_numeric && !types.iter().any(|ty| ty.contains("String")) {
        return serde_json::from_str(raw).map_err(Into::into);
    }
    if is_boolean && matches!(raw, "true" | "false") {
        return Ok(Value::Bool(raw == "true"));
    }
    Ok(Value::String(raw.to_owned()))
}

fn quote_bare_json_placeholders(raw: &str) -> String {
    let chars: Vec<char> = raw.chars().collect();
    let mut output = String::with_capacity(raw.len());
    let mut quoted = false;
    let mut escaped = false;
    let mut index = 0;
    while index < chars.len() {
        let ch = chars[index];
        if escaped {
            output.push(ch);
            escaped = false;
            index += 1;
            continue;
        }
        if quoted {
            output.push(ch);
            match ch {
                '\\' => escaped = true,
                '"' => quoted = false,
                _ => {}
            }
            index += 1;
            continue;
        }
        if ch == '"' {
            quoted = true;
            output.push(ch);
            index += 1;
            continue;
        }
        if ch == '{'
            && chars
                .get(index + 1)
                .is_some_and(|next| next.is_ascii_alphabetic() || *next == '_')
        {
            if let Some(relative_end) = chars[index + 1..].iter().position(|next| *next == '}') {
                let end = index + 1 + relative_end;
                let name = &chars[index + 1..end];
                if name
                    .iter()
                    .all(|part| part.is_ascii_alphanumeric() || *part == '_')
                {
                    output.push('"');
                    output.push('{');
                    output.extend(name.iter().copied());
                    output.push('}');
                    output.push('"');
                    index = end + 1;
                    continue;
                }
            }
        }
        output.push(ch);
        index += 1;
    }
    output
}

fn local_file_value(value: &str) -> Option<&str> {
    if value.starts_with("file(") && value.ends_with(')') {
        return Some(&value[5..value.len() - 1]);
    }
    if value.starts_with("./")
        || value.starts_with("../")
        || value.contains('/') && !value.contains("://")
    {
        Some(value)
    } else {
        None
    }
}
fn form_value(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        _ => value.to_string(),
    }
}
fn hex_decode(hex: &str) -> Result<String> {
    if !hex.len().is_multiple_of(2) {
        return Err(Error::Invalid("odd-length DSL action encoding".into()));
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(&hex[i..i + 2], 16)
                .map_err(|_| Error::Invalid("invalid DSL action encoding".into()))
        })
        .collect::<Result<Vec<_>>>()?;
    String::from_utf8(bytes).map_err(|e| Error::Invalid(format!("DSL action is not UTF-8: {e}")))
}
fn expand_json_placeholders(
    value: &mut Value,
    context: &Context<'_>,
    last_message_id: Option<&str>,
) -> Result<()> {
    match value {
        Value::String(s) => *s = expand_template(s, context, last_message_id)?,
        Value::Array(items) => {
            for item in items {
                expand_json_placeholders(item, context, last_message_id)?;
            }
        }
        Value::Object(items) => {
            for item in items.values_mut() {
                expand_json_placeholders(item, context, last_message_id)?;
            }
        }
        _ => {}
    }
    Ok(())
}
fn expand_template(
    template: &str,
    context: &Context<'_>,
    last_message_id: Option<&str>,
) -> Result<String> {
    let mut result = String::new();
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        result.push_str(&rest[..open]);
        let tail = &rest[open + 1..];
        let Some(close) = tail.find('}') else {
            result.push_str(&rest[open..]);
            return Ok(result);
        };
        let key = &tail[..close];
        // Keep DSL expansion aligned with Context::field, which supports
        // dotted, bracket, and JSON Pointer paths in addition to aliases.
        // Inserted values are appended directly and are not re-expanded.
        if key.is_empty() {
            result.push('{');
            rest = tail;
            continue;
        }
        if key == "last_message_id" {
            result.push_str(
                last_message_id
                    .ok_or_else(|| Error::Invalid("last_message_id is unavailable".into()))?,
            );
        } else {
            let value = context
                .field(key)
                .ok_or_else(|| Error::Invalid(format!("unavailable placeholder: {{{key}}}")))?;
            result.push_str(&value);
        }
        rest = &tail[close + 1..];
    }
    result.push_str(rest);
    Ok(result)
}

pub fn run(path: &Path, args: impl IntoIterator<Item = String>) -> ExitCode {
    let source = match fs::read_to_string(path) {
        Ok(source) => source,
        Err(error) => {
            eprintln!("cannot read DSL source {}: {error}", path.display());
            return ExitCode::from(1);
        }
    };
    let schema_bytes = match crate::fetch_schema() {
        Ok(bytes) => bytes,
        Err(error) => {
            eprintln!("schema fetch error: {error:?}");
            return ExitCode::from(1);
        }
    };
    let schema = match crate::SchemaIndex::parse(&schema_bytes) {
        Ok(schema) => schema,
        Err(error) => {
            eprintln!("schema error: {error:?}");
            return ExitCode::from(1);
        }
    };
    let program = match dsl::parse_with_schema(&source, &schema) {
        Ok(program) => program,
        Err(errors) => {
            for error in errors {
                eprintln!("{}:{}: {}", path.display(), error.line, error.message);
            }
            return ExitCode::from(2);
        }
    };
    let mut config_path = None;
    let mut check_config = false;
    let mut permissions = PermissionSet::default();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" => config_path = args.next(),
            "--check-config" => check_config = true,
            "--allow-block" => {
                let Some(capability) = args.next() else {
                    eprintln!("--allow-block requires language:name");
                    return ExitCode::from(2);
                };
                permissions = permissions.allow(&format!("block.{capability}"));
            }
            "--help" | "-h" => {
                eprintln!("lazygram [main.rs|bot.rs] [--config FILE] [--check-config] [--allow-block language:name]");
                return ExitCode::SUCCESS;
            }
            _ => {
                eprintln!("unknown option: {arg}");
                return ExitCode::from(2);
            }
        }
    }
    let code = match dsl::compile_with_permissions(&program, &permissions) {
        Ok(code) => code,
        Err(errors) => {
            for error in errors {
                eprintln!("{}:{}: {}", path.display(), error.line, error.message);
            }
            return ExitCode::from(2);
        }
    };
    let config = match config_path {
        Some(path) => Config::from_toml(path),
        None => Ok(Config::default()),
    };
    let config = match config {
        Ok(config) => config,
        Err(error) => {
            eprintln!("config error: {error:?}");
            return ExitCode::from(1);
        }
    };
    if let Err(error) = config
        .validate()
        .and_then(|_| crate::verify_mtls_files(&config.mtls))
    {
        eprintln!("invalid configuration: {error:?}");
        return ExitCode::from(1);
    }
    if check_config {
        println!(
            "DSL source and configuration are valid; routes={}, api_methods={}",
            program.routes.len(),
            dsl::api_method_count()
        );
        return ExitCode::SUCCESS;
    }
    if !program.blocks.is_empty() {
        for block in &program.blocks {
            eprintln!(
                "{}:{}: parsed and permission-checked {}:{} (requires: {}), but ll-rs does not yet host native block runtimes",
                path.display(), block.line, block.language, block.name,
                if block.dependencies.is_empty() { "none".to_owned() } else { block.dependencies.join(", ") }
            );
        }
        return ExitCode::from(2);
    }
    let schema_types = schema
        .method_fields
        .iter()
        .flat_map(|(method, fields)| {
            fields
                .iter()
                .map(move |field| ((method.clone(), field.name.clone()), field.types.clone()))
        })
        .collect();
    let progress_path = match action_progress_path(path, &config.spool_path) {
        Ok(path) => path,
        Err(error) => {
            eprintln!("configure action progress: {error:?}");
            return ExitCode::from(1);
        }
    };
    let bot = DslBot::new(
        config.telegram_token.clone(),
        code,
        schema_types,
        progress_path,
    );
    match run_config(config, bot) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("runtime error: {error:?}");
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestStore;
    impl Store for TestStore {
        fn get(&self, _: &str) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        fn put(&self, _: &str, _: &[u8]) -> Result<()> {
            Ok(())
        }
        fn delete(&self, _: &str) -> Result<()> {
            Ok(())
        }
        fn close(&self) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn dsl_content_detection_keeps_native_rust_and_catches_event_prefix_errors() {
        assert!(is_dsl_source(Path::new("main.rs"), "/start \"hi\""));
        assert!(is_dsl_source(
            Path::new("bot.rs"),
            "event:callback_query \"bad\""
        ));
        assert!(is_dsl_source(Path::new("main.rs"), "@py bot { print(1) }"));
        assert!(!is_dsl_source(
            Path::new("main.rs"),
            "fn bot(token: String) -> NativeBot { NativeBot::new(token) }"
        ));
    }

    #[test]
    fn json_object_placeholders_are_quoted_only_when_bare() {
        let raw = r#"{"message_id":{message_id},"caption":"id {message_id}"}"#;
        let value: Value = serde_json::from_str(&quote_bare_json_placeholders(raw)).unwrap();
        assert_eq!(value["message_id"], "{message_id}");
        assert_eq!(value["caption"], "id {message_id}");
    }

    #[test]
    fn route_input_rejects_updates_without_a_telegram_event() {
        assert!(matches!(
            route_input(br#"{"update_id":42}"#),
            Err(Error::Invalid(message)) if message.contains("no routable event")
        ));
    }

    #[test]
    fn placeholders_follow_reference_identifier_grammar() {
        let store = TestStore;
        let api = Api::new("token");
        let context = Context::new(
            br#"{"message":{"text":"hello","chat":{"title":"Room"},"entities":[{"type":"bot_command"}]}}"#,
            &store,
            &api,
        );
        assert_eq!(
            expand_template(
                "{text} {message.chat.title} {message.entities[0].type} {/message/chat/title}",
                &context,
                None,
            )
            .unwrap(),
            "hello Room bot_command Room"
        );
        assert!(matches!(
            expand_template("{missing_field}", &context, None),
            Err(Error::Invalid(message)) if message.contains("unavailable placeholder")
        ));
    }

    #[test]
    fn generic_event_route_payload_uses_only_reference_top_level_candidates() {
        assert_eq!(
            route_input(br#"{"poll_answer":{"option_ids":[7],"user":{"id":42}}}"#).unwrap(),
            "event:poll_answer:"
        );
        assert_eq!(
            route_input(br#"{"poll_answer":{"chat":{"id":42},"successful_payment":{"invoice_payload":"nested"}}}"#)
                .unwrap(),
            "event:poll_answer:"
        );
        assert_eq!(
            route_input(
                br#"{"poll_answer":{"query":"query-value","id":"id-value","option_ids":[7]}}"#
            )
            .unwrap(),
            "event:poll_answer:query-value"
        );
    }
}

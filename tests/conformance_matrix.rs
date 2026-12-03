use ll_rust::dsl::{self, Target};

/// This table is the executable inventory of the lazygram shortest-syntax surface.
/// Keep cases small and semantic: parser output is compared, not only acceptance.
const VALID_CASES: &[(&str, &str)] = &[
    ("inline command", "/start \"Hello\""),
    ("ordinary text", "text \"Echo: {text}\""),
    ("event", "shipping_query \"Shipping received\""),
    ("payload event", "callback_query \"Approved\" alert"),
    ("inline event", "inline_query []"),
    ("location positional order", "/location 16.8409 96.1735"),
    (
        "caption-first photo",
        "/photo \"Photo\" https://example.test/a.jpg",
    ),
    (
        "caption-first document",
        "/document \"Manual\" ./manual.pdf",
    ),
    ("poll options", "/poll \"Tea?\" [Yes, No]"),
    ("inline keyboard", "/send \"Choose\" [Yes:yes, No:no]"),
    ("modifiers any order", "/send \"Hello\" pin mute MARKDOWNV2"),
    ("reply shortcut", "/reply \"In reply\""),
    ("forward shortcut", "/forward"),
    ("copy shortcut", "/copy"),
    (
        "album",
        "/album [photo:https://example.test/a.jpg, video:BAACAg]",
    ),
    (
        "sequential media",
        "/welcome \"Welcome\" | photo:https://example.test/a.jpg \"A photo\"",
    ),
    (
        "json object",
        "/send \"Rich\" {\"reply_markup\":{\"remove_keyboard\":true}}",
    ),
    (
        "escaped multiline",
        "/say \"He said \\\"hello\\\"\\nagain\"",
    ),
    ("webhook", "/webhook https://example.test/hook"),
    ("delete webhook", "/off"),
];

const INVALID_CASES: &[(&str, &str)] = &[
    ("noncanonical event prefix", "event:callback_query \"no\""),
    ("duplicate route", "/start \"one\"\n/start \"two\""),
    ("foreign block", "@lua bot { print(\"no\") }"),
    ("foreign route target", "/start py:bot"),
    ("arrow syntax", "/start > \"no\""),
    ("named argument syntax", "/send(text=\"no\")"),
    (
        "media-first shortcut",
        "/photo https://example.test/a.jpg \"Photo\"",
    ),
    ("unknown route", "/not-a-real-route 1"),
    ("malformed keyboard", "/send \"x\" [label:callback"),
    ("unclosed quote", "/send \"x"),
    ("empty sequence item", "/start \"x\" | | photo:a"),
];

#[test]
fn shortest_syntax_inventory_accepts_all_valid_forms() {
    for (name, source) in VALID_CASES {
        let program = dsl::parse(source).unwrap_or_else(|errors| {
            panic!("valid shortest-syntax case {name:?} rejected: {errors:?}")
        });
        assert!(
            !program.routes.is_empty(),
            "case {name:?} produced no route"
        );
        assert!(
            dsl::compile(&program).is_ok(),
            "case {name:?} failed compilation"
        );
    }
}

#[test]
fn shortest_syntax_inventory_rejects_all_invalid_forms() {
    for (name, source) in INVALID_CASES {
        assert!(
            dsl::parse(source).is_err(),
            "invalid case {name:?} was accepted"
        );
    }
}

#[test]
fn every_bundled_canonical_api_route_has_a_parseable_shortest_form() {
    let routes = dsl::canonical_api_route_catalog();
    assert_eq!(
        routes.len(),
        192,
        "authoritative bundled route count changed"
    );
    for (route, method) in routes {
        let source = format!("/{route}");
        let program = dsl::parse(&source)
            .unwrap_or_else(|errors| panic!("route /{route} ({method}) did not parse: {errors:?}"));
        assert_eq!(program.routes.len(), 1);
        match &program.routes[0].target {
            Target::Api { method: actual, .. } => assert_eq!(actual, method),
            Target::Inline(_) | Target::Batch(_) | Target::Block { .. } => {
                panic!("route /{route} ({method}) was not represented as an API action")
            }
        }
    }
}

#[test]
fn modifiers_are_semantically_order_independent() {
    let first = dsl::parse("/send \"Hello\" mute HTML pin").unwrap();
    let second = dsl::parse("/send \"Hello\" pin HTML mute").unwrap();
    let normalize = |target: &Target| match target {
        Target::Batch(actions) => actions
            .iter()
            .map(|(method, params)| {
                let mut params = params.clone();
                params.sort();
                (method.clone(), params)
            })
            .collect::<Vec<_>>(),
        _ => panic!("modifier forms should produce a send-and-pin batch"),
    };
    assert_eq!(
        normalize(&first.routes[0].target),
        normalize(&second.routes[0].target)
    );
}

#[test]
fn media_caption_and_sequence_forms_have_distinct_authoritative_semantics() {
    let photo = dsl::parse("/photo \"Caption\" https://example.test/a.jpg").unwrap();
    let Target::Api { method, params } = &photo.routes[0].target else {
        panic!("photo shortcut did not become an API action")
    };
    assert_eq!(method, "sendPhoto");
    assert!(params.contains(&("caption".into(), "Caption".into())));
    assert!(params.contains(&("photo".into(), "https://example.test/a.jpg".into())));

    let sequence =
        dsl::parse("/start \"Welcome\" | photo:https://example.test/a.jpg \"A photo\"").unwrap();
    let Target::Batch(actions) = &sequence.routes[0].target else {
        panic!("sequence did not become a batch")
    };
    assert_eq!(actions.len(), 2);
    assert_eq!(actions[0].0, "sendMessage");
    assert_eq!(actions[1].0, "sendPhoto");
}

#[test]
fn send_json_entities_array_is_not_mistaken_for_keyboard_shorthand() {
    let program = dsl::parse(r#"/send "Hello" [{"type":"bold","offset":0,"length":5}]"#).unwrap();
    let Target::Api { method, params } = &program.routes[0].target else {
        panic!("send entities did not become an API action")
    };
    assert_eq!(method, "sendMessage");
    assert!(params.contains(&(
        "entities".into(),
        r#"[{"type":"bold","offset":0,"length":5}]"#.into()
    )));
}

#[test]
fn runtime_schema_route_generation_remains_collision_safe() {
    let schema = ll_rust::SchemaIndex::parse(
        br#"{"version":"matrix","methods":{
            "sendMessage":{"name":"sendMessage","fields":[]},
            "getNewThing":{"name":"getNewThing","fields":[]},
            "getNewFeatureThing":{"name":"getNewFeatureThing","fields":[]},
            "answerCallbackQuery":{"name":"answerCallbackQuery","fields":[]}
        }}"#,
    )
    .unwrap();
    let routes = dsl::api_route_catalog_from_schema(&schema);
    assert!(routes.contains(&("send".into(), "sendMessage".into())));
    assert!(routes.contains(&("new-thing".into(), "getNewThing".into())));
    assert!(routes.contains(&("new-feature-thing".into(), "getNewFeatureThing".into())));
    assert!(!routes
        .iter()
        .any(|(_, method)| method == "answerCallbackQuery"));
}

use super::*;

fn evaluate(source: &str, events: &[(i64, Value)]) -> Vec<Value> {
    let query = Query::parse(source, 10000).unwrap();
    let mut results = Results::default();
    for (index, (timestamp, message)) in events.iter().enumerate() {
        query.consider(
            Row {
                id: index as i64 + 1,
                stream_id: "stream-id".into(),
                timestamp: *timestamp,
                ingested: *timestamp,
                message: message.to_string(),
                group: "group".into(),
                stream: "stream".into(),
                account: "000000000000".into(),
            },
            &mut results,
        );
    }
    results
        .rows()
        .into_iter()
        .map(|row| {
            Value::Object(
                row.into_iter()
                    .map(|cell| {
                        (
                            cell["field"].as_str().unwrap().into(),
                            cell["value"].clone(),
                        )
                    })
                    .collect(),
            )
        })
        .collect()
}

#[test]
fn presence_and_like_keep_missing_null_empty_and_case_distinct() {
    let events = [
        (1, json!({"id":"a","nested":{"text":"ERROR timeout"}})),
        (2, json!({"id":"b","nested":{"text":"warn"}})),
        (3, json!({"id":"c","nested":{"text":""}})),
        (4, json!({"id":"d","nested":{"text":null}})),
        (5, json!({"id":"e"})),
    ];
    for (predicate, ids) in [
        ("ispresent(nested.text)", vec!["a", "b", "c"]),
        ("nested.text like /ERROR|WARN/", vec!["a"]),
        ("nested.text like /(?i)ERROR|WARN/", vec!["a", "b"]),
        ("nested.text not like /ERROR|WARN/", vec!["b", "c"]),
        ("nested.text like 'time'", vec!["a"]),
        ("nested.text NOT LIKE 'time'", vec!["b", "c"]),
        ("(nested.text like /or|ERROR/ or id='b')", vec!["a", "b"]),
        (
            "ispresent(nested.text) | filter nested.text not like ''",
            vec![],
        ),
    ] {
        let rows = evaluate(&format!("fields id | filter {predicate}"), &events);
        assert_eq!(
            rows.iter()
                .map(|r| r["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ids,
            "{predicate}"
        );
    }
}

#[test]
fn regex_delimiters_preserve_alternation_slashes_and_backslashes() {
    let events = [
        (1, json!({"id":"slash", "text":"a/b"})),
        (2, json!({"id":"backslash", "text":"trailing\\"})),
        (3, json!({"id":"words", "text":"one or two|three"})),
    ];
    for (predicate, expected) in [
        (r"text like /a\/b/", "slash"),
        (r"text like /\\$/", "backslash"),
        (r"text like /one or two\|three/", "words"),
    ] {
        let rows = evaluate(
            &format!("fields id | filter {predicate} | limit 1"),
            &events,
        );
        assert_eq!(rows[0]["id"], expected);
    }
    for predicate in [
        "ispresent()",
        "ispresent(text) and id='a'",
        "text like /a/ and id='b'",
        "text like /a/ extra",
        "text like /a",
        "text like /[/",
        "text like /(?=a)/",
        "text not /a/",
        "text like unquoted",
        "text like /a/ or",
        "ispresent(text, id)",
    ] {
        assert!(
            Query::parse(&format!("filter {predicate}"), 10).is_err(),
            "{predicate}"
        );
    }
}

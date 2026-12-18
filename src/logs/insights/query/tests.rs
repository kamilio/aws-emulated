use super::*;

fn evaluate(source: &str, events: &[(i64, Value)]) -> Vec<Value> {
    evaluate_with_count(source, events, 10000).0
}
fn evaluate_with_count(source: &str, events: &[(i64, Value)], limit: usize) -> (Vec<Value>, usize) {
    let query = Query::parse(source, limit).unwrap();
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
                entity: Default::default(),
            },
            &mut results,
        );
    }
    let (rows, matched) = results.rows(&query);
    (
        rows.into_iter()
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
            .collect(),
        matched,
    )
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

#[test]
fn stats_counts_all_filtered_events_even_when_output_is_limited() {
    let mut events = Vec::new();
    for kind in ["many", "few", "tied"] {
        for i in 0..if kind == "many" { 12 } else { 2 } {
            events.push((
                i,
                json!({"kind":kind, "request":i, "reason":format!("reason-{i}")}),
            ));
        }
    }
    events.push((20, json!({"kind":"excluded"})));
    let (rows, matched) = evaluate_with_count(
        "fields @message | filter kind not like 'excluded' | stats count(*) as total, countDistinct(request) as unique, latest(reason) as last by kind | sort total desc | limit 1",
        &events,
        10000,
    );
    assert_eq!(matched, 16);
    assert_eq!(
        rows,
        vec![json!({"kind":"many", "total":"12", "unique":"12", "last":"reason-11"})]
    );
    let (rows, matched) =
        evaluate_with_count("stats count() by kind | sort count() asc", &events[..16], 2);
    assert_eq!(matched, 16);
    assert_eq!(
        rows,
        vec![
            json!({"count()":"2","kind":"few"}),
            json!({"count()":"2","kind":"tied"})
        ]
    );
    let (rows, matched) = evaluate_with_count("stats count(*) | limit 0", &events, 10000);
    assert!(rows.is_empty());
    assert_eq!(matched, 17);
}

#[test]
fn stats_count_latest_and_grouping_preserve_null_and_encounter_semantics() {
    let events = [
        (10, json!({"kind":"", "value":"old"})),
        (30, json!({"value":null})),
        (20, json!({"kind":null,"value":"first tie"})),
        (20, json!({"value":"last tie"})),
        (15, json!({"kind":"","value":""})),
        (1, json!({"kind":"","value":"out of order"})),
    ];
    assert_eq!(
        evaluate(
            "stats count() as total, count(value) as present, count_distinct(value) as unique, latest(value) as last by kind",
            &events
        ),
        vec![
            json!({"kind":"", "total":"3", "present":"3", "unique":"3", "last":""}),
            json!({"kind":"", "total":"3", "present":"2", "unique":"2", "last":"last tie"}),
        ]
    );
    assert_eq!(
        evaluate("stats count(), count(*), count(value), latest(value)", &[]),
        vec![json!({"count()":"0", "count(*)":"0", "count(value)":"0", "latest(value)":""})]
    );
    assert!(evaluate("stats count(*) by kind", &[]).is_empty());
    assert_eq!(
        evaluate(
            "filter value='absent' | stats count_distinct(value)",
            &events
        ),
        vec![json!({"count_distinct(value)":"0"})]
    );
    // Distinct strings are exact, and latest output sorts lexically even for numeric-looking values.
    let events = [
        (1, json!({"kind":"a", "value":"02"})),
        (2, json!({"kind":"a","value":2})),
        (3, json!({"kind":"b","value":"10"})),
    ];
    assert_eq!(
        evaluate(
            "stats latest(value) as last, count_distinct(value) as unique by kind | sort last",
            &events
        ),
        vec![
            json!({"kind":"b", "last":"10", "unique":"1"}),
            json!({"kind":"a", "last":"2", "unique":"2"}),
        ]
    );
}

#[test]
fn stats_bins_floor_timestamps_and_cap_each_unit() {
    let events = [
        (3_600_001, json!({"event":{"reason":"timeout"}})),
        (3_601_000, json!({"event":{"reason":"failure"}})),
        (7_200_000, json!({"event":{"reason":"timeout"}})),
    ];
    for whitespace in [" ", "\n", "\t"] {
        let (rows, matched) = evaluate_with_count(
            &format!(
                "stats count(*) as total, latest(event.reason) as last{whitespace}BY bin(1h) | sort bin(1h) asc"
            ),
            &events,
            10000,
        );
        assert_eq!(matched, 3);
        assert_eq!(
            rows,
            vec![
                json!({"total":"2", "last":"failure", "bin(1h)":"1970-01-01 01:00:00.000"}),
                json!({"total":"1", "last":"timeout", "bin(1h)":"1970-01-01 02:00:00.000"})
            ]
        );
    }
    for (bin, millis) in [
        ("bin(2000ms)", 1000),
        ("bin(90s)", 60_000),
        ("bin(90m)", 3_600_000),
        ("bin(90h)", 86_400_000),
    ] {
        let events = [
            (millis - 1, json!({})),
            (millis, json!({})),
            (millis + 1, json!({})),
        ];
        let rows = evaluate(&format!("stats count(*) by {bin}"), &events);
        assert_eq!(rows.len(), 2, "{bin}");
        assert_eq!(rows[0][bin], "1970-01-01 00:00:00.000");
        assert_eq!(rows[0]["count(*)"], "1");
        assert_eq!(rows[1]["count(*)"], "2");
    }
    let rows = evaluate("stats count(*) by bin(1s)", &[(-1, json!({}))]);
    assert_eq!(rows[0]["bin(1s)"], "1969-12-31 23:59:59.000");
}

#[test]
fn stats_sums_numeric_values() {
    let events = [(1, json!({"value": 3})), (2, json!({"value": 1.5}))];
    assert_eq!(evaluate("stats sum(value) as total", &events), vec![json!({"total":"4.5"})]);
}

#[test]
fn stats_rejects_unsupported_aggregates_collisions_and_stage_orders() {
    for source in [
        "stats",
        "stats sum(*)",
        "stats latest(*)",
        "stats count_distinct()",
        "stats count(*) by",
        "stats count(*) by bin(0s)",
        "stats count(*) by bin(1d)",
        "stats count(*) by bin(999999999999999999999s)",
        "stats count(*) as kind by kind",
        "stats count() as n, latest(value) as n",
        "stats count(*) by kind, kind",
        "stats count(*) | stats count(*)",
        "stats count(*) | fields kind",
        "stats count(*) | filter n=1",
        "stats count(*) | dedup kind",
        "sort kind | stats count(*)",
        "limit 1 | stats count(*)",
        "dedup kind | stats count(*)",
        "stats count(*) by kind + 1",
        "stats count() as a.b",
        "stats count(*) | sort bin(1h)",
        "stats count(*) | sort count(*) sideways",
    ] {
        assert!(Query::parse(source, 10000).is_err(), "{source}");
    }
}

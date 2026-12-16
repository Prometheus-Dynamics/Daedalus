//! What a command prints. Every command's result is one JSON object with a fixed shape. With
//! `--json` it is printed as it is, inside an envelope. Without, the same object is printed as
//! indented `key: value` lines. The JSON of each value is the client library's (`daedalus_client::json`);
//! this file adds the envelope and the text form only.

use daedalus_client::json::diagnostics;
use daedalus_client::protocol::ServiceError;
use serde_json::{Map, Value, json};

pub(crate) fn service_error(error: &ServiceError) -> Value {
    json!({
        "kind": "daemon",
        "code": error.code.name(),
        "message": error.message,
        "diagnostics": diagnostics(&error.diagnostics),
    })
}

/// The envelope of a result that succeeded.
pub fn success(command: &str, result: Value) -> Value {
    json!({ "ok": true, "command": command, "result": result })
}

/// The envelope of a failure. `kind` is `daemon`, `connect` or `usage`.
pub fn failure(command: &str, error: Value) -> Value {
    json!({ "ok": false, "command": command, "error": error })
}

fn scalar_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn text_into(out: &mut String, key: &str, value: &Value, depth: usize) {
    let pad = "  ".repeat(depth);
    // A telemetry reply that left metric rows out says so in words, and says nothing when none
    // were left out. The JSON form keeps the count as a field.
    if key == "metrics_omitted" {
        if let Some(count) = value.as_u64().filter(|count| *count > 0) {
            out.push_str(&format!(
                "{pad}{count} metric rows omitted: the reply limit\n"
            ));
        }
        return;
    }
    // A plan's concerns, one line each: the rule, whether the planner could avoid it, and why.
    if let ("concerns", Value::Array(items)) = (key, value) {
        out.push_str(&format!("{pad}concerns:\n"));
        for item in items {
            let avoidable = match item["avoidable"].as_bool() {
                Some(true) => "avoidable",
                Some(false) => "not avoidable",
                None => "avoidable unknown",
            };
            out.push_str(&format!(
                "{pad}  - {}, {avoidable}: {}\n",
                scalar_text(&item["rule"]),
                scalar_text(&item["why"]),
            ));
        }
        return;
    }
    match value {
        Value::Object(fields) if fields.is_empty() => out.push_str(&format!("{pad}{key}: {{}}\n")),
        Value::Object(fields) => {
            out.push_str(&format!("{pad}{key}:\n"));
            object_into(out, fields, depth + 1);
        }
        Value::Array(items) if items.is_empty() => out.push_str(&format!("{pad}{key}: []\n")),
        Value::Array(items)
            if items
                .iter()
                .all(|item| !item.is_object() && !item.is_array()) =>
        {
            let items: Vec<String> = items.iter().map(scalar_text).collect();
            out.push_str(&format!("{pad}{key}: {}\n", items.join(", ")));
        }
        Value::Array(items) => {
            out.push_str(&format!("{pad}{key}:\n"));
            for item in items {
                match item {
                    Value::Object(fields) => {
                        let mut block = String::new();
                        object_into(&mut block, fields, depth + 2);
                        // The first line of each item carries the list marker.
                        let marker = format!("{}- ", "  ".repeat(depth + 1));
                        let body = block.trim_start_matches(' ');
                        out.push_str(&marker);
                        out.push_str(body);
                    }
                    other => out.push_str(&format!("{}- {}\n", "  ".repeat(depth + 1), other)),
                }
            }
        }
        scalar => out.push_str(&format!("{pad}{key}: {}\n", scalar_text(scalar))),
    }
}

fn object_into(out: &mut String, fields: &Map<String, Value>, depth: usize) {
    for (key, value) in fields {
        text_into(out, key, value, depth);
    }
}

/// A result as text: one `key: value` line per field, nested ones indented.
pub fn text(result: &Value) -> String {
    let mut out = String::new();
    match result {
        Value::Object(fields) if fields.is_empty() => out.push_str("ok\n"),
        Value::Object(fields) => object_into(&mut out, fields, 0),
        other => out.push_str(&format!("{}\n", scalar_text(other))),
    }
    out
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{success, text};

    #[test]
    fn telemetry_text_says_how_many_metric_rows_the_reply_left_out_and_nothing_when_none() {
        let left_out = json!({ "run": 1, "metrics": [], "metrics_omitted": 3 });
        assert!(text(&left_out).contains("3 metric rows omitted: the reply limit\n"));
        let none = json!({ "run": 1, "metrics": [], "metrics_omitted": 0 });
        assert!(!text(&none).contains("omitted"));
    }

    #[test]
    fn a_plans_concerns_print_one_line_each_and_nothing_when_there_are_none() {
        let concern = json!({
            "rule": "round_trip",
            "avoidable": null,
            "why": "the value goes t.host to g.dev to t.host through planner transfers",
        });
        let plan = json!({ "explain": { "edges": [], "concerns": [concern] } });
        let shown = text(&plan);
        assert!(shown.contains(
            "  concerns:\n    - round_trip, avoidable unknown: the value goes t.host to g.dev to t.host through planner transfers\n"
        ), "{shown}");
        assert!(!text(&json!({ "explain": { "edges": [] } })).contains("concerns"));
    }

    #[test]
    fn the_json_form_keeps_the_omitted_count_as_a_field() {
        let envelope = success("inspect", json!({ "metrics_omitted": 3 }));
        assert_eq!(envelope["result"]["metrics_omitted"], 3);
    }
}

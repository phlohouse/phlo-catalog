//! Store-independent merge of a technical asset push into what the catalogue holds.
//!
//! Both stores call [`plan_upsert`] so they agree on three rules:
//! - a field the push leaves out keeps its stored value (a push never wipes
//!   what another producer recorded, and `columns` absent means "unknown");
//! - a push that changes nothing writes nothing, so re-materializing an
//!   unchanged asset adds no history;
//! - the `Change` record says what changed, column by column.

use serde::Serialize;
use serde_json::{json, Map, Value};

use crate::models::{AssetKind, AssetUpsertedPayload, ColumnUpsert};

/// Technical fields of a stored asset.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AssetFields {
    pub kind: AssetKind,
    pub name: String,
    pub namespace: String,
    pub engine: String,
    pub store: String,
    pub description: Option<String>,
    pub schema_version: Option<String>,
    pub metadata: Value,
}

/// Technical fields of a stored, live column.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ColumnFields {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub ordinal_position: i32,
    pub description: Option<String>,
    pub tags: Vec<String>,
    pub classification: Option<String>,
    pub masked_by: Option<String>,
}

/// What the store holds for an asset before the push.
pub struct Existing {
    pub fields: AssetFields,
    /// Live (not soft-deleted) columns.
    pub columns: Vec<ColumnFields>,
    pub deleted: bool,
}

/// What a store must write for one push.
pub struct UpsertPlan {
    pub fields: AssetFields,
    /// `None` leaves the column list as it is.
    pub columns: Option<Vec<ColumnFields>>,
    /// `created`, `restored` or `upserted`; `None` means the push changed nothing.
    pub action: Option<&'static str>,
    pub before: Option<Value>,
    pub after: Option<Value>,
}

pub fn column_fields(columns: &[ColumnUpsert]) -> Vec<ColumnFields> {
    columns
        .iter()
        .enumerate()
        .map(|(idx, c)| ColumnFields {
            name: c.name.clone(),
            data_type: c.data_type.clone(),
            nullable: c.nullable,
            ordinal_position: if c.ordinal_position == 0 {
                idx as i32
            } else {
                c.ordinal_position
            },
            description: c.description.clone(),
            tags: c.tags.clone(),
            classification: c.classification.clone(),
            masked_by: c.masked_by.clone(),
        })
        .collect()
}

fn normalize_metadata(value: &Value) -> Value {
    if value.is_null() {
        json!({})
    } else {
        value.clone()
    }
}

pub fn plan_upsert(existing: Option<&Existing>, payload: &AssetUpsertedPayload) -> UpsertPlan {
    let prior = existing.map(|e| &e.fields);
    let pick = |incoming: &Option<String>, stored: Option<&String>| -> String {
        incoming
            .clone()
            .or_else(|| stored.cloned())
            .unwrap_or_default()
    };
    let fields = AssetFields {
        kind: payload.kind,
        name: payload.name.clone(),
        namespace: pick(&payload.namespace, prior.map(|p| &p.namespace)),
        engine: pick(&payload.engine, prior.map(|p| &p.engine)),
        store: pick(&payload.store, prior.map(|p| &p.store)),
        description: match &payload.description {
            Some(v) => v.clone(),
            None => prior.and_then(|p| p.description.clone()),
        },
        schema_version: match &payload.schema_version {
            Some(v) => v.clone(),
            None => prior.and_then(|p| p.schema_version.clone()),
        },
        metadata: match &payload.metadata {
            Some(v) => normalize_metadata(v),
            None => prior
                .map(|p| p.metadata.clone())
                .unwrap_or_else(|| json!({})),
        },
    };
    let columns = payload.columns.as_deref().map(column_fields);

    let Some(existing) = existing else {
        let after = json!({
            "urn": payload.urn,
            "kind": fields.kind,
            "schema_version": fields.schema_version,
            "column_count": columns.as_ref().map(Vec::len).unwrap_or(0),
        });
        return UpsertPlan {
            fields,
            columns,
            action: Some("created"),
            before: None,
            after: Some(after),
        };
    };

    let (field_before, field_after) = diff_fields(&existing.fields, &fields);
    let column_diff = columns
        .as_ref()
        .map(|incoming| diff_columns(&existing.columns, incoming))
        .filter(|d| !d.is_empty());

    let changed = !field_after.is_empty() || column_diff.is_some();
    let action = if existing.deleted {
        Some("restored")
    } else if changed {
        Some("upserted")
    } else {
        None
    };
    if action.is_none() {
        return UpsertPlan {
            fields,
            columns,
            action: None,
            before: None,
            after: None,
        };
    }

    let mut after = field_after;
    if let Some(diff) = column_diff {
        after.insert("columns".to_string(), Value::Object(diff));
    }
    UpsertPlan {
        fields,
        columns,
        action,
        before: Some(Value::Object(field_before)),
        after: Some(Value::Object(after)),
    }
}

fn diff_fields(
    before: &AssetFields,
    after: &AssetFields,
) -> (Map<String, Value>, Map<String, Value>) {
    let b = serde_json::to_value(before).unwrap_or_default();
    let a = serde_json::to_value(after).unwrap_or_default();
    let mut out_before = Map::new();
    let mut out_after = Map::new();
    if let (Value::Object(b), Value::Object(a)) = (b, a) {
        for (key, after_value) in a {
            let before_value = b.get(&key).cloned().unwrap_or(Value::Null);
            if before_value != after_value {
                out_before.insert(key.clone(), before_value);
                out_after.insert(key, after_value);
            }
        }
    }
    (out_before, out_after)
}

fn diff_columns(before: &[ColumnFields], after: &[ColumnFields]) -> Map<String, Value> {
    let mut added = Vec::new();
    let mut changed = Vec::new();
    for col in after {
        match before.iter().find(|b| b.name == col.name) {
            None => added.push(json!({ "name": col.name, "data_type": col.data_type })),
            Some(prev) if prev != col => {
                let (b, a) = diff_column(prev, col);
                changed.push(json!({ "name": col.name, "before": b, "after": a }));
            }
            Some(_) => {}
        }
    }
    let dropped: Vec<Value> = before
        .iter()
        .filter(|b| !after.iter().any(|a| a.name == b.name))
        .map(|b| json!({ "name": b.name, "data_type": b.data_type }))
        .collect();

    let mut out = Map::new();
    if !added.is_empty() {
        out.insert("added".to_string(), Value::Array(added));
    }
    if !dropped.is_empty() {
        out.insert("dropped".to_string(), Value::Array(dropped));
    }
    if !changed.is_empty() {
        out.insert("changed".to_string(), Value::Array(changed));
    }
    out
}

fn diff_column(before: &ColumnFields, after: &ColumnFields) -> (Value, Value) {
    let b = serde_json::to_value(before).unwrap_or_default();
    let a = serde_json::to_value(after).unwrap_or_default();
    let mut out_b = Map::new();
    let mut out_a = Map::new();
    if let (Value::Object(b), Value::Object(a)) = (b, a) {
        for (key, av) in a {
            let bv = b.get(&key).cloned().unwrap_or(Value::Null);
            if bv != av {
                out_b.insert(key.clone(), bv);
                out_a.insert(key, av);
            }
        }
    }
    (Value::Object(out_b), Value::Object(out_a))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, ty: &str) -> ColumnUpsert {
        ColumnUpsert {
            name: name.into(),
            data_type: ty.into(),
            nullable: true,
            ordinal_position: 0,
            description: None,
            tags: vec![],
            classification: None,
            masked_by: None,
        }
    }

    fn payload(columns: Option<Vec<ColumnUpsert>>) -> AssetUpsertedPayload {
        AssetUpsertedPayload {
            urn: "phlo:p:s.t".into(),
            kind: AssetKind::Table,
            name: "t".into(),
            engine: Some("dlt".into()),
            description: Some(Some("tech".into())),
            columns,
            ..Default::default()
        }
    }

    fn existing_from(plan: UpsertPlan) -> Existing {
        Existing {
            fields: plan.fields,
            columns: plan.columns.unwrap_or_default(),
            deleted: false,
        }
    }

    #[test]
    fn identical_push_changes_nothing() {
        let first = plan_upsert(None, &payload(Some(vec![col("a", "int")])));
        assert_eq!(first.action, Some("created"));
        let existing = existing_from(first);
        let again = plan_upsert(Some(&existing), &payload(Some(vec![col("a", "int")])));
        assert_eq!(again.action, None);
    }

    #[test]
    fn absent_fields_keep_stored_values() {
        let existing = existing_from(plan_upsert(None, &payload(Some(vec![col("a", "int")]))));
        let partial = AssetUpsertedPayload {
            urn: "phlo:p:s.t".into(),
            kind: AssetKind::Table,
            name: "t".into(),
            ..Default::default()
        };
        let plan = plan_upsert(Some(&existing), &partial);
        assert_eq!(plan.action, None);
        assert!(plan.columns.is_none());
        assert_eq!(plan.fields.engine, "dlt");
        assert_eq!(plan.fields.description.as_deref(), Some("tech"));
    }

    #[test]
    fn explicit_null_clears_description() {
        let existing = existing_from(plan_upsert(None, &payload(None)));
        let mut p = payload(None);
        p.description = Some(None);
        let plan = plan_upsert(Some(&existing), &p);
        assert_eq!(plan.fields.description, None);
        assert_eq!(plan.action, Some("upserted"));
    }

    #[test]
    fn column_diff_names_added_dropped_and_changed() {
        let existing = existing_from(plan_upsert(
            None,
            &payload(Some(vec![col("a", "int"), col("b", "text")])),
        ));
        let plan = plan_upsert(
            Some(&existing),
            &payload(Some(vec![col("a", "bigint"), col("c", "text")])),
        );
        let after = plan.after.unwrap();
        assert_eq!(after["columns"]["added"][0]["name"], "c");
        assert_eq!(after["columns"]["dropped"][0]["name"], "b");
        assert_eq!(after["columns"]["changed"][0]["name"], "a");
        assert_eq!(
            after["columns"]["changed"][0]["after"]["data_type"],
            "bigint"
        );
    }

    #[test]
    fn restore_is_always_a_change() {
        let mut existing = existing_from(plan_upsert(None, &payload(None)));
        existing.deleted = true;
        let plan = plan_upsert(Some(&existing), &payload(None));
        assert_eq!(plan.action, Some("restored"));
    }
}

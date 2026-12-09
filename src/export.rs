//! Interop exporters: OpenMetadata, DataHub MCPs, and human-metadata YAML.

use std::collections::{BTreeMap, HashMap};

use chrono::Utc;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::models::{
    AssetDetail, CatalogYamlExport, ExportAssetYaml, ExportOwnerYaml, LineageEdge, OwnerRole,
    PrincipalType, Tag, Term,
};

/// Build an OpenMetadata-compatible export bundle for organizations running OpenMetadata.
pub fn build_openmetadata_export(
    assets: &[AssetDetail],
    tags: &[Tag],
    terms: &[Term],
    lineage: &[LineageEdge],
) -> Value {
    let om_tags: Vec<Value> = tags
        .iter()
        .map(|t| {
            json!({
                "name": t.name,
                "classification": if t.category.is_empty() { "phlo" } else { &t.category },
                "description": t.description.as_deref().unwrap_or(""),
            })
        })
        .collect();

    let term_names: HashMap<Uuid, &str> = terms.iter().map(|t| (t.id, t.name.as_str())).collect();
    let om_terms: Vec<Value> = terms
        .iter()
        .map(|t| {
            let related: Vec<&str> = t
                .related_term_ids
                .iter()
                .filter_map(|rid| term_names.get(rid).copied())
                .collect();
            json!({
                "name": t.name,
                "fullyQualifiedName": format!("phlo.{}", t.name),
                "description": t.definition,
                "synonyms": t.synonyms,
                "relatedTerms": related,
            })
        })
        .collect();

    let om_tables: Vec<Value> = assets
        .iter()
        .map(|a| {
            let cols: Vec<Value> = a
                .columns
                .iter()
                .map(|c| {
                    let mut col_tags: Vec<Value> = c
                        .tags
                        .iter()
                        .map(|t| json!({ "tagFQN": format!("phlo.{t}"), "source": "Classification" }))
                        .collect();
                    if let Some(cls) = &c.classification {
                        col_tags.push(json!({
                            "tagFQN": format!("PII.{cls}"),
                            "source": "Classification"
                        }));
                    }
                    json!({
                        "name": c.name,
                        "dataType": c.data_type.to_uppercase(),
                        "dataTypeDisplay": c.data_type,
                        "description": c.description.as_deref().unwrap_or(""),
                        "constraint": if c.nullable { "NULL" } else { "NOT_NULL" },
                        "tags": col_tags,
                    })
                })
                .collect();

            let owners: Vec<Value> = a
                .owners
                .iter()
                .map(|o| {
                    json!({
                        "name": o.principal,
                        "type": match o.principal_type {
                            PrincipalType::User => "user",
                            PrincipalType::Group => "team",
                        }
                    })
                })
                .collect();

            let mut entity_tags: Vec<Value> = a
                .tags
                .iter()
                .map(|t| json!({ "tagFQN": format!("phlo.{}", t.name), "source": "Classification" }))
                .collect();
            for tm in &a.terms {
                entity_tags.push(json!({
                    "tagFQN": format!("phlo.{}", tm.name),
                    "source": "Glossary"
                }));
            }

            json!({
                "id": a.id,
                "name": a.name,
                "fullyQualifiedName": a.urn,
                "tableType": a.kind.as_str(),
                "description": a.description.as_deref().unwrap_or(""),
                "columns": cols,
                "owners": owners,
                "tags": entity_tags,
            })
        })
        .collect();

    let om_lineage: Vec<Value> = lineage
        .iter()
        .map(|e| {
            let col_lineage: Vec<Value> = e
                .column_map
                .as_ref()
                .map(|m| {
                    m.iter()
                        .map(|(to_col, from_cols)| {
                            json!({
                                "fromColumns": from_cols.iter().map(|c| format!("{}.{c}", e.upstream_urn)).collect::<Vec<_>>(),
                                "toColumn": format!("{}.{to_col}", e.downstream_urn),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();

            json!({
                "edge": {
                    "fromEntity": { "id": e.upstream_id, "fqn": e.upstream_urn, "type": "table" },
                    "toEntity": { "id": e.downstream_id, "fqn": e.downstream_urn, "type": "table" },
                    "lineageDetails": {
                        "source": e.source.as_str(),
                        "columnsLineage": col_lineage,
                    }
                }
            })
        })
        .collect();

    json!({
        "format": "openmetadata",
        "exportedAt": Utc::now(),
        "counts": {
            "tables": om_tables.len(),
            "glossaryTerms": om_terms.len(),
            "tags": om_tags.len(),
            "lineageEdges": om_lineage.len(),
        },
        "tags": om_tags,
        "glossaryTerms": om_terms,
        "tables": om_tables,
        "lineageEdges": om_lineage,
    })
}

fn datahub_dataset_urn(asset: &AssetDetail) -> String {
    let platform = if asset.engine.is_empty() {
        "phlo"
    } else {
        asset.engine.as_str()
    };
    format!(
        "urn:li:dataset:(urn:li:dataPlatform:{platform},{},PROD)",
        asset.urn
    )
}

/// Build DataHub Metadata Change Proposals (MCPs) for organizations running DataHub.
pub fn build_datahub_export(assets: &[AssetDetail], lineage: &[LineageEdge]) -> Value {
    let urn_map: HashMap<Uuid, String> = assets
        .iter()
        .map(|a| (a.id, datahub_dataset_urn(a)))
        .collect();

    let mut mcps: Vec<Value> = Vec::new();

    for a in assets {
        let dh_urn = urn_map.get(&a.id).cloned().unwrap_or_default();

        // 1. datasetProperties (technical)
        mcps.push(json!({
            "entityType": "dataset",
            "entityUrn": dh_urn,
            "changeType": "UPSERT",
            "aspectName": "datasetProperties",
            "aspect": {
                "name": a.name,
                "description": a.technical_description.as_deref().unwrap_or(""),
                "customProperties": {
                    "phlo_urn": a.urn,
                    "kind": a.kind.as_str(),
                    "namespace": a.namespace,
                    "store": a.store,
                }
            }
        }));

        // 2. editableDatasetProperties (human override)
        if let Some(human) = &a.human_description {
            mcps.push(json!({
                "entityType": "dataset",
                "entityUrn": dh_urn,
                "changeType": "UPSERT",
                "aspectName": "editableDatasetProperties",
                "aspect": { "description": human }
            }));
        }

        // 3. schemaMetadata
        if !a.columns.is_empty() {
            let fields: Vec<Value> = a
                .columns
                .iter()
                .map(|c| {
                    json!({
                        "fieldPath": c.name,
                        "nativeDataType": c.data_type,
                        "nullable": c.nullable,
                        "description": c.description.as_deref().unwrap_or(""),
                    })
                })
                .collect();
            mcps.push(json!({
                "entityType": "dataset",
                "entityUrn": dh_urn,
                "changeType": "UPSERT",
                "aspectName": "schemaMetadata",
                "aspect": {
                    "schemaName": a.name,
                    "fields": fields,
                }
            }));
        }

        // 4. ownership
        if !a.owners.is_empty() {
            let owners: Vec<Value> = a
                .owners
                .iter()
                .map(|o| {
                    let prefix = match o.principal_type {
                        PrincipalType::User => "urn:li:corpuser",
                        PrincipalType::Group => "urn:li:corpGroup",
                    };
                    let dh_type = match o.role {
                        OwnerRole::Owner => "DATAOWNER",
                        OwnerRole::Steward => "DATA_STEWARD",
                        OwnerRole::Expert => "TECHNICAL_OWNER",
                    };
                    json!({
                        "owner": format!("{prefix}:{}", o.principal),
                        "type": dh_type,
                    })
                })
                .collect();
            mcps.push(json!({
                "entityType": "dataset",
                "entityUrn": dh_urn,
                "changeType": "UPSERT",
                "aspectName": "ownership",
                "aspect": { "owners": owners }
            }));
        }

        // 5. globalTags
        if !a.tags.is_empty() {
            let tags: Vec<Value> = a
                .tags
                .iter()
                .map(|t| json!({ "tag": format!("urn:li:tag:{}", t.name) }))
                .collect();
            mcps.push(json!({
                "entityType": "dataset",
                "entityUrn": dh_urn,
                "changeType": "UPSERT",
                "aspectName": "globalTags",
                "aspect": { "tags": tags }
            }));
        }

        // 6. glossaryTerms
        if !a.terms.is_empty() {
            let terms: Vec<Value> = a
                .terms
                .iter()
                .map(|t| json!({ "urn": format!("urn:li:glossaryTerm:{}", t.name) }))
                .collect();
            mcps.push(json!({
                "entityType": "dataset",
                "entityUrn": dh_urn,
                "changeType": "UPSERT",
                "aspectName": "glossaryTerms",
                "aspect": { "terms": terms }
            }));
        }
    }

    // 7. upstreamLineage grouped by downstream dataset
    let mut by_downstream: BTreeMap<Uuid, Vec<&LineageEdge>> = BTreeMap::new();
    for edge in lineage {
        by_downstream
            .entry(edge.downstream_id)
            .or_default()
            .push(edge);
    }
    for (down_id, edges) in by_downstream {
        let Some(down_urn) = urn_map.get(&down_id) else {
            continue;
        };
        let upstreams: Vec<Value> = edges
            .iter()
            .filter_map(|e| {
                urn_map.get(&e.upstream_id).map(|u| {
                    json!({
                        "dataset": u,
                        "type": "TRANSFORMED",
                    })
                })
            })
            .collect();
        let mut fine_grained: Vec<Value> = Vec::new();
        for e in &edges {
            let Some(up_urn) = urn_map.get(&e.upstream_id) else {
                continue;
            };
            if let Some(cmap) = &e.column_map {
                for (down_col, up_cols) in cmap {
                    fine_grained.push(json!({
                        "upstreamType": "FIELD_SET",
                        "upstreams": up_cols.iter().map(|c| format!("urn:li:schemaField:({up_urn},{c})")).collect::<Vec<_>>(),
                        "downstreamType": "FIELD",
                        "downstreams": [format!("urn:li:schemaField:({down_urn},{down_col})")],
                    }));
                }
            }
        }
        mcps.push(json!({
            "entityType": "dataset",
            "entityUrn": down_urn,
            "changeType": "UPSERT",
            "aspectName": "upstreamLineage",
            "aspect": {
                "upstreams": upstreams,
                "fineGrainedLineages": fine_grained,
            }
        }));
    }

    json!({
        "format": "datahub",
        "exportedAt": Utc::now(),
        "counts": {
            "datasets": assets.len(),
            "mcps": mcps.len(),
            "lineageEdges": lineage.len(),
        },
        "mcps": mcps,
    })
}

/// Build the human-metadata export structure for `phlo catalog export-yaml`.
pub fn build_yaml_export(
    assets: &[AssetDetail],
    tags: &[Tag],
    terms: &[Term],
) -> CatalogYamlExport {
    let mut export_assets = Vec::new();
    for a in assets {
        let mut col_descs = BTreeMap::new();
        for c in &a.columns {
            if let Some(h) = &c.human_description {
                col_descs.insert(c.name.clone(), h.clone());
            }
        }

        let has_human_data = a.human_description.is_some()
            || a.docs.is_some()
            || !a.links.is_empty()
            || !a.owners.is_empty()
            || !a.tags.is_empty()
            || !a.terms.is_empty()
            || !col_descs.is_empty();

        if !has_human_data {
            continue;
        }

        export_assets.push(ExportAssetYaml {
            urn: a.urn.clone(),
            description: a.human_description.clone(),
            docs: a.docs.clone(),
            links: a.links.clone(),
            owners: a
                .owners
                .iter()
                .map(|o| ExportOwnerYaml {
                    principal: o.principal.clone(),
                    principal_type: o.principal_type,
                    role: o.role,
                })
                .collect(),
            tags: a.tags.iter().map(|t| t.name.clone()).collect(),
            terms: a.terms.iter().map(|t| t.name.clone()).collect(),
            columns: col_descs,
        });
    }

    CatalogYamlExport {
        version: 1,
        generated_at: Utc::now(),
        tags: tags.to_vec(),
        terms: terms.to_vec(),
        assets: export_assets,
    }
}

/// Render a [`CatalogYamlExport`] into deterministic, git-friendly YAML.
pub fn render_yaml_export(export: &CatalogYamlExport) -> String {
    let mut out = String::new();
    out.push_str(&format!("version: {}\n", export.version));
    out.push_str(&format!(
        "generated_at: {}\n",
        yaml_quote(&export.generated_at.to_rfc3339())
    ));

    if !export.tags.is_empty() {
        out.push_str("tags:\n");
        for t in &export.tags {
            out.push_str(&format!("  - name: {}\n", yaml_quote(&t.name)));
            if !t.category.is_empty() {
                out.push_str(&format!("    category: {}\n", yaml_quote(&t.category)));
            }
            if let Some(desc) = &t.description {
                out.push_str(&format!("    description: {}\n", yaml_quote(desc)));
            }
        }
    }

    if !export.terms.is_empty() {
        out.push_str("terms:\n");
        for t in &export.terms {
            out.push_str(&format!("  - name: {}\n", yaml_quote(&t.name)));
            if !t.definition.is_empty() {
                out.push_str(&format!("    definition: {}\n", yaml_quote(&t.definition)));
            }
            if !t.synonyms.is_empty() {
                out.push_str("    synonyms:\n");
                for s in &t.synonyms {
                    out.push_str(&format!("      - {}\n", yaml_quote(s)));
                }
            }
        }
    }

    if !export.assets.is_empty() {
        out.push_str("assets:\n");
        for a in &export.assets {
            out.push_str(&format!("  - urn: {}\n", yaml_quote(&a.urn)));
            if let Some(desc) = &a.description {
                out.push_str(&format!("    description: {}\n", yaml_quote(desc)));
            }
            if let Some(docs) = &a.docs {
                out.push_str(&format!("    docs: {}\n", yaml_quote(docs)));
            }
            if !a.links.is_empty() {
                out.push_str("    links:\n");
                for l in &a.links {
                    out.push_str(&format!("      - label: {}\n", yaml_quote(&l.label)));
                    out.push_str(&format!("        url: {}\n", yaml_quote(&l.url)));
                }
            }
            if !a.owners.is_empty() {
                out.push_str("    owners:\n");
                for o in &a.owners {
                    out.push_str(&format!(
                        "      - principal: {}\n        principal_type: {}\n        role: {}\n",
                        yaml_quote(&o.principal),
                        o.principal_type.as_str(),
                        o.role.as_str()
                    ));
                }
            }
            if !a.tags.is_empty() {
                out.push_str("    tags:\n");
                for t in &a.tags {
                    out.push_str(&format!("      - {}\n", yaml_quote(t)));
                }
            }
            if !a.terms.is_empty() {
                out.push_str("    terms:\n");
                for t in &a.terms {
                    out.push_str(&format!("      - {}\n", yaml_quote(t)));
                }
            }
            if !a.columns.is_empty() {
                out.push_str("    columns:\n");
                for (cname, cdesc) in &a.columns {
                    out.push_str(&format!(
                        "      {}: {}\n",
                        yaml_quote(cname),
                        yaml_quote(cdesc)
                    ));
                }
            }
        }
    }

    out
}

fn yaml_quote(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| format!("\"{s}\""))
}

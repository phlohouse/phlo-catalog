use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::RwLock;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::error::{ApiError, ApiResult};
use crate::merge::{plan_upsert, AssetFields, ColumnFields, Existing};
use crate::models::{
    resolve_description, Annotation, AssetDetail, AssetKind, AssetSummary, AssetUpsertedPayload,
    ChangeRecord, ColumnView, CreateTagRequest, CreateTermRequest, FacetBucket, FacetCounts,
    HumanColumnFields, LineageDirection, LineageEdge, LineageGraph, LineageNode,
    LineageRecordedPayload, LineageReplacedPayload, LineageSource, LineageUpstream, Owner,
    OwnerRole, PatchAssetRequest, PatchTagRequest, PatchTermRequest, SearchFilter, SearchResponse,
    Signal, SignalRecordedPayload, StoredColumnFields, Tag, Term, UpsertOutcome,
    UpsertOwnerRequest,
};
use crate::store::CatalogStore;

#[derive(Debug, Clone)]
struct StoredAsset {
    id: Uuid,
    urn: String,
    kind: AssetKind,
    name: String,
    namespace: String,
    engine: String,
    store: String,
    description: Option<String>,
    schema_version: Option<String>,
    metadata: Value,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    deleted_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
struct StoredColumn {
    name: String,
    data_type: String,
    nullable: bool,
    ordinal_position: i32,
    description: Option<String>,
    tags: Vec<String>,
    classification: Option<String>,
    masked_by: Option<String>,
    deleted_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
struct StoredLineage {
    upstream_id: Uuid,
    downstream_id: Uuid,
    source: LineageSource,
    column_map: Option<BTreeMap<String, Vec<String>>>,
    run_id: Option<String>,
    recorded_at: DateTime<Utc>,
}

#[derive(Default)]
struct State {
    assets: HashMap<Uuid, StoredAsset>,
    urn_to_id: HashMap<String, Uuid>,
    columns: HashMap<(Uuid, String), StoredColumn>,
    annotations: HashMap<(Uuid, String), Annotation>,
    lineage: HashMap<(Uuid, Uuid, LineageSource), StoredLineage>,
    owners: HashMap<(Uuid, String, OwnerRole), Owner>,
    tags: HashMap<Uuid, Tag>,
    asset_tags: HashMap<Uuid, HashSet<Uuid>>,
    terms: HashMap<Uuid, Term>,
    asset_terms: HashMap<Uuid, HashSet<Uuid>>,
    signals_latest: HashMap<(Uuid, String), Signal>,
    signal_history: HashMap<(Uuid, String), Vec<Signal>>,
    changes: Vec<ChangeRecord>,
}

/// In-memory implementation of [`CatalogStore`] for fast contract and unit testing.
pub struct MemoryStore {
    state: RwLock<State>,
    signal_history_limit: usize,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(State::default()),
            signal_history_limit: 50,
        }
    }

    fn build_detail(st: &State, asset: &StoredAsset) -> AssetDetail {
        let asset_ann = st.annotations.get(&(asset.id, String::new()));
        let human_desc = asset_ann.and_then(|a| a.description.clone());
        let (resolved_desc, desc_source) =
            resolve_description(human_desc.as_deref(), asset.description.as_deref());

        let mut cols: Vec<&StoredColumn> = st
            .columns
            .iter()
            .filter(|((aid, _), c)| *aid == asset.id && c.deleted_at.is_none())
            .map(|(_, c)| c)
            .collect();
        cols.sort_by(|a, b| {
            a.ordinal_position
                .cmp(&b.ordinal_position)
                .then_with(|| a.name.cmp(&b.name))
        });

        let columns =
            cols.into_iter()
                .map(|c| {
                    let human = st.annotations.get(&(asset.id, c.name.clone())).map(|a| {
                        HumanColumnFields {
                            description: a.description.clone(),
                            tags: a.tags.clone().unwrap_or_default(),
                            classification: a.classification.clone(),
                        }
                    });
                    ColumnView::resolve(
                        StoredColumnFields {
                            name: &c.name,
                            data_type: &c.data_type,
                            nullable: c.nullable,
                            ordinal_position: c.ordinal_position,
                            description: c.description.as_deref(),
                            tags: &c.tags,
                            classification: c.classification.as_deref(),
                            masked_by: c.masked_by.as_deref(),
                        },
                        human.as_ref(),
                    )
                })
                .collect();

        let mut owners: Vec<Owner> = st
            .owners
            .values()
            .filter(|o| o.asset_id == asset.id)
            .cloned()
            .collect();
        owners.sort_by(|a, b| a.principal.cmp(&b.principal));

        let mut tags: Vec<Tag> = st
            .asset_tags
            .get(&asset.id)
            .into_iter()
            .flatten()
            .filter_map(|tid| st.tags.get(tid).cloned())
            .collect();
        tags.sort_by(|a, b| a.name.cmp(&b.name));

        let mut terms: Vec<Term> = st
            .asset_terms
            .get(&asset.id)
            .into_iter()
            .flatten()
            .filter_map(|tid| st.terms.get(tid).cloned())
            .collect();
        terms.sort_by(|a, b| a.name.cmp(&b.name));

        let mut signals: Vec<Signal> = st
            .signals_latest
            .values()
            .filter(|s| s.asset_id == asset.id)
            .cloned()
            .collect();
        signals.sort_by(|a, b| a.kind.cmp(&b.kind));

        AssetDetail {
            id: asset.id,
            urn: asset.urn.clone(),
            kind: asset.kind,
            name: asset.name.clone(),
            namespace: asset.namespace.clone(),
            engine: asset.engine.clone(),
            store: asset.store.clone(),
            description: resolved_desc,
            human_description: human_desc,
            technical_description: asset.description.clone(),
            description_source: desc_source,
            docs: asset_ann.and_then(|a| a.docs.clone()),
            links: asset_ann.map(|a| a.links.clone()).unwrap_or_default(),
            schema_version: asset.schema_version.clone(),
            metadata: asset.metadata.clone(),
            columns,
            owners,
            tags,
            terms,
            signals,
            created_at: asset.created_at,
            updated_at: asset.updated_at,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_change(
        st: &mut State,
        asset_id: Option<Uuid>,
        entity_type: &str,
        entity_key: &str,
        action: &str,
        who: &str,
        before: Option<Value>,
        after: Option<Value>,
    ) {
        st.changes.push(ChangeRecord {
            id: Uuid::now_v7(),
            asset_id,
            entity_type: entity_type.to_string(),
            entity_key: entity_key.to_string(),
            action: action.to_string(),
            who: who.to_string(),
            before,
            after,
            created_at: Utc::now(),
        });
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl CatalogStore for MemoryStore {
    async fn health_check(&self) -> ApiResult<()> {
        Ok(())
    }

    async fn upsert_asset(
        &self,
        payload: &AssetUpsertedPayload,
        who: &str,
    ) -> ApiResult<UpsertOutcome> {
        let mut st = self.state.write().unwrap();
        let now = Utc::now();

        let existing = st.urn_to_id.get(&payload.urn).copied().map(|id| {
            let a = &st.assets[&id];
            let mut columns: Vec<ColumnFields> = st
                .columns
                .iter()
                .filter(|((aid, _), c)| *aid == id && c.deleted_at.is_none())
                .map(|(_, c)| ColumnFields {
                    name: c.name.clone(),
                    data_type: c.data_type.clone(),
                    nullable: c.nullable,
                    ordinal_position: c.ordinal_position,
                    description: c.description.clone(),
                    tags: c.tags.clone(),
                    classification: c.classification.clone(),
                    masked_by: c.masked_by.clone(),
                })
                .collect();
            columns
                .sort_by(|x, y| (x.ordinal_position, &x.name).cmp(&(y.ordinal_position, &y.name)));
            (
                id,
                Existing {
                    fields: AssetFields {
                        kind: a.kind,
                        name: a.name.clone(),
                        namespace: a.namespace.clone(),
                        engine: a.engine.clone(),
                        store: a.store.clone(),
                        description: a.description.clone(),
                        schema_version: a.schema_version.clone(),
                        metadata: a.metadata.clone(),
                    },
                    columns,
                    deleted: a.deleted_at.is_some(),
                },
            )
        });

        let plan = plan_upsert(existing.as_ref().map(|(_, e)| e), payload);
        let Some(action) = plan.action else {
            let id = existing.map(|(id, _)| id).unwrap_or_default();
            return Ok(UpsertOutcome {
                asset_id: id,
                restored: false,
            });
        };
        let f = plan.fields;

        let asset_id = match &existing {
            Some((id, _)) => {
                let asset = st.assets.get_mut(id).unwrap();
                asset.kind = f.kind;
                asset.name = f.name;
                asset.namespace = f.namespace;
                asset.engine = f.engine;
                asset.store = f.store;
                asset.description = f.description;
                asset.schema_version = f.schema_version;
                asset.metadata = f.metadata;
                asset.deleted_at = None;
                asset.updated_at = now;
                *id
            }
            None => {
                let id = Uuid::now_v7();
                st.urn_to_id.insert(payload.urn.clone(), id);
                st.assets.insert(
                    id,
                    StoredAsset {
                        id,
                        urn: payload.urn.clone(),
                        kind: f.kind,
                        name: f.name,
                        namespace: f.namespace,
                        engine: f.engine,
                        store: f.store,
                        description: f.description,
                        schema_version: f.schema_version,
                        metadata: f.metadata,
                        created_at: now,
                        updated_at: now,
                        deleted_at: None,
                    },
                );
                id
            }
        };

        if let Some(columns) = plan.columns {
            let incoming: HashSet<String> = columns.iter().map(|c| c.name.clone()).collect();
            for ((aid, cname), col) in st.columns.iter_mut() {
                if *aid == asset_id && col.deleted_at.is_none() && !incoming.contains(cname) {
                    col.deleted_at = Some(now);
                }
            }
            for col in columns {
                st.columns.insert(
                    (asset_id, col.name.clone()),
                    StoredColumn {
                        name: col.name,
                        data_type: col.data_type,
                        nullable: col.nullable,
                        ordinal_position: col.ordinal_position,
                        description: col.description,
                        tags: col.tags,
                        classification: col.classification,
                        masked_by: col.masked_by,
                        deleted_at: None,
                    },
                );
            }
        }

        Self::push_change(
            &mut st,
            Some(asset_id),
            "asset",
            &payload.urn,
            action,
            who,
            plan.before,
            plan.after,
        );

        Ok(UpsertOutcome {
            asset_id,
            restored: action == "restored",
        })
    }

    async fn soft_delete_asset(&self, urn: &str, who: &str) -> ApiResult<bool> {
        let mut st = self.state.write().unwrap();
        let Some(&id) = st.urn_to_id.get(urn) else {
            return Ok(false);
        };
        let asset = st.assets.get_mut(&id).unwrap();
        if asset.deleted_at.is_some() {
            return Ok(false);
        }
        asset.deleted_at = Some(Utc::now());
        asset.updated_at = Utc::now();
        Self::push_change(
            &mut st,
            Some(id),
            "asset",
            urn,
            "deleted",
            who,
            Some(json!({ "urn": urn })),
            None,
        );
        Ok(true)
    }

    async fn record_lineage(&self, payload: &LineageRecordedPayload, who: &str) -> ApiResult<()> {
        let mut st = self.state.write().unwrap();
        let upstream_id = *st.urn_to_id.get(&payload.upstream_urn).ok_or_else(|| {
            ApiError::NotFound(format!(
                "upstream asset not found: {}",
                payload.upstream_urn
            ))
        })?;
        let downstream_id = *st.urn_to_id.get(&payload.downstream_urn).ok_or_else(|| {
            ApiError::NotFound(format!(
                "downstream asset not found: {}",
                payload.downstream_urn
            ))
        })?;

        st.lineage.insert(
            (upstream_id, downstream_id, payload.source),
            StoredLineage {
                upstream_id,
                downstream_id,
                source: payload.source,
                column_map: payload.column_map.clone(),
                run_id: payload.run_id.clone(),
                recorded_at: Utc::now(),
            },
        );

        Self::push_change(
            &mut st,
            Some(downstream_id),
            "lineage",
            &format!("{}->{}", payload.upstream_urn, payload.downstream_urn),
            "recorded",
            who,
            None,
            Some(json!({
                "upstream_urn": payload.upstream_urn,
                "downstream_urn": payload.downstream_urn,
                "source": payload.source,
            })),
        );
        Ok(())
    }

    async fn replace_lineage(
        &self,
        payload: &LineageReplacedPayload,
        who: &str,
    ) -> ApiResult<usize> {
        let mut st = self.state.write().unwrap();
        let downstream_id = *st.urn_to_id.get(&payload.downstream_urn).ok_or_else(|| {
            ApiError::NotFound(format!(
                "downstream asset not found: {}",
                payload.downstream_urn
            ))
        })?;
        let mut wanted: HashMap<Uuid, &LineageUpstream> = HashMap::new();
        for up in &payload.upstreams {
            let id = *st.urn_to_id.get(&up.urn).ok_or_else(|| {
                ApiError::NotFound(format!("upstream asset not found: {}", up.urn))
            })?;
            wanted.insert(id, up);
        }
        let stale: Vec<(Uuid, Uuid, LineageSource)> = st
            .lineage
            .keys()
            .filter(|(u, d, src)| {
                *d == downstream_id && *src == payload.source && !wanted.contains_key(u)
            })
            .copied()
            .collect();
        let existing: HashSet<Uuid> = st
            .lineage
            .keys()
            .filter(|(_, d, src)| *d == downstream_id && *src == payload.source)
            .map(|(u, _, _)| *u)
            .collect();
        let removed_urns: Vec<String> = stale
            .iter()
            .filter_map(|(u, _, _)| st.assets.get(u).map(|a| a.urn.clone()))
            .collect();
        for key in &stale {
            st.lineage.remove(key);
        }
        let mut added_urns = Vec::new();
        for (id, up) in &wanted {
            if !existing.contains(id) {
                added_urns.push(up.urn.clone());
            }
            st.lineage.insert(
                (*id, downstream_id, payload.source),
                StoredLineage {
                    upstream_id: *id,
                    downstream_id,
                    source: payload.source,
                    column_map: up.column_map.clone(),
                    run_id: payload.run_id.clone(),
                    recorded_at: Utc::now(),
                },
            );
        }
        if !removed_urns.is_empty() || !added_urns.is_empty() {
            added_urns.sort();
            Self::push_change(
                &mut st,
                Some(downstream_id),
                "lineage",
                &payload.downstream_urn,
                "replaced",
                who,
                Some(json!({ "removed": removed_urns })),
                Some(json!({ "added": added_urns, "source": payload.source })),
            );
        }
        Ok(stale.len())
    }

    async fn delete_lineage(
        &self,
        upstream_id: Uuid,
        downstream_id: Uuid,
        source: LineageSource,
        who: &str,
    ) -> ApiResult<bool> {
        let mut st = self.state.write().unwrap();
        if st
            .lineage
            .remove(&(upstream_id, downstream_id, source))
            .is_none()
        {
            return Ok(false);
        }
        let key = format!(
            "{}->{}",
            st.assets
                .get(&upstream_id)
                .map(|a| a.urn.as_str())
                .unwrap_or(""),
            st.assets
                .get(&downstream_id)
                .map(|a| a.urn.as_str())
                .unwrap_or("")
        );
        Self::push_change(
            &mut st,
            Some(downstream_id),
            "lineage",
            &key,
            "deleted",
            who,
            Some(json!({ "source": source })),
            None,
        );
        Ok(true)
    }

    async fn urn_known(&self, urn: &str) -> ApiResult<bool> {
        Ok(self.state.read().unwrap().urn_to_id.contains_key(urn))
    }

    async fn record_signal(&self, payload: &SignalRecordedPayload, _who: &str) -> ApiResult<()> {
        let mut st = self.state.write().unwrap();
        let asset_id = *st
            .urn_to_id
            .get(&payload.urn)
            .ok_or_else(|| ApiError::NotFound(format!("asset not found: {}", payload.urn)))?;
        if st
            .assets
            .get(&asset_id)
            .and_then(|a| a.deleted_at)
            .is_some()
        {
            return Err(ApiError::NotFound(format!(
                "asset not found: {}",
                payload.urn
            )));
        }

        let signal = Signal {
            asset_id,
            kind: payload.kind.clone(),
            status: payload.status.clone(),
            payload: if payload.payload.is_null() {
                json!({})
            } else {
                payload.payload.clone()
            },
            recorded_at: payload.recorded_at.unwrap_or_else(Utc::now),
        };
        st.signals_latest
            .insert((asset_id, payload.kind.clone()), signal.clone());
        let hist = st
            .signal_history
            .entry((asset_id, payload.kind.clone()))
            .or_default();
        hist.push(signal);
        if hist.len() > self.signal_history_limit {
            let excess = hist.len() - self.signal_history_limit;
            hist.drain(0..excess);
        }
        Ok(())
    }

    async fn list_active_urns_with_prefix(&self, prefix: &str) -> ApiResult<Vec<String>> {
        let st = self.state.read().unwrap();
        Ok(st
            .assets
            .values()
            .filter(|a| a.deleted_at.is_none() && a.urn.starts_with(prefix))
            .map(|a| a.urn.clone())
            .collect())
    }

    async fn purge_soft_deleted(&self, retention_days: i64) -> ApiResult<u64> {
        let mut st = self.state.write().unwrap();
        let cutoff = Utc::now() - Duration::days(retention_days);
        let to_purge: Vec<Uuid> = st
            .assets
            .values()
            .filter(|a| a.deleted_at.map(|d| d < cutoff).unwrap_or(false))
            .map(|a| a.id)
            .collect();
        let count = to_purge.len() as u64;
        for id in to_purge {
            if let Some(a) = st.assets.remove(&id) {
                st.urn_to_id.remove(&a.urn);
            }
            st.columns.retain(|(aid, _), _| *aid != id);
            st.annotations.retain(|(aid, _), _| *aid != id);
            st.owners.retain(|(aid, _, _), _| *aid != id);
            st.asset_tags.remove(&id);
            st.asset_terms.remove(&id);
            st.signals_latest.retain(|(aid, _), _| *aid != id);
        }
        Ok(count)
    }

    async fn search_assets(&self, filter: &SearchFilter) -> ApiResult<SearchResponse> {
        let st = self.state.read().unwrap();
        let q_lower = filter
            .q
            .as_deref()
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty());

        let mut matched: Vec<AssetSummary> = Vec::new();
        let mut kind_counts: BTreeMap<String, i64> = BTreeMap::new();
        let mut ns_counts: BTreeMap<String, i64> = BTreeMap::new();
        let mut engine_counts: BTreeMap<String, i64> = BTreeMap::new();
        let mut owner_counts: BTreeMap<String, i64> = BTreeMap::new();
        let mut tag_counts: BTreeMap<String, i64> = BTreeMap::new();
        let mut term_counts: BTreeMap<String, i64> = BTreeMap::new();
        let mut class_counts: BTreeMap<String, i64> = BTreeMap::new();
        let mut quality_counts: BTreeMap<String, i64> = BTreeMap::new();
        let mut freshness_counts: BTreeMap<String, i64> = BTreeMap::new();

        for asset in st.assets.values().filter(|a| a.deleted_at.is_none()) {
            let detail = Self::build_detail(&st, asset);
            let quality_status = detail
                .signals
                .iter()
                .find(|s| s.kind == "quality")
                .map(|s| s.status.clone());
            let freshness_status = detail
                .signals
                .iter()
                .find(|s| s.kind == "freshness")
                .map(|s| s.status.clone());

            if let Some(kind) = &filter.kind {
                if detail.kind.as_str() != kind {
                    continue;
                }
            }
            if let Some(ns) = &filter.namespace {
                if &detail.namespace != ns {
                    continue;
                }
            }
            if let Some(eng) = &filter.engine {
                if &detail.engine != eng {
                    continue;
                }
            }
            if let Some(owner) = &filter.owner {
                if !detail.owners.iter().any(|o| &o.principal == owner) {
                    continue;
                }
            }
            if let Some(tag) = &filter.tag {
                if !detail.tags.iter().any(|t| &t.name == tag) {
                    continue;
                }
            }
            if let Some(term) = &filter.term {
                if !detail.terms.iter().any(|t| &t.name == term) {
                    continue;
                }
            }
            if let Some(cls) = &filter.classification {
                if !detail
                    .columns
                    .iter()
                    .any(|c| c.classification.as_deref() == Some(cls.as_str()))
                {
                    continue;
                }
            }
            if let Some(qs) = &filter.quality_status {
                if quality_status.as_deref() != Some(qs.as_str()) {
                    continue;
                }
            }
            if let Some(fs) = &filter.freshness {
                if freshness_status.as_deref() != Some(fs.as_str()) {
                    continue;
                }
            }

            if let Some(q) = &q_lower {
                let haystack = [
                    detail.name.to_lowercase(),
                    detail.urn.to_lowercase(),
                    detail.namespace.to_lowercase(),
                    detail
                        .description
                        .clone()
                        .unwrap_or_default()
                        .to_lowercase(),
                    detail
                        .technical_description
                        .clone()
                        .unwrap_or_default()
                        .to_lowercase(),
                    detail
                        .columns
                        .iter()
                        .map(|c| {
                            format!(
                                "{} {}",
                                c.name,
                                c.description.as_deref().unwrap_or_default()
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(" ")
                        .to_lowercase(),
                    detail
                        .tags
                        .iter()
                        .map(|t| t.name.clone())
                        .collect::<Vec<_>>()
                        .join(" ")
                        .to_lowercase(),
                    detail
                        .terms
                        .iter()
                        .map(|t| format!("{} {}", t.name, t.definition))
                        .collect::<Vec<_>>()
                        .join(" ")
                        .to_lowercase(),
                ]
                .join(" ");

                if !q.split_whitespace().all(|tok| haystack.contains(tok)) {
                    continue;
                }
            }

            *kind_counts
                .entry(detail.kind.as_str().to_string())
                .or_insert(0) += 1;
            if !detail.namespace.is_empty() {
                *ns_counts.entry(detail.namespace.clone()).or_insert(0) += 1;
            }
            if !detail.engine.is_empty() {
                *engine_counts.entry(detail.engine.clone()).or_insert(0) += 1;
            }
            for o in &detail.owners {
                *owner_counts.entry(o.principal.clone()).or_insert(0) += 1;
            }
            for t in &detail.tags {
                *tag_counts.entry(t.name.clone()).or_insert(0) += 1;
            }
            for tm in &detail.terms {
                *term_counts.entry(tm.name.clone()).or_insert(0) += 1;
            }
            for c in &detail.columns {
                if let Some(cls) = &c.classification {
                    *class_counts.entry(cls.clone()).or_insert(0) += 1;
                }
            }
            if let Some(qs) = &quality_status {
                *quality_counts.entry(qs.clone()).or_insert(0) += 1;
            }
            if let Some(fs) = &freshness_status {
                *freshness_counts.entry(fs.clone()).or_insert(0) += 1;
            }

            matched.push(AssetSummary {
                id: detail.id,
                urn: detail.urn,
                kind: detail.kind,
                name: detail.name,
                namespace: detail.namespace,
                engine: detail.engine,
                store: detail.store,
                description: detail.description,
                human_description: detail.human_description,
                technical_description: detail.technical_description,
                description_source: detail.description_source,
                schema_version: detail.schema_version,
                owners: detail.owners,
                tags: detail.tags.into_iter().map(|t| t.name).collect(),
                terms: detail.terms.into_iter().map(|t| t.name).collect(),
                quality_status,
                freshness_status,
                created_at: detail.created_at,
                updated_at: detail.updated_at,
            });
        }

        matched.sort_by(|a, b| a.name.cmp(&b.name));
        let total = matched.len() as i64;
        let offset = filter.offset.max(0) as usize;
        let limit = filter.limit.clamp(1, 200) as usize;
        let items = matched.into_iter().skip(offset).take(limit).collect();

        let to_buckets = |m: BTreeMap<String, i64>| -> Vec<FacetBucket> {
            m.into_iter()
                .map(|(value, count)| FacetBucket { value, count })
                .collect()
        };

        Ok(SearchResponse {
            items,
            total,
            facets: FacetCounts {
                kind: to_buckets(kind_counts),
                namespace: to_buckets(ns_counts),
                engine: to_buckets(engine_counts),
                owner: to_buckets(owner_counts),
                tag: to_buckets(tag_counts),
                term: to_buckets(term_counts),
                classification: to_buckets(class_counts),
                quality_status: to_buckets(quality_counts),
                freshness: to_buckets(freshness_counts),
            },
        })
    }

    async fn get_asset(&self, id: Uuid) -> ApiResult<Option<AssetDetail>> {
        let st = self.state.read().unwrap();
        Ok(st
            .assets
            .get(&id)
            .filter(|a| a.deleted_at.is_none())
            .map(|a| Self::build_detail(&st, a)))
    }

    async fn get_asset_by_urn(&self, urn: &str) -> ApiResult<Option<AssetDetail>> {
        let st = self.state.read().unwrap();
        let Some(&id) = st.urn_to_id.get(urn) else {
            return Ok(None);
        };
        Ok(st
            .assets
            .get(&id)
            .filter(|a| a.deleted_at.is_none())
            .map(|a| Self::build_detail(&st, a)))
    }

    async fn get_lineage(
        &self,
        id: Uuid,
        direction: LineageDirection,
        depth: i32,
        include_columns: bool,
    ) -> ApiResult<LineageGraph> {
        let st = self.state.read().unwrap();
        if st
            .assets
            .get(&id)
            .filter(|a| a.deleted_at.is_none())
            .is_none()
        {
            return Err(ApiError::NotFound(format!("asset not found: {id}")));
        }

        let max_depth = depth.clamp(1, 20);
        let mut node_depths: HashMap<Uuid, i32> = HashMap::from([(id, 0)]);
        let mut edges_seen: HashSet<(Uuid, Uuid, LineageSource)> = HashSet::new();
        let mut edges: Vec<LineageEdge> = Vec::new();

        if matches!(direction, LineageDirection::Up | LineageDirection::Both) {
            let mut queue = VecDeque::from([(id, 0i32)]);
            while let Some((curr, d)) = queue.pop_front() {
                if d >= max_depth {
                    continue;
                }
                for l in st.lineage.values().filter(|l| l.downstream_id == curr) {
                    let Some(up) = st
                        .assets
                        .get(&l.upstream_id)
                        .filter(|a| a.deleted_at.is_none())
                    else {
                        continue;
                    };
                    let Some(down) = st
                        .assets
                        .get(&l.downstream_id)
                        .filter(|a| a.deleted_at.is_none())
                    else {
                        continue;
                    };
                    if let std::collections::hash_map::Entry::Vacant(e) = node_depths.entry(up.id) {
                        e.insert(-(d + 1));
                        queue.push_back((up.id, d + 1));
                    }
                    if edges_seen.insert((up.id, down.id, l.source)) {
                        edges.push(LineageEdge {
                            upstream_id: up.id,
                            upstream_urn: up.urn.clone(),
                            downstream_id: down.id,
                            downstream_urn: down.urn.clone(),
                            source: l.source,
                            column_map: if include_columns {
                                l.column_map.clone()
                            } else {
                                None
                            },
                            run_id: l.run_id.clone(),
                            recorded_at: l.recorded_at,
                        });
                    }
                }
            }
        }

        if matches!(direction, LineageDirection::Down | LineageDirection::Both) {
            let mut queue = VecDeque::from([(id, 0i32)]);
            while let Some((curr, d)) = queue.pop_front() {
                if d >= max_depth {
                    continue;
                }
                for l in st.lineage.values().filter(|l| l.upstream_id == curr) {
                    let Some(up) = st
                        .assets
                        .get(&l.upstream_id)
                        .filter(|a| a.deleted_at.is_none())
                    else {
                        continue;
                    };
                    let Some(down) = st
                        .assets
                        .get(&l.downstream_id)
                        .filter(|a| a.deleted_at.is_none())
                    else {
                        continue;
                    };
                    if let std::collections::hash_map::Entry::Vacant(e) = node_depths.entry(down.id)
                    {
                        e.insert(d + 1);
                        queue.push_back((down.id, d + 1));
                    }
                    if edges_seen.insert((up.id, down.id, l.source)) {
                        edges.push(LineageEdge {
                            upstream_id: up.id,
                            upstream_urn: up.urn.clone(),
                            downstream_id: down.id,
                            downstream_urn: down.urn.clone(),
                            source: l.source,
                            column_map: if include_columns {
                                l.column_map.clone()
                            } else {
                                None
                            },
                            run_id: l.run_id.clone(),
                            recorded_at: l.recorded_at,
                        });
                    }
                }
            }
        }

        let nodes = node_depths
            .into_iter()
            .filter_map(|(nid, depth)| {
                st.assets.get(&nid).map(|a| LineageNode {
                    id: a.id,
                    urn: a.urn.clone(),
                    kind: a.kind,
                    name: a.name.clone(),
                    namespace: a.namespace.clone(),
                    depth,
                })
            })
            .collect();

        Ok(LineageGraph {
            root_id: id,
            nodes,
            edges,
        })
    }

    async fn patch_asset(
        &self,
        id: Uuid,
        patch: &PatchAssetRequest,
        who: &str,
    ) -> ApiResult<AssetDetail> {
        let mut st = self.state.write().unwrap();
        let urn = st
            .assets
            .get(&id)
            .filter(|a| a.deleted_at.is_none())
            .map(|a| a.urn.clone())
            .ok_or_else(|| ApiError::NotFound(format!("asset not found: {id}")))?;

        if patch.description.is_some() || patch.docs.is_some() || patch.links.is_some() {
            let prev = st.annotations.get(&(id, String::new())).cloned();
            let next = Annotation {
                asset_id: id,
                column_name: String::new(),
                version: prev.as_ref().map(|a| a.version + 1).unwrap_or(1),
                description: patch
                    .description
                    .clone()
                    .or_else(|| prev.as_ref().and_then(|a| a.description.clone())),
                docs: patch
                    .docs
                    .clone()
                    .or_else(|| prev.as_ref().and_then(|a| a.docs.clone())),
                links: patch
                    .links
                    .clone()
                    .unwrap_or_else(|| prev.as_ref().map(|a| a.links.clone()).unwrap_or_default()),
                tags: None,
                classification: None,
                updated_by: who.to_string(),
                updated_at: Utc::now(),
            };
            st.annotations.insert((id, String::new()), next.clone());
            Self::push_change(
                &mut st,
                Some(id),
                "annotation",
                &urn,
                "updated",
                who,
                prev.map(|p| json!({ "description": p.description, "docs": p.docs })),
                Some(json!({ "description": next.description, "docs": next.docs })),
            );
        }

        for col_patch in &patch.columns {
            let key = (id, col_patch.name.clone());
            let prev = st.annotations.get(&key).cloned();
            let next = Annotation {
                asset_id: id,
                column_name: col_patch.name.clone(),
                version: prev.as_ref().map(|a| a.version + 1).unwrap_or(1),
                description: col_patch
                    .description
                    .clone()
                    .or_else(|| prev.as_ref().and_then(|a| a.description.clone())),
                docs: col_patch
                    .docs
                    .clone()
                    .or_else(|| prev.as_ref().and_then(|a| a.docs.clone())),
                links: col_patch
                    .links
                    .clone()
                    .unwrap_or_else(|| prev.as_ref().map(|a| a.links.clone()).unwrap_or_default()),
                tags: col_patch
                    .tags
                    .clone()
                    .or_else(|| prev.as_ref().and_then(|a| a.tags.clone())),
                classification: match &col_patch.classification {
                    Some(v) => v.clone().filter(|c| !c.trim().is_empty()),
                    None => prev.as_ref().and_then(|a| a.classification.clone()),
                },
                updated_by: who.to_string(),
                updated_at: Utc::now(),
            };
            st.annotations.insert(key, next.clone());
            Self::push_change(
                &mut st,
                Some(id),
                "column_annotation",
                &format!("{urn}.{}", col_patch.name),
                "updated",
                who,
                prev.map(|p| {
                    json!({ "description": p.description, "tags": p.tags, "classification": p.classification })
                }),
                Some(json!({
                    "description": next.description,
                    "tags": next.tags,
                    "classification": next.classification,
                })),
            );
        }

        if let Some(tag_names) = &patch.tag_names {
            let mut ids = HashSet::new();
            for name in tag_names {
                let tag_id = if let Some(t) = st.tags.values().find(|t| &t.name == name) {
                    t.id
                } else {
                    let tid = Uuid::now_v7();
                    let now = Utc::now();
                    st.tags.insert(
                        tid,
                        Tag {
                            id: tid,
                            name: name.clone(),
                            category: String::new(),
                            description: None,
                            created_at: now,
                            updated_at: now,
                        },
                    );
                    tid
                };
                ids.insert(tag_id);
            }
            st.asset_tags.insert(id, ids);
            Self::push_change(
                &mut st,
                Some(id),
                "asset_tags",
                &urn,
                "updated",
                who,
                None,
                Some(json!({ "tags": tag_names })),
            );
        }

        if let Some(term_names) = &patch.term_names {
            let mut ids = HashSet::new();
            for name in term_names {
                let term = st.terms.values().find(|t| &t.name == name).ok_or_else(|| {
                    ApiError::BadRequest(format!("unknown glossary term: {name}"))
                })?;
                ids.insert(term.id);
            }
            st.asset_terms.insert(id, ids);
            Self::push_change(
                &mut st,
                Some(id),
                "asset_terms",
                &urn,
                "updated",
                who,
                None,
                Some(json!({ "terms": term_names })),
            );
        }

        let asset = st.assets.get(&id).unwrap();
        Ok(Self::build_detail(&st, asset))
    }

    async fn list_tags(&self) -> ApiResult<Vec<Tag>> {
        let st = self.state.read().unwrap();
        let mut tags: Vec<Tag> = st.tags.values().cloned().collect();
        tags.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(tags)
    }

    async fn create_tag(&self, req: &CreateTagRequest, who: &str) -> ApiResult<Tag> {
        let mut st = self.state.write().unwrap();
        if st.tags.values().any(|t| t.name == req.name) {
            return Err(ApiError::Conflict(format!(
                "tag already exists: {}",
                req.name
            )));
        }
        let now = Utc::now();
        let tag = Tag {
            id: Uuid::now_v7(),
            name: req.name.clone(),
            category: req.category.clone(),
            description: req.description.clone(),
            created_at: now,
            updated_at: now,
        };
        st.tags.insert(tag.id, tag.clone());
        Self::push_change(
            &mut st,
            None,
            "tag",
            &tag.name,
            "created",
            who,
            None,
            Some(serde_json::to_value(&tag).unwrap_or_default()),
        );
        Ok(tag)
    }

    async fn patch_tag(&self, id: Uuid, req: &PatchTagRequest, who: &str) -> ApiResult<Tag> {
        let mut st = self.state.write().unwrap();
        let tag = st
            .tags
            .get_mut(&id)
            .ok_or_else(|| ApiError::NotFound(format!("tag not found: {id}")))?;
        if let Some(cat) = &req.category {
            tag.category = cat.clone();
        }
        if let Some(desc) = &req.description {
            tag.description = Some(desc.clone());
        }
        tag.updated_at = Utc::now();
        let updated = tag.clone();
        Self::push_change(
            &mut st,
            None,
            "tag",
            &updated.name,
            "updated",
            who,
            None,
            Some(serde_json::to_value(&updated).unwrap_or_default()),
        );
        Ok(updated)
    }

    async fn delete_tag(&self, id: Uuid, who: &str) -> ApiResult<bool> {
        let mut st = self.state.write().unwrap();
        let Some(tag) = st.tags.remove(&id) else {
            return Ok(false);
        };
        for set in st.asset_tags.values_mut() {
            set.remove(&id);
        }
        Self::push_change(
            &mut st,
            None,
            "tag",
            &tag.name,
            "deleted",
            who,
            Some(json!({ "name": tag.name, "category": tag.category })),
            None,
        );
        Ok(true)
    }

    async fn delete_term(&self, id: Uuid, who: &str) -> ApiResult<bool> {
        let mut st = self.state.write().unwrap();
        let Some(term) = st.terms.remove(&id) else {
            return Ok(false);
        };
        for set in st.asset_terms.values_mut() {
            set.remove(&id);
        }
        for other in st.terms.values_mut() {
            if other.parent_id == Some(id) {
                other.parent_id = None;
            }
            other.related_term_ids.retain(|r| *r != id);
        }
        Self::push_change(
            &mut st,
            None,
            "term",
            &term.name,
            "deleted",
            who,
            Some(json!({ "name": term.name, "definition": term.definition })),
            None,
        );
        Ok(true)
    }

    async fn list_terms(&self) -> ApiResult<Vec<Term>> {
        let st = self.state.read().unwrap();
        let mut terms: Vec<Term> = st.terms.values().cloned().collect();
        terms.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(terms)
    }

    async fn list_term_asset_counts(&self) -> ApiResult<HashMap<Uuid, i64>> {
        let st = self.state.read().unwrap();
        let mut counts: HashMap<Uuid, i64> = HashMap::new();
        for (aid, tids) in &st.asset_terms {
            if st
                .assets
                .get(aid)
                .filter(|a| a.deleted_at.is_none())
                .is_none()
            {
                continue;
            }
            for &tid in tids {
                *counts.entry(tid).or_insert(0) += 1;
            }
        }
        Ok(counts)
    }

    async fn list_assets_for_term(&self, term_id: Uuid) -> ApiResult<Vec<AssetSummary>> {
        let term_name = {
            let st = self.state.read().unwrap();
            st.terms
                .get(&term_id)
                .map(|t| t.name.clone())
                .ok_or_else(|| ApiError::NotFound(format!("term not found: {term_id}")))?
        };
        let res = self
            .search_assets(&SearchFilter {
                term: Some(term_name),
                limit: 200,
                offset: 0,
                ..SearchFilter::default()
            })
            .await?;
        Ok(res.items)
    }

    async fn list_all_asset_details(&self) -> ApiResult<Vec<AssetDetail>> {
        let st = self.state.read().unwrap();
        let mut details: Vec<AssetDetail> = st
            .assets
            .values()
            .filter(|a| a.deleted_at.is_none())
            .map(|a| Self::build_detail(&st, a))
            .collect();
        details.sort_by(|a, b| a.urn.cmp(&b.urn));
        Ok(details)
    }

    async fn list_all_lineage_edges(&self) -> ApiResult<Vec<LineageEdge>> {
        let st = self.state.read().unwrap();
        let mut edges = Vec::new();
        for l in st.lineage.values() {
            let Some(up) = st
                .assets
                .get(&l.upstream_id)
                .filter(|a| a.deleted_at.is_none())
            else {
                continue;
            };
            let Some(down) = st
                .assets
                .get(&l.downstream_id)
                .filter(|a| a.deleted_at.is_none())
            else {
                continue;
            };
            edges.push(LineageEdge {
                upstream_id: up.id,
                upstream_urn: up.urn.clone(),
                downstream_id: down.id,
                downstream_urn: down.urn.clone(),
                source: l.source,
                column_map: l.column_map.clone(),
                run_id: l.run_id.clone(),
                recorded_at: l.recorded_at,
            });
        }
        edges.sort_by(|a, b| {
            a.upstream_urn
                .cmp(&b.upstream_urn)
                .then_with(|| a.downstream_urn.cmp(&b.downstream_urn))
        });
        Ok(edges)
    }

    async fn create_term(&self, req: &CreateTermRequest, who: &str) -> ApiResult<Term> {
        let mut st = self.state.write().unwrap();
        if st.terms.values().any(|t| t.name == req.name) {
            return Err(ApiError::Conflict(format!(
                "term already exists: {}",
                req.name
            )));
        }
        let now = Utc::now();
        let term = Term {
            id: Uuid::now_v7(),
            name: req.name.clone(),
            definition: req.definition.clone(),
            synonyms: req.synonyms.clone(),
            parent_id: req.parent_id,
            related_term_ids: req.related_term_ids.clone(),
            created_at: now,
            updated_at: now,
        };
        st.terms.insert(term.id, term.clone());
        Self::push_change(
            &mut st,
            None,
            "term",
            &term.name,
            "created",
            who,
            None,
            Some(serde_json::to_value(&term).unwrap_or_default()),
        );
        Ok(term)
    }

    async fn patch_term(&self, id: Uuid, req: &PatchTermRequest, who: &str) -> ApiResult<Term> {
        let mut st = self.state.write().unwrap();
        let term = st
            .terms
            .get_mut(&id)
            .ok_or_else(|| ApiError::NotFound(format!("term not found: {id}")))?;
        if let Some(def) = &req.definition {
            term.definition = def.clone();
        }
        if let Some(syns) = &req.synonyms {
            term.synonyms = syns.clone();
        }
        if let Some(parent) = req.parent_id {
            term.parent_id = parent;
        }
        if let Some(related) = &req.related_term_ids {
            term.related_term_ids = related.clone();
        }
        term.updated_at = Utc::now();
        let updated = term.clone();
        Self::push_change(
            &mut st,
            None,
            "term",
            &updated.name,
            "updated",
            who,
            None,
            Some(serde_json::to_value(&updated).unwrap_or_default()),
        );
        Ok(updated)
    }

    async fn list_owners(&self, asset_id: Option<Uuid>) -> ApiResult<Vec<Owner>> {
        let st = self.state.read().unwrap();
        let mut owners: Vec<Owner> = st
            .owners
            .values()
            .filter(|o| asset_id.map(|aid| o.asset_id == aid).unwrap_or(true))
            .cloned()
            .collect();
        owners.sort_by(|a, b| a.principal.cmp(&b.principal));
        Ok(owners)
    }

    async fn upsert_owner(&self, req: &UpsertOwnerRequest, who: &str) -> ApiResult<Owner> {
        let mut st = self.state.write().unwrap();
        if st
            .assets
            .get(&req.asset_id)
            .filter(|a| a.deleted_at.is_none())
            .is_none()
        {
            return Err(ApiError::NotFound(format!(
                "asset not found: {}",
                req.asset_id
            )));
        }
        let owner = Owner {
            asset_id: req.asset_id,
            principal: req.principal.clone(),
            principal_type: req.principal_type,
            role: req.role,
            created_at: Utc::now(),
        };
        st.owners.insert(
            (req.asset_id, req.principal.clone(), req.role),
            owner.clone(),
        );
        Self::push_change(
            &mut st,
            Some(req.asset_id),
            "owner",
            &req.principal,
            "assigned",
            who,
            None,
            Some(serde_json::to_value(&owner).unwrap_or_default()),
        );
        Ok(owner)
    }

    async fn delete_owner(
        &self,
        asset_id: Uuid,
        principal: &str,
        role: OwnerRole,
        who: &str,
    ) -> ApiResult<bool> {
        let mut st = self.state.write().unwrap();
        let removed = st
            .owners
            .remove(&(asset_id, principal.to_string(), role))
            .is_some();
        if removed {
            Self::push_change(
                &mut st,
                Some(asset_id),
                "owner",
                principal,
                "removed",
                who,
                Some(json!({ "asset_id": asset_id, "principal": principal, "role": role })),
                None,
            );
        }
        Ok(removed)
    }

    async fn list_changes(
        &self,
        urn: Option<&str>,
        asset_id: Option<Uuid>,
        since: Option<DateTime<Utc>>,
        limit: i64,
    ) -> ApiResult<Vec<ChangeRecord>> {
        let st = self.state.read().unwrap();
        let resolved_id = asset_id.or_else(|| urn.and_then(|u| st.urn_to_id.get(u).copied()));

        let mut changes: Vec<ChangeRecord> = st
            .changes
            .iter()
            .filter(|c| {
                if let Some(aid) = resolved_id {
                    if c.asset_id != Some(aid) {
                        return false;
                    }
                } else if let Some(u) = urn {
                    if c.entity_key != u {
                        return false;
                    }
                }
                if let Some(ts) = since {
                    if c.created_at < ts {
                        return false;
                    }
                }
                true
            })
            .cloned()
            .collect();

        changes.reverse();
        changes.truncate(limit.clamp(1, 500) as usize);
        Ok(changes)
    }
}

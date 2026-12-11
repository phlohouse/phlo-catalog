use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, QueryBuilder, Row, Transaction};
use uuid::Uuid;

use crate::error::{ApiError, ApiResult};
use crate::merge::{plan_upsert, AssetFields, ColumnFields, Existing};
use crate::models::{
    resolve_description, AnnotationLink, AssetDetail, AssetKind, AssetSummary,
    AssetUpsertedPayload, ChangeRecord, ColumnView, CreateTagRequest, CreateTermRequest,
    FacetBucket, FacetCounts, HumanColumnFields, LineageDirection, LineageEdge, LineageGraph,
    LineageNode, LineageRecordedPayload, LineageReplacedPayload, LineageSource, Owner, OwnerRole,
    PatchAssetRequest, PatchTagRequest, PatchTermRequest, PrincipalType, SearchFilter,
    SearchResponse, Signal, SignalRecordedPayload, StoredColumnFields, Tag, Term, UpsertOutcome,
    UpsertOwnerRequest,
};
use crate::store::CatalogStore;

#[derive(Clone)]
pub struct PostgresStore {
    pool: PgPool,
    signal_history_limit: i64,
}

impl PostgresStore {
    pub fn new(pool: PgPool, signal_history_limit: i64) -> Self {
        Self {
            pool,
            signal_history_limit: signal_history_limit.max(1),
        }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_change_tx(
        tx: &mut Transaction<'_, Postgres>,
        asset_id: Option<Uuid>,
        entity_type: &str,
        entity_key: &str,
        action: &str,
        who: &str,
        before: Option<Value>,
        after: Option<Value>,
    ) -> ApiResult<()> {
        sqlx::query(
            r#"
            INSERT INTO catalog.changes
                (id, asset_id, entity_type, entity_key, action, who, before_state, after_state)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            "#,
        )
        .bind(Uuid::now_v7())
        .bind(asset_id)
        .bind(entity_type)
        .bind(entity_key)
        .bind(action)
        .bind(who)
        .bind(before)
        .bind(after)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    async fn refresh_search_vector_tx(
        tx: &mut Transaction<'_, Postgres>,
        asset_id: Uuid,
    ) -> ApiResult<()> {
        sqlx::query(
            r#"
            UPDATE catalog.assets a
            SET search_vector =
                setweight(to_tsvector('english', coalesce(a.name, '') || ' ' || coalesce(a.namespace, '') || ' ' || coalesce(a.urn, '')), 'A') ||
                setweight(to_tsvector('english', coalesce((
                    SELECT string_agg(coalesce(ann.description, '') || ' ' || coalesce(ann.docs, ''), ' ')
                    FROM catalog.annotations ann
                    WHERE ann.asset_id = a.id
                ), '') || ' ' || coalesce(a.description, '')), 'B') ||
                setweight(to_tsvector('english', coalesce((
                    SELECT string_agg(c.name || ' ' || coalesce(c.description, ''), ' ')
                    FROM catalog.columns c
                    WHERE c.asset_id = a.id AND c.deleted_at IS NULL
                ), '')), 'C') ||
                setweight(to_tsvector('english', coalesce((
                    SELECT string_agg(t.name, ' ')
                    FROM catalog.asset_tags at
                    JOIN catalog.tags t ON t.id = at.tag_id
                    WHERE at.asset_id = a.id
                ), '') || ' ' || coalesce((
                    SELECT string_agg(tm.name || ' ' || coalesce(tm.definition, ''), ' ')
                    FROM catalog.asset_terms atm
                    JOIN catalog.terms tm ON tm.id = atm.term_id
                    WHERE atm.asset_id = a.id
                ), '')), 'C')
            WHERE a.id = $1
            "#,
        )
        .bind(asset_id)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    fn push_search_filters<'a>(qb: &mut QueryBuilder<'a, Postgres>, filter: &'a SearchFilter) {
        if let Some(q) = filter.q.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            qb.push(" AND (a.search_vector @@ plainto_tsquery('english', ");
            qb.push_bind(q);
            qb.push(") OR a.name % ");
            qb.push_bind(q);
            qb.push(" OR a.urn ILIKE ");
            qb.push_bind(format!("%{q}%"));
            qb.push(")");
        }
        if let Some(kind) = &filter.kind {
            qb.push(" AND a.kind = ").push_bind(kind);
        }
        if let Some(ns) = &filter.namespace {
            qb.push(" AND a.namespace = ").push_bind(ns);
        }
        if let Some(engine) = &filter.engine {
            qb.push(" AND a.engine = ").push_bind(engine);
        }
        if let Some(owner) = &filter.owner {
            qb.push(
                " AND EXISTS (SELECT 1 FROM catalog.owners o WHERE o.asset_id = a.id AND o.principal = ",
            )
            .push_bind(owner)
            .push(")");
        }
        if let Some(tag) = &filter.tag {
            qb.push(
                " AND EXISTS (SELECT 1 FROM catalog.asset_tags at JOIN catalog.tags t ON t.id = at.tag_id WHERE at.asset_id = a.id AND t.name = ",
            )
            .push_bind(tag)
            .push(")");
        }
        if let Some(term) = &filter.term {
            qb.push(
                " AND EXISTS (SELECT 1 FROM catalog.asset_terms atm JOIN catalog.terms tm ON tm.id = atm.term_id WHERE atm.asset_id = a.id AND tm.name = ",
            )
            .push_bind(term)
            .push(")");
        }
        if let Some(classification) = &filter.classification {
            qb.push(
                " AND EXISTS (SELECT 1 FROM catalog.columns c LEFT JOIN catalog.annotations ann ON ann.asset_id = c.asset_id AND ann.column_name = c.name WHERE c.asset_id = a.id AND c.deleted_at IS NULL AND COALESCE(ann.classification, c.classification) = ",
            )
            .push_bind(classification)
            .push(")");
        }
        if let Some(q_status) = &filter.quality_status {
            qb.push(" AND sq.status = ").push_bind(q_status);
        }
        if let Some(freshness) = &filter.freshness {
            qb.push(" AND sf.status = ").push_bind(freshness);
        }
    }

    async fn compute_facets(&self, matched_ids: &[Uuid]) -> ApiResult<FacetCounts> {
        if matched_ids.is_empty() {
            return Ok(FacetCounts::default());
        }

        let rows = sqlx::query(
            r#"
            SELECT facet, value, count FROM (
                SELECT 'kind' AS facet, kind AS value, COUNT(*)::bigint AS count
                FROM catalog.assets WHERE id = ANY($1) GROUP BY kind
                UNION ALL
                SELECT 'namespace', namespace, COUNT(*)::bigint
                FROM catalog.assets WHERE id = ANY($1) AND namespace <> '' GROUP BY namespace
                UNION ALL
                SELECT 'engine', engine, COUNT(*)::bigint
                FROM catalog.assets WHERE id = ANY($1) AND engine <> '' GROUP BY engine
                UNION ALL
                SELECT 'owner', principal, COUNT(DISTINCT asset_id)::bigint
                FROM catalog.owners WHERE asset_id = ANY($1) GROUP BY principal
                UNION ALL
                SELECT 'tag', t.name, COUNT(DISTINCT at.asset_id)::bigint
                FROM catalog.asset_tags at
                JOIN catalog.tags t ON t.id = at.tag_id
                WHERE at.asset_id = ANY($1) GROUP BY t.name
                UNION ALL
                SELECT 'term', tm.name, COUNT(DISTINCT atm.asset_id)::bigint
                FROM catalog.asset_terms atm
                JOIN catalog.terms tm ON tm.id = atm.term_id
                WHERE atm.asset_id = ANY($1) GROUP BY tm.name
                UNION ALL
                SELECT 'classification', COALESCE(ann.classification, c.classification), COUNT(DISTINCT c.asset_id)::bigint
                FROM catalog.columns c
                LEFT JOIN catalog.annotations ann
                    ON ann.asset_id = c.asset_id AND ann.column_name = c.name
                WHERE c.asset_id = ANY($1) AND c.deleted_at IS NULL
                  AND COALESCE(ann.classification, c.classification) IS NOT NULL
                GROUP BY COALESCE(ann.classification, c.classification)
                UNION ALL
                SELECT 'quality_status', s.status, COUNT(DISTINCT s.asset_id)::bigint
                FROM catalog.signals_latest s
                WHERE s.asset_id = ANY($1) AND s.kind = 'quality' GROUP BY s.status
                UNION ALL
                SELECT 'freshness', s.status, COUNT(DISTINCT s.asset_id)::bigint
                FROM catalog.signals_latest s
                WHERE s.asset_id = ANY($1) AND s.kind = 'freshness' GROUP BY s.status
            ) f
            ORDER BY facet ASC, count DESC, value ASC
            "#,
        )
        .bind(matched_ids)
        .fetch_all(&self.pool)
        .await?;

        let mut facets = FacetCounts::default();
        for r in rows {
            let facet: String = r.get("facet");
            let bucket = FacetBucket {
                value: r.get("value"),
                count: r.get("count"),
            };
            match facet.as_str() {
                "kind" => facets.kind.push(bucket),
                "namespace" => facets.namespace.push(bucket),
                "engine" => facets.engine.push(bucket),
                "owner" => facets.owner.push(bucket),
                "tag" => facets.tag.push(bucket),
                "term" => facets.term.push(bucket),
                "classification" => facets.classification.push(bucket),
                "quality_status" => facets.quality_status.push(bucket),
                "freshness" => facets.freshness.push(bucket),
                _ => {}
            }
        }
        Ok(facets)
    }

    async fn load_asset_detail(&self, id: Uuid) -> ApiResult<Option<AssetDetail>> {
        let row = sqlx::query(
            r#"
            SELECT id, urn, kind, name, namespace, engine, store, description,
                   schema_version, metadata, created_at, updated_at
            FROM catalog.assets
            WHERE id = $1 AND deleted_at IS NULL
            "#,
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let technical_desc: Option<String> = row.get("description");

        let ann_rows = sqlx::query(
            r#"
            SELECT column_name, description, docs, links, tags, classification
            FROM catalog.annotations
            WHERE asset_id = $1
            "#,
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await?;

        let mut asset_human_desc: Option<String> = None;
        let mut asset_docs: Option<String> = None;
        let mut asset_links: Vec<AnnotationLink> = Vec::new();
        let mut col_human: HashMap<String, HumanColumnFields> = HashMap::new();

        for ann in ann_rows {
            let col_name: String = ann.get("column_name");
            let desc: Option<String> = ann.get("description");
            if col_name.is_empty() {
                asset_human_desc = desc;
                asset_docs = ann.get("docs");
                let links_val: Value = ann.get("links");
                asset_links = serde_json::from_value(links_val).unwrap_or_default();
            } else {
                col_human.insert(
                    col_name,
                    HumanColumnFields {
                        description: desc,
                        tags: ann
                            .get::<Option<Vec<String>>, _>("tags")
                            .unwrap_or_default(),
                        classification: ann.get("classification"),
                    },
                );
            }
        }

        let (resolved_desc, desc_source) =
            resolve_description(asset_human_desc.as_deref(), technical_desc.as_deref());

        let col_rows = sqlx::query(
            r#"
            SELECT name, data_type, nullable, ordinal_position, description, tags, classification, masked_by
            FROM catalog.columns
            WHERE asset_id = $1 AND deleted_at IS NULL
            ORDER BY ordinal_position ASC, name ASC
            "#,
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await?;

        let columns = col_rows
            .into_iter()
            .map(|r| {
                let name: String = r.get("name");
                let data_type: String = r.get("data_type");
                let tech: Option<String> = r.get("description");
                let tags: Vec<String> = r.get("tags");
                let classification: Option<String> = r.get("classification");
                let masked_by: Option<String> = r.get("masked_by");
                ColumnView::resolve(
                    StoredColumnFields {
                        name: &name,
                        data_type: &data_type,
                        nullable: r.get("nullable"),
                        ordinal_position: r.get("ordinal_position"),
                        description: tech.as_deref(),
                        tags: &tags,
                        classification: classification.as_deref(),
                        masked_by: masked_by.as_deref(),
                    },
                    col_human.get(&name),
                )
            })
            .collect();

        let owners = self.list_owners(Some(id)).await?;

        let tag_rows = sqlx::query(
            r#"
            SELECT t.id, t.name, t.category, t.description, t.created_at, t.updated_at
            FROM catalog.asset_tags at
            JOIN catalog.tags t ON t.id = at.tag_id
            WHERE at.asset_id = $1
            ORDER BY t.name ASC
            "#,
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await?;

        let tags = tag_rows
            .into_iter()
            .map(|r| Tag {
                id: r.get("id"),
                name: r.get("name"),
                category: r.get("category"),
                description: r.get("description"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            })
            .collect();

        let term_rows = sqlx::query(
            r#"
            SELECT tm.id, tm.name, tm.definition, tm.synonyms, tm.parent_id, tm.related_term_ids,
                   tm.created_at, tm.updated_at
            FROM catalog.asset_terms atm
            JOIN catalog.terms tm ON tm.id = atm.term_id
            WHERE atm.asset_id = $1
            ORDER BY tm.name ASC
            "#,
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await?;

        let terms = term_rows
            .into_iter()
            .map(|r| Term {
                id: r.get("id"),
                name: r.get("name"),
                definition: r.get("definition"),
                synonyms: r.get("synonyms"),
                parent_id: r.get("parent_id"),
                related_term_ids: r.get("related_term_ids"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            })
            .collect();

        let signal_rows = sqlx::query(
            r#"
            SELECT asset_id, kind, status, payload, recorded_at
            FROM catalog.signals_latest
            WHERE asset_id = $1
            ORDER BY kind ASC
            "#,
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await?;

        let signals = signal_rows
            .into_iter()
            .map(|r| Signal {
                asset_id: r.get("asset_id"),
                kind: r.get("kind"),
                status: r.get("status"),
                payload: r.get("payload"),
                recorded_at: r.get("recorded_at"),
            })
            .collect();

        let kind_str: String = row.get("kind");

        Ok(Some(AssetDetail {
            id,
            urn: row.get("urn"),
            kind: AssetKind::from_db(&kind_str),
            name: row.get("name"),
            namespace: row.get("namespace"),
            engine: row.get("engine"),
            store: row.get("store"),
            description: resolved_desc,
            human_description: asset_human_desc,
            technical_description: technical_desc,
            description_source: desc_source,
            docs: asset_docs,
            links: asset_links,
            schema_version: row.get("schema_version"),
            metadata: row.get("metadata"),
            columns,
            owners,
            tags,
            terms,
            signals,
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        }))
    }
}

#[async_trait]
impl CatalogStore for PostgresStore {
    async fn health_check(&self) -> ApiResult<()> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    async fn upsert_asset(
        &self,
        payload: &AssetUpsertedPayload,
        who: &str,
    ) -> ApiResult<UpsertOutcome> {
        let mut tx = self.pool.begin().await?;

        let row = sqlx::query(
            r#"
            SELECT id, kind, name, namespace, engine, store, description, schema_version,
                   metadata, deleted_at
            FROM catalog.assets WHERE urn = $1 FOR UPDATE
            "#,
        )
        .bind(&payload.urn)
        .fetch_optional(&mut *tx)
        .await?;

        let existing = match &row {
            Some(r) => {
                let id: Uuid = r.get("id");
                let kind: String = r.get("kind");
                let deleted_at: Option<DateTime<Utc>> = r.get("deleted_at");
                let col_rows = sqlx::query(
                    r#"
                    SELECT name, data_type, nullable, ordinal_position, description, tags,
                           classification, masked_by
                    FROM catalog.columns
                    WHERE asset_id = $1 AND deleted_at IS NULL
                    ORDER BY ordinal_position, name
                    "#,
                )
                .bind(id)
                .fetch_all(&mut *tx)
                .await?;
                Some((
                    id,
                    Existing {
                        fields: AssetFields {
                            kind: AssetKind::from_db(&kind),
                            name: r.get("name"),
                            namespace: r.get("namespace"),
                            engine: r.get("engine"),
                            store: r.get("store"),
                            description: r.get("description"),
                            schema_version: r.get("schema_version"),
                            metadata: r.get("metadata"),
                        },
                        columns: col_rows
                            .iter()
                            .map(|c| ColumnFields {
                                name: c.get("name"),
                                data_type: c.get("data_type"),
                                nullable: c.get("nullable"),
                                ordinal_position: c.get("ordinal_position"),
                                description: c.get("description"),
                                tags: c.get("tags"),
                                classification: c.get("classification"),
                                masked_by: c.get("masked_by"),
                            })
                            .collect(),
                        deleted: deleted_at.is_some(),
                    },
                ))
            }
            None => None,
        };

        let plan = plan_upsert(existing.as_ref().map(|(_, e)| e), payload);
        let Some(action) = plan.action else {
            // Nothing changed: write nothing, so history and updated_at stay quiet.
            tx.rollback().await?;
            let id = existing.map(|(id, _)| id).unwrap_or_default();
            return Ok(UpsertOutcome {
                asset_id: id,
                restored: false,
            });
        };
        let f = &plan.fields;

        let asset_id = match &existing {
            Some((id, _)) => {
                sqlx::query(
                    r#"
                    UPDATE catalog.assets
                    SET kind = $2, name = $3, namespace = $4, engine = $5, store = $6,
                        description = $7, schema_version = $8, metadata = $9,
                        deleted_at = NULL, updated_at = now()
                    WHERE id = $1
                    "#,
                )
                .bind(id)
                .bind(f.kind.as_str())
                .bind(&f.name)
                .bind(&f.namespace)
                .bind(&f.engine)
                .bind(&f.store)
                .bind(&f.description)
                .bind(&f.schema_version)
                .bind(&f.metadata)
                .execute(&mut *tx)
                .await?;
                *id
            }
            None => {
                let id = Uuid::now_v7();
                sqlx::query(
                    r#"
                    INSERT INTO catalog.assets
                        (id, urn, kind, name, namespace, engine, store, description, schema_version, metadata)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                    "#,
                )
                .bind(id)
                .bind(&payload.urn)
                .bind(f.kind.as_str())
                .bind(&f.name)
                .bind(&f.namespace)
                .bind(&f.engine)
                .bind(&f.store)
                .bind(&f.description)
                .bind(&f.schema_version)
                .bind(&f.metadata)
                .execute(&mut *tx)
                .await?;
                id
            }
        };

        // Sync columns only when the push carried a column list: upsert incoming
        // (clearing deleted_at to resurrect dropped columns) and soft-delete the
        // rest. Never touches catalog.annotations.
        if let Some(columns) = &plan.columns {
            let names: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
            for col in columns {
                sqlx::query(
                    r#"
                    INSERT INTO catalog.columns
                        (asset_id, name, data_type, nullable, ordinal_position, description, tags, classification, masked_by, deleted_at)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NULL)
                    ON CONFLICT (asset_id, name) DO UPDATE SET
                        data_type = EXCLUDED.data_type,
                        nullable = EXCLUDED.nullable,
                        ordinal_position = EXCLUDED.ordinal_position,
                        description = EXCLUDED.description,
                        tags = EXCLUDED.tags,
                        classification = EXCLUDED.classification,
                        masked_by = EXCLUDED.masked_by,
                        deleted_at = NULL,
                        updated_at = now()
                    "#,
                )
                .bind(asset_id)
                .bind(&col.name)
                .bind(&col.data_type)
                .bind(col.nullable)
                .bind(col.ordinal_position)
                .bind(&col.description)
                .bind(&col.tags)
                .bind(&col.classification)
                .bind(&col.masked_by)
                .execute(&mut *tx)
                .await?;
            }
            sqlx::query(
                r#"
                UPDATE catalog.columns
                SET deleted_at = now(), updated_at = now()
                WHERE asset_id = $1 AND deleted_at IS NULL AND NOT (name = ANY($2))
                "#,
            )
            .bind(asset_id)
            .bind(&names)
            .execute(&mut *tx)
            .await?;
        }

        Self::refresh_search_vector_tx(&mut tx, asset_id).await?;
        Self::record_change_tx(
            &mut tx,
            Some(asset_id),
            "asset",
            &payload.urn,
            action,
            who,
            plan.before,
            plan.after,
        )
        .await?;

        tx.commit().await?;
        Ok(UpsertOutcome {
            asset_id,
            restored: action == "restored",
        })
    }

    async fn soft_delete_asset(&self, urn: &str, who: &str) -> ApiResult<bool> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(
            "UPDATE catalog.assets SET deleted_at = now(), updated_at = now() WHERE urn = $1 AND deleted_at IS NULL RETURNING id",
        )
        .bind(urn)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(row) = row else {
            tx.rollback().await?;
            return Ok(false);
        };

        let asset_id: Uuid = row.get("id");
        Self::record_change_tx(
            &mut tx,
            Some(asset_id),
            "asset",
            urn,
            "deleted",
            who,
            Some(json!({ "urn": urn })),
            None,
        )
        .await?;

        tx.commit().await?;
        Ok(true)
    }

    async fn record_lineage(&self, payload: &LineageRecordedPayload, who: &str) -> ApiResult<()> {
        let mut tx = self.pool.begin().await?;

        let upstream = sqlx::query("SELECT id FROM catalog.assets WHERE urn = $1")
            .bind(&payload.upstream_urn)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| {
                ApiError::NotFound(format!(
                    "upstream asset not found: {}",
                    payload.upstream_urn
                ))
            })?;
        let downstream = sqlx::query("SELECT id FROM catalog.assets WHERE urn = $1")
            .bind(&payload.downstream_urn)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| {
                ApiError::NotFound(format!(
                    "downstream asset not found: {}",
                    payload.downstream_urn
                ))
            })?;

        let upstream_id: Uuid = upstream.get("id");
        let downstream_id: Uuid = downstream.get("id");
        let col_map = payload
            .column_map
            .as_ref()
            .map(|m| serde_json::to_value(m).unwrap_or_else(|_| json!({})))
            .unwrap_or_else(|| json!({}));

        sqlx::query(
            r#"
            INSERT INTO catalog.lineage
                (upstream_id, downstream_id, source, column_map, run_id, recorded_at)
            VALUES ($1, $2, $3, $4, $5, now())
            ON CONFLICT (upstream_id, downstream_id, source) DO UPDATE SET
                column_map = EXCLUDED.column_map,
                run_id = EXCLUDED.run_id,
                recorded_at = now()
            "#,
        )
        .bind(upstream_id)
        .bind(downstream_id)
        .bind(payload.source.as_str())
        .bind(&col_map)
        .bind(&payload.run_id)
        .execute(&mut *tx)
        .await?;

        Self::record_change_tx(
            &mut tx,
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
                "run_id": payload.run_id,
            })),
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }

    async fn replace_lineage(
        &self,
        payload: &LineageReplacedPayload,
        who: &str,
    ) -> ApiResult<usize> {
        let mut tx = self.pool.begin().await?;
        let downstream_id: Uuid =
            sqlx::query_scalar("SELECT id FROM catalog.assets WHERE urn = $1")
                .bind(&payload.downstream_urn)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| {
                    ApiError::NotFound(format!(
                        "downstream asset not found: {}",
                        payload.downstream_urn
                    ))
                })?;

        let mut upstream_ids = Vec::with_capacity(payload.upstreams.len());
        for up in &payload.upstreams {
            let id: Uuid = sqlx::query_scalar("SELECT id FROM catalog.assets WHERE urn = $1")
                .bind(&up.urn)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| {
                    ApiError::NotFound(format!("upstream asset not found: {}", up.urn))
                })?;
            upstream_ids.push(id);
        }

        let existing: Vec<Uuid> = sqlx::query_scalar(
            "SELECT upstream_id FROM catalog.lineage WHERE downstream_id = $1 AND source = $2",
        )
        .bind(downstream_id)
        .bind(payload.source.as_str())
        .fetch_all(&mut *tx)
        .await?;

        let removed_urns: Vec<String> = sqlx::query_scalar(
            r#"
            WITH gone AS (
                DELETE FROM catalog.lineage
                WHERE downstream_id = $1 AND source = $2 AND NOT (upstream_id = ANY($3))
                RETURNING upstream_id
            )
            SELECT a.urn FROM gone JOIN catalog.assets a ON a.id = gone.upstream_id
            "#,
        )
        .bind(downstream_id)
        .bind(payload.source.as_str())
        .bind(&upstream_ids)
        .fetch_all(&mut *tx)
        .await?;

        let mut added_urns = Vec::new();
        for (up, id) in payload.upstreams.iter().zip(&upstream_ids) {
            if !existing.contains(id) {
                added_urns.push(up.urn.clone());
            }
            let col_map = up
                .column_map
                .as_ref()
                .map(|m| serde_json::to_value(m).unwrap_or_else(|_| json!({})))
                .unwrap_or_else(|| json!({}));
            sqlx::query(
                r#"
                INSERT INTO catalog.lineage
                    (upstream_id, downstream_id, source, column_map, run_id, recorded_at)
                VALUES ($1, $2, $3, $4, $5, now())
                ON CONFLICT (upstream_id, downstream_id, source) DO UPDATE SET
                    column_map = EXCLUDED.column_map,
                    run_id = EXCLUDED.run_id,
                    recorded_at = now()
                "#,
            )
            .bind(id)
            .bind(downstream_id)
            .bind(payload.source.as_str())
            .bind(&col_map)
            .bind(&payload.run_id)
            .execute(&mut *tx)
            .await?;
        }

        if !removed_urns.is_empty() || !added_urns.is_empty() {
            added_urns.sort();
            Self::record_change_tx(
                &mut tx,
                Some(downstream_id),
                "lineage",
                &payload.downstream_urn,
                "replaced",
                who,
                Some(json!({ "removed": removed_urns })),
                Some(json!({ "added": added_urns, "source": payload.source })),
            )
            .await?;
        }
        tx.commit().await?;
        Ok(removed_urns.len())
    }

    async fn delete_lineage(
        &self,
        upstream_id: Uuid,
        downstream_id: Uuid,
        source: LineageSource,
        who: &str,
    ) -> ApiResult<bool> {
        let mut tx = self.pool.begin().await?;
        let key: Option<String> = sqlx::query_scalar(
            r#"
            WITH gone AS (
                DELETE FROM catalog.lineage
                WHERE upstream_id = $1 AND downstream_id = $2 AND source = $3
                RETURNING upstream_id, downstream_id
            )
            SELECT u.urn || '->' || d.urn
            FROM gone
            JOIN catalog.assets u ON u.id = gone.upstream_id
            JOIN catalog.assets d ON d.id = gone.downstream_id
            "#,
        )
        .bind(upstream_id)
        .bind(downstream_id)
        .bind(source.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(key) = key else {
            tx.rollback().await?;
            return Ok(false);
        };
        Self::record_change_tx(
            &mut tx,
            Some(downstream_id),
            "lineage",
            &key,
            "deleted",
            who,
            Some(json!({ "source": source })),
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn urn_known(&self, urn: &str) -> ApiResult<bool> {
        let found: Option<Uuid> =
            sqlx::query_scalar("SELECT id FROM catalog.assets WHERE urn = $1")
                .bind(urn)
                .fetch_optional(&self.pool)
                .await?;
        Ok(found.is_some())
    }

    async fn record_signal(&self, payload: &SignalRecordedPayload, who: &str) -> ApiResult<()> {
        let mut tx = self.pool.begin().await?;

        let row =
            sqlx::query("SELECT id FROM catalog.assets WHERE urn = $1 AND deleted_at IS NULL")
                .bind(&payload.urn)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| ApiError::NotFound(format!("asset not found: {}", payload.urn)))?;

        let asset_id: Uuid = row.get("id");
        let recorded_at = payload.recorded_at.unwrap_or_else(Utc::now);
        let body = if payload.payload.is_null() {
            json!({})
        } else {
            payload.payload.clone()
        };

        sqlx::query(
            r#"
            INSERT INTO catalog.signals_latest (asset_id, kind, status, payload, recorded_at)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (asset_id, kind) DO UPDATE SET
                status = EXCLUDED.status,
                payload = EXCLUDED.payload,
                recorded_at = EXCLUDED.recorded_at
            "#,
        )
        .bind(asset_id)
        .bind(&payload.kind)
        .bind(&payload.status)
        .bind(&body)
        .bind(recorded_at)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            r#"
            INSERT INTO catalog.signal_history (id, asset_id, kind, status, payload, recorded_at)
            VALUES ($1, $2, $3, $4, $5, $6)
            "#,
        )
        .bind(Uuid::now_v7())
        .bind(asset_id)
        .bind(&payload.kind)
        .bind(&payload.status)
        .bind(&body)
        .bind(recorded_at)
        .execute(&mut *tx)
        .await?;

        // Retain bounded history per (asset_id, kind).
        sqlx::query(
            r#"
            DELETE FROM catalog.signal_history
            WHERE id IN (
                SELECT id FROM catalog.signal_history
                WHERE asset_id = $1 AND kind = $2
                ORDER BY recorded_at DESC
                OFFSET $3
            )
            "#,
        )
        .bind(asset_id)
        .bind(&payload.kind)
        .bind(self.signal_history_limit)
        .execute(&mut *tx)
        .await?;

        let _ = who; // signals are high-frequency operational facts; latest + signal_history capture them.
        tx.commit().await?;
        Ok(())
    }

    async fn list_active_urns_with_prefix(&self, prefix: &str) -> ApiResult<Vec<String>> {
        let pattern = format!("{prefix}%");
        let rows =
            sqlx::query("SELECT urn FROM catalog.assets WHERE deleted_at IS NULL AND urn LIKE $1")
                .bind(pattern)
                .fetch_all(&self.pool)
                .await?;
        Ok(rows.into_iter().map(|r| r.get("urn")).collect())
    }

    async fn purge_soft_deleted(&self, retention_days: i64) -> ApiResult<u64> {
        let res = sqlx::query(
            "DELETE FROM catalog.assets WHERE deleted_at IS NOT NULL AND deleted_at < now() - make_interval(days => $1)",
        )
        .bind(retention_days as i32)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    async fn search_assets(&self, filter: &SearchFilter) -> ApiResult<SearchResponse> {
        // First collect all matching asset IDs so facet counts reflect the full result set.
        let mut id_qb = QueryBuilder::<Postgres>::new(
            r#"
            SELECT a.id
            FROM catalog.assets a
            LEFT JOIN catalog.signals_latest sq
                ON sq.asset_id = a.id AND sq.kind = 'quality'
            LEFT JOIN catalog.signals_latest sf
                ON sf.asset_id = a.id AND sf.kind = 'freshness'
            WHERE a.deleted_at IS NULL
            "#,
        );
        Self::push_search_filters(&mut id_qb, filter);
        let matched_ids: Vec<Uuid> = id_qb.build_query_scalar().fetch_all(&self.pool).await?;
        let total = matched_ids.len() as i64;
        let facets = self.compute_facets(&matched_ids).await?;

        if matched_ids.is_empty() {
            return Ok(SearchResponse {
                items: Vec::new(),
                total: 0,
                facets,
            });
        }

        let mut qb = QueryBuilder::<Postgres>::new(
            r#"
            SELECT a.id, a.urn, a.kind, a.name, a.namespace, a.engine, a.store,
                   a.description AS tech_desc,
                   ann.description AS human_desc,
                   a.schema_version, a.created_at, a.updated_at,
                   sq.status AS quality_status,
                   sf.status AS freshness_status
            FROM catalog.assets a
            LEFT JOIN catalog.annotations ann
                ON ann.asset_id = a.id AND ann.column_name = ''
            LEFT JOIN catalog.signals_latest sq
                ON sq.asset_id = a.id AND sq.kind = 'quality'
            LEFT JOIN catalog.signals_latest sf
                ON sf.asset_id = a.id AND sf.kind = 'freshness'
            WHERE a.id = ANY(
            "#,
        );
        qb.push_bind(&matched_ids);
        qb.push(")");

        if let Some(q) = filter.q.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            qb.push(" ORDER BY ts_rank(coalesce(a.search_vector, ''::tsvector), plainto_tsquery('english', ");
            qb.push_bind(q);
            qb.push(")) DESC, similarity(a.name, ");
            qb.push_bind(q);
            qb.push(") DESC, a.name ASC");
        } else {
            qb.push(" ORDER BY a.updated_at DESC, a.name ASC");
        }

        let limit = filter.limit.clamp(1, 200);
        let offset = filter.offset.max(0);
        qb.push(" LIMIT ").push_bind(limit);
        qb.push(" OFFSET ").push_bind(offset);

        let rows = qb.build().fetch_all(&self.pool).await?;

        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            let id: Uuid = row.get("id");
            let kind_str: String = row.get("kind");
            let namespace: String = row.get("namespace");
            let engine: String = row.get("engine");
            let tech_desc: Option<String> = row.get("tech_desc");
            let human_desc: Option<String> = row.get("human_desc");
            let quality_status: Option<String> = row.get("quality_status");
            let freshness_status: Option<String> = row.get("freshness_status");
            let (desc, source) = resolve_description(human_desc.as_deref(), tech_desc.as_deref());

            let owners = self.list_owners(Some(id)).await?;
            let tags: Vec<String> = sqlx::query_scalar(
                "SELECT t.name FROM catalog.asset_tags at JOIN catalog.tags t ON t.id = at.tag_id WHERE at.asset_id = $1 ORDER BY t.name",
            )
            .bind(id)
            .fetch_all(&self.pool)
            .await?;
            let terms: Vec<String> = sqlx::query_scalar(
                "SELECT tm.name FROM catalog.asset_terms atm JOIN catalog.terms tm ON tm.id = atm.term_id WHERE atm.asset_id = $1 ORDER BY tm.name",
            )
            .bind(id)
            .fetch_all(&self.pool)
            .await?;

            items.push(AssetSummary {
                id,
                urn: row.get("urn"),
                kind: AssetKind::from_db(&kind_str),
                name: row.get("name"),
                namespace,
                engine,
                store: row.get("store"),
                description: desc,
                human_description: human_desc,
                technical_description: tech_desc,
                description_source: source,
                schema_version: row.get("schema_version"),
                owners,
                tags,
                terms,
                quality_status,
                freshness_status,
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            });
        }

        Ok(SearchResponse {
            items,
            total,
            facets,
        })
    }

    async fn get_asset(&self, id: Uuid) -> ApiResult<Option<AssetDetail>> {
        self.load_asset_detail(id).await
    }

    async fn get_asset_by_urn(&self, urn: &str) -> ApiResult<Option<AssetDetail>> {
        let id: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM catalog.assets WHERE urn = $1 AND deleted_at IS NULL",
        )
        .bind(urn)
        .fetch_optional(&self.pool)
        .await?;

        match id {
            Some(id) => self.load_asset_detail(id).await,
            None => Ok(None),
        }
    }

    async fn get_lineage(
        &self,
        id: Uuid,
        direction: LineageDirection,
        depth: i32,
        include_columns: bool,
    ) -> ApiResult<LineageGraph> {
        let max_depth = depth.clamp(1, 20);
        let root_exists: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM catalog.assets WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        if root_exists.is_none() {
            return Err(ApiError::NotFound(format!("asset not found: {id}")));
        }

        let mut node_depths: HashMap<Uuid, i32> = HashMap::from([(id, 0)]);
        let mut edges_seen: HashSet<(Uuid, Uuid, String)> = HashSet::new();
        let mut edges: Vec<LineageEdge> = Vec::new();

        if matches!(direction, LineageDirection::Up | LineageDirection::Both) {
            let rows = sqlx::query(
                r#"
                WITH RECURSIVE walk(node_id, depth) AS (
                    SELECT $1::uuid, 0
                    UNION ALL
                    SELECT l.upstream_id, w.depth + 1
                    FROM walk w
                    JOIN catalog.lineage l ON l.downstream_id = w.node_id
                    WHERE w.depth < $2
                )
                SELECT DISTINCT
                    l.upstream_id, u.urn AS upstream_urn,
                    l.downstream_id, d.urn AS downstream_urn,
                    l.source, l.column_map, l.run_id, l.recorded_at,
                    w.depth + 1 AS hop_depth
                FROM walk w
                JOIN catalog.lineage l ON l.downstream_id = w.node_id
                JOIN catalog.assets u ON u.id = l.upstream_id AND u.deleted_at IS NULL
                JOIN catalog.assets d ON d.id = l.downstream_id AND d.deleted_at IS NULL
                WHERE w.depth < $2
                "#,
            )
            .bind(id)
            .bind(max_depth)
            .fetch_all(&self.pool)
            .await?;

            for r in rows {
                let up: Uuid = r.get("upstream_id");
                let down: Uuid = r.get("downstream_id");
                let src: String = r.get("source");
                let hop: i32 = r.get("hop_depth");
                node_depths
                    .entry(up)
                    .and_modify(|d| *d = (*d).min(-hop))
                    .or_insert(-hop);
                if edges_seen.insert((up, down, src.clone())) {
                    let col_map: Value = r.get("column_map");
                    edges.push(LineageEdge {
                        upstream_id: up,
                        upstream_urn: r.get("upstream_urn"),
                        downstream_id: down,
                        downstream_urn: r.get("downstream_urn"),
                        source: LineageSource::from_db(&src),
                        column_map: if include_columns {
                            serde_json::from_value(col_map).ok()
                        } else {
                            None
                        },
                        run_id: r.get("run_id"),
                        recorded_at: r.get("recorded_at"),
                    });
                }
            }
        }

        if matches!(direction, LineageDirection::Down | LineageDirection::Both) {
            let rows = sqlx::query(
                r#"
                WITH RECURSIVE walk(node_id, depth) AS (
                    SELECT $1::uuid, 0
                    UNION ALL
                    SELECT l.downstream_id, w.depth + 1
                    FROM walk w
                    JOIN catalog.lineage l ON l.upstream_id = w.node_id
                    WHERE w.depth < $2
                )
                SELECT DISTINCT
                    l.upstream_id, u.urn AS upstream_urn,
                    l.downstream_id, d.urn AS downstream_urn,
                    l.source, l.column_map, l.run_id, l.recorded_at,
                    w.depth + 1 AS hop_depth
                FROM walk w
                JOIN catalog.lineage l ON l.upstream_id = w.node_id
                JOIN catalog.assets u ON u.id = l.upstream_id AND u.deleted_at IS NULL
                JOIN catalog.assets d ON d.id = l.downstream_id AND d.deleted_at IS NULL
                WHERE w.depth < $2
                "#,
            )
            .bind(id)
            .bind(max_depth)
            .fetch_all(&self.pool)
            .await?;

            for r in rows {
                let up: Uuid = r.get("upstream_id");
                let down: Uuid = r.get("downstream_id");
                let src: String = r.get("source");
                let hop: i32 = r.get("hop_depth");
                node_depths
                    .entry(down)
                    .and_modify(|d| *d = (*d).min(hop))
                    .or_insert(hop);
                if edges_seen.insert((up, down, src.clone())) {
                    let col_map: Value = r.get("column_map");
                    edges.push(LineageEdge {
                        upstream_id: up,
                        upstream_urn: r.get("upstream_urn"),
                        downstream_id: down,
                        downstream_urn: r.get("downstream_urn"),
                        source: LineageSource::from_db(&src),
                        column_map: if include_columns {
                            serde_json::from_value(col_map).ok()
                        } else {
                            None
                        },
                        run_id: r.get("run_id"),
                        recorded_at: r.get("recorded_at"),
                    });
                }
            }
        }

        let ids: Vec<Uuid> = node_depths.keys().copied().collect();
        let node_rows = sqlx::query(
            "SELECT id, urn, kind, name, namespace FROM catalog.assets WHERE id = ANY($1) AND deleted_at IS NULL",
        )
        .bind(&ids)
        .fetch_all(&self.pool)
        .await?;

        let nodes = node_rows
            .into_iter()
            .map(|r| {
                let nid: Uuid = r.get("id");
                let kind_str: String = r.get("kind");
                LineageNode {
                    id: nid,
                    urn: r.get("urn"),
                    kind: AssetKind::from_db(&kind_str),
                    name: r.get("name"),
                    namespace: r.get("namespace"),
                    depth: *node_depths.get(&nid).unwrap_or(&0),
                }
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
        let mut tx = self.pool.begin().await?;

        let urn: String = sqlx::query_scalar(
            "SELECT urn FROM catalog.assets WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("asset not found: {id}")))?;

        if patch.description.is_some() || patch.docs.is_some() || patch.links.is_some() {
            let prev = sqlx::query(
                "SELECT version, description, docs, links FROM catalog.annotations WHERE asset_id = $1 AND column_name = ''",
            )
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;

            let (next_ver, prev_desc, prev_docs, prev_links) = match prev {
                Some(r) => (
                    r.get::<i32, _>("version") + 1,
                    r.get::<Option<String>, _>("description"),
                    r.get::<Option<String>, _>("docs"),
                    r.get::<Value, _>("links"),
                ),
                None => (1, None, None, json!([])),
            };

            let new_desc = patch.description.clone().or(prev_desc.clone());
            let new_docs = patch.docs.clone().or(prev_docs.clone());
            let new_links = patch
                .links
                .as_ref()
                .map(|l| serde_json::to_value(l).unwrap_or_else(|_| json!([])))
                .unwrap_or_else(|| prev_links.clone());

            sqlx::query(
                r#"
                INSERT INTO catalog.annotations (asset_id, column_name, version, description, docs, links, updated_by, updated_at)
                VALUES ($1, '', $2, $3, $4, $5, $6, now())
                ON CONFLICT (asset_id, column_name) DO UPDATE SET
                    version = EXCLUDED.version,
                    description = EXCLUDED.description,
                    docs = EXCLUDED.docs,
                    links = EXCLUDED.links,
                    updated_by = EXCLUDED.updated_by,
                    updated_at = now()
                "#,
            )
            .bind(id)
            .bind(next_ver)
            .bind(&new_desc)
            .bind(&new_docs)
            .bind(&new_links)
            .bind(who)
            .execute(&mut *tx)
            .await?;

            Self::record_change_tx(
                &mut tx,
                Some(id),
                "annotation",
                &urn,
                "updated",
                who,
                Some(json!({ "description": prev_desc, "docs": prev_docs, "links": prev_links })),
                Some(json!({ "description": new_desc, "docs": new_docs, "links": new_links })),
            )
            .await?;
        }

        for col_patch in &patch.columns {
            let prev = sqlx::query(
                "SELECT version, description, docs, links, tags, classification FROM catalog.annotations WHERE asset_id = $1 AND column_name = $2",
            )
            .bind(id)
            .bind(&col_patch.name)
            .fetch_optional(&mut *tx)
            .await?;

            let (next_ver, prev_desc, prev_docs, prev_links, prev_tags, prev_class) = match prev {
                Some(r) => (
                    r.get::<i32, _>("version") + 1,
                    r.get::<Option<String>, _>("description"),
                    r.get::<Option<String>, _>("docs"),
                    r.get::<Value, _>("links"),
                    r.get::<Option<Vec<String>>, _>("tags"),
                    r.get::<Option<String>, _>("classification"),
                ),
                None => (1, None, None, json!([]), None, None),
            };

            let new_desc = col_patch.description.clone().or(prev_desc.clone());
            let new_docs = col_patch.docs.clone().or(prev_docs.clone());
            let new_links = col_patch
                .links
                .as_ref()
                .map(|l| serde_json::to_value(l).unwrap_or_else(|_| json!([])))
                .unwrap_or_else(|| prev_links.clone());
            let new_tags = col_patch.tags.clone().or(prev_tags.clone());
            let new_class = match &col_patch.classification {
                Some(v) => v.clone().filter(|c| !c.trim().is_empty()),
                None => prev_class.clone(),
            };

            sqlx::query(
                r#"
                INSERT INTO catalog.annotations (asset_id, column_name, version, description, docs, links, tags, classification, updated_by, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, now())
                ON CONFLICT (asset_id, column_name) DO UPDATE SET
                    version = EXCLUDED.version,
                    description = EXCLUDED.description,
                    docs = EXCLUDED.docs,
                    links = EXCLUDED.links,
                    tags = EXCLUDED.tags,
                    classification = EXCLUDED.classification,
                    updated_by = EXCLUDED.updated_by,
                    updated_at = now()
                "#,
            )
            .bind(id)
            .bind(&col_patch.name)
            .bind(next_ver)
            .bind(&new_desc)
            .bind(&new_docs)
            .bind(&new_links)
            .bind(&new_tags)
            .bind(&new_class)
            .bind(who)
            .execute(&mut *tx)
            .await?;

            Self::record_change_tx(
                &mut tx,
                Some(id),
                "column_annotation",
                &format!("{urn}.{}", col_patch.name),
                "updated",
                who,
                Some(json!({ "description": prev_desc, "tags": prev_tags, "classification": prev_class })),
                Some(json!({ "description": new_desc, "tags": new_tags, "classification": new_class })),
            )
            .await?;
        }

        if let Some(tag_names) = &patch.tag_names {
            sqlx::query("DELETE FROM catalog.asset_tags WHERE asset_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            for name in tag_names {
                let tag_id: Uuid = sqlx::query_scalar(
                    r#"
                    INSERT INTO catalog.tags (id, name) VALUES ($1, $2)
                    ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
                    RETURNING id
                    "#,
                )
                .bind(Uuid::now_v7())
                .bind(name)
                .fetch_one(&mut *tx)
                .await?;
                sqlx::query(
                    "INSERT INTO catalog.asset_tags (asset_id, tag_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                )
                .bind(id)
                .bind(tag_id)
                .execute(&mut *tx)
                .await?;
            }
            Self::record_change_tx(
                &mut tx,
                Some(id),
                "asset_tags",
                &urn,
                "updated",
                who,
                None,
                Some(json!({ "tags": tag_names })),
            )
            .await?;
        }

        if let Some(term_names) = &patch.term_names {
            sqlx::query("DELETE FROM catalog.asset_terms WHERE asset_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            for name in term_names {
                let term_id: Option<Uuid> =
                    sqlx::query_scalar("SELECT id FROM catalog.terms WHERE name = $1")
                        .bind(name)
                        .fetch_optional(&mut *tx)
                        .await?;
                let term_id = term_id.ok_or_else(|| {
                    ApiError::BadRequest(format!("unknown glossary term: {name}"))
                })?;
                sqlx::query(
                    "INSERT INTO catalog.asset_terms (asset_id, term_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                )
                .bind(id)
                .bind(term_id)
                .execute(&mut *tx)
                .await?;
            }
            Self::record_change_tx(
                &mut tx,
                Some(id),
                "asset_terms",
                &urn,
                "updated",
                who,
                None,
                Some(json!({ "terms": term_names })),
            )
            .await?;
        }

        Self::refresh_search_vector_tx(&mut tx, id).await?;
        tx.commit().await?;

        self.load_asset_detail(id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("asset not found: {id}")))
    }

    async fn list_tags(&self) -> ApiResult<Vec<Tag>> {
        let rows = sqlx::query(
            "SELECT id, name, category, description, created_at, updated_at FROM catalog.tags ORDER BY name ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| Tag {
                id: r.get("id"),
                name: r.get("name"),
                category: r.get("category"),
                description: r.get("description"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    async fn create_tag(&self, req: &CreateTagRequest, who: &str) -> ApiResult<Tag> {
        let mut tx = self.pool.begin().await?;
        let id = Uuid::now_v7();
        let row = sqlx::query(
            r#"
            INSERT INTO catalog.tags (id, name, category, description)
            VALUES ($1, $2, $3, $4)
            RETURNING id, name, category, description, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&req.name)
        .bind(&req.category)
        .bind(&req.description)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| match &e {
            sqlx::Error::Database(db) if db.is_unique_violation() => {
                ApiError::Conflict(format!("tag already exists: {}", req.name))
            }
            _ => ApiError::Database(e),
        })?;

        let tag = Tag {
            id: row.get("id"),
            name: row.get("name"),
            category: row.get("category"),
            description: row.get("description"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        };

        Self::record_change_tx(
            &mut tx,
            None,
            "tag",
            &tag.name,
            "created",
            who,
            None,
            Some(serde_json::to_value(&tag).unwrap_or_default()),
        )
        .await?;

        tx.commit().await?;
        Ok(tag)
    }

    async fn patch_tag(&self, id: Uuid, req: &PatchTagRequest, who: &str) -> ApiResult<Tag> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(
            r#"
            UPDATE catalog.tags
            SET category = COALESCE($2, category),
                description = COALESCE($3, description),
                updated_at = now()
            WHERE id = $1
            RETURNING id, name, category, description, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&req.category)
        .bind(&req.description)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("tag not found: {id}")))?;

        let tag = Tag {
            id: row.get("id"),
            name: row.get("name"),
            category: row.get("category"),
            description: row.get("description"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        };

        Self::record_change_tx(
            &mut tx,
            None,
            "tag",
            &tag.name,
            "updated",
            who,
            None,
            Some(serde_json::to_value(&tag).unwrap_or_default()),
        )
        .await?;

        tx.commit().await?;
        Ok(tag)
    }

    async fn delete_tag(&self, id: Uuid, who: &str) -> ApiResult<bool> {
        let mut tx = self.pool.begin().await?;
        // asset_tags rows go with the tag (ON DELETE CASCADE).
        let affected: Vec<Uuid> =
            sqlx::query_scalar("SELECT asset_id FROM catalog.asset_tags WHERE tag_id = $1")
                .bind(id)
                .fetch_all(&mut *tx)
                .await?;
        let row = sqlx::query("DELETE FROM catalog.tags WHERE id = $1 RETURNING name, category")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
        let Some(row) = row else {
            tx.rollback().await?;
            return Ok(false);
        };
        let name: String = row.get("name");
        let category: String = row.get("category");
        for asset_id in affected {
            Self::refresh_search_vector_tx(&mut tx, asset_id).await?;
        }
        Self::record_change_tx(
            &mut tx,
            None,
            "tag",
            &name,
            "deleted",
            who,
            Some(json!({ "name": name, "category": category })),
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn delete_term(&self, id: Uuid, who: &str) -> ApiResult<bool> {
        let mut tx = self.pool.begin().await?;
        let affected: Vec<Uuid> =
            sqlx::query_scalar("SELECT asset_id FROM catalog.asset_terms WHERE term_id = $1")
                .bind(id)
                .fetch_all(&mut *tx)
                .await?;
        // Child terms' parent_id is cleared by ON DELETE SET NULL; asset links cascade.
        let row = sqlx::query("DELETE FROM catalog.terms WHERE id = $1 RETURNING name, definition")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
        let Some(row) = row else {
            tx.rollback().await?;
            return Ok(false);
        };
        sqlx::query(
            "UPDATE catalog.terms SET related_term_ids = array_remove(related_term_ids, $1) WHERE $1 = ANY(related_term_ids)",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;
        let name: String = row.get("name");
        let definition: String = row.get("definition");
        for asset_id in affected {
            Self::refresh_search_vector_tx(&mut tx, asset_id).await?;
        }
        Self::record_change_tx(
            &mut tx,
            None,
            "term",
            &name,
            "deleted",
            who,
            Some(json!({ "name": name, "definition": definition })),
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn list_terms(&self) -> ApiResult<Vec<Term>> {
        let rows = sqlx::query(
            "SELECT id, name, definition, synonyms, parent_id, related_term_ids, created_at, updated_at FROM catalog.terms ORDER BY name ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| Term {
                id: r.get("id"),
                name: r.get("name"),
                definition: r.get("definition"),
                synonyms: r.get("synonyms"),
                parent_id: r.get("parent_id"),
                related_term_ids: r.get("related_term_ids"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    async fn list_term_asset_counts(&self) -> ApiResult<HashMap<Uuid, i64>> {
        let rows = sqlx::query(
            r#"
            SELECT atm.term_id, COUNT(DISTINCT atm.asset_id)::bigint AS cnt
            FROM catalog.asset_terms atm
            JOIN catalog.assets a ON a.id = atm.asset_id AND a.deleted_at IS NULL
            GROUP BY atm.term_id
            "#,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get("term_id"), r.get("cnt")))
            .collect())
    }

    async fn list_assets_for_term(&self, term_id: Uuid) -> ApiResult<Vec<AssetSummary>> {
        let term_name: Option<String> =
            sqlx::query_scalar("SELECT name FROM catalog.terms WHERE id = $1")
                .bind(term_id)
                .fetch_optional(&self.pool)
                .await?;
        let Some(name) = term_name else {
            return Err(ApiError::NotFound(format!("term not found: {term_id}")));
        };
        let res = self
            .search_assets(&SearchFilter {
                term: Some(name),
                limit: 200,
                offset: 0,
                ..SearchFilter::default()
            })
            .await?;
        Ok(res.items)
    }

    async fn list_all_asset_details(&self) -> ApiResult<Vec<AssetDetail>> {
        let ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM catalog.assets WHERE deleted_at IS NULL ORDER BY urn ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut details = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(d) = self.load_asset_detail(id).await? {
                details.push(d);
            }
        }
        Ok(details)
    }

    async fn list_all_lineage_edges(&self) -> ApiResult<Vec<LineageEdge>> {
        let rows = sqlx::query(
            r#"
            SELECT l.upstream_id, u.urn AS upstream_urn,
                   l.downstream_id, d.urn AS downstream_urn,
                   l.source, l.column_map, l.run_id, l.recorded_at
            FROM catalog.lineage l
            JOIN catalog.assets u ON u.id = l.upstream_id AND u.deleted_at IS NULL
            JOIN catalog.assets d ON d.id = l.downstream_id AND d.deleted_at IS NULL
            ORDER BY u.urn ASC, d.urn ASC, l.source ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let src: String = r.get("source");
                let col_map: Value = r.get("column_map");
                LineageEdge {
                    upstream_id: r.get("upstream_id"),
                    upstream_urn: r.get("upstream_urn"),
                    downstream_id: r.get("downstream_id"),
                    downstream_urn: r.get("downstream_urn"),
                    source: LineageSource::from_db(&src),
                    column_map: serde_json::from_value(col_map).ok(),
                    run_id: r.get("run_id"),
                    recorded_at: r.get("recorded_at"),
                }
            })
            .collect())
    }

    async fn create_term(&self, req: &CreateTermRequest, who: &str) -> ApiResult<Term> {
        let mut tx = self.pool.begin().await?;
        let id = Uuid::now_v7();
        let row = sqlx::query(
            r#"
            INSERT INTO catalog.terms (id, name, definition, synonyms, parent_id, related_term_ids)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING id, name, definition, synonyms, parent_id, related_term_ids, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&req.name)
        .bind(&req.definition)
        .bind(&req.synonyms)
        .bind(req.parent_id)
        .bind(&req.related_term_ids)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| match &e {
            sqlx::Error::Database(db) if db.is_unique_violation() => {
                ApiError::Conflict(format!("term already exists: {}", req.name))
            }
            _ => ApiError::Database(e),
        })?;

        let term = Term {
            id: row.get("id"),
            name: row.get("name"),
            definition: row.get("definition"),
            synonyms: row.get("synonyms"),
            parent_id: row.get("parent_id"),
            related_term_ids: row.get("related_term_ids"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        };

        Self::record_change_tx(
            &mut tx,
            None,
            "term",
            &term.name,
            "created",
            who,
            None,
            Some(serde_json::to_value(&term).unwrap_or_default()),
        )
        .await?;

        tx.commit().await?;
        Ok(term)
    }

    async fn patch_term(&self, id: Uuid, req: &PatchTermRequest, who: &str) -> ApiResult<Term> {
        let mut tx = self.pool.begin().await?;
        let existing = sqlx::query(
            "SELECT id, name, definition, synonyms, parent_id, related_term_ids FROM catalog.terms WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("term not found: {id}")))?;

        let def = req
            .definition
            .clone()
            .unwrap_or_else(|| existing.get("definition"));
        let syns = req
            .synonyms
            .clone()
            .unwrap_or_else(|| existing.get("synonyms"));
        let parent = match req.parent_id {
            Some(p) => p,
            None => existing.get("parent_id"),
        };
        let related = req
            .related_term_ids
            .clone()
            .unwrap_or_else(|| existing.get("related_term_ids"));

        let row = sqlx::query(
            r#"
            UPDATE catalog.terms
            SET definition = $2, synonyms = $3, parent_id = $4, related_term_ids = $5, updated_at = now()
            WHERE id = $1
            RETURNING id, name, definition, synonyms, parent_id, related_term_ids, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&def)
        .bind(&syns)
        .bind(parent)
        .bind(&related)
        .fetch_one(&mut *tx)
        .await?;

        let term = Term {
            id: row.get("id"),
            name: row.get("name"),
            definition: row.get("definition"),
            synonyms: row.get("synonyms"),
            parent_id: row.get("parent_id"),
            related_term_ids: row.get("related_term_ids"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        };

        Self::record_change_tx(
            &mut tx,
            None,
            "term",
            &term.name,
            "updated",
            who,
            None,
            Some(serde_json::to_value(&term).unwrap_or_default()),
        )
        .await?;

        tx.commit().await?;
        Ok(term)
    }

    async fn list_owners(&self, asset_id: Option<Uuid>) -> ApiResult<Vec<Owner>> {
        let rows = match asset_id {
            Some(aid) => {
                sqlx::query(
                    "SELECT asset_id, principal, principal_type, role, created_at FROM catalog.owners WHERE asset_id = $1 ORDER BY principal ASC",
                )
                .bind(aid)
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query(
                    "SELECT asset_id, principal, principal_type, role, created_at FROM catalog.owners ORDER BY principal ASC",
                )
                .fetch_all(&self.pool)
                .await?
            }
        };

        Ok(rows
            .into_iter()
            .map(|r| {
                let pt: String = r.get("principal_type");
                let role: String = r.get("role");
                Owner {
                    asset_id: r.get("asset_id"),
                    principal: r.get("principal"),
                    principal_type: PrincipalType::from_db(&pt),
                    role: OwnerRole::from_db(&role),
                    created_at: r.get("created_at"),
                }
            })
            .collect())
    }

    async fn upsert_owner(&self, req: &UpsertOwnerRequest, who: &str) -> ApiResult<Owner> {
        let mut tx = self.pool.begin().await?;
        let exists: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM catalog.assets WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(req.asset_id)
        .fetch_optional(&mut *tx)
        .await?;
        if exists.is_none() {
            return Err(ApiError::NotFound(format!(
                "asset not found: {}",
                req.asset_id
            )));
        }

        let row = sqlx::query(
            r#"
            INSERT INTO catalog.owners (asset_id, principal, principal_type, role)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (asset_id, principal, role) DO UPDATE SET
                principal_type = EXCLUDED.principal_type
            RETURNING asset_id, principal, principal_type, role, created_at
            "#,
        )
        .bind(req.asset_id)
        .bind(&req.principal)
        .bind(req.principal_type.as_str())
        .bind(req.role.as_str())
        .fetch_one(&mut *tx)
        .await?;

        let pt: String = row.get("principal_type");
        let role: String = row.get("role");
        let owner = Owner {
            asset_id: row.get("asset_id"),
            principal: row.get("principal"),
            principal_type: PrincipalType::from_db(&pt),
            role: OwnerRole::from_db(&role),
            created_at: row.get("created_at"),
        };

        Self::record_change_tx(
            &mut tx,
            Some(req.asset_id),
            "owner",
            &req.principal,
            "assigned",
            who,
            None,
            Some(serde_json::to_value(&owner).unwrap_or_default()),
        )
        .await?;

        tx.commit().await?;
        Ok(owner)
    }

    async fn delete_owner(
        &self,
        asset_id: Uuid,
        principal: &str,
        role: OwnerRole,
        who: &str,
    ) -> ApiResult<bool> {
        let mut tx = self.pool.begin().await?;
        let res = sqlx::query(
            "DELETE FROM catalog.owners WHERE asset_id = $1 AND principal = $2 AND role = $3",
        )
        .bind(asset_id)
        .bind(principal)
        .bind(role.as_str())
        .execute(&mut *tx)
        .await?;

        if res.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok(false);
        }

        Self::record_change_tx(
            &mut tx,
            Some(asset_id),
            "owner",
            principal,
            "removed",
            who,
            Some(json!({ "asset_id": asset_id, "principal": principal, "role": role })),
            None,
        )
        .await?;

        tx.commit().await?;
        Ok(true)
    }

    async fn list_changes(
        &self,
        urn: Option<&str>,
        asset_id: Option<Uuid>,
        since: Option<DateTime<Utc>>,
        limit: i64,
    ) -> ApiResult<Vec<ChangeRecord>> {
        let resolved_id = match (asset_id, urn) {
            (Some(id), _) => Some(id),
            (None, Some(u)) => {
                sqlx::query_scalar("SELECT id FROM catalog.assets WHERE urn = $1")
                    .bind(u)
                    .fetch_optional(&self.pool)
                    .await?
            }
            (None, None) => None,
        };

        let mut qb = QueryBuilder::<Postgres>::new(
            "SELECT id, asset_id, entity_type, entity_key, action, who, before_state, after_state, created_at FROM catalog.changes WHERE 1=1",
        );

        if let Some(aid) = resolved_id {
            qb.push(" AND asset_id = ").push_bind(aid);
        } else if let Some(u) = urn {
            qb.push(" AND entity_key = ").push_bind(u);
        }
        if let Some(ts) = since {
            qb.push(" AND created_at >= ").push_bind(ts);
        }

        qb.push(" ORDER BY created_at DESC LIMIT ")
            .push_bind(limit.clamp(1, 500));

        let rows = qb.build().fetch_all(&self.pool).await?;
        Ok(rows
            .into_iter()
            .map(|r| ChangeRecord {
                id: r.get("id"),
                asset_id: r.get("asset_id"),
                entity_type: r.get("entity_type"),
                entity_key: r.get("entity_key"),
                action: r.get("action"),
                who: r.get("who"),
                before: r.get("before_state"),
                after: r.get("after_state"),
                created_at: r.get("created_at"),
            })
            .collect())
    }
}

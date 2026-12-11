pub mod memory;
pub mod postgres;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::error::ApiResult;
use crate::models::{
    AssetDetail, AssetUpsertedPayload, ChangeRecord, CreateTagRequest, CreateTermRequest,
    LineageDirection, LineageGraph, LineageRecordedPayload, LineageReplacedPayload, Owner,
    PatchAssetRequest, PatchTagRequest, PatchTermRequest, SearchFilter, SearchResponse,
    SignalRecordedPayload, Tag, Term, UpsertOutcome, UpsertOwnerRequest,
};

#[async_trait]
pub trait CatalogStore: Send + Sync {
    async fn health_check(&self) -> ApiResult<()>;

    // Ingestion & technical metadata
    async fn upsert_asset(
        &self,
        payload: &AssetUpsertedPayload,
        who: &str,
    ) -> ApiResult<UpsertOutcome>;
    async fn soft_delete_asset(&self, urn: &str, who: &str) -> ApiResult<bool>;
    async fn record_lineage(&self, payload: &LineageRecordedPayload, who: &str) -> ApiResult<()>;
    /// Sets the upstreams of one source for a downstream asset; returns how many
    /// edges were removed.
    async fn replace_lineage(
        &self,
        payload: &LineageReplacedPayload,
        who: &str,
    ) -> ApiResult<usize>;
    async fn delete_lineage(
        &self,
        upstream_id: Uuid,
        downstream_id: Uuid,
        source: crate::models::LineageSource,
        who: &str,
    ) -> ApiResult<bool>;
    /// Whether any asset, live or soft-deleted, has this URN.
    async fn urn_known(&self, urn: &str) -> ApiResult<bool>;
    async fn record_signal(&self, payload: &SignalRecordedPayload, who: &str) -> ApiResult<()>;
    async fn list_active_urns_with_prefix(&self, prefix: &str) -> ApiResult<Vec<String>>;
    async fn purge_soft_deleted(&self, retention_days: i64) -> ApiResult<u64>;

    // Queries
    async fn search_assets(&self, filter: &SearchFilter) -> ApiResult<SearchResponse>;
    async fn get_asset(&self, id: Uuid) -> ApiResult<Option<AssetDetail>>;
    async fn get_asset_by_urn(&self, urn: &str) -> ApiResult<Option<AssetDetail>>;
    async fn get_lineage(
        &self,
        id: Uuid,
        direction: LineageDirection,
        depth: i32,
        include_columns: bool,
    ) -> ApiResult<LineageGraph>;

    // Human metadata edits
    async fn patch_asset(
        &self,
        id: Uuid,
        patch: &PatchAssetRequest,
        who: &str,
    ) -> ApiResult<AssetDetail>;

    // Tags
    async fn list_tags(&self) -> ApiResult<Vec<Tag>>;
    async fn create_tag(&self, req: &CreateTagRequest, who: &str) -> ApiResult<Tag>;
    async fn patch_tag(&self, id: Uuid, req: &PatchTagRequest, who: &str) -> ApiResult<Tag>;
    /// Removes a tag and its asset assignments.
    async fn delete_tag(&self, id: Uuid, who: &str) -> ApiResult<bool>;

    // Glossary terms
    async fn list_terms(&self) -> ApiResult<Vec<Term>>;
    async fn list_term_asset_counts(&self) -> ApiResult<std::collections::HashMap<Uuid, i64>>;
    async fn list_assets_for_term(
        &self,
        term_id: Uuid,
    ) -> ApiResult<Vec<crate::models::AssetSummary>>;
    async fn create_term(&self, req: &CreateTermRequest, who: &str) -> ApiResult<Term>;
    async fn patch_term(&self, id: Uuid, req: &PatchTermRequest, who: &str) -> ApiResult<Term>;
    /// Removes a glossary term, its asset links and references from related
    /// terms; child terms move to the top level.
    async fn delete_term(&self, id: Uuid, who: &str) -> ApiResult<bool>;

    // Full snapshot helpers for exports (OpenMetadata, DataHub, YAML)
    async fn list_all_asset_details(&self) -> ApiResult<Vec<AssetDetail>>;
    async fn list_all_lineage_edges(&self) -> ApiResult<Vec<crate::models::LineageEdge>>;

    // Owners
    async fn list_owners(&self, asset_id: Option<Uuid>) -> ApiResult<Vec<Owner>>;
    async fn upsert_owner(&self, req: &UpsertOwnerRequest, who: &str) -> ApiResult<Owner>;
    async fn delete_owner(
        &self,
        asset_id: Uuid,
        principal: &str,
        role: crate::models::OwnerRole,
        who: &str,
    ) -> ApiResult<bool>;

    // Change history
    async fn list_changes(
        &self,
        urn: Option<&str>,
        asset_id: Option<Uuid>,
        since: Option<DateTime<Utc>>,
        limit: i64,
    ) -> ApiResult<Vec<ChangeRecord>>;
}

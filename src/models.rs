use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssetKind {
    Table,
    View,
    Model,
    Source,
    Dashboard,
    File,
    MlModel,
}

impl AssetKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::View => "view",
            Self::Model => "model",
            Self::Source => "source",
            Self::Dashboard => "dashboard",
            Self::File => "file",
            Self::MlModel => "ml_model",
        }
    }

    pub fn from_db(s: &str) -> Self {
        match s {
            "table" => Self::Table,
            "view" => Self::View,
            "model" => Self::Model,
            "source" => Self::Source,
            "dashboard" => Self::Dashboard,
            "file" => Self::File,
            "ml_model" => Self::MlModel,
            _ => Self::Table,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DescriptionSource {
    Human,
    Technical,
    None,
}

pub fn resolve_description(
    human: Option<&str>,
    technical: Option<&str>,
) -> (Option<String>, DescriptionSource) {
    if let Some(h) = human.map(str::trim).filter(|s| !s.is_empty()) {
        return (Some(h.to_string()), DescriptionSource::Human);
    }
    if let Some(t) = technical.map(str::trim).filter(|s| !s.is_empty()) {
        return (Some(t.to_string()), DescriptionSource::Technical);
    }
    (None, DescriptionSource::None)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnnotationLink {
    pub label: String,
    pub url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Annotation {
    pub asset_id: Uuid,
    pub column_name: String,
    pub version: i32,
    pub description: Option<String>,
    pub docs: Option<String>,
    pub links: Vec<AnnotationLink>,
    pub updated_by: String,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnView {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub ordinal_position: i32,
    pub description: Option<String>,
    pub human_description: Option<String>,
    pub technical_description: Option<String>,
    pub description_source: DescriptionSource,
    pub tags: Vec<String>,
    pub classification: Option<String>,
    /// Masking policy name only; sample values are never stored or returned.
    pub masked_by: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrincipalType {
    User,
    Group,
}

impl PrincipalType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Group => "group",
        }
    }

    pub fn from_db(s: &str) -> Self {
        match s {
            "group" => Self::Group,
            _ => Self::User,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnerRole {
    Owner,
    Steward,
    Expert,
}

impl OwnerRole {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Steward => "steward",
            Self::Expert => "expert",
        }
    }

    pub fn from_db(s: &str) -> Self {
        match s {
            "steward" => Self::Steward,
            "expert" => Self::Expert,
            _ => Self::Owner,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Owner {
    pub asset_id: Uuid,
    pub principal: String,
    pub principal_type: PrincipalType,
    pub role: OwnerRole,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tag {
    pub id: Uuid,
    pub name: String,
    pub category: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Term {
    pub id: Uuid,
    pub name: String,
    pub definition: String,
    pub synonyms: Vec<String>,
    pub parent_id: Option<Uuid>,
    pub related_term_ids: Vec<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Signal {
    pub asset_id: Uuid,
    pub kind: String,
    pub status: String,
    pub payload: Value,
    pub recorded_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LineageSource {
    Phlo,
    Openlineage,
    Manual,
}

impl LineageSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Phlo => "phlo",
            Self::Openlineage => "openlineage",
            Self::Manual => "manual",
        }
    }

    pub fn from_db(s: &str) -> Self {
        match s {
            "openlineage" => Self::Openlineage,
            "manual" => Self::Manual,
            _ => Self::Phlo,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LineageEdge {
    pub upstream_id: Uuid,
    pub upstream_urn: String,
    pub downstream_id: Uuid,
    pub downstream_urn: String,
    pub source: LineageSource,
    #[serde(default)]
    pub column_map: Option<BTreeMap<String, Vec<String>>>,
    pub run_id: Option<String>,
    pub recorded_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LineageNode {
    pub id: Uuid,
    pub urn: String,
    pub kind: AssetKind,
    pub name: String,
    pub namespace: String,
    pub depth: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LineageGraph {
    pub root_id: Uuid,
    pub nodes: Vec<LineageNode>,
    pub edges: Vec<LineageEdge>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangeRecord {
    pub id: Uuid,
    pub asset_id: Option<Uuid>,
    pub entity_type: String,
    pub entity_key: String,
    pub action: String,
    pub who: String,
    pub before: Option<Value>,
    pub after: Option<Value>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetSummary {
    pub id: Uuid,
    pub urn: String,
    pub kind: AssetKind,
    pub name: String,
    pub namespace: String,
    pub engine: String,
    pub store: String,
    pub description: Option<String>,
    pub human_description: Option<String>,
    pub technical_description: Option<String>,
    pub description_source: DescriptionSource,
    pub schema_version: Option<String>,
    pub owners: Vec<Owner>,
    pub tags: Vec<String>,
    pub terms: Vec<String>,
    pub quality_status: Option<String>,
    pub freshness_status: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetDetail {
    pub id: Uuid,
    pub urn: String,
    pub kind: AssetKind,
    pub name: String,
    pub namespace: String,
    pub engine: String,
    pub store: String,
    pub description: Option<String>,
    pub human_description: Option<String>,
    pub technical_description: Option<String>,
    pub description_source: DescriptionSource,
    pub docs: Option<String>,
    pub links: Vec<AnnotationLink>,
    pub schema_version: Option<String>,
    pub metadata: Value,
    pub columns: Vec<ColumnView>,
    pub owners: Vec<Owner>,
    pub tags: Vec<Tag>,
    pub terms: Vec<Term>,
    pub signals: Vec<Signal>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

// --- Push Event & Sync Contracts ---

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnUpsert {
    pub name: String,
    pub data_type: String,
    #[serde(default = "default_true")]
    pub nullable: bool,
    #[serde(default)]
    pub ordinal_position: i32,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub classification: Option<String>,
    #[serde(default)]
    pub masked_by: Option<String>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetUpsertedPayload {
    pub urn: String,
    pub kind: AssetKind,
    pub name: String,
    #[serde(default)]
    pub namespace: String,
    #[serde(default)]
    pub engine: String,
    #[serde(default)]
    pub store: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub schema_version: Option<String>,
    #[serde(default)]
    pub metadata: Value,
    #[serde(default)]
    pub columns: Vec<ColumnUpsert>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LineageRecordedPayload {
    pub upstream_urn: String,
    pub downstream_urn: String,
    #[serde(default = "default_lineage_source")]
    pub source: LineageSource,
    #[serde(default)]
    pub column_map: Option<BTreeMap<String, Vec<String>>>,
    #[serde(default)]
    pub run_id: Option<String>,
}

fn default_lineage_source() -> LineageSource {
    LineageSource::Phlo
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetDeletedPayload {
    pub urn: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalRecordedPayload {
    pub urn: String,
    pub kind: String,
    #[serde(default = "default_signal_status")]
    pub status: String,
    #[serde(default)]
    pub payload: Value,
    #[serde(default)]
    pub recorded_at: Option<DateTime<Utc>>,
}

fn default_signal_status() -> String {
    "unknown".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event_type", content = "data")]
pub enum CatalogEvent {
    #[serde(rename = "catalog.asset.upserted")]
    AssetUpserted(AssetUpsertedPayload),
    #[serde(rename = "catalog.lineage.recorded")]
    LineageRecorded(LineageRecordedPayload),
    #[serde(rename = "catalog.asset.deleted")]
    AssetDeleted(AssetDeletedPayload),
    #[serde(rename = "catalog.signal.recorded")]
    SignalRecorded(SignalRecordedPayload),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum EventsRequest {
    Single(Box<CatalogEvent>),
    Batch { events: Vec<CatalogEvent> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestResult {
    pub accepted: usize,
    pub upserted_assets: usize,
    pub restored_assets: usize,
    pub deleted_assets: usize,
    pub recorded_lineage: usize,
    pub recorded_signals: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapSyncRequest {
    #[serde(default)]
    pub assets: Vec<AssetUpsertedPayload>,
    #[serde(default)]
    pub lineage: Vec<LineageRecordedPayload>,
    #[serde(default)]
    pub signals: Vec<SignalRecordedPayload>,
    /// When true, active assets matching `prune_prefix` (defaults to `"phlo:"`)
    /// that are omitted from `assets` are soft-deleted.
    #[serde(default)]
    pub prune_missing: bool,
    #[serde(default)]
    pub prune_prefix: Option<String>,
}

// --- Human Metadata Patch & CRUD Payloads ---

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnAnnotationPatch {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub docs: Option<String>,
    #[serde(default)]
    pub links: Option<Vec<AnnotationLink>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PatchAssetRequest {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub docs: Option<String>,
    #[serde(default)]
    pub links: Option<Vec<AnnotationLink>>,
    #[serde(default)]
    pub tag_names: Option<Vec<String>>,
    #[serde(default)]
    pub term_names: Option<Vec<String>>,
    #[serde(default)]
    pub columns: Vec<ColumnAnnotationPatch>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTagRequest {
    pub name: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PatchTagRequest {
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTermRequest {
    pub name: String,
    #[serde(default)]
    pub definition: String,
    #[serde(default)]
    pub synonyms: Vec<String>,
    #[serde(default)]
    pub parent_id: Option<Uuid>,
    #[serde(default)]
    pub related_term_ids: Vec<Uuid>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PatchTermRequest {
    #[serde(default)]
    pub definition: Option<String>,
    #[serde(default)]
    pub synonyms: Option<Vec<String>>,
    #[serde(default)]
    pub parent_id: Option<Option<Uuid>>,
    #[serde(default)]
    pub related_term_ids: Option<Vec<Uuid>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertOwnerRequest {
    pub asset_id: Uuid,
    pub principal: String,
    #[serde(default = "default_principal_type")]
    pub principal_type: PrincipalType,
    #[serde(default = "default_owner_role")]
    pub role: OwnerRole,
}

fn default_principal_type() -> PrincipalType {
    PrincipalType::User
}

fn default_owner_role() -> OwnerRole {
    OwnerRole::Owner
}

// --- Search & Facets ---

#[derive(Debug, Clone, Default)]
pub struct SearchFilter {
    pub q: Option<String>,
    pub kind: Option<String>,
    pub namespace: Option<String>,
    pub engine: Option<String>,
    pub owner: Option<String>,
    pub tag: Option<String>,
    pub term: Option<String>,
    pub classification: Option<String>,
    pub quality_status: Option<String>,
    pub freshness: Option<String>,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FacetBucket {
    pub value: String,
    pub count: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FacetCounts {
    pub kind: Vec<FacetBucket>,
    pub namespace: Vec<FacetBucket>,
    pub engine: Vec<FacetBucket>,
    pub owner: Vec<FacetBucket>,
    pub tag: Vec<FacetBucket>,
    pub term: Vec<FacetBucket>,
    pub classification: Vec<FacetBucket>,
    pub quality_status: Vec<FacetBucket>,
    pub freshness: Vec<FacetBucket>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResponse {
    pub items: Vec<AssetSummary>,
    pub total: i64,
    pub facets: FacetCounts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineageDirection {
    Up,
    Down,
    Both,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TermTreeNode {
    pub term: Term,
    pub asset_count: i64,
    pub children: Vec<TermTreeNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportAssetYaml {
    pub urn: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub docs: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<AnnotationLink>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owners: Vec<ExportOwnerYaml>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub terms: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub columns: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportOwnerYaml {
    pub principal: String,
    pub principal_type: PrincipalType,
    pub role: OwnerRole,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogYamlExport {
    pub version: u32,
    pub generated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<Tag>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub terms: Vec<Term>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assets: Vec<ExportAssetYaml>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertOutcome {
    pub asset_id: Uuid,
    pub restored: bool,
}

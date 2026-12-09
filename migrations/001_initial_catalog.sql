-- phlo-catalog initial schema (ADR 0072 step 1: initial_catalog)
-- Requires Postgres 16+ (phlo ships Postgres 18 with pg_trgm in contrib).

CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE SCHEMA IF NOT EXISTS catalog;

-- Core catalogued assets. `id` is a stable UUIDv7 minted when first seen;
-- `urn` is the unique natural key (phlo:<project>:<namespace>.<name> or ext:<system>:<path>).
CREATE TABLE IF NOT EXISTS catalog.assets (
    id UUID PRIMARY KEY,
    urn TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK (kind IN ('table', 'view', 'model', 'source', 'dashboard', 'file', 'ml_model')),
    name TEXT NOT NULL,
    namespace TEXT NOT NULL DEFAULT '',
    engine TEXT NOT NULL DEFAULT '',
    store TEXT NOT NULL DEFAULT '',
    description TEXT,
    schema_version TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    search_vector TSVECTOR,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    deleted_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_catalog_assets_active_urn
    ON catalog.assets (urn) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_catalog_assets_facets
    ON catalog.assets (kind, namespace, engine, store) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_catalog_assets_search_vector
    ON catalog.assets USING GIN (search_vector);
CREATE INDEX IF NOT EXISTS idx_catalog_assets_name_trgm
    ON catalog.assets USING GIN (name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_catalog_assets_urn_trgm
    ON catalog.assets USING GIN (urn gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_catalog_assets_deleted_at
    ON catalog.assets (deleted_at) WHERE deleted_at IS NOT NULL;

-- Columns belong to an asset, keyed by (asset_id, name).
-- Dropped columns are soft-deleted and resurrected with their human metadata if they reappear.
CREATE TABLE IF NOT EXISTS catalog.columns (
    asset_id UUID NOT NULL REFERENCES catalog.assets(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    data_type TEXT NOT NULL,
    nullable BOOLEAN NOT NULL DEFAULT true,
    ordinal_position INTEGER NOT NULL DEFAULT 0,
    description TEXT,
    tags TEXT[] NOT NULL DEFAULT '{}',
    classification TEXT,
    masked_by TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    deleted_at TIMESTAMPTZ,
    PRIMARY KEY (asset_id, name)
);

CREATE INDEX IF NOT EXISTS idx_catalog_columns_classification
    ON catalog.columns (classification) WHERE deleted_at IS NULL AND classification IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_catalog_columns_name_trgm
    ON catalog.columns USING GIN (name gin_trgm_ops);

-- Asset and column lineage edges referencing stable asset UUIDs.
CREATE TABLE IF NOT EXISTS catalog.lineage (
    upstream_id UUID NOT NULL REFERENCES catalog.assets(id) ON DELETE CASCADE,
    downstream_id UUID NOT NULL REFERENCES catalog.assets(id) ON DELETE CASCADE,
    source TEXT NOT NULL CHECK (source IN ('phlo', 'openlineage', 'manual')),
    column_map JSONB NOT NULL DEFAULT '{}'::jsonb,
    run_id TEXT,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (upstream_id, downstream_id, source)
);

CREATE INDEX IF NOT EXISTS idx_catalog_lineage_downstream
    ON catalog.lineage (downstream_id);

-- Human-assigned owners referencing stable asset UUIDs.
CREATE TABLE IF NOT EXISTS catalog.owners (
    asset_id UUID NOT NULL REFERENCES catalog.assets(id) ON DELETE CASCADE,
    principal TEXT NOT NULL,
    principal_type TEXT NOT NULL DEFAULT 'user' CHECK (principal_type IN ('user', 'group')),
    role TEXT NOT NULL CHECK (role IN ('owner', 'steward', 'expert')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, principal, role)
);

CREATE INDEX IF NOT EXISTS idx_catalog_owners_principal
    ON catalog.owners (principal);

-- Controlled tags and asset-tag associations.
CREATE TABLE IF NOT EXISTS catalog.tags (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    category TEXT NOT NULL DEFAULT '',
    description TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS catalog.asset_tags (
    asset_id UUID NOT NULL REFERENCES catalog.assets(id) ON DELETE CASCADE,
    tag_id UUID NOT NULL REFERENCES catalog.tags(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, tag_id)
);

CREATE INDEX IF NOT EXISTS idx_catalog_asset_tags_tag
    ON catalog.asset_tags (tag_id);

-- Business glossary terms (hierarchical) and asset-term associations.
CREATE TABLE IF NOT EXISTS catalog.terms (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    definition TEXT NOT NULL DEFAULT '',
    synonyms TEXT[] NOT NULL DEFAULT '{}',
    parent_id UUID REFERENCES catalog.terms(id) ON DELETE SET NULL,
    related_term_ids UUID[] NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS catalog.asset_terms (
    asset_id UUID NOT NULL REFERENCES catalog.assets(id) ON DELETE CASCADE,
    term_id UUID NOT NULL REFERENCES catalog.terms(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, term_id)
);

CREATE INDEX IF NOT EXISTS idx_catalog_asset_terms_term
    ON catalog.asset_terms (term_id);

-- Human-editable, versioned annotations for assets (column_name = '') or columns (column_name <> '').
-- Technical pushes never overwrite annotations.
CREATE TABLE IF NOT EXISTS catalog.annotations (
    asset_id UUID NOT NULL REFERENCES catalog.assets(id) ON DELETE CASCADE,
    column_name TEXT NOT NULL DEFAULT '',
    version INTEGER NOT NULL DEFAULT 1,
    description TEXT,
    docs TEXT,
    links JSONB NOT NULL DEFAULT '[]'::jsonb,
    updated_by TEXT NOT NULL DEFAULT 'system',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, column_name)
);

-- Read-only operational signals pushed from phlo (freshness, last_run, quality, contract, row_count, retention, access_policies).
-- Stores latest per (asset_id, kind) in catalog.signals_latest plus bounded history in catalog.signal_history.
CREATE TABLE IF NOT EXISTS catalog.signals_latest (
    asset_id UUID NOT NULL REFERENCES catalog.assets(id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'unknown',
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, kind)
);

CREATE INDEX IF NOT EXISTS idx_catalog_signals_latest_kind_status
    ON catalog.signals_latest (kind, status);

CREATE TABLE IF NOT EXISTS catalog.signal_history (
    id UUID PRIMARY KEY,
    asset_id UUID NOT NULL REFERENCES catalog.assets(id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'unknown',
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_catalog_signal_history_asset_kind_time
    ON catalog.signal_history (asset_id, kind, recorded_at DESC);

-- Append-only history of every metadata change (who, what, when, before, after).
CREATE TABLE IF NOT EXISTS catalog.changes (
    id UUID PRIMARY KEY,
    asset_id UUID REFERENCES catalog.assets(id) ON DELETE SET NULL,
    entity_type TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    action TEXT NOT NULL,
    who TEXT NOT NULL,
    before_state JSONB,
    after_state JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_catalog_changes_asset_time
    ON catalog.changes (asset_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_catalog_changes_time
    ON catalog.changes (created_at DESC);

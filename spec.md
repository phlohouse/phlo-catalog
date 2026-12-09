# phlo-catalog: specification

## 1. Purpose

A lightweight data catalogue for phlo lakehouses, in the same spirit as phlo-observe and phlo-transform: a standalone project with its own repo, release and image, and a thin phlo plugin (`phlo-catalog-plugin`) that wires it in. It replaces the need for OpenMetadata or DataHub in most deployments, at a fraction of the footprint.

## 2. Goals

- **One container.** It needs Postgres, which phlo already runs, and nothing else: no Elasticsearch, no Airflow, no JVM.
- **Under 256 MB of RAM** idle, and starts in under 5 seconds.
- **Plug and play.** `phlo services add catalog` works in a fresh `phlo init` project with zero settings.
- **Push, not crawl.** phlo already knows its assets, so it pushes metadata events. Crawling is optional, for systems outside phlo.
- **Capability based.** Any engine, table store or source that declares the `catalog_metadata` capability is catalogued. There are no engine names in core.
- **Opt-in hardening.** It uses phlo's sign-in and RBAC when they're on, and stays open in dev when they're off.

## 3. Non-goals (v1 of the catalogue)

- Data profiling at scale. It reuses phlo's quality results and stats instead.
- Workflow and approvals UI. phlo's `approve=` owns that.
- Collaboration features such as chat, tasks and announcements.
- Being a general enterprise catalogue for hundreds of external systems.

## 4. Concepts and data model

| Entity       | Key fields                                                                                                                                            |
| ------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Asset`      | id (UUIDv7), urn (unique), kind (table, view, model, source, dashboard, file, ml_model), name, namespace, engine, store, description (technical), schema_version, created_at, updated_at, deleted_at |
| `Column`     | asset_id, name, type, nullable, description (technical), tags, classification (e.g. pii), masked_by, deleted_at                                                                                     |
| `Lineage`    | upstream_id, downstream_id, column_map (optional), run_id, source (phlo, openlineage, manual)                                                                                                       |
| `Owner`      | asset_id, principal (user or group), role (owner, steward, expert)                                                                                                                                  |
| `Term`       | glossary term: name, definition, synonyms, parent, related terms                                                                                                                                    |
| `Tag`        | name, category, description                                                                                                                                                                         |
| `Annotation` | asset or column description (human override), docs (markdown), links. It's human-editable and versioned.                                                                                              |
| `Signal`     | read-only facts pushed from phlo: freshness, last run, quality status, contract status, row count, retention, access policies (latest per kind plus short history)                                  |
| `Change`     | an append-only history of every metadata change (who, what, when, before and after)                                                                                                                 |

- **IDs & URNs:** Every asset gets a stable opaque `id` (UUIDv7) minted when first seen. URNs (`phlo:<project>:<namespace>.<name>`, with external systems as `ext:<system>:<path>`) remain the unique natural key. Lineage and owner rows reference `id`.
- **Storage:** its own Postgres schema `catalog`, with migrations through phlo's migration ledger (ADR 0072).
- **Source of truth & descriptions:** phlo owns technical metadata (schema, lineage, signals, and technical `Asset.description` / `Column.description` pushed from phlo or dbt). The catalogue owns human metadata (`Annotation`, owners, tags and terms). A push never touches annotations. The API and UI return `description` resolved as human first, then technical, alongside both raw values and a `description_source` field.
- **Soft delete & resurrection:** Re-materializing a soft-deleted URN clears `deleted_at`, preserves its owners, annotations, tags and terms, and records the restore in `Change`. Columns follow the same rule by `(asset, column name)`: a dropped column is soft-deleted and its metadata returns if it reappears. Soft-deleted assets are purged after a configurable period (default 90 days).

## 5. Ingestion

1. **phlo events (default):** on materialize, contract change, schema change or deploy, phlo emits `catalog.asset.upserted`, `catalog.lineage.recorded` and `catalog.asset.deleted` to the catalogue API. When a run, check, contract or freshness evaluation finishes, it emits `catalog.signal.recorded` (kept separate from `asset.upserted` since signals change far more often than schema, and pushed rather than queried live so the catalogue works when `phlo-observe` is down). It reuses the phlo-observe event transport where present, and plain HTTP otherwise.
2. **Bootstrap sync:** `phlo catalog sync` sends the full asset graph on first start and after restores, and is idempotent.
3. **OpenLineage endpoint:** `POST /api/v1/catalog/lineage` accepts OpenLineage run events, so Spark, Airflow, dbt Cloud and others can feed it.
4. **Connector plugins (optional):** a `phlo.catalog_connectors` entry point for crawling external systems such as Postgres, Superset dashboards or S3 prefixes. They're run on a schedule as phlo assets, not as a separate scheduler.

## 6. Search

- Postgres full-text search (`tsvector`) over names, descriptions, columns, tags and terms, plus `pg_trgm` for fuzzy matching.
- Facets: kind, namespace, engine, owner, tag, term, classification, quality status and freshness.
- Optional semantic search when a vector capability (pgvector) is available. It's off by default.

## 7. API

REST under `/api/v1/catalog`, served by the catalogue and proxied through phlo-api so sign-in and RBAC apply.

- `GET /assets?q=&facets=`, `GET /assets/{id}`, `GET /assets/by-urn?urn=`, `PATCH /assets/{id}` (human metadata only)
- `GET /assets/{id}/lineage?direction=up|down&depth=n&columns=true`
- `GET|POST|PATCH /terms`, `/tags`, `/owners`
- `GET /changes?urn=&since=`
- `POST /events` (phlo push) and `POST /lineage` (OpenLineage)
- `GET /export/openmetadata` and `GET /export/datahub` for organisations that already run those catalogues

**Auth & RBAC:**
- `phlo-api` forwards the caller's bearer token; the catalogue verifies the JWT directly against the same JWKS and RBAC library `phlo-api` uses (never trusting proxy headers). In dev with sign-in off, it accepts the dev identity the same way `phlo-api` does. `Change.who` is the token subject.
- When hardening is on, `POST /events` and `POST /lineage` require a phlo service token with the `catalog.ingest` action (generated at `phlo services init`, rotatable via `phlo secrets rotate`). They stay open in dev.
- RBAC actions: `catalog.read`, `catalog.edit`, `catalog.admin`, `catalog.ingest`. Masked columns show their policy, never sample values.

## 8. UI

Lives inside `phlo-observatory` (capability-gated on the catalogue service being enabled), not as a separate app:

- **Search:** a global search bar with facets.
- **Asset page tabs:** Overview (description, owners, tags, terms, signals), Schema, Lineage (a graph with column-level toggle), Access (existing), Quality (existing) and History.
- **Glossary:** a term tree, with the assets linked to each term.
- **Inline editing** of descriptions, owners and tags, gated by `catalog.edit`.

## 9. Packaging and deployment

- Standalone **Rust** service built on `axum`, `tower`, and `sqlx` (separate container and failure domain from `phlo-observe`, so the catalogue works even when `phlo-observe` is disabled).
- One OCI image, multi-arch (amd64 and arm64), signed like other phlo images.
- `phlo-catalog-plugin` lives in `phlo/packages/phlo-catalog-plugin` (matching `phlo-observe-plugin` and `phlo-transform`) and declares the service, the `catalog_metadata` consumer, health check, backup hook (the `catalog` schema is included in `phlo backup`), the upgrade migrations (ADR 0072), and CLI commands (`phlo catalog sync`, `phlo catalog export-yaml`).
- Human metadata lives in the catalogue DB as primary; operators can explicitly pull edits into project YAML in git via `phlo catalog export-yaml`.
- Memory limit and log rotation follow phlo defaults.

## 10. Testing and support bar

- Unit and contract tests for the API and event schema.
- A golden path step: fresh `phlo init`, add the catalogue, materialize, then assert the assets, columns, lineage and signals appear, an edit survives a re-materialize, search finds the asset, and RBAC answers 401/403.
- An OpenLineage conformance test using recorded events.
- An export round trip: export, import into a throwaway OpenMetadata, then compare counts (nightly, optional).

## 11. Milestones

1. **M1 Core:** the data model, push events, bootstrap sync, API, search and the Observatory search and asset Overview.
2. **M2 Lineage and glossary:** the lineage graph, column lineage, glossary terms and change history.
3. **M3 Interop:** OpenLineage ingest, OpenMetadata and DataHub export, and connector plugins.
4. **M4 Optional:** semantic search and catalogue-driven access requests.

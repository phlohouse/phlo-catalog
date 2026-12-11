# phlo-catalog

A lightweight, Postgres-backed data catalogue written in Rust (`axum`, `tower`, `sqlx`). Runs standalone with any PostgreSQL database, or integrates into a Phlo lakehouse via `phlo-catalog-plugin`.

## Standalone quickstart

### With Docker Compose

```bash
docker compose up --build
```

The API is served at `http://localhost:8085` with `/healthz` and `/api/v1/catalog/*`.

### Local binary against Postgres

```bash
DATABASE_URL=postgres://catalog:catalog_dev_password@127.0.0.1:54329/catalog \
  cargo run -- serve
```

On startup, `phlo-catalog` enables `pg_trgm`, creates the `catalog` schema, and applies versioned migrations tracked in `phlo.metadata_schema_migrations` (ADR 0072).

### Configuration

All settings work with either `CATALOG_*` (standalone) or `PHLO_CATALOG_*` (Phlo-integrated) prefixes. Every setting also reads `NAME_FILE`, a path to a file holding the value (Compose secrets), which wins over `NAME`.

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | none (required) | PostgreSQL connection string. The service refuses to start without it |
| `CATALOG_HOST` | `0.0.0.0` | Bind address |
| `CATALOG_PORT` | `8085` | HTTP port |
| `CATALOG_AUTH_MODE` | `auto` | `dev` (open), `hardened` (every request needs a verified token) or `auto`: hardened when `PHLO_AUTHENTICATION_PROVIDER` names a sign-in provider other than `static`, open otherwise |
| `CATALOG_PROXY_KEY` | none | Key phlo-api signs proxied requests with (HS256, at least 32 characters). phlo-api checks phlo RBAC, then names the allowed action (`catalog.read` or `catalog.edit`) in a short-lived token |
| `PHLO_JWKS_URL`, `PHLO_JWT_ISSUER`, `PHLO_JWT_AUDIENCE` | none | OIDC settings for callers that reach the catalogue directly; issuer and audience are required with a JWKS URL |
| `CATALOG_GROUPS_CLAIM` | `groups` | Claim holding an OIDC caller's groups; groups count as roles |
| `CATALOG_INGEST_TOKENS` | none | Comma-separated bearer tokens accepted for `catalog.ingest` |
| `CATALOG_SOFT_DELETE_RETENTION_DAYS` | `90` | Days before soft-deleted assets are purged |

Hardened mode fails at startup unless it has a proxy key or a JWKS URL (with issuer and audience). In dev mode, requests are open, but a proxy-signed token still names the person in the change history.

### Push rules

- A field left out of `catalog.asset.upserted` keeps its stored value; `"columns"` absent means the column list is unknown and stays as it is. Send `"description": null` to clear a description and `"columns": []` for an asset with no columns.
- A push that changes nothing writes no history. A schema change is recorded column by column (added, dropped, changed).
- `catalog.lineage.replaced` sets the complete upstream list one producer knows for an asset, and removes the edges it no longer lists. `catalog.lineage.recorded` adds one edge.
- Lineage that names an asset nobody has pushed yet creates a stand-in (`kind: source`) that a later push fills in.
- Each event in a batch stands alone: a batch with failures answers `207` and lists them in `errors`; every other event was applied.

People add tags and a classification to columns with `PATCH /assets/{id}` (`columns: [{name, tags, classification}]`). Pushed values stay alongside them: tags are combined and the human classification wins. `POST /edges` and `DELETE /edges` add and remove manual lineage; `DELETE /tags/{id}` and `DELETE /terms/{id}` remove tags and glossary terms.

### Quick example

```bash
# Push an asset
curl -X POST http://localhost:8085/api/v1/catalog/events \
  -H 'content-type: application/json' \
  -d '{
    "event_type": "catalog.asset.upserted",
    "data": {
      "urn": "ext:warehouse:analytics.orders",
      "kind": "table",
      "name": "orders",
      "namespace": "analytics",
      "engine": "postgres",
      "description": "Raw orders table",
      "columns": [
        { "name": "order_id", "data_type": "bigint", "nullable": false },
        { "name": "email", "data_type": "text", "classification": "pii", "masked_by": "hash_email" }
      ]
    }
  }'

# Search with full-text + trigram fuzzy matching
curl 'http://localhost:8085/api/v1/catalog/assets?q=ordrs&facets=kind:table'
```

## Testing

```bash
# Contract tests (in-memory store, no Postgres needed)
make check

# Live Postgres integration tests (requires a running Postgres)
DATABASE_URL=postgres://catalog:catalog@127.0.0.1:54329/catalog \
  cargo test --test postgres_integration -- --ignored --nocapture
```

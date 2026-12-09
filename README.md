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

All settings work with either `CATALOG_*` (standalone) or `PHLO_CATALOG_*` (Phlo-integrated) prefixes:

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | `postgres://phlo:phlo@localhost:10000/phlo` | PostgreSQL connection string |
| `CATALOG_HOST` | `0.0.0.0` | Bind address |
| `CATALOG_PORT` | `8085` | HTTP port |
| `CATALOG_AUTH_MODE` | `dev` | `dev` (open) or `hardened` (JWT/JWKS + ingest token) |
| `JWKS_URL` | — | OIDC JWKS endpoint for JWT verification in hardened mode |
| `CATALOG_INGEST_TOKENS` | — | Comma-separated bearer tokens accepted for `catalog.ingest` |
| `CATALOG_SOFT_DELETE_RETENTION_DAYS` | `90` | Days before soft-deleted assets are purged |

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

# Live Databricks VCR Fixtures

Two scrubbed read-only Databricks cassettes (`5` interactions total) are committed for continuous `--strict-diff` wire-conformance testing with **zero workspace spend** and **zero secrets**:

- `vector_search_readonly.json` (4 interactions):
  - `GET /api/2.0/vector-search/endpoints` (`200`, empty object `{}`)
  - `GET /api/2.0/vector-search/endpoints/__vectorhouse_probe_missing__` (`404`, `error_code: "NOT_FOUND"`, Google RPC `RequestInfo` `details`)
  - `GET /api/2.0/vector-search/indexes/workspace.__vectorhouse_probe__.missing` (`404`, `error_code: "RESOURCE_DOES_NOT_EXIST"`, Google RPC `RequestInfo` `details`)
  - `GET /api/2.0/serving-endpoints` (`200`, trimmed to 1 public foundation model entry preserving the full live `capabilities` / `config.served_entities[].foundation_model` / `permission_level` schema)
- `vector_search_unauth.json` (1 interaction):
  - Unauthenticated `GET /api/2.0/vector-search/endpoints` (`401`, integer `error_code: 401`, header `WWW-Authenticate: Bearer realm="DatabricksRealm"`)

All cassettes passed both `vectorhoused vcr-replay` and the CI regex leak scan with `0` findings. Zero Vector Search or serving endpoints were created during capture.

To re-capture scrubbed read-only conformance fixtures when a workspace profile is authenticated:

```bash
export DATABRICKS_HOST="https://<your-workspace>"
export DATABRICKS_TOKEN="<short-lived-token>"
vectorhoused vcr-capture --out tests/fixtures/live --file vector_search_readonly.json
vectorhoused vcr-replay --fixtures tests/fixtures/live
```

See [../../COMPATIBILITY.md](../../COMPATIBILITY.md) for current wire-compatibility status.

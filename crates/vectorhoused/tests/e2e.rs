//! Offline end-to-end integration tests for `vectorhoused`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use deltalake::kernel::{DataType as KernelDataType, PrimitiveType, StructField};
use deltalake::operations::create::CreateBuilder;
use deltalake::writer::{DeltaWriter, RecordBatchWriter};
use serde_json::{json, Value};
use tower::ServiceExt;
use vectorhouse_api::{build_router, AppState, VectorhouseConfig, VectorhouseTestServer};
use vectorhouse_index::resolve_table_url;

struct TestHarness {
    router: Router,
    state: AppState,
}

impl TestHarness {
    fn open(cfg: VectorhouseConfig) -> Self {
        let state = AppState::open(cfg).expect("open state");
        let router = build_router(state.clone());
        Self { router, state }
    }

    async fn call(
        &self,
        method: Method,
        uri: &str,
        bearer: Option<&str>,
        content_type: Option<&str>,
        body: Vec<u8>,
    ) -> (StatusCode, String) {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(tok) = bearer {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
        }
        if let Some(ct) = content_type {
            builder = builder.header(header::CONTENT_TYPE, ct);
        }
        let req = builder.body(Body::from(body)).expect("request");
        let resp = self
            .router
            .clone()
            .oneshot(req)
            .await
            .expect("router response");
        let status = resp.status();
        let bytes = to_bytes(resp.into_body(), 10 * 1024 * 1024)
            .await
            .expect("body bytes");
        (
            status,
            String::from_utf8(bytes.to_vec()).expect("utf8 body"),
        )
    }

    async fn json_call(
        &self,
        method: Method,
        uri: &str,
        bearer: Option<&str>,
        payload: Option<Value>,
    ) -> (StatusCode, Value) {
        let (ct, body) = match payload {
            Some(v) => (
                Some("application/json"),
                serde_json::to_vec(&v).expect("encode json"),
            ),
            None => (None, Vec::new()),
        };
        let (status, text) = self.call(method, uri, bearer, ct, body).await;
        let json_val: Value = serde_json::from_str(&text).expect("decode json response");
        (status, json_val)
    }

    async fn get_token(&self, id: &str, secret: &str) -> String {
        let form = format!("grant_type=client_credentials&client_id={id}&client_secret={secret}");
        let (status, text) = self
            .call(
                Method::POST,
                "/oidc/v1/token",
                None,
                Some("application/x-www-form-urlencoded"),
                form.into_bytes(),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "token body: {text}");
        let body: Value = serde_json::from_str(&text).expect("token json");
        body["access_token"]
            .as_str()
            .expect("access_token")
            .to_string()
    }
}

async fn write_delta_batch(
    dir: &std::path::Path,
    ids: Vec<&str>,
    texts: Vec<&str>,
    cats: Vec<&str>,
    years: Vec<i64>,
    create: bool,
) -> u64 {
    let uri = resolve_table_url(dir.to_str().expect("utf8 path")).expect("uri");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("text", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("year", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(StringArray::from(texts)),
            Arc::new(StringArray::from(cats)),
            Arc::new(Int64Array::from(years)),
        ],
    )
    .expect("batch");
    let mut table = if create {
        CreateBuilder::new()
            .with_location(uri.to_string())
            .with_columns(vec![
                StructField::new(
                    "id",
                    KernelDataType::Primitive(PrimitiveType::String),
                    false,
                ),
                StructField::new(
                    "text",
                    KernelDataType::Primitive(PrimitiveType::String),
                    false,
                ),
                StructField::new(
                    "category",
                    KernelDataType::Primitive(PrimitiveType::String),
                    false,
                ),
                StructField::new(
                    "year",
                    KernelDataType::Primitive(PrimitiveType::Long),
                    false,
                ),
            ])
            .await
            .expect("create delta table")
    } else {
        deltalake::open_table(uri).await.expect("open delta table")
    };
    let mut writer = RecordBatchWriter::for_table(&table).expect("writer");
    writer.write(batch).await.expect("write");
    writer.flush_and_commit(&mut table).await.expect("commit")
}

#[tokio::test]
async fn full_offline_rag_lifecycle_and_restart_persistence() {
    let temp = tempfile::tempdir().expect("tempdir");
    let data_dir = temp.path().join("data");
    let delta_dir = temp.path().join("docs_delta");

    let v_init = write_delta_batch(
        &delta_dir,
        vec!["d1", "d2"],
        vec![
            "delta lake acid transactions on object storage",
            "vector search hnsw index with hybrid bm25 ranking",
        ],
        vec!["storage", "search"],
        vec![2024, 2025],
        true,
    )
    .await;
    assert_eq!(v_init, 1);

    let mut cfg = VectorhouseConfig {
        data_dir,
        ..VectorhouseConfig::default()
    };
    cfg.delta_tables.insert(
        "main.rag.source_docs".into(),
        delta_dir.to_str().expect("path").into(),
    );

    let app = TestHarness::open(cfg.clone());

    // 1. Observability works without auth.
    assert_eq!(
        app.call(Method::GET, "/healthz", None, None, vec![])
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        app.call(Method::GET, "/readyz", None, None, vec![]).await.0,
        StatusCode::OK
    );

    // 2. Unauthenticated Vector Search request returns Databricks 401 shape.
    let (status, unauth_json) = app
        .json_call(Method::GET, "/api/2.0/vector-search/endpoints", None, None)
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(unauth_json["error_code"], 401);
    assert!(unauth_json["error_id"].is_string());
    assert!(unauth_json["request_id"].is_string());
    assert_eq!(
        unauth_json["details"][0]["@type"],
        "type.googleapis.com/google.rpc.RequestInfo"
    );

    // 3. Issue local OAuth JWTs for admin and read-only reader.
    let admin_tok = app.get_token("local-admin", "local-dev-admin").await;
    let reader_tok = app.get_token("local-reader", "local-dev-reader").await;

    // 4. Reader cannot create endpoint (403 PERMISSION_DENIED).
    let (status, denied) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/endpoints",
            Some(&reader_tok),
            Some(json!({"name": "rag-ep", "endpoint_type": "STANDARD"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(denied["error_code"], "PERMISSION_DENIED");

    // 5. Admin creates endpoint.
    let (status, ep_json) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/endpoints",
            Some(&admin_tok),
            Some(json!({"name": "rag-ep", "endpoint_type": "STANDARD"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ep_json["endpoint_status"]["state"], "ONLINE");

    // 6. Create DIRECT_ACCESS index with managed local embeddings.
    let (status, _) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes",
            Some(&admin_tok),
            Some(json!({
                "name": "main.rag.direct_idx",
                "endpoint_name": "rag-ep",
                "primary_key": "id",
                "index_type": "DIRECT_ACCESS",
                "direct_access_index_spec": {
                    "embedding_source_columns": [{
                        "name": "text",
                        "embedding_model_endpoint_name": "vectorhouse-embed-128"
                    }],
                    "schema_json": "{\"id\":\"string\",\"text\":\"string\",\"category\":\"string\",\"year\":\"int\"}"
                }
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);

    // Reader cannot upsert into DIRECT_ACCESS index.
    let (status, _) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes/main.rag.direct_idx/upsert-data",
            Some(&reader_tok),
            Some(json!({"inputs_json": "[]"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Admin upserts rows (auto-embedded).
    let rows = json!([
        {"id": "a1", "text": "rust hnsw vector search engine", "category": "search", "year": 2025},
        {"id": "a2", "text": "delta lake acid parquet storage", "category": "storage", "year": 2024},
        {"id": "a3", "text": "chocolate cake oven baking recipe", "category": "cooking", "year": 2023}
    ]);
    let (status, up) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes/main.rag.direct_idx/upsert-data",
            Some(&admin_tok),
            Some(json!({"inputs_json": rows.to_string()})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(up["result"]["success_row_count"], 3);

    // Reader queries with ANN + filters_json and HYBRID + filter_string.
    let (status, q_ann) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes/main.rag.direct_idx/query",
            Some(&reader_tok),
            Some(json!({
                "columns": ["id", "category"],
                "query_text": "rust vector search",
                "query_type": "ANN",
                "num_results": 2,
                "filters_json": "{\"year >=\": 2024}",
                "debug_level": 1
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(q_ann["result"]["data_array"][0][0], "a1");
    assert!(q_ann["debug_info"]["ann_time"].is_number());

    let (status, q_hyb) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes/main.rag.direct_idx/query",
            Some(&reader_tok),
            Some(json!({
                "columns": ["id", "text"],
                "query_text": "delta parquet acid",
                "query_type": "HYBRID",
                "num_results": 2,
                "filter_string": "category = 'storage' OR category = 'search'"
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(q_hyb["result"]["data_array"][0][0], "a2");

    // Delete one row and confirm it is gone.
    let (status, _) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes/main.rag.direct_idx/delete-data",
            Some(&admin_tok),
            Some(json!({"primary_keys": ["a3"]})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let (_, idx_info) = app
        .json_call(
            Method::GET,
            "/api/2.0/vector-search/indexes/main.rag.direct_idx",
            Some(&reader_tok),
            None,
        )
        .await;
    assert_eq!(idx_info["status"]["indexed_row_count"], 2);

    // 7. Create DELTA_SYNC index and sync real Delta table versions 1 -> no-op -> 2.
    let (status, _) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes",
            Some(&admin_tok),
            Some(json!({
                "name": "main.rag.delta_idx",
                "endpoint_name": "rag-ep",
                "primary_key": "id",
                "index_type": "DELTA_SYNC",
                "delta_sync_index_spec": {
                    "source_table": "main.rag.source_docs",
                    "pipeline_type": "TRIGGERED",
                    "embedding_source_columns": [{
                        "name": "text",
                        "embedding_model_endpoint_name": "vectorhouse-embed-128"
                    }]
                }
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);

    // Direct upsert rejected on DELTA_SYNC index.
    let (status, _) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes/main.rag.delta_idx/upsert-data",
            Some(&admin_tok),
            Some(json!({"inputs_json": "[]"})),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, s0) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes/main.rag.delta_idx/sync",
            Some(&admin_tok),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(s0["status"], "SYNCED");
    assert_eq!(s0["delta_version"], 1);
    assert_eq!(s0["indexed_row_count"], 2);

    let (_, s_noop) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes/main.rag.delta_idx/sync",
            Some(&admin_tok),
            None,
        )
        .await;
    assert_eq!(s_noop["status"], "NO_OP");

    // Commit next Delta version and sync incrementally.
    let v_next = write_delta_batch(
        &delta_dir,
        vec!["d3"],
        vec!["mosaic ai gateway deterministic local embeddings"],
        vec!["gateway"],
        vec![2026],
        false,
    )
    .await;
    assert_eq!(v_next, 2);

    let (_, s1) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes/main.rag.delta_idx/sync",
            Some(&admin_tok),
            None,
        )
        .await;
    assert_eq!(s1["status"], "SYNCED");
    assert_eq!(s1["sync_mode"], "INCREMENTAL_APPEND");
    assert_eq!(s1["delta_version"], 2);
    assert_eq!(s1["indexed_row_count"], 3);

    // 8. Mosaic AI Gateway embeddings + chat + metrics.
    let (status, emb) = app
        .json_call(
            Method::POST,
            "/serving-endpoints/vectorhouse-embed-128/invocations",
            Some(&reader_tok),
            Some(json!({"input": "offline rag testing"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        emb["data"][0]["embedding"].as_array().expect("arr").len(),
        128
    );

    let (status, chat) = app
        .json_call(
            Method::POST,
            "/serving-endpoints/vectorhouse-chat-mock/invocations",
            Some(&reader_tok),
            Some(json!({"messages": [{"role": "user", "content": "Summarize delta sync"}]})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(chat["object"], "chat.completion");

    let (status, metrics) = app.call(Method::GET, "/metrics", None, None, vec![]).await;
    assert_eq!(status, StatusCode::OK);
    assert!(metrics.contains("vectorhouse_queries_total 2"));
    assert!(metrics.contains("vectorhouse_syncs_total 2"));

    // 9. Query with columns_to_rerank + query_vector_sparse.
    let (status, q_rr) = app
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes/main.rag.delta_idx/query",
            Some(&reader_tok),
            Some(json!({
                "columns": ["id", "text"],
                "query_text": "mosaic ai gateway",
                "query_type": "HYBRID",
                "columns_to_rerank": ["text"],
                "query_vector_sparse": {"mosaic": 2.0, "gateway": 1.5},
                "num_results": 2,
                "debug_level": 1
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(q_rr["result"]["data_array"][0][0], "d3");
    assert!(q_rr["debug_info"]["rerank_time"].is_number());

    // 10. Runtime fault injection: reader denied (403), admin injects 429 & 503 then clears.
    let (status, _) = app
        .json_call(
            Method::POST,
            "/api/2.0/vectorhouse/fault",
            Some(&reader_tok),
            Some(json!({"mode": "unavailable"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _) = app
        .json_call(
            Method::POST,
            "/api/2.0/vectorhouse/fault",
            Some(&admin_tok),
            Some(json!({"mode": "rate_limit", "retry_after_secs": 3})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let (status, rl) = app
        .json_call(
            Method::GET,
            "/api/2.0/vector-search/endpoints",
            Some(&reader_tok),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(rl["error_code"], "REQUEST_LIMIT_EXCEEDED");

    let (status, _) = app
        .json_call(
            Method::POST,
            "/api/2.0/vectorhouse/fault",
            Some(&admin_tok),
            Some(json!({"mode": "unavailable"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let (status, unavail) = app
        .json_call(
            Method::GET,
            "/api/2.0/vector-search/endpoints",
            Some(&reader_tok),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(unavail["error_code"], "SERVICE_UNAVAILABLE");

    let (status, _) = app
        .json_call(
            Method::POST,
            "/api/2.0/vectorhouse/fault",
            Some(&admin_tok),
            Some(json!({"mode": "none"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);

    // 11. Embedded Web Console UI and admin audit endpoint.
    let (status, console_html) = app.call(Method::GET, "/", None, None, vec![]).await;
    assert_eq!(status, StatusCode::OK);
    assert!(console_html.contains("vectorhouse-local"));
    assert!(console_html.contains("Not affiliated with or endorsed by Databricks."));

    let (status, audit_denied) = app
        .json_call(
            Method::GET,
            "/api/2.0/vectorhouse/audit",
            Some(&reader_tok),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(audit_denied["error_code"], "PERMISSION_DENIED");

    let (status, audit_ok) = app
        .json_call(
            Method::GET,
            "/api/2.0/vectorhouse/audit",
            Some(&admin_tok),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert!(!audit_ok["entries"]
        .as_array()
        .expect("audit entries")
        .is_empty());

    // 10. Restart persistence: shutdown & reopen from same data_dir.
    app.state.shutdown().await.expect("shutdown");
    drop(app);

    let app2 = TestHarness::open(cfg);
    let tok2 = app2.get_token("local-reader", "local-dev-reader").await;
    let (_, listed) = app2
        .json_call(
            Method::GET,
            "/api/2.0/vector-search/indexes?endpoint_name=rag-ep",
            Some(&tok2),
            None,
        )
        .await;
    assert_eq!(listed["vector_indexes"].as_array().expect("arr").len(), 2);

    let (_, post_restart_q) = app2
        .json_call(
            Method::POST,
            "/api/2.0/vector-search/indexes/main.rag.delta_idx/query",
            Some(&tok2),
            Some(json!({
                "columns": ["id", "category"],
                "query_text": "mosaic ai gateway embeddings",
                "query_type": "HYBRID",
                "num_results": 1
            })),
        )
        .await;
    assert_eq!(post_restart_q["result"]["data_array"][0][0], "d3");

    app2.state.shutdown().await.expect("shutdown2");
}

#[tokio::test]
async fn testkit_in_process_server_mints_valid_tokens() {
    let srv = VectorhouseTestServer::builder()
        .build_in_process()
        .expect("build in-process server");
    let token = srv.mint_token("local-admin").expect("mint admin token");
    let req = Request::builder()
        .method(Method::GET)
        .uri("/api/2.0/vector-search/endpoints")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .expect("request");
    let resp = srv.router().oneshot(req).await.expect("router response");
    assert_eq!(resp.status(), StatusCode::OK);
    srv.shutdown().await.expect("shutdown testkit");
}

#[tokio::test]
async fn replays_committed_vcr_fixtures_with_zero_strict_diffs() {
    use std::path::PathBuf;
    use vectorhouse_vcr::{compare_json_shape, Scrubber, VcrCassette};

    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fixtures_root = manifest_dir
        .parent()
        .expect("crates dir")
        .parent()
        .expect("repo root")
        .join("tests/fixtures");

    let scrubber = Scrubber::new().expect("scrubber");
    let srv = VectorhouseTestServer::builder()
        .build_in_process()
        .expect("build in-process server");
    let admin_token = srv.mint_token("local-admin").expect("mint admin token");

    let mut total_interactions = 0usize;
    for suite in ["contract", "live"] {
        let dir = fixtures_root.join(suite);
        let leaks = scrubber.scan_fixture_dir(&dir).expect("scan fixture dir");
        assert!(leaks.is_empty(), "leaks in {suite}: {leaks:?}");

        let mut files: Vec<_> = std::fs::read_dir(&dir)
            .expect("read fixture dir")
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("json"))
            .collect();
        files.sort();
        assert!(!files.is_empty(), "no json cassettes in {suite}");

        for file in files {
            let raw = std::fs::read_to_string(&file).expect("read cassette");
            let cassette: VcrCassette = serde_json::from_str(&raw).expect("parse cassette");
            for interaction in &cassette.interactions {
                total_interactions += 1;
                let method =
                    Method::from_bytes(interaction.request.method.as_bytes()).expect("method");
                let mut builder = Request::builder()
                    .method(method)
                    .uri(&interaction.request.path);
                let had_auth = interaction
                    .request
                    .headers
                    .keys()
                    .any(|k| k.eq_ignore_ascii_case("authorization"));
                if had_auth {
                    builder =
                        builder.header(header::AUTHORIZATION, format!("Bearer {admin_token}"));
                }
                let body = match &interaction.request.body {
                    Some(v) => {
                        builder = builder.header(header::CONTENT_TYPE, "application/json");
                        Body::from(serde_json::to_vec(v).expect("encode request body"))
                    }
                    None => Body::empty(),
                };
                let req = builder.body(body).expect("build request");
                let resp = srv.router().oneshot(req).await.expect("router response");
                let status = resp.status();
                if status == StatusCode::UNAUTHORIZED {
                    let www_auth = resp
                        .headers()
                        .get(header::WWW_AUTHENTICATE)
                        .and_then(|v| v.to_str().ok());
                    assert_eq!(
                        www_auth,
                        Some("Bearer realm=\"DatabricksRealm\""),
                        "cassette={} interaction={}",
                        file.display(),
                        interaction.name
                    );
                }
                assert_eq!(
                    status.as_u16(),
                    interaction.response.status,
                    "status mismatch cassette={} interaction={}",
                    file.display(),
                    interaction.name
                );
                if let Some(expected_body) = &interaction.response.body {
                    let bytes = to_bytes(resp.into_body(), 10 * 1024 * 1024)
                        .await
                        .expect("read body");
                    let actual_body: Value =
                        serde_json::from_slice(&bytes).expect("decode json body");
                    let mut diffs = Vec::new();
                    compare_json_shape("$", expected_body, &actual_body, &mut diffs);
                    assert!(
                        diffs.is_empty(),
                        "strict diff mismatch cassette={} interaction={}: {diffs:?}",
                        file.display(),
                        interaction.name
                    );
                }
            }
        }
    }
    assert_eq!(total_interactions, 9);
    srv.shutdown().await.expect("shutdown testkit");
}

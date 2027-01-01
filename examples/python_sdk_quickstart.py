#!/usr/bin/env python3
"""Zero-dependency Python 3 quickstart targeting local vectorhoused (127.0.0.1:8084).

Run while `vectorhoused serve` is running:
    python3 examples/python_sdk_quickstart.py

To use the official `databricks-vectorsearch` SDK instead, see the snippet at the bottom.
"""

import json
import os
import urllib.error
import urllib.parse
import urllib.request

BASE_URL = os.environ.get("VECTORHOUSE_URL", "http://127.0.0.1:8084").rstrip("/")
CLIENT_ID = os.environ.get("VECTORHOUSE_CLIENT_ID", "local-admin")
CLIENT_SECRET = os.environ.get("VECTORHOUSE_CLIENT_SECRET", "local-dev-admin")
ENDPOINT_NAME = "rag-ep"
INDEX_NAME = "main.rag.quickstart_docs"


def request_json(method: str, path: str, token: str | None = None, payload=None):
    headers = {}
    data = None
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        f"{BASE_URL}{path}", data=data, headers=headers, method=method
    )
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def mint_oauth_token(client_id: str, client_secret: str) -> str:
    form = urllib.parse.urlencode(
        {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        f"{BASE_URL}/oidc/v1/token",
        data=form,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    with urllib.request.urlopen(req) as resp:
        return json.loads(resp.read().decode("utf-8"))["access_token"]


def main() -> None:
    # 1. Mint a local OAuth 2.0 bearer JWT
    token = mint_oauth_token(CLIENT_ID, CLIENT_SECRET)
    print(f"Minted local OAuth token for {CLIENT_ID}")

    # 2. Create a Vector Search endpoint (idempotent if already present)
    status, ep = request_json(
        "POST",
        "/api/2.0/vector-search/endpoints",
        token=token,
        payload={"name": ENDPOINT_NAME, "endpoint_type": "STANDARD"},
    )
    print(f"Endpoint {ENDPOINT_NAME}: HTTP {status} ({ep.get('endpoint_status', ep.get('error_code'))})")

    # 3. Create a DIRECT_ACCESS index with deterministic offline embeddings
    status, idx = request_json(
        "POST",
        "/api/2.0/vector-search/indexes",
        token=token,
        payload={
            "name": INDEX_NAME,
            "endpoint_name": ENDPOINT_NAME,
            "primary_key": "id",
            "index_type": "DIRECT_ACCESS",
            "direct_access_index_spec": {
                "embedding_source_columns": [
                    {
                        "name": "text",
                        "embedding_model_endpoint_name": "vectorhouse-embed-128",
                    }
                ],
                "schema_json": json.dumps(
                    {
                        "id": "string",
                        "text": "string",
                        "category": "string",
                        "year": "int",
                    }
                ),
            },
        },
    )
    print(f"Index {INDEX_NAME}: HTTP {status} ({idx.get('status', idx.get('error_code'))})")

    # 4. Upsert documents (vectors generated automatically offline)
    rows = [
        {"id": "d1", "text": "delta lake acid transactions and parquet storage", "category": "storage", "year": 2025},
        {"id": "d2", "text": "rust hnsw vector search with hybrid bm25 rrf ranking", "category": "search", "year": 2026},
        {"id": "d3", "text": "oauth rbac token enforcement and secret scrubbing vcr", "category": "security", "year": 2025},
    ]
    status, up = request_json(
        "POST",
        f"/api/2.0/vector-search/indexes/{INDEX_NAME}/upsert-data",
        token=token,
        payload={"inputs_json": json.dumps(rows)},
    )
    print(f"Upsert: HTTP {status} -> {up}")

    # 5. ANN query with SQL-like filter_string
    _, ann = request_json(
        "POST",
        f"/api/2.0/vector-search/indexes/{INDEX_NAME}/query",
        token=token,
        payload={
            "columns": ["id", "category", "year"],
            "query_text": "rust vector search",
            "query_type": "ANN",
            "num_results": 2,
            "filter_string": "year >= 2025",
            "debug_level": 1,
        },
    )
    print("ANN query hits:", ann["result"]["data_array"])

    # 6. HYBRID (BM25 + vector RRF) query with filters_json
    _, hyb = request_json(
        "POST",
        f"/api/2.0/vector-search/indexes/{INDEX_NAME}/query",
        token=token,
        payload={
            "columns": ["id", "text"],
            "query_text": "delta acid parquet",
            "query_type": "HYBRID",
            "num_results": 2,
            "filters_json": json.dumps({"category": ["storage", "search"]}),
        },
    )
    print("HYBRID query hits:", hyb["result"]["data_array"])

    # 7. Mosaic AI Gateway embeddings + mock chat completion
    _, emb = request_json(
        "POST",
        "/serving-endpoints/vectorhouse-embed-128/invocations",
        token=token,
        payload={"input": ["offline rag testing"]},
    )
    print("Gateway embedding dim:", len(emb["data"][0]["embedding"]))

    _, chat = request_json(
        "POST",
        "/serving-endpoints/vectorhouse-chat-mock/invocations",
        token=token,
        payload={"messages": [{"role": "user", "content": "Summarize hybrid search"}]},
    )
    print("Gateway chat reply:", chat["choices"][0]["message"]["content"])


# Official `databricks-vectorsearch` SDK usage:
#
#   from databricks.vector_search.client import VectorSearchClient
#   client = VectorSearchClient(
#       workspace_url="http://127.0.0.1:8084",
#       personal_access_token=mint_oauth_token("local-admin", "local-dev-admin"),
#       disable_notice=True,
#   )
#   index = client.get_index(endpoint_name="rag-ep", index_name="main.rag.quickstart_docs")
#   hits = index.similarity_search(
#       query_text="delta acid",
#       columns=["id", "text"],
#       query_type="HYBRID",
#       num_results=5,
#   )


if __name__ == "__main__":
    main()

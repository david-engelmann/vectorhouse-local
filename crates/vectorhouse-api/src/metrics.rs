//! Lock-free Prometheus metrics registry rendered at `GET /metrics`.

use std::sync::atomic::{AtomicU64, Ordering};

/// Lightweight atomic counters exported in Prometheus text exposition format.
#[derive(Debug, Default)]
pub struct MetricsRegistry {
    /// Total HTTP requests served.
    pub requests_total: AtomicU64,
    /// Total error responses returned.
    pub errors_total: AtomicU64,
    /// Total authentication or RBAC failures.
    pub auth_failures_total: AtomicU64,
    /// Total vector queries executed.
    pub queries_total: AtomicU64,
    /// Total upsert requests handled.
    pub upserts_total: AtomicU64,
    /// Total delete requests handled.
    pub deletes_total: AtomicU64,
    /// Total Delta-Sync runs completed.
    pub syncs_total: AtomicU64,
    /// Total Mosaic AI Gateway invocations.
    pub gateway_invocations_total: AtomicU64,
}

impl MetricsRegistry {
    /// Renders metrics as Prometheus exposition text.
    pub fn render(&self, endpoint_count: usize, index_count: usize, total_rows: usize) -> String {
        let reqs = self.requests_total.load(Ordering::Relaxed);
        let errs = self.errors_total.load(Ordering::Relaxed);
        let auth_fail = self.auth_failures_total.load(Ordering::Relaxed);
        let queries = self.queries_total.load(Ordering::Relaxed);
        let upserts = self.upserts_total.load(Ordering::Relaxed);
        let deletes = self.deletes_total.load(Ordering::Relaxed);
        let syncs = self.syncs_total.load(Ordering::Relaxed);
        let gw = self.gateway_invocations_total.load(Ordering::Relaxed);

        format!(
            concat!(
                "# HELP vectorhouse_requests_total Total HTTP requests handled.\n",
                "# TYPE vectorhouse_requests_total counter\n",
                "vectorhouse_requests_total {reqs}\n",
                "# HELP vectorhouse_errors_total Total error responses returned.\n",
                "# TYPE vectorhouse_errors_total counter\n",
                "vectorhouse_errors_total {errs}\n",
                "# HELP vectorhouse_auth_failures_total Total 401/403 authentication and RBAC failures.\n",
                "# TYPE vectorhouse_auth_failures_total counter\n",
                "vectorhouse_auth_failures_total {auth_fail}\n",
                "# HELP vectorhouse_queries_total Total vector search queries executed.\n",
                "# TYPE vectorhouse_queries_total counter\n",
                "vectorhouse_queries_total {queries}\n",
                "# HELP vectorhouse_upserts_total Total upsert-data requests processed.\n",
                "# TYPE vectorhouse_upserts_total counter\n",
                "vectorhouse_upserts_total {upserts}\n",
                "# HELP vectorhouse_deletes_total Total delete-data requests processed.\n",
                "# TYPE vectorhouse_deletes_total counter\n",
                "vectorhouse_deletes_total {deletes}\n",
                "# HELP vectorhouse_syncs_total Total Delta-Sync operations completed.\n",
                "# TYPE vectorhouse_syncs_total counter\n",
                "vectorhouse_syncs_total {syncs}\n",
                "# HELP vectorhouse_gateway_invocations_total Total serving-endpoint invocations.\n",
                "# TYPE vectorhouse_gateway_invocations_total counter\n",
                "vectorhouse_gateway_invocations_total {gw}\n",
                "# HELP vectorhouse_endpoints_count Current number of Vector Search endpoints.\n",
                "# TYPE vectorhouse_endpoints_count gauge\n",
                "vectorhouse_endpoints_count {endpoint_count}\n",
                "# HELP vectorhouse_indexes_count Current number of Vector Search indexes.\n",
                "# TYPE vectorhouse_indexes_count gauge\n",
                "vectorhouse_indexes_count {index_count}\n",
                "# HELP vectorhouse_indexed_rows_total Total live indexed rows across all indexes.\n",
                "# TYPE vectorhouse_indexed_rows_total gauge\n",
                "vectorhouse_indexed_rows_total {total_rows}\n",
            ),
            reqs = reqs,
            errs = errs,
            auth_fail = auth_fail,
            queries = queries,
            upserts = upserts,
            deletes = deletes,
            syncs = syncs,
            gw = gw,
            endpoint_count = endpoint_count,
            index_count = index_count,
            total_rows = total_rows,
        )
    }
}

use super::rules::{auth_scoped_cache_key, exact_cache_key};
use super::{
    execute_query_binary, execute_query_export, is_query_allowed, qail_command_is_read_only,
    reject_dangerous_action, reject_non_read_action,
};
use crate::GatewayState;
use crate::cache::QueryCache;
use crate::concurrency::TenantSemaphore;

use crate::config::GatewayConfig;
use crate::event::EventTriggerEngine;
use crate::middleware::{QueryAllowList, QueryComplexityGuard, RateLimiter};
use crate::policy::PolicyEngine;
use crate::schema::SchemaRegistry;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use axum::routing::post;
use jsonwebtoken::Algorithm;
use metrics_exporter_prometheus::PrometheusBuilder;
use qail_pg::{PgPool, PoolConfig};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tower::util::ServiceExt;

async fn build_test_state(config: GatewayConfig, allow_list: QueryAllowList) -> Arc<GatewayState> {
    let pool = PgPool::connect(
        PoolConfig::new_dev("127.0.0.1", 5432, "qail", "qail")
            .min_connections(0)
            .max_connections(1)
            .connect_timeout(Duration::from_millis(25))
            .acquire_timeout(Duration::from_millis(25)),
    )
    .await
    .expect("pool should initialize lazily with min_connections=0");

    let explain_config = config.explain_config();
    let explain_cache = qail_pg::explain::ExplainCache::new(explain_config.cache_ttl);
    let tenant_semaphore = Arc::new(TenantSemaphore::with_limits(
        config.max_concurrent_queries,
        config.max_tenants,
        Duration::from_secs(config.tenant_idle_timeout_secs),
    ));
    let db_backpressure = Arc::new(crate::db_backpressure::DbBackpressure::new(
        config.db_max_waiters_global,
        config.db_max_waiters_per_tenant,
        config.max_tenants,
    ));
    let prometheus_handle = {
        let recorder = PrometheusBuilder::new().build_recorder();
        Arc::new(recorder.handle())
    };
    let txn_max = if config.txn_max_sessions > 0 {
        config.txn_max_sessions
    } else {
        std::cmp::max(pool.max_connections() / 2, 2)
    };

    Arc::new(GatewayState {
        pool,
        policy_engine: PolicyEngine::new(),
        access_policy: None,
        event_engine: EventTriggerEngine::new(),
        schema: SchemaRegistry::new(),
        cache: QueryCache::new(config.cache_config()),
        config: config.clone(),
        rate_limiter: RateLimiter::new(config.rate_limit_rate, config.rate_limit_burst),
        tenant_rate_limiter: RateLimiter::new(
            config.tenant_rate_limit_rate,
            config.tenant_rate_limit_burst,
        ),
        explain_cache,
        explain_config,
        tenant_semaphore,
        db_backpressure,
        user_tenant_map: Arc::new(RwLock::new(HashMap::new())),
        #[cfg(feature = "qdrant")]
        qdrant_pool: None,
        prometheus_handle,
        complexity_guard: QueryComplexityGuard::new(
            config.max_query_depth,
            config.max_query_filters,
            config.max_query_joins,
        ),
        allow_list,
        rpc_allow_list: None,
        rpc_signature_cache: moka::sync::Cache::builder()
            .max_capacity(64)
            .time_to_live(Duration::from_secs(60))
            .build(),
        parse_cache: moka::sync::Cache::builder()
            .max_capacity(64)
            .time_to_live(Duration::from_secs(60))
            .build(),
        idempotency_store: crate::idempotency::IdempotencyStore::production(),
        jwks_store: None,
        jwt_allowed_algorithms: Vec::<Algorithm>::new(),
        blocked_tables: HashSet::new(),
        allowed_tables: HashSet::new(),
        transaction_manager: Arc::new(crate::transaction::TransactionSessionManager::new(
            txn_max,
            config.txn_session_timeout_secs,
            config.txn_max_lifetime_secs,
            config.txn_max_statements_per_session,
        )),
    })
}

fn parse_error_code(bytes: &[u8]) -> String {
    let value: serde_json::Value = serde_json::from_slice(bytes).expect("valid JSON error");
    value
        .get("code")
        .and_then(serde_json::Value::as_str)
        .expect("error code")
        .to_string()
}

fn parse_error_message(bytes: &[u8]) -> String {
    let value: serde_json::Value = serde_json::from_slice(bytes).expect("valid JSON error");
    value
        .get("message")
        .and_then(serde_json::Value::as_str)
        .expect("error message")
        .to_string()
}

#[test]
fn cache_key_includes_filter_values() {
    let a = qail_core::ast::Qail::get("users").eq("age", 25);
    let b = qail_core::ast::Qail::get("users").eq("age", 30);
    assert_ne!(
        exact_cache_key(&a),
        exact_cache_key(&b),
        "cache key must differ when filter values differ"
    );
}

/// Clauses the QAIL text form (`Display` / wire text v1) does not print.
fn clause_variants_text_form_drops() -> Vec<(&'static str, qail_core::ast::Qail)> {
    use qail_core::ast::{Qail, SetOp};

    let base = Qail::get("users").columns(["id"]).eq("active", true);
    let mut distinct = base.clone();
    distinct.distinct = true;
    let mut union = base.clone();
    union
        .set_ops
        .push((SetOp::Union, Box::new(Qail::get("admins").columns(["id"]))));
    let mut only = base.clone();
    only.only_table = true;
    let mut fetch = base.clone();
    fetch.fetch = Some((5, true));

    vec![
        ("base", base.clone()),
        ("for_update", base.clone().for_update()),
        (
            "for_update_skip_locked",
            base.clone().for_update_skip_locked(),
        ),
        ("for_share", base.for_share()),
        ("distinct", distinct),
        ("union", union),
        ("only", only),
        ("fetch_with_ties", fetch),
        ("add_a", Qail::add("users").set_value("name", "a")),
        ("add_b", Qail::add("users").set_value("name", "b")),
        (
            "add_a_on_conflict",
            Qail::add("users")
                .set_value("name", "a")
                .on_conflict_nothing(&["name"]),
        ),
        (
            "set_x",
            Qail::set("users").set_value("name", "x").eq("id", 1),
        ),
        (
            "set_y",
            Qail::set("users").set_value("name", "y").eq("id", 1),
        ),
        ("float_nan", Qail::get("t").eq("x", f64::NAN)),
        ("float_inf", Qail::get("t").eq("x", f64::INFINITY)),
        ("float_neg_inf", Qail::get("t").eq("x", f64::NEG_INFINITY)),
    ]
}

#[test]
fn cache_key_distinguishes_clauses_text_form_drops() {
    let variants = clause_variants_text_form_drops();
    let auth = crate::auth::AuthContext {
        user_id: "user-1".to_string(),
        role: "operator".to_string(),
        tenant_id: Some("tenant-a".to_string()),
        claims: HashMap::new(),
    };
    let mut collisions = Vec::new();
    for (i, (left_name, left)) in variants.iter().enumerate() {
        for (right_name, right) in variants.iter().skip(i + 1) {
            if exact_cache_key(left) == exact_cache_key(right)
                || auth_scoped_cache_key(&auth, left) == auth_scoped_cache_key(&auth, right)
            {
                collisions.push(format!("{left_name} == {right_name}"));
            }
        }
    }
    assert!(
        collisions.is_empty(),
        "distinct queries share a cache key: {collisions:?}"
    );

    let (_, base) = &variants[0];
    assert_eq!(
        exact_cache_key(base),
        exact_cache_key(&base.clone()),
        "cache key must be deterministic"
    );
}

#[test]
fn allow_list_entry_for_simple_query_does_not_admit_extended_query() {
    use qail_core::transpiler::ToSql;

    let variants = clause_variants_text_form_drops();
    let (_, base) = &variants[0];
    let base_text = base.to_string();

    let mut allow_list = QueryAllowList::new();
    allow_list.allow(&base_text);
    allow_list.allow("get users fields id where active = true");
    allow_list.allow(&base.to_sql());
    assert!(is_query_allowed(&allow_list, base));

    let mut admitted = Vec::new();
    for (name, cmd) in variants.iter().skip(1) {
        if is_query_allowed(&allow_list, cmd) {
            admitted.push(*name);
        }
    }
    assert!(
        admitted.is_empty(),
        "allow-list admitted queries with extra clauses: {admitted:?}"
    );
}

#[test]
fn allow_list_entry_for_one_insert_does_not_admit_another() {
    use qail_core::transpiler::ToSql;

    // The text form drops the values and the SQL preview drops the column
    // list, so an entry for one insert must not admit another.
    let listed = qail_core::ast::Qail::add("users").set_value("name", "a");
    let other_column = qail_core::ast::Qail::add("users").set_value("email", "a");
    let mut insert_list = QueryAllowList::new();
    insert_list.allow(&listed.to_string());
    insert_list.allow(&listed.to_sql());
    assert!(
        !is_query_allowed(&insert_list, &other_column),
        "insert allow-list entry admitted a different insert"
    );
}

#[test]
fn allow_list_still_admits_exact_query_via_raw_and_canonical_text() {
    let raw = "get users fields id where active = true";
    let cmd = qail_core::parser::parse(raw).expect("raw query parses");

    let mut raw_list = QueryAllowList::new();
    assert!(raw_list.allow(raw), "single-line QAIL entry parses");
    assert!(!raw_list.allow(&qail_core::transpiler::ToSql::to_sql(&cmd)));
    assert!(is_query_allowed(&raw_list, &cmd));

    // A builder/binary AST equal to the parsed entry is the same command.
    let built = qail_core::ast::Qail::get("users")
        .columns(["id"])
        .eq("active", true);
    assert!(is_query_allowed(&raw_list, &built));

    let mut canonical_list = QueryAllowList::new();
    canonical_list.allow(&cmd.to_string());
    assert!(is_query_allowed(&canonical_list, &cmd));

    let mut sql_only_list = QueryAllowList::new();
    sql_only_list.allow(&qail_core::transpiler::ToSql::to_sql(&cmd));
    assert!(
        !is_query_allowed(&sql_only_list, &cmd),
        "SQL entries are not matched"
    );
}

#[test]
fn cache_key_includes_fields_canonical_text_drops() {
    let base = qail_core::ast::Qail::get("users").columns(["id", "role"]);
    let mut distinct = base.clone();
    distinct.distinct = true;
    let mut union = base.clone();
    union.set_ops.push((
        qail_core::ast::SetOp::UnionAll,
        Box::new(qail_core::ast::Qail::get("admins").columns(["id", "role"])),
    ));
    let variants = [base.clone(), distinct, union, base.distinct_on(["role"])];
    for (i, lhs) in variants.iter().enumerate() {
        for rhs in &variants[i + 1..] {
            assert_ne!(exact_cache_key(lhs), exact_cache_key(rhs));
        }
    }
}

#[test]
fn auth_scoped_cache_key_includes_role() {
    let cmd = qail_core::ast::Qail::get("orders");
    let mut operator = crate::auth::AuthContext {
        user_id: "user-1".to_string(),
        role: "operator".to_string(),
        tenant_id: Some("tenant-a".to_string()),
        claims: HashMap::new(),
    };
    let mut viewer = operator.clone();
    viewer.role = "viewer".to_string();

    assert_ne!(
        auth_scoped_cache_key(&operator, &cmd),
        auth_scoped_cache_key(&viewer, &cmd),
        "query cache must not replay rows across role-specific policy/RLS contexts"
    );

    operator.role = "operator".to_string();
    assert_eq!(
        auth_scoped_cache_key(&operator, &cmd),
        auth_scoped_cache_key(&operator, &cmd)
    );
}

#[test]
fn auth_scoped_cache_key_includes_claim_values() {
    let cmd = qail_core::ast::Qail::get("orders");
    let mut base_scope = crate::auth::AuthContext {
        user_id: "user-1".to_string(),
        role: "operator".to_string(),
        tenant_id: Some("tenant-a".to_string()),
        claims: HashMap::new(),
    };
    let mut narrowed_scope = base_scope.clone();
    narrowed_scope
        .claims
        .insert("data_scope".to_string(), serde_json::json!("east"));

    assert_ne!(
        auth_scoped_cache_key(&base_scope, &cmd),
        auth_scoped_cache_key(&narrowed_scope, &cmd),
        "claim-scoped reads must not share cache entries with base-scope reads"
    );

    base_scope
        .claims
        .insert("data_scope".to_string(), serde_json::json!("west"));
    assert_ne!(
        auth_scoped_cache_key(&base_scope, &cmd),
        auth_scoped_cache_key(&narrowed_scope, &cmd),
        "claim values must be part of the read cache scope"
    );
}

#[test]
fn auth_scoped_cache_key_canonicalizes_nested_claim_objects() {
    let cmd = qail_core::ast::Qail::get("orders");
    let mut left_claims = HashMap::new();
    left_claims.insert(
        "scope".to_string(),
        serde_json::json!({"b": 2, "a": {"z": true, "m": [1, 2]}}),
    );
    let mut right_claims = HashMap::new();
    right_claims.insert(
        "scope".to_string(),
        serde_json::json!({"a": {"m": [1, 2], "z": true}, "b": 2}),
    );
    let left = crate::auth::AuthContext {
        user_id: "user-1".to_string(),
        role: "operator".to_string(),
        tenant_id: Some("tenant-a".to_string()),
        claims: left_claims,
    };
    let right = crate::auth::AuthContext {
        user_id: "user-1".to_string(),
        role: "operator".to_string(),
        tenant_id: Some("tenant-a".to_string()),
        claims: right_claims,
    };

    assert_eq!(
        auth_scoped_cache_key(&left, &cmd),
        auth_scoped_cache_key(&right, &cmd)
    );
}

#[test]
fn allow_list_disabled_allows_query() {
    let allow_list = QueryAllowList::new();
    let cmd = qail_core::ast::Qail::get("users");
    assert!(is_query_allowed(&allow_list, &cmd));
}

#[test]
fn allow_list_accepts_canonical_qail() {
    let cmd = qail_core::ast::Qail::get("users")
        .columns(["id"])
        .eq("active", true);
    let mut allow_list = QueryAllowList::new();
    allow_list.allow(&cmd.to_string());
    assert!(is_query_allowed(&allow_list, &cmd));
}

#[test]
fn allow_list_rejects_unlisted_query() {
    let cmd = qail_core::ast::Qail::get("users").columns(["id"]);
    let mut allow_list = QueryAllowList::new();
    allow_list.allow("get other_table");
    assert!(!is_query_allowed(&allow_list, &cmd));
}

// ── Regression: query_complexity is pub(crate) for WS parity ─────

#[test]
fn query_complexity_simple_query() {
    let cmd = qail_core::ast::Qail::get("users")
        .columns(["id"])
        .eq("active", true);
    let (depth, filters, joins) = super::query_complexity(&cmd);
    assert_eq!(depth, 0);
    assert_eq!(filters, 1);
    assert_eq!(joins, 0);
}

#[test]
fn query_complexity_with_joins() {
    use qail_core::ast::JoinKind;
    let cmd = qail_core::ast::Qail::get("orders")
        .join(JoinKind::Left, "users", "orders.user_id", "users.id")
        .eq("status", "active")
        .eq("visible", true);
    let (depth, filters, joins) = super::query_complexity(&cmd);
    assert_eq!(depth, 0);
    assert_eq!(filters, 2);
    assert_eq!(joins, 1);
}

#[test]
fn query_complexity_counts_nested_cte_filters_and_joins() {
    use qail_core::ast::JoinKind;

    let nested = qail_core::ast::Qail::get("orders")
        .join(
            JoinKind::Left,
            "customers",
            "orders.customer_id",
            "customers.id",
        )
        .eq("status", "active")
        .eq("visible", true);
    let cmd = qail_core::ast::Qail::get("recent_orders").with("recent_orders", nested);

    let (depth, filters, joins) = super::query_complexity(&cmd);
    assert_eq!(depth, 1);
    assert_eq!(filters, 2);
    assert_eq!(joins, 1);
}

#[test]
fn query_complexity_counts_source_query_and_set_op_children() {
    use qail_core::ast::SetOp;

    let mut cmd = qail_core::ast::Qail::add("order_archive");
    cmd.source_query = Some(Box::new(
        qail_core::ast::Qail::get("orders").eq("status", "closed"),
    ));
    cmd.set_ops.push((
        SetOp::UnionAll,
        Box::new(qail_core::ast::Qail::get("legacy_orders").eq("archived", true)),
    ));

    let (depth, filters, joins) = super::query_complexity(&cmd);
    assert_eq!(depth, 2);
    assert_eq!(filters, 2);
    assert_eq!(joins, 0);
}

#[test]
fn reject_dangerous_action_blocks_public_ddl() {
    let cmd = qail_core::ast::Qail::make("qa_pwned");

    assert!(reject_dangerous_action(&cmd).is_err());
}

/// A filter on an INSERT that never updates is the caller's mistake: a 400
/// with the reason, before a connection is taken.
#[test]
fn insert_filter_without_conflict_update_is_a_bad_request() {
    let message = qail_core::ast::write_payload::INSERT_FILTER_WITHOUT_CONFLICT_UPDATE;

    let plain = qail_core::parser::parse("add users values 1 where id = 7").expect("parse");
    let nested = qail_core::ast::Qail::get("ins").with(
        "ins",
        qail_core::ast::Qail::add("users")
            .set_value("name", "a")
            .or_filter("id", qail_core::ast::Operator::Eq, 7),
    );
    for cmd in [plain, nested] {
        let error = reject_dangerous_action(&cmd).expect_err("filter on a plain INSERT");
        assert_eq!(error.status_code(), axum::http::StatusCode::BAD_REQUEST);
        assert_eq!(error.message, message);
    }

    let upsert = qail_core::parser::parse(
        "add users values 1 where id = 7 conflict (id) update name = excluded.name",
    )
    .expect("parse");
    reject_dangerous_action(&upsert).expect("a filter is the WHERE of DO UPDATE");
}

#[test]
fn reject_dangerous_action_blocks_nested_cte_ddl() {
    let cmd = qail_core::ast::Qail::get("safe").with("safe", qail_core::ast::Qail::make("evil"));

    assert!(reject_dangerous_action(&cmd).is_err());
}

#[test]
fn reject_dangerous_action_blocks_merge_query_source_ddl() {
    let cmd = qail_core::ast::Qail::merge_into("users")
        .using_query_as(qail_core::ast::Qail::make("evil"), "s")
        .merge_on_column("users.id", qail_core::ast::Operator::Eq, "s.id")
        .when_matched_update(&[("name", qail_core::ast::Expr::Named("s.name".into()))]);

    assert!(reject_dangerous_action(&cmd).is_err());
}

#[test]
fn reject_dangerous_action_allows_qdrant_collection_management_for_admin_gate() {
    let mut cmd = qail_core::ast::Qail::get("embeddings");
    cmd.action = qail_core::ast::Action::CreateCollection;

    reject_dangerous_action(&cmd)
        .expect("Qdrant collection management must reach the role-aware handler gate");

    cmd.action = qail_core::ast::Action::DeleteCollection;
    reject_dangerous_action(&cmd)
        .expect("Qdrant collection delete must reach the role-aware handler gate");
}

#[test]
fn reject_dangerous_action_allows_merge_dml() {
    let cmd = qail_core::ast::Qail::merge_into("users")
        .using_table_as("staging_users", "s")
        .merge_on_column("users.id", qail_core::ast::Operator::Eq, "s.id")
        .when_matched_update(&[("name", qail_core::ast::Expr::Named("s.name".into()))]);

    reject_dangerous_action(&cmd).expect("MERGE DML must reach policy and execution gates");
}

#[test]
fn reject_non_read_action_blocks_mutations() {
    let cmd = qail_core::ast::Qail::add("orders").set_value("total", 1);

    assert!(reject_non_read_action(&cmd, "test").is_err());
}

#[test]
fn reject_non_read_action_blocks_nested_mutations() {
    let cmd = qail_core::ast::Qail::get("safe").with("safe", qail_core::ast::Qail::add("evil"));

    assert!(reject_non_read_action(&cmd, "test").is_err());
}

#[test]
fn reject_non_read_action_blocks_expression_subquery_mutation() {
    let mut cmd = qail_core::ast::Qail::get("safe");
    cmd.columns.push(qail_core::ast::Expr::Subquery {
        query: Box::new(qail_core::ast::Qail::add("evil")),
        alias: Some("evil_count".to_string()),
    });

    assert!(reject_non_read_action(&cmd, "test").is_err());
}

#[test]
fn shared_read_only_gate_blocks_expression_subquery_mutation() {
    let mut cmd = qail_core::ast::Qail::get("safe");
    cmd.columns.push(qail_core::ast::Expr::Subquery {
        query: Box::new(qail_core::ast::Qail::add("evil")),
        alias: Some("evil_count".to_string()),
    });

    assert!(!qail_command_is_read_only(&cmd));
}

#[test]
fn read_only_gates_walk_window_filter_subqueries() {
    use qail_core::ast::{Condition, Expr, Operator, Qail, Value};

    let mut cmd = Qail::get("safe");
    cmd.columns.push(Expr::Window {
        name: "total".to_string(),
        func: "sum".to_string(),
        params: vec![Expr::Named("amount".to_string())],
        filter: Some(vec![Condition {
            left: Expr::Named("id".to_string()),
            op: Operator::In,
            value: Value::Subquery(Box::new(Qail::add("evil"))),
            is_array_unnest: false,
        }]),
        partition: vec![],
        order: vec![],
        frame: None,
    });

    assert!(!qail_command_is_read_only(&cmd));
    assert!(reject_non_read_action(&cmd, "test").is_err());
}

fn row_lock_variants() -> Vec<(&'static str, qail_core::ast::Qail)> {
    let plain = qail_core::ast::Qail::get("orders").eq("status", "held");
    let mut skip_locked_only = plain.clone();
    skip_locked_only.skip_locked = true;
    vec![
        ("for_update", plain.clone().for_update()),
        ("for_no_key_update", plain.clone().for_no_key_update()),
        ("for_share", plain.clone().for_share()),
        ("for_key_share", plain.clone().for_key_share()),
        ("for_update_skip_locked", plain.for_update_skip_locked()),
        ("skip_locked_flag", skip_locked_only),
    ]
}

/// Places `inner` in every position a read-only surface accepts a nested query.
fn row_lock_positions(inner: &qail_core::ast::Qail) -> Vec<(&'static str, qail_core::ast::Qail)> {
    use qail_core::ast::{Condition, Expr, Operator, Qail, SetOp, Value};

    let subquery_condition = |column: &str| Condition {
        left: Expr::Named(column.to_string()),
        op: Operator::In,
        value: Value::Subquery(Box::new(inner.clone())),
        is_array_unnest: false,
    };

    let cte_base = Qail::get("held").with("held", inner.clone());
    let cte_recursive = Qail::get("tree")
        .with("tree", Qail::get("nodes"))
        .recursive(inner.clone());

    let mut set_op = Qail::get("orders");
    set_op
        .set_ops
        .push((SetOp::UnionAll, Box::new(inner.clone())));

    let mut column_subquery = Qail::get("orders");
    column_subquery.columns.push(Expr::Subquery {
        query: Box::new(inner.clone()),
        alias: Some("held".to_string()),
    });

    let where_subquery =
        Qail::get("orders").filter("id", Operator::In, Value::Subquery(Box::new(inner.clone())));

    let where_array_subquery = Qail::get("orders").filter(
        "id",
        Operator::In,
        Value::Array(vec![Value::Subquery(Box::new(inner.clone()))]),
    );

    let mut where_exists = Qail::get("orders");
    where_exists.cages.push(qail_core::ast::Cage {
        kind: qail_core::ast::CageKind::Filter,
        conditions: vec![Condition {
            left: Expr::Exists {
                query: Box::new(inner.clone()),
                negated: false,
                alias: None,
            },
            op: Operator::Eq,
            value: Value::Bool(true),
            is_array_unnest: false,
        }],
        logical_op: qail_core::ast::LogicalOp::And,
    });

    let mut case_subquery = Qail::get("orders");
    case_subquery.columns.push(Expr::Case {
        when_clauses: vec![(
            subquery_condition("id"),
            Box::new(Expr::Named("id".to_string())),
        )],
        else_value: None,
        alias: Some("held_id".to_string()),
    });

    let having = Qail::get("orders").having_cond(subquery_condition("total"));
    let join_on =
        Qail::get("orders").left_join_conds("holds", vec![subquery_condition("holds.id")]);

    let mut subquery_in_cte = Qail::get("orders");
    subquery_in_cte.columns.push(Expr::Subquery {
        query: Box::new(inner.clone()),
        alias: Some("held".to_string()),
    });
    let nested_in_cte = Qail::get("wrapped").with("wrapped", subquery_in_cte);

    let mut insert_select = Qail::add("audit");
    insert_select.source_query = Some(Box::new(inner.clone()));

    // `FROM (SELECT ... FOR UPDATE) AS held`
    let from_source =
        Qail::get("held").from_source(qail_core::ast::FromSource::subquery(inner.clone(), "held"));

    vec![
        ("top_level", inner.clone()),
        ("cte_base", cte_base),
        ("cte_recursive", cte_recursive),
        ("set_op", set_op),
        ("column_subquery", column_subquery),
        ("where_subquery", where_subquery),
        ("where_array_subquery", where_array_subquery),
        ("where_exists", where_exists),
        ("case_condition_subquery", case_subquery),
        ("having_subquery", having),
        ("join_on_subquery", join_on),
        ("subquery_inside_cte", nested_in_cte),
        ("insert_select_source", insert_select),
        ("from_source", from_source),
    ]
}

// WebSocket `query` and `live_query` both gate on reject_non_read_action;
// live_query re-polls on an interval, so an accepted lock is re-taken every tick.
const READ_ONLY_SURFACES: [&str; 2] = ["WebSocket query", "WebSocket live_query"];

#[test]
fn read_only_gates_reject_row_locks_in_every_position() {
    let mut accepted = Vec::new();
    let mut cases = 0;
    for (lock, locked) in row_lock_variants() {
        for (position, cmd) in row_lock_positions(&locked) {
            for surface in READ_ONLY_SURFACES {
                cases += 1;
                match reject_non_read_action(&cmd, surface) {
                    Ok(()) => accepted.push(format!("{surface} / {lock} / {position}")),
                    Err(err) => assert!(
                        err.message.contains(surface),
                        "{surface} / {lock} / {position}: {}",
                        err.message
                    ),
                }
            }
            cases += 1;
            if qail_command_is_read_only(&cmd) {
                accepted.push(format!("qail_command_is_read_only / {lock} / {position}"));
            }
        }
    }
    println!(
        "row-lock cases checked: {cases}, accepted: {}",
        accepted.len()
    );
    assert!(
        accepted.is_empty(),
        "read-only gates accepted {} of {cases} row-lock cases:\n{}",
        accepted.len(),
        accepted.join("\n")
    );
}

#[test]
fn read_only_gates_accept_plain_reads_in_every_position() {
    let plain = qail_core::ast::Qail::get("orders").eq("status", "held");
    for (position, cmd) in row_lock_positions(&plain) {
        let is_insert = matches!(cmd.action, qail_core::ast::Action::Add);
        for surface in READ_ONLY_SURFACES {
            assert_eq!(
                reject_non_read_action(&cmd, surface).is_ok(),
                !is_insert,
                "{surface} / {position}"
            );
        }
        assert_eq!(qail_command_is_read_only(&cmd), !is_insert, "{position}");
    }
}

#[test]
fn public_query_gate_still_accepts_row_locks() {
    // /qail and /txn/query run reject_dangerous_action; FOR UPDATE stays legal there.
    for (lock, locked) in row_lock_variants() {
        for (position, cmd) in row_lock_positions(&locked) {
            reject_dangerous_action(&cmd)
                .unwrap_or_else(|err| panic!("{lock} / {position}: {}", err.message));
        }
    }
}

#[tokio::test]
async fn export_handler_rejects_empty_query() {
    let _serial = crate::metrics::txn_test_serial_guard().await;
    let config = GatewayConfig {
        production_strict: false,
        require_auth: false,
        ..GatewayConfig::default()
    };

    let state = build_test_state(config, QueryAllowList::new()).await;
    let app = Router::new()
        .route("/qail/export", post(execute_query_export))
        .with_state(Arc::clone(&state));

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/qail/export")
                .header("content-type", "text/plain")
                .body(Body::from("   "))
                .expect("request should build"),
        )
        .await
        .expect("request should execute");

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body should read");
    assert_eq!(parse_error_code(&body), "EMPTY_QUERY");
}

#[tokio::test]
async fn export_handler_rejects_non_export_query() {
    let _serial = crate::metrics::txn_test_serial_guard().await;
    let config = GatewayConfig {
        production_strict: false,
        require_auth: false,
        ..GatewayConfig::default()
    };

    let state = build_test_state(config, QueryAllowList::new()).await;
    let app = Router::new()
        .route("/qail/export", post(execute_query_export))
        .with_state(Arc::clone(&state));

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/qail/export")
                .header("content-type", "text/plain")
                .body(Body::from("get users"))
                .expect("request should build"),
        )
        .await
        .expect("request should execute");

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body should read");
    assert_eq!(parse_error_code(&body), "EXPORT_ONLY");
}

#[tokio::test]
async fn export_handler_enforces_allow_list_before_db_acquire() {
    let _serial = crate::metrics::txn_test_serial_guard().await;
    let config = GatewayConfig {
        production_strict: false,
        require_auth: false,
        ..GatewayConfig::default()
    };
    let mut allow_list = QueryAllowList::new();
    allow_list.enable();

    let state = build_test_state(config, allow_list).await;
    let app = Router::new()
        .route("/qail/export", post(execute_query_export))
        .with_state(Arc::clone(&state));

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/qail/export")
                .header("content-type", "text/plain")
                .body(Body::from("export users fields id"))
                .expect("request should build"),
        )
        .await
        .expect("request should execute");

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body should read");
    assert_eq!(parse_error_code(&body), "QUERY_NOT_ALLOWED");
}

#[tokio::test]
async fn binary_handler_accepts_qwb2_and_qwb3_then_enforces_binary_allow_list_gate() {
    let _serial = crate::metrics::txn_test_serial_guard().await;
    let config = GatewayConfig {
        production_strict: false,
        require_auth: false,
        ..GatewayConfig::default()
    };

    let state = build_test_state(config, QueryAllowList::new()).await;
    let app = Router::new()
        .route("/qail/binary", post(execute_query_binary))
        .with_state(Arc::clone(&state));

    let mut scoped = qail_core::Qail::add("users").set_value("id", 1);
    scoped
        .conflict_update_scope
        .push(qail_core::ast::builders::eq("users.tenant_id", "a"));
    for cmd in [qail_core::Qail::get("users").limit(1), scoped] {
        let payload = qail_core::wire::encode_cmd_binary(&cmd).expect("binary encode");
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/qail/binary")
                    .header("content-type", "application/octet-stream")
                    .body(Body::from(payload))
                    .expect("request should build"),
            )
            .await
            .expect("request should execute");

        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body should read");
        assert_eq!(parse_error_code(&body), "BINARY_REQUIRES_ALLOW_LIST");
    }
}

#[tokio::test]
async fn binary_handler_rejects_invalid_binary_payload() {
    let _serial = crate::metrics::txn_test_serial_guard().await;
    let config = GatewayConfig {
        production_strict: false,
        require_auth: false,
        ..GatewayConfig::default()
    };

    let state = build_test_state(config, QueryAllowList::new()).await;
    let app = Router::new()
        .route("/qail/binary", post(execute_query_binary))
        .with_state(Arc::clone(&state));

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/qail/binary")
                .header("content-type", "application/octet-stream")
                .body(Body::from(vec![0x01, 0x02, 0x03]))
                .expect("request should build"),
        )
        .await
        .expect("request should execute");

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body should read");
    assert_eq!(parse_error_code(&body), "DECODE_ERROR");
}

#[tokio::test]
async fn binary_handler_rejects_raw_text_payload_without_qwb2_header() {
    let _serial = crate::metrics::txn_test_serial_guard().await;
    let config = GatewayConfig {
        production_strict: false,
        require_auth: false,
        ..GatewayConfig::default()
    };

    let state = build_test_state(config, QueryAllowList::new()).await;
    let app = Router::new()
        .route("/qail/binary", post(execute_query_binary))
        .with_state(Arc::clone(&state));

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/qail/binary")
                .header("content-type", "application/octet-stream")
                .body(Body::from("get users limit 1"))
                .expect("request should build"),
        )
        .await
        .expect("request should execute");

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body should read");
    assert_eq!(parse_error_code(&body), "DECODE_ERROR");
}

#[tokio::test]
async fn binary_handler_rejects_legacy_qwb1_text_payload() {
    let _serial = crate::metrics::txn_test_serial_guard().await;
    let config = GatewayConfig {
        production_strict: false,
        require_auth: false,
        ..GatewayConfig::default()
    };

    let state = build_test_state(config, QueryAllowList::new()).await;
    let app = Router::new()
        .route("/qail/binary", post(execute_query_binary))
        .with_state(Arc::clone(&state));

    let legacy_text = b"get users limit 1";
    let mut legacy_payload = Vec::new();
    legacy_payload.extend_from_slice(b"QWB1");
    legacy_payload.extend_from_slice(&(legacy_text.len() as u32).to_be_bytes());
    legacy_payload.extend_from_slice(legacy_text);

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/qail/binary")
                .header("content-type", "application/octet-stream")
                .body(Body::from(legacy_payload))
                .expect("request should build"),
        )
        .await
        .expect("request should execute");

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body should read");
    assert_eq!(parse_error_code(&body), "DECODE_ERROR");
    assert!(
        parse_error_message(&body).contains("legacy QWB1"),
        "error message should indicate legacy wire rejection"
    );
}

#[tokio::test]
async fn binary_handler_rejects_legacy_postcard_like_payload() {
    let _serial = crate::metrics::txn_test_serial_guard().await;
    let config = GatewayConfig {
        production_strict: false,
        require_auth: false,
        ..GatewayConfig::default()
    };

    let state = build_test_state(config, QueryAllowList::new()).await;
    let app = Router::new()
        .route("/qail/binary", post(execute_query_binary))
        .with_state(Arc::clone(&state));

    // Legacy postcard-style payloads do not carry QWB2 framing and must be rejected.
    let legacy_payload = vec![0x82, 0xA6, 0x61, 0x63, 0x74, 0x69, 0x6F, 0x6E];
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/qail/binary")
                .header("content-type", "application/octet-stream")
                .body(Body::from(legacy_payload))
                .expect("request should build"),
        )
        .await
        .expect("request should execute");

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body should read");
    assert_eq!(parse_error_code(&body), "DECODE_ERROR");
    assert!(
        parse_error_message(&body).contains("Invalid binary format"),
        "error message should indicate wire decode failure"
    );
}

#[test]
fn read_only_gate_walks_aggregate_arguments_and_sort_keys() {
    use qail_core::ast::builders::{aggregate, col};
    use qail_core::ast::{AggregateFunc, Expr, Qail, SortOrder};

    let mutation = || Expr::Subquery {
        query: Box::new(Qail::add("evil")),
        alias: None,
    };

    let in_arg =
        Qail::get("safe").column_expr(aggregate(AggregateFunc::Sum, [mutation()]).alias("total"));
    assert!(!qail_command_is_read_only(&in_arg));

    let in_order = Qail::get("safe").column_expr(
        aggregate(AggregateFunc::ArrayAgg, [col("id")])
            .order_by(mutation(), SortOrder::Asc)
            .alias("ids"),
    );
    assert!(!qail_command_is_read_only(&in_order));

    let plain = Qail::get("safe")
        .column_expr(aggregate(AggregateFunc::Sum, [col("amount")]).alias("total"));
    assert!(qail_command_is_read_only(&plain));
}

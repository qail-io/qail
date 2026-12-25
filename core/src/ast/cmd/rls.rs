//! RLS tenant-scope injection for Qail queries.
//!
//! Provides `with_rls()` — the "one call to rule them all" method that
//! auto-injects tenant isolation at the AST level based on query action.
//!
//! # Architecture
//!
//! ```text
//!  Qail::get("orders")
//!    .with_rls(&ctx)              ← Phase 4: AST injection (primary)
//!    → WHERE tenant_id = 'uuid'
//!
//!  acquire_with_rls(ctx)      ← Phase 2: DB session vars (backup)
//!    → SET app.current_tenant_id = 'uuid'
//!
//!  CREATE POLICY ...          ← Phase 3: DB policies (safety net)
//!    → ENABLE ROW LEVEL SECURITY
//! ```
//!
//! # Example
//! ```
//! use qail_core::Qail;
//! use qail_core::rls::RlsContext;
//!
//! // Application boundary: register AND seal the process `Initialized`.
//! // (`with_rls` refuses to run until the process declares its mode.)
//! qail_core::rls::init_scope_registries_from_tables(&[("orders", "tenant_id")], &[])
//!     .expect("scope registries seal");
//!
//! let ctx = RlsContext::tenant("550e8400-e29b-41d4-a716-446655440000");
//! let query = Qail::get("orders").with_rls(&ctx).expect("rls should apply");
//! // Transpiles to: SELECT * FROM orders WHERE tenant_id = '550e8400-...'
//! ```

use crate::ast::{
    Action, Cage, CageKind, Condition, ConflictAction, Expr, FromSource, JoinKind, LogicalOp,
    MergeAction, MergeMatchKind, MergeSource, Operator, OverridingKind, Qail, Value,
};
use crate::error::{QailBuildError, QailBuildResult};
use crate::rls::RlsContext;
use crate::rls::owner::try_lookup_owner_column;
use crate::rls::tenant::try_lookup_tenant_column;

/// Registry lookups used by scoping. These are the ONLY lookup forms this
/// module may use: a poisoned registry is `RlsRegistryUnavailable`, never
/// `None` — `None` means "unregistered", which is the fail-open answer.
fn tenant_column_for(table: &str) -> QailBuildResult<Option<String>> {
    map_registry_lookup(table, try_lookup_tenant_column(table))
}

fn owner_column_for(table: &str) -> QailBuildResult<Option<String>> {
    map_registry_lookup(table, try_lookup_owner_column(table))
}

fn simple_scope_ident(name: &str) -> bool {
    let mut bytes = name.bytes();
    matches!(bytes.next(), Some(b'a'..=b'z' | b'_'))
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// `Err` from a registry becomes `RlsRegistryUnavailable`; `Ok(None)` stays
/// "unregistered". Separated so the mapping itself is testable with a real
/// `Err` without poisoning the process registries.
fn map_registry_lookup(
    table: &str,
    lookup: Result<Option<String>, String>,
) -> QailBuildResult<Option<String>> {
    lookup.map_err(|reason| QailBuildError::RlsRegistryUnavailable {
        table: table.to_string(),
        reason,
    })
}

fn normalize_ident(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('$') {
        return trimmed.to_string();
    }

    let segment = trimmed.rsplit('.').next().unwrap_or(trimmed).trim();
    let unquoted = if segment.len() >= 2 {
        let bytes = segment.as_bytes();
        let first = bytes[0] as char;
        let last = bytes[bytes.len() - 1] as char;
        if (first == '"' && last == '"')
            || (first == '`' && last == '`')
            || (first == '[' && last == ']')
        {
            &segment[1..segment.len() - 1]
        } else {
            segment
        }
    } else {
        segment
    };
    unquoted.to_ascii_lowercase()
}

fn split_table_reference(table_ref: &str) -> (&str, Option<&str>) {
    let parts = table_ref.split_whitespace().collect::<Vec<_>>();
    match parts.as_slice() {
        [table, alias] => (table, Some(alias)),
        [table, as_keyword, alias] if as_keyword.eq_ignore_ascii_case("as") => (table, Some(alias)),
        _ => (table_ref.trim(), None),
    }
}

fn expr_named_eq(expr: &Expr, name: &str) -> bool {
    matches!(expr, Expr::Named(existing) if normalize_ident(existing) == normalize_ident(name))
}

/// Column under an UPDATE target such as `col[1]` or `col.field`: writing an
/// element still mutates `col`.
fn assignment_target_base(expr: &Expr) -> &Expr {
    match expr {
        Expr::Subscript { expr, .. } | Expr::FieldAccess { expr, .. } => {
            assignment_target_base(expr)
        }
        other => other,
    }
}

fn is_tenant_column_condition(cond: &Condition, tenant_col: &str) -> bool {
    expr_named_eq(&cond.left, tenant_col)
}

/// Split `qualifier.column` into normalized segments (quotes stripped,
/// case-folded). `column` alone has one segment.
fn column_ref_segments(raw: &str) -> Vec<String> {
    raw.trim().split('.').map(normalize_ident).collect()
}

/// Whether two column references name the same column of the same relation.
///
/// A qualifier names a DIFFERENT relation only when it is one of the query's
/// other relations (`joined`); every other reference — unqualified, or
/// qualified with the primary alias or a stray name — resolves to the
/// primary relation. So `a.tenant_id` and `b.tenant_id` never match when
/// `a`/`b` are joins, while `orders.tenant_id` and `tenant_id` do.
fn same_scoped_column(a: &str, b: &str, primary: &str, joined: &[String]) -> bool {
    let primary = normalize_ident(primary);
    // Canonicalize every join qualifier to its last relation segment too: a
    // schema-qualified JOIN ("public.b") must classify `b.tenant_id` as the
    // JOINED relation, not fall through to the primary — otherwise the
    // primary injection de-dup deletes the joined predicate (fail-open for
    // the joined relation on schema-qualified CROSS joins).
    let joined: Vec<String> = joined.iter().map(|j| normalize_ident(j)).collect();
    let joined = joined.as_slice();
    let resolve = |raw: &str| -> Vec<String> {
        let mut segs = column_ref_segments(raw);
        // A schema-qualified reference (schema.relation.column) keys its
        // relation by the relation segment alone — the schema prefix does
        // not distinguish relations anywhere else in this resolver (both
        // `primary` and `joined` are already last-segment normalized), so
        // keeping it made `public.orders.tenant_id` unequal to the bare
        // `tenant_id` it superseded and BOTH predicates survived de-dup
        // (fails closed: silently zero rows).
        if segs.len() > 2 {
            segs = segs.split_off(segs.len() - 2);
        }
        match segs.len() {
            1 => segs.insert(0, primary.clone()),
            2 if !joined.contains(&segs[0]) => segs[0] = primary.clone(),
            _ => {}
        }
        segs
    };
    resolve(a) == resolve(b)
}

/// Whether a condition on the scope column says exactly what `scope` says, so
/// that dropping it changes nothing. Any other condition on that column is the
/// caller's own and stays ANDed beside the scope: replacing it would point a
/// DELETE for another tenant at the caller's rows.
fn restates_scope(cond: &Condition, scope: &Condition) -> bool {
    if cond.is_array_unnest {
        return false;
    }
    match (cond.op, scope.op) {
        (Operator::IsNull, Operator::IsNull) => true,
        (Operator::Eq, Operator::Eq) => match (&cond.value, &scope.value) {
            (Value::Uuid(id), Value::String(text)) => id.to_string() == *text,
            (asked, injected) => asked == injected,
        },
        _ => false,
    }
}

/// [`restates_scope`] for a MERGE branch, where both relations are in reach: an
/// unqualified column or the injected one, never the other relation's.
fn restates_merge_scope(cond: &Condition, scope: &Condition) -> bool {
    let (Expr::Named(asked), Expr::Named(injected)) = (&cond.left, &scope.left) else {
        return false;
    };
    let asked = column_ref_segments(asked);
    let injected = column_ref_segments(injected);
    let same_column = asked == injected || (asked.len() == 1 && asked.last() == injected.last());
    same_column && restates_scope(cond, scope)
}

fn condition_references_tenant_column(cond: &Condition, tenant_col: &str) -> bool {
    is_tenant_column_condition(cond, tenant_col)
        || matches!(&cond.value, Value::Column(col) if normalize_ident(col) == normalize_ident(tenant_col))
}

fn payload_is_positional(cage: &Cage) -> bool {
    cage.conditions.iter().all(|cond| {
        matches!(
            &cond.left,
            Expr::Named(name) if name.starts_with('$') && name[1..].chars().all(|c| c.is_ascii_digit())
        )
    })
}

fn make_named_condition(column: &str, value: Value) -> Condition {
    Condition {
        left: Expr::Named(column.to_string()),
        op: Operator::Eq,
        value,
        is_array_unnest: false,
    }
}

fn make_positional_condition(index: usize, value: Value) -> Condition {
    Condition {
        left: Expr::Named(format!("${}", index + 1)),
        op: Operator::Eq,
        value,
        is_array_unnest: false,
    }
}

fn expr_projects_all_columns(expr: &Expr) -> bool {
    matches!(expr, Expr::Star)
        || matches!(expr, Expr::Named(name) if name == "*" || name.trim().ends_with(".*"))
}

fn expr_projects_tenant_col(expr: &Expr, tenant_col: &str) -> bool {
    match expr {
        Expr::Named(name) => normalize_ident(name) == normalize_ident(tenant_col),
        Expr::Aliased { alias, .. } => normalize_ident(alias) == normalize_ident(tenant_col),
        Expr::JsonAccess {
            alias: Some(alias), ..
        }
        | Expr::FunctionCall {
            alias: Some(alias), ..
        }
        | Expr::Cast {
            alias: Some(alias), ..
        }
        | Expr::Binary {
            alias: Some(alias), ..
        }
        | Expr::Case {
            alias: Some(alias), ..
        }
        | Expr::SpecialFunction {
            alias: Some(alias), ..
        }
        | Expr::ArrayConstructor {
            alias: Some(alias), ..
        }
        | Expr::RowConstructor {
            alias: Some(alias), ..
        }
        | Expr::Subscript {
            alias: Some(alias), ..
        }
        | Expr::ArraySlice {
            alias: Some(alias), ..
        }
        | Expr::Collate {
            alias: Some(alias), ..
        }
        | Expr::FieldAccess {
            alias: Some(alias), ..
        }
        | Expr::Subquery {
            alias: Some(alias), ..
        }
        | Expr::Exists {
            alias: Some(alias), ..
        } => normalize_ident(alias) == normalize_ident(tenant_col),
        _ => false,
    }
}

fn query_projects_tenant_col(query: &Qail, tenant_col: &str) -> bool {
    query.columns.is_empty()
        || query.columns.iter().any(|expr| {
            expr_projects_all_columns(expr) || expr_projects_tenant_col(expr, tenant_col)
        })
}

fn query_can_append_tenant_projection(query: &Qail) -> bool {
    // A grouped source cannot gain a column: a grouping mode would infer it as
    // a ROLLUP/CUBE key (subtotal rows with a NULL tenant), explicit keys
    // would leave it ungrouped.
    query.set_ops.is_empty()
        && query.having.is_empty()
        && query.group_by_mode.is_simple()
        && !query
            .cages
            .iter()
            .any(|cage| cage.kind == CageKind::Partition && !cage.conditions.is_empty())
        && !query
            .columns
            .iter()
            .any(|expr| matches!(expr, Expr::Aggregate { .. } | Expr::Window { .. }))
}

fn ensure_merge_query_source_projects_tenant(
    mut query: Qail,
    target_table: &str,
    tenant_col: &str,
) -> QailBuildResult<Qail> {
    if query_projects_tenant_col(&query, tenant_col) {
        return Ok(query);
    }

    if !query_can_append_tenant_projection(&query) {
        return Err(QailBuildError::RlsMergeSourceTenantProjectionRequired {
            table: target_table.to_string(),
            tenant_column: tenant_col.to_string(),
        });
    }

    query.columns.push(Expr::Named(tenant_col.to_string()));
    Ok(query)
}

impl Qail {
    /// Apply tenant-scope isolation based on the query action.
    ///
    /// - **GET/SET/DEL** → injects `WHERE tenant_col = $value`
    /// - **ADD/Upsert** → auto-sets `tenant_col` in payload
    /// - **Global context** → injects `tenant_col IS NULL` (or payload `tenant_col = NULL`)
    /// - **Super admins** → no-op (bypasses isolation)
    /// - **Unregistered tables** → no-op (not a tenant table)
    /// - **DDL/etc** → no-op
    ///
    /// # ⚠️ Unregistered relations FAIL OPEN
    ///
    /// The unregistered case returns the query **unscoped**, which makes this
    /// call site *look* protected while emitting SQL that is not. The registry
    /// is populated by scanning `schema.qail` for `table` blocks carrying a
    /// literal `tenant_id`, so a renamed table, a differently-named tenant
    /// column, or **any view** falls through silently.
    ///
    /// Views are the sharp edge: they cannot carry RLS of their own, and unless
    /// declared `security_invoker` Postgres evaluates their base tables with the
    /// view OWNER's rights — bypassing those tables' policies as well. A view
    /// read under `with_rls` has neither layer.
    ///
    /// Assert it where scoping is load-bearing, with
    /// [`crate::rls::tenant::scoping_applies`].
    ///
    /// # Example
    /// ```ignore
    /// let ctx = RlsContext::tenant("tenant-uuid");
    /// let query = Qail::get("orders").with_rls(&ctx)?;
    /// ```
    /// INSERT SELECT stamping supports explicit simple lowercase target columns
    /// and a single ungrouped source with named/scalar projections and filters.
    /// Both relations must use canonical registered names, and the target must
    /// retain every source scope dimension. Ambiguous shapes return
    /// `RlsInsertSelectUnsupported`. SQL renderers reject subsequent mutations
    /// that invalidate applied scope; callers may explicitly reapply scoping.
    /// Conflict builders retain applied guards in either order.
    ///
    /// # Filters the caller put on the scope column
    ///
    /// They stay, ANDed with the injected scope; only one that says exactly the
    /// same is not repeated. `eq("tenant_id", other)`, `is_null("tenant_id")` or
    /// a second `with_rls` for another tenant therefore match no row. To read
    /// rows the table's policy grants beyond the caller's own, use
    /// [`Qail::with_rls_policy`]. The tenant conditions of a MERGE `ON` are
    /// rebuilt instead: a narrower `ON` sends more rows to `NOT MATCHED`.
    pub fn with_rls(self, ctx: &RlsContext) -> QailBuildResult<Self> {
        let scoped = self.apply_rls_context(ctx)?;
        if scoped.action == Action::Add && scoped.source_query.is_some() {
            scoped.validate_applied_insert_scope()?;
        }
        Ok(scoped)
    }

    fn apply_rls_context(self, ctx: &RlsContext) -> QailBuildResult<Self> {
        if ctx.bypasses_rls() {
            return Ok(self);
        }

        match crate::rls::scope_registry_state() {
            crate::rls::ScopeRegistryState::Initialized => {}
            // Declared: DB policies carry isolation, AST injects nothing.
            crate::rls::ScopeRegistryState::PolicyOnly => return Ok(self),
            // Undeclared: refusing beats the silent no-op this used to be.
            crate::rls::ScopeRegistryState::Uninitialized => {
                return Err(QailBuildError::RlsRegistryUninitialized { table: self.table });
            }
        }

        let (base_table, _) = split_table_reference(&self.table);
        let tenant_col = tenant_column_for(base_table)?;
        let owner_col = owner_column_for(base_table)?;

        if self.action == Action::Add
            && self.source_query.is_some()
            && tenant_col.is_none()
            && owner_col.is_none()
        {
            return Err(QailBuildError::RlsInsertSelectUnsupported {
                table: self.table,
                column: String::new(),
                reason: "requires a registered INSERT target to retain the applied scope",
            });
        }

        // Fail closed: a registered table demands the scope it registered for.
        // Returning the query untouched here would be the exact false-green
        // the build audit exists to prevent — `.with_rls()` present, nothing
        // injected.
        Self::ensure_scope_present(
            &self.table,
            tenant_col.as_deref(),
            owner_col.as_deref(),
            ctx,
        )?;

        if matches!(self.action, Action::Truncate | Action::Lock)
            && (tenant_col.is_some() || owner_col.is_some())
        {
            return Err(QailBuildError::RlsWholeTableActionDenied {
                table: self.table,
                action: self.action,
            });
        }

        // Nested relations FIRST, unconditionally. An unregistered outer
        // relation (a CTE alias, a wrapper view) can embed a registered
        // table; deciding "nothing to do" before visiting it would let that
        // inner table run unscoped.
        let mut scoped = self.scope_nested_rls(ctx)?;
        scoped = scoped.scope_joined_relations(ctx)?;

        if let Some(tenant_col) = tenant_col {
            scoped = scoped.scope_tenant_dimension(&tenant_col, ctx)?;
            scoped = scoped.scope_conflict_update(&tenant_col, Self::tenant_scope_value(ctx))?;
        }
        if let Some(owner_col) = owner_col {
            scoped = scoped.scope_owner_dimension(&owner_col, ctx)?;
            scoped = scoped.scope_conflict_update(
                &owner_col,
                Some(Value::String(ctx.user_id().to_string())),
            )?;
        }
        Ok(scoped)
    }

    fn ensure_scope_present(
        table: &str,
        tenant_col: Option<&str>,
        owner_col: Option<&str>,
        ctx: &RlsContext,
    ) -> QailBuildResult<()> {
        if let Some(col) = tenant_col
            && !ctx.is_global()
            && !ctx.has_tenant()
        {
            return Err(QailBuildError::RlsScopeMissing {
                table: table.to_string(),
                scope: "tenant",
                column: col.to_string(),
            });
        }
        if let Some(col) = owner_col
            && !ctx.has_user()
        {
            return Err(QailBuildError::RlsScopeMissing {
                table: table.to_string(),
                scope: "user",
                column: col.to_string(),
            });
        }
        Ok(())
    }

    /// `Some(tenant)` for tenant contexts, `None` for global (rendered as
    /// `IS NULL`).
    fn tenant_scope_value(ctx: &RlsContext) -> Option<Value> {
        if ctx.is_global() {
            None
        } else {
            Some(Value::String(ctx.tenant_id.clone()))
        }
    }

    fn scope_condition(col: &str, value: Option<Value>) -> Condition {
        match value {
            Some(value) => make_named_condition(col, value),
            None => Condition {
                left: Expr::Named(col.to_string()),
                op: Operator::IsNull,
                value: Value::Null,
                is_array_unnest: false,
            },
        }
    }

    /// Scope every JOINed relation that is registered for tenant or owner
    /// isolation. The predicate goes into the join's ON clause (INNER/LEFT/
    /// LATERAL) or the WHERE cage (CROSS); RIGHT/FULL cannot isolate and are
    /// refused. Fails closed like the primary relation.
    fn scope_joined_relations(mut self, ctx: &RlsContext) -> QailBuildResult<Self> {
        let mut extra_filters: Vec<Condition> = Vec::new();
        for join in &mut self.joins {
            let (base, alias) = split_table_reference(&join.table);
            let tenant_col = tenant_column_for(base)?;
            let owner_col = owner_column_for(base)?;
            if tenant_col.is_none() && owner_col.is_none() {
                continue;
            }
            Self::ensure_scope_present(
                &join.table,
                tenant_col.as_deref(),
                owner_col.as_deref(),
                ctx,
            )?;
            let qualifier = alias.unwrap_or(base);
            let mut conditions = Vec::new();
            if let Some(col) = tenant_col {
                conditions.push(Self::scope_condition(
                    &format!("{qualifier}.{col}"),
                    Self::tenant_scope_value(ctx),
                ));
            }
            if let Some(col) = owner_col {
                conditions.push(Self::scope_condition(
                    &format!("{qualifier}.{col}"),
                    Some(Value::String(ctx.user_id().to_string())),
                ));
            }
            match join.kind {
                JoinKind::Inner | JoinKind::Left | JoinKind::Lateral => {
                    join.on_true = false;
                    join.on.get_or_insert_with(Vec::new).extend(conditions);
                }
                JoinKind::Cross => extra_filters.extend(conditions),
                JoinKind::Right | JoinKind::Full => {
                    return Err(QailBuildError::RlsJoinKindUnsupported {
                        table: join.table.clone(),
                        join_kind: format!("{:?}", join.kind),
                    });
                }
            }
        }
        for condition in extra_filters {
            self = self.scope_to_condition(condition);
        }
        Ok(self)
    }

    /// `ON CONFLICT DO UPDATE` is an UPDATE of an existing row: it must be
    /// gated by the same scope as the insert payload, and must not be able
    /// to move the row to another scope.
    fn scope_conflict_update(mut self, col: &str, value: Option<Value>) -> QailBuildResult<Self> {
        let condition_col = self.primary_tenant_condition_col(col);
        let primary = self.primary_relation_qualifier();
        let others = self.other_relation_qualifiers();
        let condition = Self::scope_condition(&condition_col, value);
        let on_scope_column = |c: &Condition| {
            matches!(&c.left, Expr::Named(existing)
                if same_scoped_column(existing, &condition_col, &primary, &others))
        };
        // The guard of an earlier `with_rls`, which this one supersedes.
        let mut superseded = Vec::new();
        if matches!(self.action, Action::Add | Action::Upsert | Action::Put) {
            (superseded, self.conflict_update_scope) =
                std::mem::take(&mut self.conflict_update_scope)
                    .into_iter()
                    .partition(on_scope_column);
            self.conflict_update_scope.push(condition.clone());
        }
        let table = self.table.clone();
        let Some(on_conflict) = self.on_conflict.as_mut() else {
            return Ok(self);
        };
        if let ConflictAction::DoUpdate { assignments } = &on_conflict.action
            && assignments
                .iter()
                .any(|(assigned, _)| normalize_ident(assigned) == normalize_ident(col))
        {
            return Err(QailBuildError::RlsTenantColumnMutationDenied {
                table,
                tenant_column: col.to_string(),
            });
        }
        // DO NOTHING keeps its predicates for a later DO UPDATE, so rescoping
        // must replace the retained guard here too.
        on_conflict.where_conditions.retain(|c| {
            !(superseded.contains(c) || (on_scope_column(c) && restates_scope(c, &condition)))
        });
        on_conflict.where_conditions.push(condition);
        Ok(self)
    }

    /// Restore applied scope after a conflict builder replaces its configuration.
    pub(super) fn restore_conflict_update_scope(&mut self) {
        let Some(on_conflict) = self.on_conflict.as_mut() else {
            return;
        };
        for condition in &self.conflict_update_scope {
            // An additional predicate on this column may be more restrictive.
            // Reconfiguration restores scope without discarding that predicate.
            if !on_conflict.where_conditions.contains(condition) {
                on_conflict.where_conditions.push(condition.clone());
            }
        }
    }

    /// Reject scope reassignment even when DO UPDATE was configured after scoping.
    pub fn validate_conflict_update_scope(&self) -> QailBuildResult<()> {
        let Some(on_conflict) = &self.on_conflict else {
            return Ok(());
        };
        let ConflictAction::DoUpdate { assignments } = &on_conflict.action else {
            return Ok(());
        };
        for condition in &self.conflict_update_scope {
            if !on_conflict.where_conditions.contains(condition) {
                return Err(
                    self.invalid_insert_scope("conflict update lost a mandatory scope guard")
                );
            }
            if let Expr::Named(column) = &condition.left
                && assignments
                    .iter()
                    .any(|(assigned, _)| normalize_ident(assigned) == normalize_ident(column))
            {
                return Err(QailBuildError::RlsTenantColumnMutationDenied {
                    table: self.table.clone(),
                    tenant_column: column.clone(),
                });
            }
        }
        Ok(())
    }

    fn invalid_insert_scope(&self, reason: &'static str) -> QailBuildError {
        QailBuildError::RlsAppliedInsertScopeInvalid {
            table: self.table.clone(),
            reason,
        }
    }

    /// Check applied INSERT scope at SQL execution boundaries. Retained guards
    /// are security metadata; changing ordinary AST fields cannot redefine them.
    pub fn validate_applied_insert_scope(&self) -> QailBuildResult<()> {
        if self.conflict_update_scope.is_empty() {
            return Ok(());
        }
        if self.action != Action::Add
            || self.default_values
            || self.overriding == Some(crate::ast::OverridingKind::UserValue)
        {
            return Err(self.invalid_insert_scope(
                "command kind, defaults or override discard applied INSERT scope",
            ));
        }
        self.validate_conflict_update_scope()?;
        let (base, _) = split_table_reference(&self.table);
        let tenant = tenant_column_for(base)?;
        let owner = owner_column_for(base)?;
        let dimensions = usize::from(tenant.is_some()) + usize::from(owner.is_some());
        if dimensions == 0
            || self.conflict_update_scope.len() != dimensions
            || (tenant.is_some() && tenant == owner)
        {
            return Err(self
                .invalid_insert_scope("retained scope does not identify every target dimension"));
        }
        let find = |column: &str| -> QailBuildResult<&Condition> {
            let expected = Expr::Named(self.primary_tenant_condition_col(column));
            self.conflict_update_scope
                .iter()
                .find(|c| c.left == expected && !c.is_array_unnest)
                .ok_or_else(|| {
                    self.invalid_insert_scope("retained scope does not match the target relation")
                })
        };
        let mut ctx = RlsContext::empty();
        if let Some(column) = &tenant {
            let condition = find(column)?;
            ctx = match (&condition.op, &condition.value) {
                (Operator::Eq, Value::String(value)) if !value.is_empty() => {
                    RlsContext::tenant(value)
                }
                (Operator::IsNull, Value::Null) => RlsContext::global(),
                _ => return Err(self.invalid_insert_scope("invalid retained tenant identity")),
            };
        }
        if let Some(column) = &owner {
            let condition = find(column)?;
            match (&condition.op, &condition.value) {
                (Operator::Eq, Value::String(value)) if !value.is_empty() => {
                    ctx = ctx.with_user(value)
                }
                _ => return Err(self.invalid_insert_scope("invalid retained owner identity")),
            }
        }
        if self.source_query.is_none() {
            // A SELECT can be replaced with VALUES through public AST fields.
            // Check positions actually emitted by both SQL renderers, not just
            // the names used to construct a payload.
            let mut payloads = self.cages.iter().filter(|c| c.kind == CageKind::Payload);
            let Some(payload) = payloads.next() else {
                return Err(self
                    .invalid_insert_scope("scoped INSERT requires an explicit payload or source"));
            };
            if payloads.next().is_some() {
                return Err(self.invalid_insert_scope("multiple INSERT payloads are ambiguous"));
            }
            let inferred;
            let columns = if self.columns.is_empty() {
                inferred = payload
                    .conditions
                    .iter()
                    .map(|c| c.left.clone())
                    .collect::<Vec<_>>();
                &inferred
            } else {
                &self.columns
            };
            if columns.len() != payload.conditions.len() {
                return Err(self.invalid_insert_scope("payload and target column counts differ"));
            }
            let mut seen = std::collections::HashSet::new();
            if columns
                .iter()
                .any(|c| !matches!(c, Expr::Named(n) if simple_scope_ident(n) && seen.insert(n)))
            {
                return Err(
                    self.invalid_insert_scope("payload requires distinct simple target columns")
                );
            }
            for column in [tenant.as_deref(), owner.as_deref()].into_iter().flatten() {
                let position = columns
                    .iter()
                    .position(|c| matches!(c, Expr::Named(n) if n == column))
                    .ok_or_else(|| self.invalid_insert_scope("payload omitted a scope column"))?;
                if payload.conditions[position].value != find(column)?.value {
                    return Err(self.invalid_insert_scope(
                        "emitted payload value does not match retained scope",
                    ));
                }
            }
        }
        // Compare all nested expressions and relations, including RETURNING and
        // conflict assignments. Root payload/AND-guard ordering is immaterial
        // after the emitted positions and mandatory guards were checked above.
        let mut scoped = self.clone().scope_nested_rls(&ctx)?;
        if self.source_query.is_some() {
            for column in [tenant.as_deref(), owner.as_deref()].into_iter().flatten() {
                scoped = scoped.scope_insert_select_value(column, find(column)?.value.clone())?;
            }
        }
        if scoped != *self {
            return Err(self.invalid_insert_scope("AST mutation invalidated applied INSERT scope"));
        }
        Ok(())
    }

    fn scope_tenant_dimension(self, tenant_col: &str, ctx: &RlsContext) -> QailBuildResult<Self> {
        let scoped = self;
        if ctx.is_global() {
            return match scoped.action {
                Action::Get
                | Action::Cnt
                | Action::Del
                | Action::Over
                | Action::Gen
                | Action::Export
                | Action::Explain
                | Action::ExplainAnalyze
                | Action::Search
                | Action::Scroll => {
                    let condition_col = scoped.primary_tenant_condition_col(tenant_col);
                    Ok(scoped.scope_to_global(&condition_col))
                }
                Action::Set => scoped.scope_update_global(tenant_col),
                Action::Add | Action::Upsert | Action::Put => {
                    scoped.scope_insert_global(tenant_col)
                }
                Action::Merge => scoped.scope_merge_global(tenant_col),
                _ => Ok(scoped),
            };
        }

        match scoped.action {
            // Read / Update / Delete → inject WHERE filter
            Action::Get
            | Action::Cnt
            | Action::Del
            | Action::Over
            | Action::Gen
            | Action::Export
            | Action::Explain
            | Action::ExplainAnalyze
            | Action::Search
            | Action::Scroll => {
                let condition_col = scoped.primary_tenant_condition_col(tenant_col);
                Ok(scoped.scope_to_tenant(&condition_col, ctx))
            }
            Action::Set => scoped.scope_update_tenant(tenant_col, ctx),
            // Insert / Upsert → auto-set tenant column in payload
            Action::Add | Action::Upsert | Action::Put => {
                scoped.scope_insert_tenant(tenant_col, ctx)
            }
            Action::Merge => scoped.scope_merge_tenant(tenant_col, ctx),
            // DDL, transactions, etc. → no injection
            _ => Ok(scoped),
        }
    }

    /// Owner-scope injection: `owner_col = ctx.user_id`.
    ///
    /// Orthogonal to tenant scoping — a table registered for both gets both
    /// predicates ANDed. Global contexts carry no user, so they are rejected
    /// earlier by the fail-closed check in [`Qail::with_rls`].
    fn scope_owner_dimension(self, owner_col: &str, ctx: &RlsContext) -> QailBuildResult<Self> {
        let user_id = Value::String(ctx.user_id().to_string());
        match self.action {
            Action::Get
            | Action::Cnt
            | Action::Del
            | Action::Over
            | Action::Gen
            | Action::Export
            | Action::Explain
            | Action::ExplainAnalyze
            | Action::Search
            | Action::Scroll => {
                let condition_col = self.primary_tenant_condition_col(owner_col);
                Ok(self.scope_to_value(&condition_col, user_id))
            }
            Action::Set => {
                self.reject_tenant_payload_mutation(owner_col)?;
                let condition_col = self.primary_tenant_condition_col(owner_col);
                Ok(self.scope_to_value(&condition_col, user_id))
            }
            Action::Add | Action::Upsert | Action::Put => {
                self.scope_insert_value(owner_col, user_id)
            }
            Action::Merge => Err(QailBuildError::RlsOwnerMergeUnsupported {
                table: self.table,
                owner_column: owner_col.to_string(),
            }),
            _ => Ok(self),
        }
    }

    /// Declare that this query's tenant isolation is DELIBERATELY delegated to
    /// the database's row-level-security policies (Phase 2 session variable +
    /// Phase 3 `CREATE POLICY`) instead of AST injection.
    ///
    /// Use this for queries that are *intentionally cross-tenant by policy* —
    /// e.g. a reseller storefront reading an operator's rows through a
    /// contract-scope policy (`... OR tenant_id IN (SELECT principal_tenant_id
    /// FROM tenant_contracts ...)`), or an insert whose payload `tenant_id`
    /// must NOT be overwritten with the session tenant (settlement/payout
    /// attribution). Calling [`Qail::with_rls`] on such a query would inject
    /// `WHERE tenant_col = ctx.tenant` (hiding the policy-granted rows) or
    /// overwrite the payload tenant; leaving the query bare trips the
    /// build-time RLS audit. This marker is the explicit, auditable middle
    /// ground: the AST is left untouched and the audit treats the query as
    /// consciously scoped.
    ///
    /// The `RlsContext` argument is not applied to the AST — it documents (and
    /// type-checks) which session context the caller runs the query under.
    /// Policy delegation only isolates when the connection was acquired with
    /// an RLS context (`acquire_with_rls`) so `app.current_tenant_id` is set
    /// for the policies to read; it is NOT a bypass.
    ///
    /// # Example
    /// ```ignore
    /// // Reseller storefront reads the operator's package via the
    /// // charter contract-scope DB policy — do NOT inject
    /// // WHERE tenant_id = <reseller>.
    /// let ctx = tenant.to_rls_context();
    /// let query = Qail::get("charter_packages")
    ///     .eq("slug", slug)
    ///     .with_rls_policy(&ctx);
    /// ```
    #[must_use]
    pub fn with_rls_policy(self, _ctx: &RlsContext) -> Self {
        self
    }

    fn scope_boxed_query_rls(query: &mut Box<Qail>, ctx: &RlsContext) -> QailBuildResult<()> {
        let nested = std::mem::take(query.as_mut());
        **query = nested.with_rls(ctx)?;
        Ok(())
    }

    fn scope_nested_rls(mut self, ctx: &RlsContext) -> QailBuildResult<Self> {
        for cte in &mut self.ctes {
            Self::scope_boxed_query_rls(&mut cte.base_query, ctx)?;
            if let Some(ref mut recursive_query) = cte.recursive_query {
                Self::scope_boxed_query_rls(recursive_query, ctx)?;
            }
        }

        if let Some(ref mut source_query) = self.source_query {
            Self::scope_boxed_query_rls(source_query, ctx)?;
        }

        // A FROM subquery reads its own tables: the outer `table` is only the
        // derived alias, so the inner query carries the scope.
        match &mut self.from_source {
            Some(FromSource::Subquery { query, .. }) => {
                Self::scope_boxed_query_rls(query, ctx)?;
            }
            Some(FromSource::Function { args, .. }) => {
                for arg in args {
                    Self::scope_expr_nested_rls(arg, ctx)?;
                }
            }
            None => {}
        }

        for (_, set_query) in &mut self.set_ops {
            Self::scope_boxed_query_rls(set_query, ctx)?;
        }

        self.scope_embedded_expr_rls(ctx)?;

        Ok(self)
    }

    fn scope_value_nested_rls(value: &mut Value, ctx: &RlsContext) -> QailBuildResult<()> {
        match value {
            Value::Array(values) => {
                for value in values {
                    Self::scope_value_nested_rls(value, ctx)?;
                }
            }
            Value::Subquery(query) => {
                Self::scope_boxed_query_rls(query, ctx)?;
            }
            Value::Expr(expr) => Self::scope_expr_nested_rls(expr, ctx)?,
            _ => {}
        }

        Ok(())
    }

    fn scope_condition_nested_rls(
        condition: &mut Condition,
        ctx: &RlsContext,
    ) -> QailBuildResult<()> {
        Self::scope_expr_nested_rls(&mut condition.left, ctx)?;
        Self::scope_value_nested_rls(&mut condition.value, ctx)
    }

    fn scope_expr_nested_rls(expr: &mut Expr, ctx: &RlsContext) -> QailBuildResult<()> {
        match expr {
            Expr::Aggregate {
                filter,
                args,
                order_by,
                within_group,
                ..
            } => {
                for expr in args {
                    Self::scope_expr_nested_rls(expr, ctx)?;
                }
                for condition in filter.iter_mut().flatten() {
                    Self::scope_condition_nested_rls(condition, ctx)?;
                }
                for cage in order_by.iter_mut().chain(within_group.iter_mut()) {
                    for condition in &mut cage.conditions {
                        Self::scope_condition_nested_rls(condition, ctx)?;
                    }
                }
            }
            Expr::Cast { expr, .. }
            | Expr::Mod { col: expr, .. }
            | Expr::Collate { expr, .. }
            | Expr::FunctionArg { value: expr, .. } => {
                Self::scope_expr_nested_rls(expr, ctx)?;
            }
            Expr::Window {
                params,
                filter,
                order,
                ..
            } => {
                for expr in params {
                    Self::scope_expr_nested_rls(expr, ctx)?;
                }
                for condition in filter.iter_mut().flatten() {
                    Self::scope_condition_nested_rls(condition, ctx)?;
                }
                for cage in order {
                    for condition in &mut cage.conditions {
                        Self::scope_condition_nested_rls(condition, ctx)?;
                    }
                }
            }
            Expr::Case {
                when_clauses,
                else_value,
                ..
            } => {
                for (condition, then_expr) in when_clauses {
                    Self::scope_condition_nested_rls(condition, ctx)?;
                    Self::scope_expr_nested_rls(then_expr, ctx)?;
                }
                if let Some(expr) = else_value {
                    Self::scope_expr_nested_rls(expr, ctx)?;
                }
            }
            Expr::FunctionCall { args, .. } => {
                for expr in args {
                    Self::scope_expr_nested_rls(expr, ctx)?;
                }
            }
            Expr::SpecialFunction { args, .. } => {
                for (_, expr) in args {
                    Self::scope_expr_nested_rls(expr, ctx)?;
                }
            }
            Expr::Binary { left, right, .. } => {
                Self::scope_expr_nested_rls(left, ctx)?;
                Self::scope_expr_nested_rls(right, ctx)?;
            }
            Expr::Literal(value) => Self::scope_value_nested_rls(value, ctx)?,
            Expr::ArrayConstructor { elements, .. } | Expr::RowConstructor { elements, .. } => {
                for expr in elements {
                    Self::scope_expr_nested_rls(expr, ctx)?;
                }
            }
            Expr::Subscript { expr, index, .. } => {
                Self::scope_expr_nested_rls(expr, ctx)?;
                Self::scope_expr_nested_rls(index, ctx)?;
            }
            Expr::ArraySlice {
                expr, lower, upper, ..
            } => {
                Self::scope_expr_nested_rls(expr, ctx)?;
                for bound in [lower, upper].into_iter().flatten() {
                    Self::scope_expr_nested_rls(bound, ctx)?;
                }
            }
            Expr::FieldAccess { expr, .. } => Self::scope_expr_nested_rls(expr, ctx)?,
            Expr::Subquery { query, .. } | Expr::Exists { query, .. } => {
                Self::scope_boxed_query_rls(query, ctx)?;
            }
            Expr::Star
            | Expr::Named(_)
            | Expr::Aliased { .. }
            | Expr::Def { .. }
            | Expr::JsonAccess { .. }
            | Expr::Default => {}
        }

        Ok(())
    }

    fn scope_embedded_expr_rls(&mut self, ctx: &RlsContext) -> QailBuildResult<()> {
        for expr in &mut self.columns {
            Self::scope_expr_nested_rls(expr, ctx)?;
        }
        for expr in &mut self.distinct_on {
            Self::scope_expr_nested_rls(expr, ctx)?;
        }
        if let Some(returning) = &mut self.returning {
            for expr in returning {
                Self::scope_expr_nested_rls(expr, ctx)?;
            }
        }
        for cage in &mut self.cages {
            for condition in &mut cage.conditions {
                Self::scope_condition_nested_rls(condition, ctx)?;
            }
        }
        for condition in &mut self.having {
            Self::scope_condition_nested_rls(condition, ctx)?;
        }
        for join in &mut self.joins {
            if let Some(conditions) = &mut join.on {
                for condition in conditions {
                    Self::scope_condition_nested_rls(condition, ctx)?;
                }
            }
        }
        if let Some(on_conflict) = &mut self.on_conflict {
            for condition in &mut on_conflict.where_conditions {
                Self::scope_condition_nested_rls(condition, ctx)?;
            }
        }
        if let Some(on_conflict) = &mut self.on_conflict
            && let crate::ast::ConflictAction::DoUpdate { assignments } = &mut on_conflict.action
        {
            for (_, expr) in assignments {
                Self::scope_expr_nested_rls(expr, ctx)?;
            }
        }
        if let Some(merge) = &mut self.merge {
            for condition in &mut merge.on {
                Self::scope_condition_nested_rls(condition, ctx)?;
            }
            for clause in &mut merge.clauses {
                for condition in &mut clause.condition {
                    Self::scope_condition_nested_rls(condition, ctx)?;
                }
                match &mut clause.action {
                    MergeAction::Update { assignments } => {
                        for (_, expr) in assignments {
                            Self::scope_expr_nested_rls(expr, ctx)?;
                        }
                    }
                    MergeAction::Insert { values, .. } => {
                        for expr in values {
                            Self::scope_expr_nested_rls(expr, ctx)?;
                        }
                    }
                    MergeAction::Delete | MergeAction::DoNothing => {}
                }
            }
        }

        Ok(())
    }

    fn scope_update_tenant(self, tenant_col: &str, ctx: &RlsContext) -> QailBuildResult<Self> {
        self.reject_tenant_payload_mutation(tenant_col)?;
        let condition_col = self.primary_tenant_condition_col(tenant_col);
        Ok(self.scope_to_tenant(&condition_col, ctx))
    }

    fn scope_update_global(self, tenant_col: &str) -> QailBuildResult<Self> {
        self.reject_tenant_payload_mutation(tenant_col)?;
        let condition_col = self.primary_tenant_condition_col(tenant_col);
        Ok(self.scope_to_global(&condition_col))
    }

    fn reject_tenant_payload_mutation(&self, tenant_col: &str) -> QailBuildResult<()> {
        let assigns_tenant = self
            .cages
            .iter()
            .filter(|cage| matches!(cage.kind, CageKind::Payload))
            .flat_map(|cage| cage.conditions.iter())
            .any(|cond| expr_named_eq(assignment_target_base(&cond.left), tenant_col));

        if assigns_tenant {
            return Err(QailBuildError::RlsTenantColumnMutationDenied {
                table: self.table.clone(),
                tenant_column: tenant_col.to_string(),
            });
        }

        Ok(())
    }

    /// Inject a `WHERE tenant_col = scope_id` filter for reads.
    ///
    /// Adds the condition to the existing Filter cage (AND), or creates
    /// a new one. Uses the same pattern as `.filter()`.
    fn scope_to_tenant(self, tenant_col: &str, ctx: &RlsContext) -> Self {
        self.scope_to_value(tenant_col, Value::String(ctx.tenant_id.clone()))
    }

    /// Inject a `WHERE col = value` filter, ANDed into the existing Filter cage.
    fn scope_to_value(self, col: &str, value: Value) -> Self {
        self.scope_to_condition(make_named_condition(col, value))
    }

    fn scope_to_condition(mut self, condition: Condition) -> Self {
        let col = match &condition.left {
            Expr::Named(name) => name.clone(),
            _ => String::new(),
        };
        let primary = self.primary_relation_qualifier();
        let others = self.other_relation_qualifiers();

        // Try to append to existing filter cage. Drop only a predicate that
        // restates this one on the SAME relation: a `b.tenant_id` predicate
        // from a CROSS-joined relation must survive an `a.tenant_id` injection.
        let existing = self
            .cages
            .iter_mut()
            .find(|c| matches!(c.kind, CageKind::Filter) && c.logical_op == LogicalOp::And);

        if let Some(cage) = existing {
            cage.conditions.retain(|cond| {
                !matches!(&cond.left, Expr::Named(existing)
                    if same_scoped_column(existing, &col, &primary, &others)
                        && restates_scope(cond, &condition))
            });
            cage.conditions.push(condition);
        } else {
            self.cages.push(Cage {
                kind: CageKind::Filter,
                conditions: vec![condition],
                logical_op: LogicalOp::And,
            });
        }

        self
    }

    /// Alias if the primary relation has one, else its base name.
    fn primary_relation_qualifier(&self) -> String {
        let (base, alias) = split_table_reference(&self.table);
        alias.unwrap_or(base).to_string()
    }

    /// Normalized qualifier (alias or base name) of every relation beside the
    /// primary one: JOINs, `UPDATE … FROM` and `DELETE … USING` tables.
    fn other_relation_qualifiers(&self) -> Vec<String> {
        self.joins
            .iter()
            .map(|join| &join.table)
            .chain(&self.from_tables)
            .chain(&self.using_tables)
            .map(|table| {
                let (base, alias) = split_table_reference(table);
                normalize_ident(alias.unwrap_or(base))
            })
            .collect()
    }

    fn primary_tenant_condition_col(&self, tenant_col: &str) -> String {
        // ALWAYS qualify with the alias (if any) or the base table name.
        // A bare `tenant_col` is ambiguous the moment the query joins any
        // other table that carries the same column — Postgres rejects the
        // whole statement with 42702 ("column reference is ambiguous"),
        // which took down every joined read/update under `with_rls` the
        // first time the scope registries went live in production
        // (articles, app_chat, admin order lists, 2026-08-24). Qualifying
        // unconditionally is always-valid SQL, including UPDATE/DELETE
        // WHERE clauses.
        let (base, alias) = split_table_reference(&self.table);
        let qualifier = alias.unwrap_or(base);
        if qualifier.is_empty() {
            tenant_col.to_string()
        } else {
            format!("{qualifier}.{tenant_col}")
        }
    }

    /// Inject a `WHERE tenant_col IS NULL` filter for global/platform reads.
    /// Same qualifier-aware de-duplication as the tenant path.
    fn scope_to_global(self, tenant_col: &str) -> Self {
        self.scope_to_condition(Self::scope_condition(tenant_col, None))
    }

    /// Auto-set tenant scope in INSERT/UPSERT payload.
    ///
    /// Adds the tenant column to the Payload cage so the scope id
    /// is always included in INSERT statements.
    fn scope_insert_tenant(self, tenant_col: &str, ctx: &RlsContext) -> QailBuildResult<Self> {
        self.scope_insert_value(tenant_col, Value::String(ctx.tenant_id.clone()))
    }

    /// Auto-set `tenant_col = NULL` in INSERT/UPSERT payload for global rows.
    fn scope_insert_global(self, tenant_col: &str) -> QailBuildResult<Self> {
        self.scope_insert_value(tenant_col, Value::Null)
    }

    fn scope_insert_value(
        mut self,
        tenant_col: &str,
        tenant_value: Value,
    ) -> QailBuildResult<Self> {
        // PostgreSQL discards supplied values for identity columns under
        // USER VALUE, for VALUES and SELECT sources alike: refuse before
        // either source is stamped.
        if self.overriding == Some(OverridingKind::UserValue) {
            return Err(QailBuildError::RlsInsertOverridingUserValueDenied {
                table: self.table,
                column: tenant_col.to_string(),
            });
        }
        if self.source_query.is_some() {
            return self.scope_insert_select_value(tenant_col, tenant_value);
        }

        let payload_idx = self
            .cages
            .iter()
            .position(|c| matches!(c.kind, CageKind::Payload));

        let Some(idx) = payload_idx else {
            self.cages.push(Cage {
                kind: CageKind::Payload,
                conditions: vec![make_named_condition(tenant_col, tenant_value)],
                logical_op: LogicalOp::And,
            });
            return Ok(self);
        };

        let positional = payload_is_positional(&self.cages[idx]);
        if positional {
            if self.columns.is_empty() {
                return Err(QailBuildError::RlsInsertRequiresExplicitColumns {
                    table: self.table,
                    tenant_column: tenant_col.to_string(),
                });
            }

            if let Some(col_idx) = self
                .columns
                .iter()
                .position(|expr| expr_named_eq(expr, tenant_col))
            {
                let placeholder = format!("${}", col_idx + 1);
                let cage = &mut self.cages[idx];
                if let Some(cond) = cage
                    .conditions
                    .iter_mut()
                    .find(|cond| expr_named_eq(&cond.left, &placeholder))
                {
                    cond.value = tenant_value;
                    cond.op = Operator::Eq;
                    cond.is_array_unnest = false;
                } else {
                    cage.conditions
                        .push(make_positional_condition(col_idx, tenant_value));
                }
                return Ok(self);
            }

            if !self.columns.is_empty() {
                self.columns.push(Expr::Named(tenant_col.to_string()));
                let idx_col = self.columns.len() - 1;
                let cage = &mut self.cages[idx];
                cage.conditions
                    .push(make_positional_condition(idx_col, tenant_value));
                return Ok(self);
            }
        }

        let cage = &mut self.cages[idx];
        cage.conditions
            .retain(|cond| !is_tenant_column_condition(cond, tenant_col));
        cage.conditions
            .push(make_named_condition(tenant_col, tenant_value));
        Ok(self)
    }

    /// Stamp explicit, row-preserving SELECT projections. Other shapes require
    /// a derived-table boundary to preserve grouping, ordering and set semantics.
    fn scope_insert_select_value(mut self, column: &str, value: Value) -> QailBuildResult<Self> {
        fn scalar(value: &Value) -> bool {
            matches!(
                value,
                Value::Null
                    | Value::Bool(_)
                    | Value::Int(_)
                    | Value::String(_)
                    | Value::Uuid(_)
                    | Value::NullUuid
            )
        }
        fn named(expr: &Expr) -> bool {
            matches!(expr, Expr::Named(name) if name.split('.').all(simple_scope_ident))
        }
        let reject = |reason| QailBuildError::RlsInsertSelectUnsupported {
            table: self.table.clone(),
            column: column.to_string(),
            reason,
        };
        if matches!(&value, Value::String(text) if text.contains('\0')) {
            return Err(reject("scope values cannot contain NUL"));
        }
        if self.action != Action::Add || self.default_values || !self.ctes.is_empty() {
            return Err(reject(
                "requires plain INSERT with no DEFAULT VALUES or outer CTEs",
            ));
        }
        if self.overriding == Some(crate::ast::OverridingKind::UserValue) {
            return Err(reject("OVERRIDING USER VALUE discards the supplied scope"));
        }
        if self
            .cages
            .iter()
            .any(|c| matches!(c.kind, CageKind::Payload))
        {
            return Err(reject(
                "cannot combine a SELECT source with a VALUES payload",
            ));
        }
        if !simple_scope_ident(column) || self.columns.is_empty() {
            return Err(reject("requires explicit simple lowercase target columns"));
        }
        let mut seen = std::collections::HashSet::new();
        for expr in &self.columns {
            match expr {
                Expr::Named(name) if simple_scope_ident(name) && seen.insert(name) => {}
                _ => return Err(reject("requires distinct simple lowercase target columns")),
            }
        }
        let Some(source) = self.source_query.as_ref() else {
            return Err(reject("requires a SELECT source"));
        };
        if !simple_scope_ident(&self.table) || !simple_scope_ident(&source.table) {
            return Err(reject(
                "requires canonical simple registered relation names",
            ));
        }
        let source_tenant = tenant_column_for(&source.table)?;
        let source_owner = owner_column_for(&source.table)?;
        if (source_tenant.is_none() && source_owner.is_none())
            || (source_tenant.is_some() && tenant_column_for(&self.table)?.is_none())
            || (source_owner.is_some() && owner_column_for(&self.table)?.is_none())
        {
            return Err(reject(
                "source scope dimensions must be registered and retained by the target",
            ));
        }
        if source.action != Action::Get
            || source.source_query.is_some()
            || !source.ctes.is_empty()
            || !source.joins.is_empty()
            || !source.set_ops.is_empty()
            || source.distinct
            || !source.distinct_on.is_empty()
            || !source.having.is_empty()
            || source.group_by_mode != crate::ast::GroupByMode::Simple
            || source.cages.iter().any(|c| {
                !matches!(
                    c.kind,
                    CageKind::Filter | CageKind::Limit(_) | CageKind::Offset(_)
                )
            })
        {
            return Err(reject(
                "requires a single ungrouped SELECT without joins, sorting, DISTINCT or set operations",
            ));
        }
        if source.columns.len() != self.columns.len()
            || source
                .columns
                .iter()
                .any(|expr| !(named(expr) || matches!(expr, Expr::Literal(v) if scalar(v))))
            || source
                .cages
                .iter()
                .flat_map(|c| &c.conditions)
                .any(|c| !named(&c.left) || !scalar(&c.value))
        {
            return Err(reject(
                "requires matching explicit source columns and simple scalar filters",
            ));
        }
        let position = self
            .columns
            .iter()
            .position(|e| matches!(e, Expr::Named(n) if n == column));
        let Some(source) = self.source_query.as_mut() else {
            return Err(reject("requires a SELECT source"));
        };
        if let Some(position) = position {
            source.columns[position] = Expr::Literal(value);
        } else {
            self.columns.push(Expr::Named(column.to_string()));
            source.columns.push(Expr::Literal(value));
        }
        Ok(self)
    }

    fn scope_merge_tenant(mut self, tenant_col: &str, ctx: &RlsContext) -> QailBuildResult<Self> {
        self.scope_merge_query_source(ctx, tenant_col)?;
        self.reject_merge_tenant_update_mutation(tenant_col)?;
        let target_col = self.merge_target_tenant_col(tenant_col);
        let source_col = self.merge_source_tenant_col(tenant_col)?;
        self.scope_merge_on_tenant_equality(tenant_col, target_col.clone(), source_col.clone());

        let condition = Condition {
            left: Expr::Named(target_col),
            op: Operator::Eq,
            value: Value::String(ctx.tenant_id.clone()),
            is_array_unnest: false,
        };
        let source_condition = source_col.map(|source_col| Condition {
            left: Expr::Named(source_col),
            op: Operator::Eq,
            value: Value::String(ctx.tenant_id.clone()),
            is_array_unnest: false,
        });
        self.scope_merge_clause_conditions(condition, source_condition);
        self.scope_merge_insert_value(
            tenant_col,
            Expr::Literal(Value::String(ctx.tenant_id.clone())),
        )?;
        Ok(self)
    }

    fn scope_merge_global(mut self, tenant_col: &str) -> QailBuildResult<Self> {
        self.scope_merge_query_source(&RlsContext::global(), tenant_col)?;
        self.reject_merge_tenant_update_mutation(tenant_col)?;
        let target_col = self.merge_target_tenant_col(tenant_col);
        let source_col = self.merge_source_tenant_col(tenant_col)?;
        self.scope_merge_on_tenant_equality(tenant_col, target_col.clone(), source_col.clone());

        let condition = Condition {
            left: Expr::Named(target_col),
            op: Operator::IsNull,
            value: Value::Null,
            is_array_unnest: false,
        };
        let source_condition = source_col.map(|source_col| Condition {
            left: Expr::Named(source_col),
            op: Operator::IsNull,
            value: Value::Null,
            is_array_unnest: false,
        });
        self.scope_merge_clause_conditions(condition, source_condition);
        self.scope_merge_insert_value(tenant_col, Expr::Literal(Value::Null))?;
        Ok(self)
    }

    fn scope_merge_query_source(
        &mut self,
        ctx: &RlsContext,
        tenant_col: &str,
    ) -> QailBuildResult<()> {
        let has_query_source = matches!(
            self.merge.as_ref().map(|merge| &merge.source),
            Some(MergeSource::Query { .. })
        );
        let Some(source_tenant_col) = self.merge_query_source_tenant_col(tenant_col)? else {
            if has_query_source {
                return Err(QailBuildError::RlsMergeSourceTenantProjectionRequired {
                    table: self.table.clone(),
                    tenant_column: tenant_col.to_string(),
                });
            }
            return Ok(());
        };
        let target_table = self.table.clone();

        let Some(merge) = &mut self.merge else {
            return Ok(());
        };
        let MergeSource::Query { query, .. } = &mut merge.source else {
            return Ok(());
        };

        let scoped_query = std::mem::take(query.as_mut()).with_rls(ctx)?;
        let scoped_query = ensure_merge_query_source_projects_tenant(
            scoped_query,
            &target_table,
            &source_tenant_col,
        )?;
        **query = scoped_query;
        Ok(())
    }

    fn merge_target_tenant_col(&self, tenant_col: &str) -> String {
        let (target_table, inline_alias) = split_table_reference(&self.table);
        let qualifier = self
            .merge
            .as_ref()
            .and_then(|merge| merge.target_alias.as_ref())
            .map(String::as_str)
            .or(inline_alias)
            .unwrap_or(target_table);
        format!("{qualifier}.{tenant_col}")
    }

    fn merge_source_tenant_col(&self, tenant_col: &str) -> QailBuildResult<Option<String>> {
        let Some(merge) = self.merge.as_ref() else {
            return Ok(None);
        };
        match &merge.source {
            MergeSource::Table { name, alias, .. } => {
                let (source_table, inline_alias) = split_table_reference(name);
                let Some(source_tenant_col) = tenant_column_for(source_table)? else {
                    return Ok(None);
                };
                let qualifier = alias.as_deref().or(inline_alias).unwrap_or(source_table);
                Ok(Some(format!("{qualifier}.{source_tenant_col}")))
            }
            MergeSource::Query { query, alias } => {
                let Some(source_tenant_col) = self.merge_query_source_tenant_col(tenant_col)?
                else {
                    return Ok(None);
                };
                let Some(qualifier) = alias.as_deref() else {
                    return Ok(None);
                };
                if query_projects_tenant_col(query, &source_tenant_col) {
                    Ok(Some(format!("{qualifier}.{source_tenant_col}")))
                } else {
                    Ok(None)
                }
            }
        }
    }

    fn merge_query_source_tenant_col(&self, tenant_col: &str) -> QailBuildResult<Option<String>> {
        let Some(merge) = self.merge.as_ref() else {
            return Ok(None);
        };
        let MergeSource::Query { query, .. } = &merge.source else {
            return Ok(None);
        };

        let (source_table, _) = split_table_reference(&query.table);
        if let Some(source_tenant_col) = tenant_column_for(source_table)? {
            return Ok(Some(source_tenant_col));
        }

        if query_projects_tenant_col(query, tenant_col)
            || self.cte_exposes_tenant_col(source_table, tenant_col)?
        {
            return Ok(Some(tenant_col.to_string()));
        }

        Ok(None)
    }

    fn cte_exposes_tenant_col(&self, cte_name: &str, tenant_col: &str) -> QailBuildResult<bool> {
        let Some(cte) = self
            .ctes
            .iter()
            .find(|cte| normalize_ident(&cte.name) == normalize_ident(cte_name))
        else {
            return Ok(false);
        };
        if !cte.columns.is_empty() {
            return Ok(cte
                .columns
                .iter()
                .any(|col| normalize_ident(col) == normalize_ident(tenant_col)));
        }
        let (base_table, _) = split_table_reference(&cte.base_query.table);
        if query_projects_tenant_col(&cte.base_query, tenant_col) {
            return Ok(true);
        }
        Ok(tenant_column_for(base_table)?
            .is_some_and(|col| normalize_ident(&col) == normalize_ident(tenant_col)))
    }

    fn scope_merge_on_tenant_equality(
        &mut self,
        tenant_col: &str,
        target_col: String,
        source_col: Option<String>,
    ) {
        let Some(merge) = &mut self.merge else {
            return;
        };
        merge
            .on
            .retain(|cond| !condition_references_tenant_column(cond, tenant_col));

        if let Some(source_col) = source_col {
            merge.on.push(Condition {
                left: Expr::Named(target_col),
                op: Operator::Eq,
                value: Value::Column(source_col),
                is_array_unnest: false,
            });
        }
    }

    fn scope_merge_clause_conditions(
        &mut self,
        target_condition: Condition,
        source_condition: Option<Condition>,
    ) {
        let Some(merge) = &mut self.merge else {
            return;
        };

        for clause in &mut merge.clauses {
            let scope = match clause.match_kind {
                MergeMatchKind::Matched | MergeMatchKind::NotMatchedBySource => {
                    Some(&target_condition)
                }
                MergeMatchKind::NotMatchedByTarget => source_condition.as_ref(),
            };
            let Some(scope) = scope else {
                continue;
            };
            clause
                .condition
                .retain(|cond| !restates_merge_scope(cond, scope));
            clause.condition.push(scope.clone());
        }
    }

    fn scope_merge_insert_value(
        &mut self,
        tenant_col: &str,
        tenant_expr: Expr,
    ) -> QailBuildResult<()> {
        let Some(merge) = &mut self.merge else {
            return Ok(());
        };

        for clause in &mut merge.clauses {
            let MergeAction::Insert {
                columns,
                values,
                overriding,
                default_values,
            } = &mut clause.action
            else {
                continue;
            };

            if *overriding == Some(OverridingKind::UserValue) {
                return Err(QailBuildError::RlsMergeOverridingUserValueDenied {
                    table: self.table.clone(),
                    tenant_column: tenant_col.to_string(),
                });
            }

            if *default_values {
                // `DEFAULT VALUES` and `(tenant) VALUES (stamp)` produce the same
                // row apart from the stamp. A malformed arm (columns or values
                // present) stays as is so both emitters reject it.
                if columns.is_empty() && values.is_empty() {
                    *default_values = false;
                    columns.push(tenant_col.to_string());
                    values.push(tenant_expr.clone());
                }
                continue;
            }

            if columns.is_empty() {
                return Err(QailBuildError::RlsInsertRequiresExplicitColumns {
                    table: self.table.clone(),
                    tenant_column: tenant_col.to_string(),
                });
            }

            if let Some(pos) = columns
                .iter()
                .position(|col| normalize_ident(col) == normalize_ident(tenant_col))
            {
                if let Some(value) = values.get_mut(pos) {
                    *value = tenant_expr.clone();
                } else {
                    values.push(tenant_expr.clone());
                }
            } else {
                columns.push(tenant_col.to_string());
                values.push(tenant_expr.clone());
            }
        }

        Ok(())
    }

    fn reject_merge_tenant_update_mutation(&self, tenant_col: &str) -> QailBuildResult<()> {
        let assigns_tenant = self
            .merge
            .as_ref()
            .is_some_and(|merge| {
                merge.clauses.iter().any(|clause| {
                    matches!(&clause.action, MergeAction::Update { assignments }
                        if assignments
                            .iter()
                            .any(|(column, _)| normalize_ident(column) == normalize_ident(tenant_col)))
                })
            });

        if assigns_tenant {
            return Err(QailBuildError::RlsTenantColumnMutationDenied {
                table: self.table.clone(),
                tenant_column: tenant_col.to_string(),
            });
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::JoinKind;
    use crate::transpiler::ToSql;

    // Each test uses a UNIQUE table name to avoid parallel-test interference
    // on the global registries.
    //
    // Registration goes through the application-boundary API so the process
    // is sealed `Initialized` the only way production can be: with at least
    // one table registered. The low-level `register_*` helpers are
    // mode-neutral and would leave `with_rls` at `RlsRegistryUninitialized`.

    fn seal_tenant_table(table: &str, column: &str) {
        crate::rls::init_scope_registries_from_tables(&[(table, column)], &[])
            .expect("boundary registration");
    }

    fn seal_owner_table(table: &str, column: &str) {
        crate::rls::init_scope_registries_from_tables(&[], &[(table, column)])
            .expect("boundary registration");
    }

    /// `with_rls` on an unregistered table must be a no-op ONLY once the
    /// process is sealed `Initialized` by a real registration.
    fn ensure_initialized() {
        seal_tenant_table("_rls_tests_sentinel", "tenant_id");
    }

    // ── Owner scope + fail-closed ────────────────────────────────────

    #[test]
    fn owner_scope_injects_user_filter_on_get() {
        seal_owner_table("_rls_owner_listings", "seller_id");
        let ctx = RlsContext::user("u-1");
        let sql = Qail::get("_rls_owner_listings")
            .with_rls(&ctx)
            .expect("owner scope applies")
            .to_sql();
        assert!(sql.contains("seller_id = 'u-1'"), "{sql}");
    }

    #[test]
    fn owner_scope_sets_payload_on_add_and_filters_set() {
        seal_owner_table("_rls_owner_posts", "author_id");
        let ctx = RlsContext::user("u-9");
        let add = Qail::add("_rls_owner_posts")
            .set_value("title", "hi")
            .with_rls(&ctx)
            .expect("add scoped")
            .to_sql();
        assert!(add.contains("'u-9'"), "{add}");

        let set = Qail::set("_rls_owner_posts")
            .set_value("title", "edited")
            .with_rls(&ctx)
            .expect("set scoped")
            .to_sql();
        assert!(set.contains("author_id = 'u-9'"), "{set}");

        let err = Qail::set("_rls_owner_posts")
            .set_value("author_id", "someone-else")
            .with_rls(&ctx)
            .expect_err("owner column mutation must be refused");
        assert!(matches!(
            err,
            QailBuildError::RlsTenantColumnMutationDenied { .. }
        ));
    }

    #[test]
    fn tenant_and_owner_scopes_are_anded() {
        seal_tenant_table("_rls_both_notes", "tenant_id");
        seal_owner_table("_rls_both_notes", "user_id");
        let ctx = RlsContext::tenant("t-1").with_user("u-1");
        let sql = Qail::get("_rls_both_notes")
            .with_rls(&ctx)
            .expect("both scopes apply")
            .to_sql();
        assert!(sql.contains("tenant_id = 't-1'"), "{sql}");
        assert!(sql.contains("user_id = 'u-1'"), "{sql}");
        assert!(sql.contains(" AND "), "{sql}");
    }

    #[test]
    fn registered_tenant_table_fails_closed_without_tenant() {
        seal_tenant_table("_rls_fc_orders", "tenant_id");
        let err = Qail::get("_rls_fc_orders")
            .with_rls(&RlsContext::user("u-1"))
            .expect_err("user-only context on a tenant table must not silently run unscoped");
        assert!(
            matches!(
                &err,
                QailBuildError::RlsScopeMissing {
                    scope: "tenant",
                    ..
                }
            ),
            "{err:?}"
        );
        let err = Qail::get("_rls_fc_orders")
            .with_rls(&RlsContext::empty())
            .expect_err("empty context must fail closed");
        assert!(matches!(err, QailBuildError::RlsScopeMissing { .. }));
    }

    #[test]
    fn registry_lookup_failure_maps_to_registry_unavailable_not_unscoped() {
        // The process registries cannot be poisoned here without breaking
        // sibling tests, so feed the mapping layer a real registry Err (the
        // lock-level poison tests in rls::tests prove lookups produce one).
        assert!(
            matches!(super::tenant_column_for("_rls_probe_unreachable"), Ok(None)),
            "healthy registry → unregistered"
        );

        let mapped =
            super::map_registry_lookup("orders", Err("tenant registry lock poisoned".to_string()))
                .expect_err("registry Err must never become Ok(None)");
        match mapped {
            QailBuildError::RlsRegistryUnavailable { table, reason } => {
                assert_eq!(table, "orders");
                assert!(reason.contains("poisoned"), "{reason}");
            }
            other => panic!("wrong variant: {other:?}"),
        }
        assert_eq!(
            super::map_registry_lookup("orders", Ok(Some("tenant_id".into()))).unwrap(),
            Some("tenant_id".to_string())
        );
    }

    #[test]
    fn registered_owner_table_fails_closed_without_user() {
        seal_owner_table("_rls_fc_listings", "seller_id");
        let err = Qail::get("_rls_fc_listings")
            .with_rls(&RlsContext::tenant("t-1"))
            .expect_err("tenant-only context on an owner table must fail closed");
        assert!(
            matches!(&err, QailBuildError::RlsScopeMissing { scope: "user", .. }),
            "{err:?}"
        );
        assert!(
            Qail::get("_rls_fc_listings")
                .with_rls(&RlsContext::global())
                .is_err(),
            "global context carries no user"
        );
    }

    #[test]
    fn owner_scope_rejects_merge_explicitly() {
        seal_owner_table("_rls_owner_merge", "owner_id");
        let ctx = RlsContext::user("u-1");
        let err = Qail::merge_into("_rls_owner_merge")
            .with_rls(&ctx)
            .expect_err("owner-scoped merge is unsupported, not silently unscoped");
        assert!(matches!(
            err,
            QailBuildError::RlsOwnerMergeUnsupported { .. }
        ));
    }

    #[test]
    fn unregistered_table_with_user_only_context_stays_no_op() {
        ensure_initialized();
        let ctx = RlsContext::user("u-1");
        let sql = Qail::get("_rls_unregistered_reference")
            .with_rls(&ctx)
            .expect("no registry entry → untouched")
            .to_sql();
        assert!(!sql.contains("WHERE"), "{sql}");
    }

    #[test]
    fn super_admin_bypasses_owner_scope() {
        seal_owner_table("_rls_owner_admin", "seller_id");
        let token = crate::rls::SuperAdminToken::for_system_process("owner_test");
        let sql = Qail::get("_rls_owner_admin")
            .with_rls(&RlsContext::super_admin(token))
            .expect("bypass")
            .to_sql();
        assert!(!sql.contains("seller_id"), "{sql}");
    }

    // ── Nested / joined / upsert coverage ───────────────────────────

    #[test]
    fn owner_table_inside_cte_is_scoped_even_when_outer_is_unregistered() {
        seal_owner_table("_rls_cte_inner_listings", "seller_id");
        let ctx = RlsContext::user("u-1");
        let inner = Qail::get("_rls_cte_inner_listings");
        let sql = Qail::get("mine")
            .with("mine", inner)
            .with_rls(&ctx)
            .expect("outer unregistered, inner owner table must still be scoped")
            .to_sql();
        assert!(sql.contains("seller_id = 'u-1'"), "{sql}");
    }

    #[test]
    fn tenant_table_inside_cte_fails_closed_under_user_only_context() {
        seal_tenant_table("_rls_cte_inner_orders", "tenant_id");
        let inner = Qail::get("_rls_cte_inner_orders");
        let err = Qail::get("mine")
            .with("mine", inner)
            .with_rls(&RlsContext::user("u-1"))
            .expect_err("inner tenant table must not run unscoped");
        assert!(matches!(
            err,
            QailBuildError::RlsScopeMissing {
                scope: "tenant",
                ..
            }
        ));
    }

    #[test]
    fn joined_owner_relation_gets_on_predicate() {
        seal_owner_table("_rls_join_threads", "owner_id");
        let ctx = RlsContext::user("u-7");
        let sql = Qail::get("_rls_join_msgs")
            .join(
                JoinKind::Inner,
                "_rls_join_threads t",
                "_rls_join_msgs.thread_id",
                "t.id",
            )
            .with_rls(&ctx)
            .expect("join scoped")
            .to_sql();
        assert!(sql.contains("t.owner_id = 'u-7'"), "{sql}");
    }

    #[test]
    fn joined_tenant_relation_under_global_ctx_gets_is_null() {
        seal_tenant_table("_rls_join_refs", "tenant_id");
        let sql = Qail::get("_rls_join_main")
            .join(
                JoinKind::Left,
                "_rls_join_refs",
                "_rls_join_main.ref_id",
                "_rls_join_refs.id",
            )
            .with_rls(&RlsContext::global())
            .expect("join scoped")
            .to_sql();
        assert!(sql.contains("_rls_join_refs.tenant_id IS NULL"), "{sql}");
    }

    #[test]
    fn joined_registered_relation_via_full_join_is_refused() {
        seal_tenant_table("_rls_join_full", "tenant_id");
        let err = Qail::get("_rls_join_main2")
            .join(
                JoinKind::Full,
                "_rls_join_full",
                "a.id",
                "_rls_join_full.id",
            )
            .with_rls(&RlsContext::tenant("t-1"))
            .expect_err("FULL join cannot isolate");
        assert!(matches!(err, QailBuildError::RlsJoinKindUnsupported { .. }));
    }

    #[test]
    fn joined_registered_relation_fails_closed_without_scope() {
        seal_owner_table("_rls_join_owned", "owner_id");
        let err = Qail::get("_rls_join_main3")
            .join(
                JoinKind::Inner,
                "_rls_join_owned",
                "a.id",
                "_rls_join_owned.id",
            )
            .with_rls(&RlsContext::tenant("t-1"))
            .expect_err("joined owner table needs a user");
        assert!(matches!(
            err,
            QailBuildError::RlsScopeMissing { scope: "user", .. }
        ));
    }

    #[test]
    fn multiple_cross_joined_registered_relations_keep_every_predicate() {
        seal_tenant_table("_rls_cross_a", "tenant_id");
        seal_tenant_table("_rls_cross_b", "tenant_id");
        seal_tenant_table("_rls_cross_main", "tenant_id");
        let ctx = RlsContext::tenant("t1");
        let mut q = Qail::get("_rls_cross_main");
        for t in ["_rls_cross_a a", "_rls_cross_b b"] {
            q.joins.push(crate::ast::Join {
                table: t.to_string(),
                kind: JoinKind::Cross,
                on: None,
                on_true: true,
            });
        }
        let sql = q.with_rls(&ctx).expect("scoped").to_sql();
        assert!(sql.contains("a.tenant_id = 't1'"), "{sql}");
        assert!(sql.contains("b.tenant_id = 't1'"), "{sql}");
        assert!(sql.contains("tenant_id = 't1'"), "{sql}");
        assert_eq!(sql.matches("tenant_id = 't1'").count(), 3, "{sql}");
    }

    #[test]
    fn multiple_cross_joined_registered_relations_keep_every_predicate_under_global() {
        seal_tenant_table("_rls_gcross_a", "tenant_id");
        seal_tenant_table("_rls_gcross_b", "tenant_id");
        seal_tenant_table("_rls_gcross_main", "tenant_id");
        let mut q = Qail::get("_rls_gcross_main");
        for t in ["_rls_gcross_a a", "_rls_gcross_b b"] {
            q.joins.push(crate::ast::Join {
                table: t.to_string(),
                kind: JoinKind::Cross,
                on: None,
                on_true: true,
            });
        }
        let sql = q.with_rls(&RlsContext::global()).expect("scoped").to_sql();
        assert!(sql.contains("a.tenant_id IS NULL"), "{sql}");
        assert!(sql.contains("b.tenant_id IS NULL"), "{sql}");
        assert_eq!(sql.matches("tenant_id IS NULL").count(), 3, "{sql}");
    }

    /// Conditions of the AND filter cage on a column whose name ends in `column`.
    fn filters_on(query: &Qail, column: &str) -> Vec<Condition> {
        query
            .cages
            .iter()
            .filter(|c| matches!(c.kind, CageKind::Filter) && c.logical_op == LogicalOp::And)
            .flat_map(|c| c.conditions.iter())
            .filter(|c| matches!(&c.left, Expr::Named(n) if n.ends_with(column)))
            .cloned()
            .collect()
    }

    #[test]
    fn a_filter_for_another_tenant_is_kept_so_it_matches_no_row() {
        let table = "_rls_kept_other_tenant";
        seal_tenant_table(table, "tenant_id");
        let me = RlsContext::tenant("me");
        for query in [
            Qail::get(table).eq("tenant_id", "other"),
            Qail::del(table).eq("tenant_id", "other"),
            Qail::set(table)
                .set_value("status", "x")
                .eq("tenant_id", "other"),
        ] {
            let sql = query.with_rls(&me).expect("scoped").to_sql();
            assert!(sql.contains("tenant_id = 'other'"), "{sql}");
            assert!(sql.contains(&format!("{table}.tenant_id = 'me'")), "{sql}");
        }
    }

    #[test]
    fn every_operator_on_the_scope_column_survives_scoping() {
        let table = "_rls_kept_operators";
        seal_tenant_table(table, "tenant_id");
        for (query, kept) in [
            (Qail::get(table).is_null("tenant_id"), Operator::IsNull),
            (
                Qail::get(table).is_not_null("tenant_id"),
                Operator::IsNotNull,
            ),
            (
                Qail::get(table).in_vals("tenant_id", ["a", "b"]),
                Operator::In,
            ),
            (Qail::get(table).ne("tenant_id", "me"), Operator::Ne),
        ] {
            let asked = filters_on(&query, "tenant_id");
            assert_eq!(asked.len(), 1);
            assert_eq!(asked[0].op, kept);
            let scoped = query.with_rls(&RlsContext::tenant("me")).expect("scoped");
            let filters = filters_on(&scoped, "tenant_id");
            assert_eq!(filters.len(), 2, "{}", scoped.to_sql());
            assert!(filters.contains(&asked[0]), "{}", scoped.to_sql());
            assert_eq!(filters[1].value, Value::String("me".to_string()));
        }
    }

    #[test]
    fn a_tenant_filter_survives_a_global_scope() {
        let table = "_rls_kept_under_global";
        seal_tenant_table(table, "tenant_id");
        let sql = Qail::get(table)
            .eq("tenant_id", "a")
            .with_rls(&RlsContext::global())
            .expect("scoped")
            .to_sql();
        assert!(sql.contains("tenant_id = 'a'"), "{sql}");
        assert!(sql.contains(&format!("{table}.tenant_id IS NULL")), "{sql}");
    }

    #[test]
    fn a_filter_that_restates_the_scope_is_not_repeated() {
        let table = "_rls_restated_scope";
        seal_tenant_table(table, "tenant_id");
        let id = "550e8400-e29b-41d4-a716-446655440000";
        let tenant = RlsContext::tenant(id);
        let uuid = Value::Uuid(id.parse().expect("uuid"));
        for query in [
            Qail::get(table).eq("tenant_id", id),
            Qail::get(table).eq(format!("{table}.tenant_id"), id),
            Qail::get(table).eq("tenant_id", uuid),
        ] {
            let scoped = query.with_rls(&tenant).expect("scoped");
            assert_eq!(
                filters_on(&scoped, "tenant_id").len(),
                1,
                "{}",
                scoped.to_sql()
            );
        }
        let shared = Qail::get(table)
            .is_null("tenant_id")
            .with_rls(&RlsContext::global())
            .expect("scoped");
        assert_eq!(
            filters_on(&shared, "tenant_id").len(),
            1,
            "{}",
            shared.to_sql()
        );
    }

    #[test]
    fn scoping_again_for_another_tenant_matches_no_row() {
        let table = "_rls_scoped_twice";
        seal_tenant_table(table, "tenant_id");
        let sql = Qail::get(table)
            .with_rls(&RlsContext::tenant("a"))
            .and_then(|q| q.with_rls(&RlsContext::tenant("b")))
            .expect("scoped")
            .to_sql();
        assert!(sql.contains("tenant_id = 'a'"), "{sql}");
        assert!(sql.contains("tenant_id = 'b'"), "{sql}");
    }

    #[test]
    fn a_filter_for_another_owner_is_kept() {
        let table = "_rls_kept_other_owner";
        seal_owner_table(table, "user_id");
        let sql = Qail::del(table)
            .eq("user_id", "someone-else")
            .with_rls(&RlsContext::user("me"))
            .expect("scoped")
            .to_sql();
        assert!(sql.contains("user_id = 'someone-else'"), "{sql}");
        assert!(sql.contains(&format!("{table}.user_id = 'me'")), "{sql}");
    }

    #[test]
    fn a_hand_written_scope_on_an_extra_table_is_kept() {
        let table = "_rls_extra_table_target";
        seal_tenant_table(table, "tenant_id");
        let me = RlsContext::tenant("me");
        for query in [
            Qail::set(table)
                .set_value("status", "x")
                .update_from(["vessels v"])
                .eq("v.tenant_id", "me"),
            Qail::del(table)
                .delete_using(["vessels v"])
                .eq("v.tenant_id", "me"),
        ] {
            let sql = query.with_rls(&me).expect("scoped").to_sql();
            assert!(sql.contains("v.tenant_id = 'me'"), "{sql}");
            assert!(sql.contains(&format!("{table}.tenant_id = 'me'")), "{sql}");
        }
    }

    #[test]
    fn a_caller_condition_on_the_conflict_guard_survives_scoping_and_rescoping() {
        let table = "_rls_conflict_caller_guard";
        seal_tenant_table(table, "tenant_id");
        let mut query = Qail::add(table).set_value("id", 1).on_conflict_update(
            &["id"],
            &[("status", Expr::Named("EXCLUDED.status".into()))],
        );
        let asked = Condition {
            left: Expr::Named(format!("{table}.tenant_id")),
            op: Operator::Ne,
            value: Value::String("frozen".to_string()),
            is_array_unnest: false,
        };
        query
            .on_conflict
            .as_mut()
            .expect("conflict")
            .where_conditions
            .push(asked.clone());

        let first = query.with_rls(&RlsContext::tenant("a")).expect("scoped");
        let guards = first.on_conflict.as_ref().unwrap().where_conditions.clone();
        assert_eq!(guards.len(), 2, "{}", first.to_sql());
        assert!(guards.contains(&asked), "{}", first.to_sql());

        let second = first.with_rls(&RlsContext::tenant("b")).expect("rescoped");
        let guards = second
            .on_conflict
            .as_ref()
            .unwrap()
            .where_conditions
            .clone();
        assert!(guards.contains(&asked), "{}", second.to_sql());
        assert_eq!(guards.len(), 2, "{}", second.to_sql());
        assert!(!second.to_sql().contains("tenant_id = 'a'"));
    }

    #[test]
    fn a_caller_condition_on_a_merge_branch_survives_scoping() {
        seal_tenant_table("_rls_merge_kept_target", "tenant_id");
        seal_tenant_table("_rls_merge_kept_source", "tenant_id");
        let me = RlsContext::tenant("me");
        let mut query = Qail::merge_into("_rls_merge_kept_target")
            .target_alias("t")
            .using_table_as("_rls_merge_kept_source", "s")
            .merge_on_column("t.id", Operator::Eq, "s.id")
            .when_matched_delete();
        let asked = make_named_condition("t.tenant_id", Value::String("other".to_string()));
        query.merge.as_mut().expect("merge").clauses[0]
            .condition
            .push(asked.clone());

        let scoped = query
            .with_rls(&me)
            .and_then(|q| q.with_rls(&me))
            .expect("scoped");
        let conditions = &scoped.merge.as_ref().unwrap().clauses[0].condition;
        assert!(conditions.contains(&asked), "{}", scoped.to_sql());
        assert_eq!(conditions.len(), 2, "{}", scoped.to_sql());
    }

    #[test]
    fn on_conflict_where_subquery_on_registered_table_is_scoped() {
        seal_tenant_table("_rls_ocw_target", "tenant_id");
        seal_tenant_table("_rls_ocw_inner", "tenant_id");
        let ctx = RlsContext::tenant("t1");
        let mut q = Qail::add("_rls_ocw_target")
            .columns(["id"])
            .values(vec![Value::String("x".into())])
            .on_conflict_update(
                &["id"],
                &[("touched", Expr::Named("EXCLUDED.touched".into()))],
            );
        q.on_conflict
            .as_mut()
            .unwrap()
            .where_conditions
            .push(Condition {
                left: Expr::Named("id".into()),
                op: Operator::In,
                value: Value::Subquery(Box::new(Qail::get("_rls_ocw_inner").columns(["id"]))),
                is_array_unnest: false,
            });
        let sql = q.with_rls(&ctx).expect("scoped").to_sql();
        assert!(
            sql.contains("WHERE _rls_ocw_inner.tenant_id = 't1'"),
            "nested relation inside ON CONFLICT WHERE must be scoped: {sql}"
        );
    }

    #[test]
    fn on_conflict_do_update_is_gated_by_owner_scope() {
        seal_owner_table("_rls_upsert_devices", "user_id");
        let ctx = RlsContext::user("u-3");
        let sql = Qail::add("_rls_upsert_devices")
            .columns(["token", "platform"])
            .values(vec![
                Value::String("tok".into()),
                Value::String("ios".into()),
            ])
            .on_conflict_update(
                &["token"],
                &[("platform", Expr::Named("EXCLUDED.platform".into()))],
            )
            .with_rls(&ctx)
            .expect("upsert scoped")
            .to_sql();
        assert!(sql.contains("DO UPDATE SET"), "{sql}");
        assert!(
            sql.contains("WHERE _rls_upsert_devices.user_id = 'u-3'"),
            "{sql}"
        );
        assert!(sql.contains("'u-3'"), "{sql}");
    }

    #[test]
    fn on_conflict_do_update_cannot_reassign_scope_column() {
        seal_tenant_table("_rls_upsert_tenanted", "tenant_id");
        let ctx = RlsContext::tenant("t-1");
        let err = Qail::add("_rls_upsert_tenanted")
            .columns(["id"])
            .values(vec![Value::String("x".into())])
            .on_conflict_update(
                &["id"],
                &[("tenant_id", Expr::Named("EXCLUDED.tenant_id".into()))],
            )
            .with_rls(&ctx)
            .expect_err("conflict update must not move the row to another tenant");
        assert!(matches!(
            err,
            QailBuildError::RlsTenantColumnMutationDenied { .. }
        ));
    }

    #[test]
    fn on_conflict_do_nothing_is_untouched() {
        seal_tenant_table("_rls_upsert_nothing", "tenant_id");
        let sql = Qail::add("_rls_upsert_nothing")
            .columns(["id"])
            .values(vec![Value::String("x".into())])
            .on_conflict_nothing(&["id"])
            .with_rls(&RlsContext::tenant("t-1"))
            .expect("ok")
            .to_sql();
        assert!(sql.contains("DO NOTHING"), "{sql}");
        assert!(!sql.contains("DO NOTHING WHERE"), "{sql}");
    }

    #[test]
    fn on_conflict_scope_is_independent_of_builder_order() {
        let table = "_rls_conflict_order";
        seal_tenant_table(table, "tenant_id");
        let base = Qail::add(table)
            .set_value("id", 1)
            .set_value("status", "ready");
        let updates = [("status", Expr::Named("EXCLUDED.status".into()))];
        let ctx = RlsContext::tenant("t-1");
        let scoped_insert = base.clone().with_rls(&ctx).unwrap();
        assert!(scoped_insert.on_conflict.is_none());
        assert!(!scoped_insert.to_sql().contains("ON CONFLICT"));
        let before = scoped_insert.on_conflict_update(&["id"], &updates);
        let after = base
            .on_conflict_update(&["id"], &updates)
            .with_rls(&ctx)
            .unwrap();
        assert_eq!(before, after);
        assert!(
            before
                .to_sql()
                .contains("WHERE _rls_conflict_order.tenant_id = 't-1'")
        );
    }

    #[test]
    fn on_conflict_reconfiguration_retains_predicates_and_both_scopes() {
        let table = "_rls_conflict_reconfigure";
        seal_tenant_table(table, "tenant_id");
        seal_owner_table(table, "owner_id");
        let ctx = RlsContext::tenant("t-1").with_user("u-1");
        let updates = [("status", Expr::Named("EXCLUDED.status".into()))];
        let mut query = Qail::add(table)
            .set_value("id", 1)
            .with_rls(&ctx)
            .unwrap()
            .on_conflict_update(&["id"], &updates);
        query
            .on_conflict
            .as_mut()
            .unwrap()
            .where_conditions
            .push(make_named_condition(
                "status",
                Value::String("ready".into()),
            ));
        let query = query
            .on_conflict_nothing(&["id"])
            .on_conflict_update(&["other_key"], &updates)
            .on_conflict_update(&["id"], &updates);
        let guards = &query.on_conflict.as_ref().unwrap().where_conditions;
        assert_eq!(guards.len(), 3);
        assert_eq!(query.conflict_update_scope.len(), 2);
        let sql = query.to_sql();
        for predicate in [
            "status = 'ready'",
            "_rls_conflict_reconfigure.tenant_id = 't-1'",
            "_rls_conflict_reconfigure.owner_id = 'u-1'",
        ] {
            assert_eq!(sql.matches(predicate).count(), 1, "{sql}");
        }
        let forbidden = query.on_conflict_update(
            &["id"],
            &[("owner_id", Expr::Named("EXCLUDED.owner_id".into()))],
        );
        assert!(matches!(
            forbidden.validate_conflict_update_scope(),
            Err(QailBuildError::RlsTenantColumnMutationDenied { .. })
        ));
    }

    #[test]
    fn on_conflict_scope_roundtrip_and_global_rescope() {
        let table = "_rls_conflict_roundtrip";
        seal_tenant_table(table, "tenant_id");
        let scoped = Qail::add(table)
            .set_value("id", 1)
            .with_rls(&RlsContext::tenant("t-1"))
            .unwrap();
        let encoded = crate::wire::encode_cmd_binary(&scoped).unwrap();
        let decoded = crate::wire::decode_cmd_binary(&encoded).unwrap();
        assert_eq!(decoded, scoped);
        let query = decoded
            .with_rls(&RlsContext::global())
            .unwrap()
            .on_conflict_update(
                &["id"],
                &[("status", Expr::Named("EXCLUDED.status".into()))],
            );
        let guards = &query.on_conflict.as_ref().unwrap().where_conditions;
        assert_eq!(guards.len(), 1);
        assert_eq!(guards[0].op, Operator::IsNull);
        assert_eq!(query.conflict_update_scope, *guards);
        assert!(!query.to_sql().contains("t-1"));
    }

    #[test]
    fn rescope_while_do_nothing_replaces_retained_guard() {
        let table = "_rls_conflict_rescope_nothing";
        seal_tenant_table(table, "tenant_id");
        let updates = [("status", Expr::Named("EXCLUDED.status".into()))];
        let query = Qail::add(table)
            .set_value("id", 1)
            .with_rls(&RlsContext::tenant("t-1"))
            .unwrap()
            .on_conflict_update(&["id"], &updates)
            .on_conflict_nothing(&["id"])
            .with_rls(&RlsContext::tenant("t-2"))
            .unwrap()
            .on_conflict_update(&["id"], &updates);
        let guards = &query.on_conflict.as_ref().unwrap().where_conditions;
        assert_eq!(guards, &query.conflict_update_scope);
        let sql = query.to_sql();
        assert!(sql.contains("tenant_id = 't-2'"), "{sql}");
        assert!(!sql.contains("t-1"), "{sql}");
    }

    #[test]
    fn on_conflict_unscoped_payload_does_not_imply_applied_scope() {
        let table = "_rls_conflict_unscoped_payload";
        seal_tenant_table(table, "tenant_id");
        let query = Qail::add(table)
            .set_value("id", 1)
            .set_value("tenant_id", "t-1")
            .on_conflict_update(
                &["id"],
                &[("status", Expr::Named("EXCLUDED.status".into()))],
            );
        assert!(query.conflict_update_scope.is_empty());
        assert!(
            query
                .on_conflict
                .as_ref()
                .unwrap()
                .where_conditions
                .is_empty()
        );
        let json = serde_json::to_value(&query).unwrap();
        assert!(json.get("conflict_update_scope").is_none());
        let decoded: Qail = serde_json::from_value(json).unwrap();
        assert_eq!(decoded, query);
    }

    #[test]
    fn test_with_rls_injects_filter_on_get() {
        seal_tenant_table("_rls_get_orders", "tenant_id");

        let ctx = RlsContext::tenant("t-123");
        let query = Qail::get("_rls_get_orders")
            .with_rls(&ctx)
            .expect("rls should apply");

        let filter = query
            .cages
            .iter()
            .find(|c| matches!(c.kind, CageKind::Filter));
        assert!(filter.is_some(), "Expected filter cage");

        let conditions = &filter.unwrap().conditions;
        assert!(
            conditions.iter().any(|c| {
                matches!(&c.left, Expr::Named(n) if n.ends_with("tenant_id"))
                    && matches!(&c.value, Value::String(v) if v == "t-123")
            }),
            "Expected tenant_id = 't-123' condition"
        );
    }

    #[test]
    fn test_with_rls_resolves_primary_table_alias_on_get() {
        seal_tenant_table("_rls_alias_get_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-alias");
        let query = Qail::get("_rls_alias_get_orders")
            .table_alias("o")
            .with_rls(&ctx)
            .expect("rls should apply through primary table alias");

        let sql = query.to_sql();
        assert!(
            sql.contains("FROM _rls_alias_get_orders o"),
            "expected aliased FROM table: {sql}"
        );
        assert!(
            sql.contains("WHERE o.tenant_id = 'tenant-alias'"),
            "RLS tenant filter should use the primary alias: {sql}"
        );
    }

    #[test]
    fn test_with_rls_injects_payload_on_add() {
        seal_tenant_table("_rls_add_orders", "tenant_id");

        let ctx = RlsContext::tenant("t-456");
        let query = Qail::add("_rls_add_orders")
            .set_value("total", 100)
            .with_rls(&ctx)
            .expect("rls should apply");

        let payload = query
            .cages
            .iter()
            .find(|c| matches!(c.kind, CageKind::Payload));
        assert!(payload.is_some(), "Expected payload cage");

        let conditions = &payload.unwrap().conditions;
        assert!(
            conditions.iter().any(|c| {
                matches!(&c.left, Expr::Named(n) if n.ends_with("tenant_id"))
                    && matches!(&c.value, Value::String(v) if v == "t-456")
            }),
            "Expected tenant_id = 't-456' in payload"
        );
    }

    #[test]
    fn test_with_rls_noop_for_super_admin() {
        seal_tenant_table("_rls_admin_orders", "tenant_id");

        let token = crate::rls::SuperAdminToken::for_system_process("test_super_admin_noop");
        let ctx = RlsContext::super_admin(token);
        let query = Qail::get("_rls_admin_orders")
            .with_rls(&ctx)
            .expect("super admin rls should no-op");

        let filter = query
            .cages
            .iter()
            .find(|c| matches!(c.kind, CageKind::Filter));
        assert!(filter.is_none(), "Super admin should not have filter");
    }

    #[test]
    fn test_with_rls_noop_for_unregistered_table() {
        ensure_initialized();
        let ctx = RlsContext::tenant("t-789");
        let query = Qail::get("_rls_unreg_migrations")
            .with_rls(&ctx)
            .expect("unregistered table rls should no-op");

        let filter = query
            .cages
            .iter()
            .find(|c| matches!(c.kind, CageKind::Filter));
        assert!(
            filter.is_none(),
            "Unregistered table should not have filter"
        );
    }

    #[test]
    fn test_with_rls_noop_for_ddl() {
        seal_tenant_table("_rls_ddl_orders", "tenant_id");

        let ctx = RlsContext::tenant("t-000");
        let query = Qail {
            action: Action::Make,
            table: "_rls_ddl_orders".to_string(),
            ..Default::default()
        };
        let query = query.with_rls(&ctx).expect("ddl rls should no-op");

        assert!(query.cages.is_empty(), "DDL should not inject cages");
    }

    #[test]
    fn test_with_rls_appends_to_existing_filter() {
        seal_tenant_table("_rls_merge_orders", "tenant_id");

        let ctx = RlsContext::tenant("t-merge");
        let query = Qail::get("_rls_merge_orders")
            .filter("status", Operator::Eq, "active")
            .with_rls(&ctx)
            .expect("rls should apply");

        let filters: Vec<_> = query
            .cages
            .iter()
            .filter(|c| matches!(c.kind, CageKind::Filter))
            .collect();
        assert_eq!(filters.len(), 1, "Should merge into one filter cage");
        assert_eq!(
            filters[0].conditions.len(),
            2,
            "Should have 2 conditions: status + tenant_id"
        );
    }

    #[test]
    fn test_with_rls_does_not_merge_tenant_scope_into_or_filter_cage() {
        seal_tenant_table("_rls_or_orders", "tenant_id");

        let ctx = RlsContext::tenant("t-or");
        let query = Qail::get("_rls_or_orders")
            .or_filter("status", Operator::Eq, "active")
            .or_filter("status", Operator::Eq, "pending")
            .with_rls(&ctx)
            .expect("rls should apply");

        let or_filter = query
            .cages
            .iter()
            .find(|c| matches!(c.kind, CageKind::Filter) && c.logical_op == LogicalOp::Or)
            .expect("Expected OR filter cage");
        assert_eq!(
            or_filter.conditions.len(),
            2,
            "OR cage should keep only OR terms"
        );
        assert!(
            !or_filter
                .conditions
                .iter()
                .any(|c| is_tenant_column_condition(c, "tenant_id")),
            "tenant scope must not be injected into OR cage"
        );

        let and_filter = query
            .cages
            .iter()
            .find(|c| matches!(c.kind, CageKind::Filter) && c.logical_op == LogicalOp::And)
            .expect("Expected AND filter cage for tenant scope");
        assert!(
            and_filter
                .conditions
                .iter()
                .any(|c| is_tenant_column_condition(c, "tenant_id")),
            "tenant scope must be enforced via AND cage"
        );

        let sql = query.to_sql();
        assert!(
            sql.contains("tenant_id = 't-or'"),
            "Expected tenant scope in SQL: {sql}"
        );
        assert!(
            !sql.contains("OR tenant_id = 't-or'"),
            "tenant scope must not be OR-ed with user conditions: {sql}"
        );
    }

    #[test]
    fn test_with_rls_on_set_injects_filter() {
        seal_tenant_table("_rls_set_orders", "tenant_id");

        let ctx = RlsContext::tenant("t-set");
        let query = Qail::set("_rls_set_orders")
            .set_value("status", "shipped")
            .with_rls(&ctx)
            .expect("rls should apply");

        let filter = query
            .cages
            .iter()
            .find(|c| matches!(c.kind, CageKind::Filter));
        assert!(filter.is_some(), "SET should inject filter");

        let conditions = &filter.unwrap().conditions;
        assert!(
            conditions
                .iter()
                .any(|c| { matches!(&c.left, Expr::Named(n) if n.ends_with("tenant_id")) }),
            "Expected tenant_id filter on SET"
        );
    }

    #[test]
    fn test_with_rls_resolves_primary_table_alias_on_set() {
        seal_tenant_table("_rls_alias_set_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-set-alias");
        let query = Qail::set("_rls_alias_set_orders")
            .table_alias("o")
            .set_value("status", "paid")
            .with_rls(&ctx)
            .expect("rls should apply through UPDATE alias");

        let sql = query.to_sql();
        assert!(
            sql.contains("UPDATE _rls_alias_set_orders o SET status = 'paid'"),
            "expected aliased UPDATE target: {sql}"
        );
        assert!(
            sql.contains("WHERE o.tenant_id = 'tenant-set-alias'"),
            "RLS tenant filter should use the UPDATE alias: {sql}"
        );
    }

    #[test]
    fn test_with_rls_on_set_rejects_tenant_column_update() {
        seal_tenant_table("_rls_set_tenant_rewrite_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-a");
        let err = Qail::set("_rls_set_tenant_rewrite_orders")
            .set_value("tenant_id", "tenant-b")
            .with_rls(&ctx)
            .expect_err("tenant column updates must fail closed");

        assert!(err.to_string().contains("tenant column mutation"));
    }

    #[test]
    fn test_with_rls_injects_filter_on_read_like_actions() {
        let actions = [
            (Action::Cnt, "_rls_cnt_orders"),
            (Action::Export, "_rls_export_orders"),
            (Action::Search, "_rls_search_vectors"),
            (Action::Scroll, "_rls_scroll_vectors"),
        ];

        for (action, table) in actions {
            seal_tenant_table(table, "tenant_id");

            let ctx = RlsContext::tenant("tenant-read-like");
            let query = Qail {
                action,
                table: table.to_string(),
                ..Default::default()
            }
            .with_rls(&ctx)
            .expect("read-like action should apply RLS");

            let filter = query
                .cages
                .iter()
                .find(|c| matches!(c.kind, CageKind::Filter))
                .expect("Expected filter cage");

            assert!(
                filter.conditions.iter().any(|c| {
                    matches!(&c.left, Expr::Named(n) if n.ends_with("tenant_id"))
                        && matches!(&c.value, Value::String(v) if v == "tenant-read-like")
                }),
                "Expected tenant filter on {action:?}"
            );
        }
    }

    #[test]
    fn test_with_rls_empty_context_fails_closed_on_tenant_table() {
        seal_tenant_table("_rls_noops_orders", "tenant_id");

        // A context without tenant_id: the table is registered for
        // tenant scope, so running it unscoped would be the silent false-green.
        let ctx = RlsContext::user("u-no-tenant");
        let err = Qail::get("_rls_noops_orders")
            .with_rls(&ctx)
            .expect_err("missing tenant on a registered table must fail closed");
        assert!(
            matches!(
                &err,
                QailBuildError::RlsScopeMissing {
                    scope: "tenant",
                    ..
                }
            ),
            "{err:?}"
        );
    }

    #[test]
    fn test_with_rls_global_injects_is_null_filter() {
        seal_tenant_table("_rls_global_get_orders", "tenant_id");

        let ctx = RlsContext::global();
        let query = Qail::get("_rls_global_get_orders")
            .with_rls(&ctx)
            .expect("global rls should apply");

        let filter = query
            .cages
            .iter()
            .find(|c| matches!(c.kind, CageKind::Filter));
        assert!(filter.is_some(), "Expected filter cage for global scope");

        let conditions = &filter.expect("filter cage").conditions;
        assert!(
            conditions.iter().any(|c| {
                matches!(&c.left, Expr::Named(n) if n.ends_with("tenant_id"))
                    && c.op == Operator::IsNull
                    && matches!(&c.value, Value::Null)
            }),
            "Expected tenant_id IS NULL condition"
        );
    }

    #[test]
    fn test_with_rls_global_injects_null_payload_on_add() {
        seal_tenant_table("_rls_global_add_catalog", "tenant_id");

        let ctx = RlsContext::global();
        let query = Qail::add("_rls_global_add_catalog")
            .set_value("name", "item")
            .with_rls(&ctx)
            .expect("global rls should apply");

        let payload = query
            .cages
            .iter()
            .find(|c| matches!(c.kind, CageKind::Payload));
        assert!(payload.is_some(), "Expected payload cage");

        let conditions = &payload.expect("payload cage").conditions;
        assert!(
            conditions.iter().any(|c| {
                matches!(&c.left, Expr::Named(n) if n.ends_with("tenant_id"))
                    && matches!(&c.value, Value::Null)
            }),
            "Expected tenant_id = NULL in payload"
        );
    }

    #[test]
    fn test_with_rls_scopes_expression_subquery() {
        seal_tenant_table("_rls_expr_orders", "tenant_id");
        seal_tenant_table("_rls_expr_invoices", "tenant_id");

        let ctx = RlsContext::tenant("tenant-expr");
        let mut query = Qail::get("_rls_expr_orders").columns(["id"]);
        query.columns.push(Expr::Subquery {
            query: Box::new(Qail::get("_rls_expr_invoices").columns(["total"])),
            alias: Some("invoice_total".to_string()),
        });

        let query = query.with_rls(&ctx).expect("rls should apply");
        let subquery = query
            .columns
            .iter()
            .find_map(|expr| {
                if let Expr::Subquery { query, .. } = expr {
                    Some(query)
                } else {
                    None
                }
            })
            .expect("expression subquery");

        assert!(subquery.cages.iter().any(|cage| {
            matches!(cage.kind, CageKind::Filter) && cage.conditions.iter().any(|condition| {
                matches!(&condition.left, Expr::Named(name) if name.ends_with("tenant_id"))
                    && matches!(&condition.value, Value::String(value) if value == "tenant-expr")
            })
        }));
    }

    fn has_tenant_filter(query: &Qail, tenant: &str) -> bool {
        query.cages.iter().any(|cage| {
            matches!(cage.kind, CageKind::Filter)
                && cage.conditions.iter().any(|condition| {
                    matches!(&condition.left, Expr::Named(name) if name.ends_with("tenant_id"))
                        && matches!(&condition.value, Value::String(value) if value == tenant)
                })
        })
    }

    #[test]
    fn test_with_rls_scopes_registered_table_inside_from_subquery() {
        seal_tenant_table("_rls_from_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-from");
        let inner = Qail::get("_rls_from_orders").columns(["id", "total"]);
        let query = Qail::get("o")
            .from_source(FromSource::subquery(inner, "o"))
            .columns(["id"])
            .with_rls(&ctx)
            .expect("rls should apply");

        let Some(FromSource::Subquery { query: inner, .. }) = &query.from_source else {
            panic!("FROM subquery kept");
        };
        assert!(has_tenant_filter(inner, "tenant-from"), "{inner:?}");
        // The derived alias is not a table: no predicate on the outer query.
        assert!(!has_tenant_filter(&query, "tenant-from"));

        // Fail closed: a registered table in the FROM subquery still demands scope.
        let unscoped = Qail::get("o")
            .from_source(FromSource::subquery(
                Qail::get("_rls_from_orders").columns(["id"]),
                "o",
            ))
            .with_rls(&RlsContext::user("user-only"));
        assert!(unscoped.is_err(), "{unscoped:?}");
    }

    #[test]
    fn test_with_rls_scopes_subquery_in_from_function_and_named_arg() {
        seal_tenant_table("_rls_fn_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-fn");
        let max_id = Expr::Subquery {
            query: Box::new(Qail::get("_rls_fn_orders").columns(["id"])),
            alias: None,
        };
        let source = FromSource::function(
            "generate_series",
            [
                Expr::Literal(Value::Int(1)),
                Expr::FunctionArg {
                    name: None,
                    variadic: false,
                    value: Box::new(max_id),
                },
            ],
            "g",
        );
        let query = Qail::get("g")
            .from_source(source)
            .with_rls(&ctx)
            .expect("rls should apply");
        let Some(FromSource::Function { args, .. }) = &query.from_source else {
            panic!("FROM function kept");
        };
        let Expr::FunctionArg { value, .. } = &args[1] else {
            panic!("argument kept");
        };
        let Expr::Subquery { query: inner, .. } = value.as_ref() else {
            panic!("subquery kept");
        };
        assert!(has_tenant_filter(inner, "tenant-fn"), "{inner:?}");
    }

    #[test]
    fn test_with_rls_scopes_condition_value_subquery() {
        seal_tenant_table("_rls_condition_orders", "tenant_id");
        seal_tenant_table("_rls_condition_invoices", "tenant_id");

        let ctx = RlsContext::tenant("tenant-condition");
        let query = Qail::get("_rls_condition_orders")
            .filter(
                "id",
                Operator::In,
                Value::Subquery(Box::new(
                    Qail::get("_rls_condition_invoices").columns(["order_id"]),
                )),
            )
            .with_rls(&ctx)
            .expect("rls should apply");

        let subquery = query
            .cages
            .iter()
            .flat_map(|cage| &cage.conditions)
            .find_map(|condition| {
                if let Value::Subquery(query) = &condition.value {
                    Some(query)
                } else {
                    None
                }
            })
            .expect("condition subquery");

        assert!(subquery.cages.iter().any(|cage| {
            matches!(cage.kind, CageKind::Filter)
                && cage.conditions.iter().any(|condition| {
                    matches!(&condition.left, Expr::Named(name) if name.ends_with("tenant_id"))
                        && matches!(&condition.value, Value::String(value) if value == "tenant-condition")
                })
        }));
    }

    #[test]
    fn test_with_rls_scopes_merge_on_and_insert_action() {
        seal_tenant_table("_rls_merge_upsert_orders", "tenant_id");
        seal_tenant_table("_rls_merge_source_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-merge");
        let query = Qail::merge_into("_rls_merge_upsert_orders")
            .target_alias("t")
            .using_table_as("_rls_merge_source_orders", "s")
            .merge_on_column("t.id", Operator::Eq, "s.id")
            .when_matched_update(&[("status", Expr::Named("s.status".to_string()))])
            .when_not_matched_insert(
                &["id", "status"],
                &[
                    Expr::Named("s.id".to_string()),
                    Expr::Named("s.status".to_string()),
                ],
            )
            .with_rls(&ctx)
            .expect("merge rls should apply");

        let sql = query.to_sql();
        assert!(
            sql.contains("ON t.id = s.id AND t.tenant_id = s.tenant_id"),
            "MERGE ON must preserve target/source tenant equality: {sql}"
        );
        assert!(
            sql.contains("WHEN MATCHED AND t.tenant_id = 'tenant-merge' THEN UPDATE"),
            "MERGE matched branch must be target-tenant scoped: {sql}"
        );
        assert!(
            sql.contains("WHEN NOT MATCHED BY TARGET AND s.tenant_id = 'tenant-merge' THEN INSERT"),
            "MERGE insert branch must be source-tenant scoped: {sql}"
        );
        assert!(
            sql.contains("INSERT (id, status, tenant_id) VALUES (s.id, s.status, 'tenant-merge')"),
            "MERGE insert branch must include tenant value: {sql}"
        );
    }

    #[test]
    fn test_with_rls_scopes_merge_inline_source_alias() {
        seal_tenant_table("_rls_merge_inline_target_orders", "tenant_id");
        seal_tenant_table("_rls_merge_inline_source_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-inline");
        let query = Qail::merge_into("_rls_merge_inline_target_orders")
            .target_alias("t")
            .using_table("_rls_merge_inline_source_orders s")
            .merge_on_column("t.id", Operator::Eq, "s.id")
            .when_matched_update(&[("status", Expr::Named("s.status".to_string()))])
            .when_not_matched_insert(
                &["id", "status"],
                &[
                    Expr::Named("s.id".to_string()),
                    Expr::Named("s.status".to_string()),
                ],
            )
            .with_rls(&ctx)
            .expect("merge rls should apply through inline source alias");

        let sql = query.to_sql();
        assert!(
            sql.contains("USING _rls_merge_inline_source_orders s"),
            "MERGE source should keep inline alias: {sql}"
        );
        assert!(
            sql.contains("ON t.id = s.id AND t.tenant_id = s.tenant_id"),
            "MERGE ON must scope inline source alias tenant equality: {sql}"
        );
        assert!(
            sql.contains(
                "WHEN NOT MATCHED BY TARGET AND s.tenant_id = 'tenant-inline' THEN INSERT"
            ),
            "MERGE insert branch must scope inline source alias: {sql}"
        );
    }

    #[test]
    fn test_with_rls_scopes_merge_query_source() {
        seal_tenant_table("_rls_merge_query_target_orders", "tenant_id");
        seal_tenant_table("_rls_merge_query_source_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-query");
        let source = Qail::get("_rls_merge_query_source_orders").columns(["id", "status"]);
        let query = Qail::merge_into("_rls_merge_query_target_orders")
            .target_alias("t")
            .using_query_as(source, "s")
            .merge_on_column("t.id", Operator::Eq, "s.id")
            .when_not_matched_insert(
                &["id", "status"],
                &[
                    Expr::Named("s.id".to_string()),
                    Expr::Named("s.status".to_string()),
                ],
            )
            .with_rls(&ctx)
            .expect("merge rls should apply");

        let merge = query.merge.as_ref().expect("merge spec");
        let MergeSource::Query {
            query: source_query,
            ..
        } = &merge.source
        else {
            panic!("expected query source");
        };
        assert!(
            source_query.cages.iter().any(|cage| {
                matches!(cage.kind, CageKind::Filter)
                    && cage.conditions.iter().any(|condition| {
                        matches!(&condition.left, Expr::Named(name) if name.ends_with("tenant_id"))
                            && condition.op == Operator::Eq
                            && matches!(&condition.value, Value::String(value) if value == "tenant-query")
                    })
            }),
            "MERGE query source must be tenant-scoped"
        );
        assert!(
            source_query
                .columns
                .iter()
                .any(|expr| matches!(expr, Expr::Named(name) if name.ends_with("tenant_id"))),
            "MERGE query source must project tenant_id for ON classification"
        );

        let sql = query.to_sql();
        assert!(
            sql.contains("ON t.id = s.id AND t.tenant_id = s.tenant_id"),
            "MERGE query source ON must include target/source tenant equality: {sql}"
        );
        assert!(
            sql.contains("WHEN NOT MATCHED BY TARGET AND s.tenant_id = 'tenant-query' THEN INSERT"),
            "MERGE query source insert branch must be source-tenant scoped: {sql}"
        );
    }

    #[test]
    fn test_with_rls_scopes_aliased_merge_query_source_table() {
        seal_tenant_table("_rls_merge_query_alias_target_orders", "tenant_id");
        seal_tenant_table("_rls_merge_query_alias_source_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-query-alias");
        let source = Qail::get("_rls_merge_query_alias_source_orders")
            .table_alias("base")
            .columns(["id", "status"]);
        let query = Qail::merge_into("_rls_merge_query_alias_target_orders")
            .target_alias("t")
            .using_query_as(source, "s")
            .merge_on_column("t.id", Operator::Eq, "s.id")
            .when_matched_update(&[("status", Expr::Named("s.status".to_string()))])
            .when_not_matched_insert(
                &["id", "status"],
                &[
                    Expr::Named("s.id".to_string()),
                    Expr::Named("s.status".to_string()),
                ],
            )
            .with_rls(&ctx)
            .expect("merge rls should apply through aliased source query table");

        let sql = query.to_sql();
        assert!(
            sql.contains("FROM _rls_merge_query_alias_source_orders base WHERE base.tenant_id = 'tenant-query-alias'"),
            "MERGE source query should be scoped through its base-table alias: {sql}"
        );
        assert!(
            sql.contains("ON t.id = s.id AND t.tenant_id = s.tenant_id"),
            "MERGE query source ON must include outer source tenant equality: {sql}"
        );
    }

    #[test]
    fn test_with_rls_scopes_cte_backed_merge_source() {
        seal_tenant_table("_rls_merge_cte_target_orders", "tenant_id");
        seal_tenant_table("_rls_merge_cte_source_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-cte");
        let incoming =
            Qail::get("_rls_merge_cte_source_orders").columns(["id", "status", "tenant_id"]);
        let source_query = Qail::get("incoming").columns(["id", "status", "tenant_id"]);
        let query = Qail::merge_into("_rls_merge_cte_target_orders")
            .target_alias("t")
            .with("incoming", incoming)
            .using_query_as(source_query, "s")
            .merge_on_column("t.id", Operator::Eq, "s.id")
            .when_matched_update(&[("status", Expr::Named("s.status".to_string()))])
            .when_not_matched_insert(
                &["id", "status"],
                &[
                    Expr::Named("s.id".to_string()),
                    Expr::Named("s.status".to_string()),
                ],
            )
            .with_rls(&ctx)
            .expect("merge rls should apply");

        let cte = query.ctes.first().expect("incoming CTE");
        assert!(
            cte.base_query.cages.iter().any(|cage| {
                matches!(cage.kind, CageKind::Filter) && cage.conditions.iter().any(|condition| {
                    matches!(&condition.left, Expr::Named(name) if name.ends_with("tenant_id"))
                        && condition.op == Operator::Eq
                        && matches!(&condition.value, Value::String(value) if value == "tenant-cte")
                })
            }),
            "outer MERGE CTE source must be tenant-scoped"
        );

        let sql = query.to_sql();
        assert!(
            sql.contains("ON t.id = s.id AND t.tenant_id = s.tenant_id"),
            "CTE-backed MERGE query source ON must include tenant equality: {sql}"
        );
        assert!(
            sql.contains("WHEN NOT MATCHED BY TARGET AND s.tenant_id = 'tenant-cte' THEN INSERT"),
            "CTE-backed MERGE insert branch must be source-tenant scoped: {sql}"
        );
    }

    #[test]
    fn test_with_rls_scopes_cte_alias_queries_before_table_lookup() {
        seal_tenant_table("_rls_cte_alias_source_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-alias");
        let query = Qail::get("incoming")
            .with(
                "incoming",
                Qail::get("_rls_cte_alias_source_orders").columns(["id", "tenant_id"]),
            )
            .with_rls(&ctx)
            .expect("cte alias query should still scope registered CTE body");

        let cte = query.ctes.first().expect("incoming CTE");
        assert!(
            cte.base_query.cages.iter().any(|cage| {
                matches!(cage.kind, CageKind::Filter)
                    && cage.conditions.iter().any(|condition| {
                        matches!(&condition.left, Expr::Named(name) if name.ends_with("tenant_id"))
                            && matches!(&condition.value, Value::String(value) if value == "tenant-alias")
                    })
            }),
            "registered CTE bodies must be scoped even when outer table is a CTE alias"
        );
    }

    #[test]
    fn test_with_rls_rejects_merge_tenant_column_update() {
        seal_tenant_table("_rls_merge_tenant_rewrite_orders", "tenant_id");
        seal_tenant_table("_rls_merge_tenant_rewrite_source", "tenant_id");

        let ctx = RlsContext::tenant("tenant-a");
        let err = Qail::merge_into("_rls_merge_tenant_rewrite_orders")
            .using_table_as("_rls_merge_tenant_rewrite_source", "s")
            .merge_on_column("_rls_merge_tenant_rewrite_orders.id", Operator::Eq, "s.id")
            .when_matched_update(&[("tenant_id", Expr::Named("s.tenant_id".to_string()))])
            .with_rls(&ctx)
            .expect_err("MERGE tenant column updates must fail closed");

        assert!(err.to_string().contains("tenant column mutation"));
    }

    #[test]
    fn test_with_rls_global_scopes_merge_query_source() {
        seal_tenant_table("_rls_global_merge_query_target", "tenant_id");
        seal_tenant_table("_rls_global_merge_query_source", "tenant_id");

        let source = Qail::get("_rls_global_merge_query_source").columns(["id", "name"]);
        let query = Qail::merge_into("_rls_global_merge_query_target")
            .using_query_as(source, "s")
            .merge_on_column("_rls_global_merge_query_target.id", Operator::Eq, "s.id")
            .when_not_matched_insert(
                &["id", "name"],
                &[
                    Expr::Named("s.id".to_string()),
                    Expr::Named("s.name".to_string()),
                ],
            )
            .with_rls(&RlsContext::global())
            .expect("global merge rls should apply");

        let merge = query.merge.as_ref().expect("merge spec");
        let MergeSource::Query {
            query: source_query,
            ..
        } = &merge.source
        else {
            panic!("expected query source");
        };
        assert!(
            source_query.cages.iter().any(|cage| {
                matches!(cage.kind, CageKind::Filter)
                    && cage.conditions.iter().any(|condition| {
                        matches!(&condition.left, Expr::Named(name) if name.ends_with("tenant_id"))
                            && condition.op == Operator::IsNull
                            && matches!(condition.value, Value::Null)
                    })
            }),
            "global MERGE query source must be scoped to NULL tenant rows"
        );

        let sql = query.to_sql();
        assert!(
            sql.contains("ON _rls_global_merge_query_target.id = s.id AND _rls_global_merge_query_target.tenant_id = s.tenant_id"),
            "global MERGE query source ON must include target/source tenant equality: {sql}"
        );
        assert!(
            sql.contains("WHEN NOT MATCHED BY TARGET AND s.tenant_id IS NULL THEN INSERT"),
            "global MERGE query source insert branch must be source-tenant scoped: {sql}"
        );
    }

    #[test]
    fn test_with_rls_rejects_merge_query_source_without_tenant_projection() {
        seal_tenant_table("_rls_merge_aggregate_target", "tenant_id");
        seal_tenant_table("_rls_merge_aggregate_source", "tenant_id");

        let mut source = Qail::get("_rls_merge_aggregate_source");
        source.columns.push(Expr::Aggregate {
            col: "*".to_string(),
            func: crate::ast::AggregateFunc::Count,
            distinct: false,
            filter: None,
            alias: Some("total".to_string()),
            args: vec![],
            order_by: vec![],
            within_group: vec![],
        });

        let err = Qail::merge_into("_rls_merge_aggregate_target")
            .target_alias("t")
            .using_query_as(source, "s")
            .merge_on_column("t.id", Operator::Eq, "s.id")
            .when_not_matched_insert(&["id"], &[Expr::Named("s.id".to_string())])
            .with_rls(&RlsContext::tenant("tenant-aggregate"))
            .expect_err("aggregate query source without tenant projection must fail closed");

        assert!(err.to_string().contains("MERGE query sources"));
    }

    #[test]
    fn test_with_rls_rejects_grouped_merge_query_source_without_tenant_projection() {
        seal_tenant_table("_rls_merge_grouped_target", "tenant_id");
        seal_tenant_table("_rls_merge_grouped_source", "tenant_id");

        let mut rollup = Qail::get("_rls_merge_grouped_source").columns(["id"]);
        rollup.group_by_mode = crate::ast::GroupByMode::Rollup;
        let explicit = Qail::get("_rls_merge_grouped_source")
            .columns(["id"])
            .group_by(["id"]);

        for source in [rollup, explicit] {
            let err = Qail::merge_into("_rls_merge_grouped_target")
                .target_alias("t")
                .using_query_as(source, "s")
                .merge_on_column("t.id", Operator::Eq, "s.id")
                .when_not_matched_insert(&["id"], &[Expr::Named("s.id".to_string())])
                .with_rls(&RlsContext::tenant("tenant-grouped"))
                .expect_err("grouped query source without tenant projection must fail closed");

            assert!(err.to_string().contains("MERGE query sources"));
        }
    }

    #[test]
    fn test_with_rls_scopes_merge_by_source_delete_without_target_only_on_predicate() {
        seal_tenant_table("_rls_merge_prune_orders", "tenant_id");
        seal_tenant_table("_rls_merge_prune_source_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-prune");
        let query = Qail::merge_into("_rls_merge_prune_orders")
            .target_alias("t")
            .using_table_as("_rls_merge_prune_source_orders", "s")
            .merge_on_column("t.id", Operator::Eq, "s.id")
            .when_not_matched_by_source_delete()
            .with_rls(&ctx)
            .expect("merge rls should apply");

        let sql = query.to_sql();
        assert!(
            sql.contains("ON t.id = s.id AND t.tenant_id = s.tenant_id"),
            "MERGE ON should use target/source tenant equality, not a target-only literal: {sql}"
        );
        assert!(
            sql.contains("WHEN NOT MATCHED BY SOURCE AND t.tenant_id = 'tenant-prune' THEN DELETE"),
            "BY SOURCE delete must be target-tenant scoped in the WHEN branch: {sql}"
        );
        assert!(
            !sql.contains("ON t.id = s.id AND t.tenant_id = 'tenant-prune'"),
            "target-only tenant predicates in ON can misclassify BY SOURCE rows: {sql}"
        );
    }

    #[test]
    fn test_with_rls_global_scopes_merge_to_null_tenant() {
        seal_tenant_table("_rls_global_merge_catalog", "tenant_id");
        seal_tenant_table("_rls_global_merge_source", "tenant_id");

        let query = Qail::merge_into("_rls_global_merge_catalog")
            .using_table_as("_rls_global_merge_source", "s")
            .merge_on_column("_rls_global_merge_catalog.id", Operator::Eq, "s.id")
            .when_not_matched_insert(
                &["id", "name"],
                &[
                    Expr::Named("s.id".to_string()),
                    Expr::Named("s.name".to_string()),
                ],
            )
            .with_rls(&RlsContext::global())
            .expect("global merge rls should apply");

        let sql = query.to_sql();
        assert!(
            sql.contains(
                "ON _rls_global_merge_catalog.id = s.id AND _rls_global_merge_catalog.tenant_id = s.tenant_id"
            ),
            "global MERGE ON must preserve target/source tenant equality: {sql}"
        );
        assert!(
            sql.contains("WHEN NOT MATCHED BY TARGET AND s.tenant_id IS NULL THEN INSERT"),
            "global MERGE insert branch must be source-null scoped: {sql}"
        );
        assert!(
            sql.contains("INSERT (id, name, tenant_id) VALUES (s.id, s.name, NULL)"),
            "global MERGE insert branch must include NULL tenant: {sql}"
        );
    }

    #[test]
    fn test_with_rls_is_idempotent_on_filter_scope() {
        seal_tenant_table("_rls_idempotent_get_orders", "tenant_id");

        let ctx = RlsContext::tenant("t-idempotent");
        let query = Qail::get("_rls_idempotent_get_orders")
            .with_rls(&ctx)
            .expect("rls should apply")
            .with_rls(&ctx);
        let query = query.expect("rls should remain idempotent");

        let filter = query
            .cages
            .iter()
            .find(|c| matches!(c.kind, CageKind::Filter))
            .expect("filter cage");

        let tenant_matches = filter
            .conditions
            .iter()
            .filter(|c| matches!(&c.left, Expr::Named(n) if n.ends_with("tenant_id")))
            .count();
        assert_eq!(tenant_matches, 1, "tenant scope should not duplicate");
    }

    #[test]
    fn test_with_rls_add_positional_payload_aligns_insert_columns() {
        seal_tenant_table("_rls_positional_add_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-positional");
        let query = Qail::add("_rls_positional_add_orders")
            .columns(["id", "total"])
            .values([Value::Int(1), Value::Int(100)])
            .with_rls(&ctx)
            .expect("rls should apply");

        let sql = query.to_sql();
        assert!(
            sql.contains("tenant_id"),
            "tenant column should be injected"
        );
        assert!(
            sql.contains("VALUES (1, 100, 'tenant-positional')"),
            "insert payload should include injected tenant value in positional order: {sql}"
        );
    }

    #[test]
    fn test_with_rls_add_positional_payload_overrides_existing_tenant_column_value() {
        seal_tenant_table("_rls_positional_add_override_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-final");
        let query = Qail::add("_rls_positional_add_override_orders")
            .columns(["id", "tenant_id", "total"])
            .values([
                Value::Int(1),
                Value::String("tenant-wrong".to_string()),
                Value::Int(50),
            ])
            .with_rls(&ctx)
            .expect("rls should apply");

        let sql = query.to_sql();
        assert!(sql.contains("'tenant-final'"));
        assert!(!sql.contains("'tenant-wrong'"));
    }

    #[test]
    fn test_with_rls_add_positional_payload_without_columns_errors() {
        seal_tenant_table("_rls_positional_add_without_columns_orders", "tenant_id");

        let ctx = RlsContext::tenant("tenant-without-columns");
        let err = Qail::add("_rls_positional_add_without_columns_orders")
            .values([Value::Int(1), Value::Int(100)])
            .with_rls(&ctx)
            .expect_err("positional payload without columns should fail");

        assert!(err.to_string().contains("requires explicit columns"));
    }

    #[test]
    fn test_with_rls_keeps_a_qualified_filter_for_another_tenant() {
        let table = "_rls_qualified_tenant_filter_orders";
        seal_tenant_table(table, "tenant_id");

        let ctx = RlsContext::tenant("tenant-final");
        let query = Qail::get(table)
            .filter(format!("{table}.tenant_id"), Operator::Eq, "tenant-wrong")
            .with_rls(&ctx)
            .expect("rls should apply");

        let sql = query.to_sql();
        assert!(sql.contains("'tenant-final'"), "{sql}");
        assert!(sql.contains("'tenant-wrong'"), "{sql}");
    }
    // ── 42702 regression: injected predicates must be table-qualified ──

    #[test]
    fn tenant_injection_is_qualified_on_joined_get() {
        seal_tenant_table("_rls_q_articles", "tenant_id");
        seal_tenant_table("_rls_q_authors", "tenant_id");
        let ctx = RlsContext::tenant("t-1");
        let cmd = Qail::get("_rls_q_articles")
            .columns(["_rls_q_articles.id", "_rls_q_authors.name"])
            .inner_join(
                "_rls_q_authors",
                "_rls_q_articles.author_id",
                "_rls_q_authors.id",
            )
            .with_rls(&ctx)
            .expect("with_rls");
        let sql = cmd.to_sql();
        // A bare `tenant_id = $x` is ambiguous the moment another joined
        // table carries the column — Postgres 42702. The primary predicate
        // must name its relation.
        assert!(
            sql.contains("_rls_q_articles.tenant_id"),
            "primary tenant predicate must be table-qualified: {sql}"
        );
    }

    #[test]
    fn tenant_injection_is_qualified_on_update_and_delete() {
        seal_tenant_table("_rls_q_upd", "tenant_id");
        let ctx = RlsContext::tenant("t-1");
        let upd = Qail::set("_rls_q_upd")
            .set_value("x", 1)
            .with_rls(&ctx)
            .expect("with_rls")
            .to_sql();
        assert!(
            upd.contains("_rls_q_upd.tenant_id"),
            "UPDATE tenant predicate must be table-qualified: {upd}"
        );
        let del = Qail::del("_rls_q_upd")
            .eq("id", "r-1")
            .with_rls(&ctx)
            .expect("with_rls")
            .to_sql();
        assert!(
            del.contains("_rls_q_upd.tenant_id"),
            "DELETE tenant predicate must be table-qualified: {del}"
        );
    }

    #[test]
    fn global_scope_injection_is_qualified_on_joined_get() {
        seal_tenant_table("_rls_q_globals", "tenant_id");
        seal_tenant_table("_rls_q_globals_kin", "tenant_id");
        let ctx = RlsContext::global();
        let sql = Qail::get("_rls_q_globals")
            .inner_join(
                "_rls_q_globals_kin",
                "_rls_q_globals.kin_id",
                "_rls_q_globals_kin.id",
            )
            .with_rls(&ctx)
            .expect("with_rls")
            .to_sql();
        assert!(
            sql.contains("_rls_q_globals.tenant_id"),
            "global IS NULL predicate must be table-qualified: {sql}"
        );
    }

    #[test]
    fn schema_qualified_injection_dedups_bare_and_relation_qualified_predicates() {
        // rc.2 P1: the injected `public.orders.tenant_id` must SUPERSEDE a
        // caller-supplied bare `tenant_id` (and an `orders.tenant_id`) on the
        // same relation — not coexist with it.
        for existing in ["tenant_id", "_rls_sq_orders.tenant_id"] {
            seal_tenant_table("public._rls_sq_orders", "tenant_id");
            let ctx = RlsContext::tenant("t-1");
            let cmd = Qail::get("public._rls_sq_orders")
                .eq(existing, "t-1")
                .with_rls(&ctx)
                .expect("with_rls");
            let scope_predicates = cmd
                .cages
                .iter()
                .filter(|c| matches!(c.kind, CageKind::Filter))
                .flat_map(|c| c.conditions.iter())
                .filter(|cond| matches!(&cond.left, Expr::Named(n) if n.ends_with("tenant_id")))
                .count();
            assert_eq!(
                scope_predicates,
                1,
                "exactly one scope predicate must remain for existing={existing}: {}",
                cmd.to_sql()
            );
        }
    }

    #[test]
    fn identical_set_value_after_injection_collapses_to_one_entry() {
        // with_rls FIRST (payload injection), identical explicit stamp AFTER
        // — the production metering shape. The idempotent duplicate collapses
        // to exactly one tenant_id payload entry.
        seal_tenant_table("_rls_sv_ledger", "tenant_id");
        let ctx = RlsContext::tenant("t-ctx");
        let cmd = Qail::add("_rls_sv_ledger")
            .with_rls(&ctx)
            .expect("with_rls")
            .set_value("tenant_id", "t-ctx")
            .set_value("metric", "core_transactions");
        let payload_tenants = cmd
            .cages
            .iter()
            .filter(|c| matches!(c.kind, CageKind::Payload))
            .flat_map(|c| c.conditions.iter())
            .filter(|cond| matches!(&cond.left, Expr::Named(n) if n == "tenant_id"))
            .count();
        assert_eq!(payload_tenants, 1, "{}", cmd.to_sql());
        assert!(cmd.to_sql().contains("'t-ctx'"));
    }

    #[test]
    fn schema_qualified_cross_join_keeps_the_joined_scope_predicate() {
        // A REAL cross join (JoinKind::Cross, on: None): its scope predicate
        // lands in the filter cage where the primary injection de-dup runs —
        // exactly the path that deleted it before the joined qualifiers were
        // last-segment normalized. (An INNER join's predicate lives in ON
        // and never exercises this path.)
        seal_tenant_table("public._rls_sqj_a", "tenant_id");
        seal_tenant_table("public._rls_sqj_b", "tenant_id");
        let ctx = RlsContext::tenant("t-1");
        let mut q = Qail::get("public._rls_sqj_a");
        q.joins.push(crate::ast::Join {
            table: "public._rls_sqj_b b".to_string(),
            kind: JoinKind::Cross,
            on: None,
            on_true: true,
        });
        let sql = q.with_rls(&ctx).expect("with_rls").to_sql();
        assert!(
            sql.contains("_rls_sqj_a.tenant_id = 't-1'"),
            "primary predicate must survive: {sql}"
        );
        assert!(
            sql.contains("b.tenant_id = 't-1'"),
            "cross-joined predicate must survive primary injection de-dup: {sql}"
        );
    }

    #[test]
    fn schema_qualified_cross_join_keeps_the_joined_scope_predicate_under_global() {
        seal_tenant_table("public._rls_sqjg_a", "tenant_id");
        seal_tenant_table("public._rls_sqjg_b", "tenant_id");
        let mut q = Qail::get("public._rls_sqjg_a");
        q.joins.push(crate::ast::Join {
            table: "public._rls_sqjg_b b".to_string(),
            kind: JoinKind::Cross,
            on: None,
            on_true: true,
        });
        let sql = q
            .with_rls(&RlsContext::global())
            .expect("with_rls")
            .to_sql();
        assert!(
            sql.contains("_rls_sqjg_a.tenant_id IS NULL"),
            "primary IS NULL predicate must survive: {sql}"
        );
        assert!(
            sql.contains("b.tenant_id IS NULL"),
            "cross-joined IS NULL predicate must survive: {sql}"
        );
    }

    #[test]
    fn identical_stamp_collapses_in_both_call_orders() {
        seal_tenant_table("_rls_dup_orders_a", "tenant_id");
        let ctx = RlsContext::tenant("t-9");
        // with_rls first, identical stamp after.
        let first = Qail::add("_rls_dup_orders_a")
            .with_rls(&ctx)
            .expect("with_rls")
            .set_value("tenant_id", "t-9")
            .set_value("x", 1);
        // stamp first, with_rls after (injection replaces).
        let second = Qail::add("_rls_dup_orders_a")
            .set_value("tenant_id", "t-9")
            .set_value("x", 1)
            .with_rls(&ctx)
            .expect("with_rls");
        for (label, cmd) in [("rls-first", first), ("stamp-first", second)] {
            let n = cmd
                .cages
                .iter()
                .filter(|c| matches!(c.kind, CageKind::Payload))
                .flat_map(|c| c.conditions.iter())
                .filter(|cond| matches!(&cond.left, Expr::Named(n) if n == "tenant_id"))
                .count();
            assert_eq!(n, 1, "{label}: {}", cmd.to_sql());
        }
    }

    #[test]
    fn conflicting_stamp_after_injection_is_preserved_for_the_encoder_error() {
        // A later set_value must NOT silently override the injected scope —
        // the conflicting duplicate survives so the encoder's
        // assigns-column-more-than-once error stays fail-closed.
        seal_tenant_table("_rls_dup_orders_b", "tenant_id");
        let ctx = RlsContext::tenant("t-real");
        let cmd = Qail::add("_rls_dup_orders_b")
            .with_rls(&ctx)
            .expect("with_rls")
            .set_value("tenant_id", "t-spoof");
        let n = cmd
            .cages
            .iter()
            .filter(|c| matches!(c.kind, CageKind::Payload))
            .flat_map(|c| c.conditions.iter())
            .filter(|cond| matches!(&cond.left, Expr::Named(n) if n == "tenant_id"))
            .count();
        assert_eq!(n, 2, "conflicting duplicate must be preserved");
    }

    #[test]
    fn owner_scope_stamp_follows_the_same_idempotence_rules() {
        seal_owner_table("_rls_dup_owner", "user_id");
        let ctx = RlsContext::user("u-1");
        let same = Qail::add("_rls_dup_owner")
            .with_rls(&ctx)
            .expect("with_rls")
            .set_value("user_id", "u-1");
        let count = |cmd: &Qail| {
            cmd.cages
                .iter()
                .filter(|c| matches!(c.kind, CageKind::Payload))
                .flat_map(|c| c.conditions.iter())
                .filter(|cond| matches!(&cond.left, Expr::Named(n) if n == "user_id"))
                .count()
        };
        assert_eq!(count(&same), 1);
        let conflicting = Qail::add("_rls_dup_owner")
            .with_rls(&ctx)
            .expect("with_rls")
            .set_value("user_id", "u-2");
        assert_eq!(count(&conflicting), 2);
    }

    #[test]
    fn conflicting_set_coalesce_after_injection_remains_fail_closed() {
        // set_coalesce wraps the value (COALESCE expression), so against the
        // injected plain tenant value it is a CONFLICTING duplicate — both
        // entries must survive for the encoder error to fire.
        seal_tenant_table("_rls_dup_coalesce", "tenant_id");
        let ctx = RlsContext::tenant("t-c");
        let cmd = Qail::add("_rls_dup_coalesce")
            .with_rls(&ctx)
            .expect("with_rls")
            .set_coalesce("tenant_id", "t-c");
        let n = cmd
            .cages
            .iter()
            .filter(|c| matches!(c.kind, CageKind::Payload))
            .flat_map(|c| c.conditions.iter())
            .filter(|cond| matches!(&cond.left, Expr::Named(n) if n == "tenant_id"))
            .count();
        assert_eq!(
            n,
            2,
            "conflicting set_coalesce must be preserved: {}",
            cmd.to_sql()
        );
    }

    fn merge_insert_shape_base(target: &str, source: &str) -> Qail {
        seal_tenant_table(target, "tenant_id");
        seal_tenant_table(source, "tenant_id");
        Qail::merge_into(target)
            .target_alias("t")
            .using_table_as(source, "s")
            .merge_on_column("t.id", Operator::Eq, "s.id")
    }

    #[test]
    fn merge_insert_default_values_is_stamped_with_tenant() {
        let query = merge_insert_shape_base("_rls_merge_dv_target", "_rls_merge_dv_source")
            .when_not_matched_insert_default_values()
            .with_rls(&RlsContext::tenant("tenant-dv"))
            .expect("DEFAULT VALUES arm should be stamped");

        let sql = query.to_sql();
        assert!(
            sql.ends_with(
                "WHEN NOT MATCHED BY TARGET AND s.tenant_id = 'tenant-dv' \
                 THEN INSERT (tenant_id) VALUES ('tenant-dv')"
            ),
            "DEFAULT VALUES must become an explicit tenant stamp: {sql}"
        );
        assert!(!sql.contains("DEFAULT VALUES"), "{sql}");
    }

    #[test]
    fn merge_insert_default_values_global_stamps_null_tenant() {
        let query = merge_insert_shape_base("_rls_merge_dv_g_target", "_rls_merge_dv_g_source")
            .when_not_matched_insert_default_values()
            .with_rls(&RlsContext::global())
            .expect("global DEFAULT VALUES arm should be stamped");

        let sql = query.to_sql();
        assert!(
            sql.ends_with("THEN INSERT (tenant_id) VALUES (NULL)"),
            "global DEFAULT VALUES must stamp NULL tenant: {sql}"
        );
    }

    #[test]
    fn merge_insert_overriding_system_value_is_stamped_with_tenant() {
        let query = merge_insert_shape_base("_rls_merge_osv_target", "_rls_merge_osv_source")
            .when_not_matched_insert_overriding(
                crate::ast::OverridingKind::SystemValue,
                &["id", "tenant_id"],
                &[
                    Expr::Named("s.id".to_string()),
                    Expr::Literal(Value::String("forged".to_string())),
                ],
            )
            .with_rls(&RlsContext::tenant("tenant-osv"))
            .expect("OVERRIDING SYSTEM VALUE arm should be stamped");

        let sql = query.to_sql();
        assert!(
            sql.ends_with(
                "THEN INSERT (id, tenant_id) OVERRIDING SYSTEM VALUE VALUES (s.id, 'tenant-osv')"
            ),
            "OVERRIDING SYSTEM VALUE must keep the tenant stamp: {sql}"
        );
        assert!(!sql.contains("forged"), "{sql}");
    }

    #[test]
    fn merge_insert_overriding_user_value_fails_closed() {
        let err = merge_insert_shape_base("_rls_merge_ouv_target", "_rls_merge_ouv_source")
            .when_not_matched_insert_overriding(
                crate::ast::OverridingKind::UserValue,
                &["id"],
                &[Expr::Named("s.id".to_string())],
            )
            .with_rls(&RlsContext::tenant("tenant-ouv"))
            .expect_err("OVERRIDING USER VALUE must fail closed");

        assert_eq!(
            err,
            QailBuildError::RlsMergeOverridingUserValueDenied {
                table: "_rls_merge_ouv_target".to_string(),
                tenant_column: "tenant_id".to_string(),
            }
        );
    }

    // ── INSERT OVERRIDING ────────────────────────────────────────────
    // PostgreSQL discards supplied values for identity columns under
    // OVERRIDING USER VALUE (PG 17.6: `(tenant_id) OVERRIDING USER VALUE
    // VALUES (42)` stored 1), so the injected stamp is not guaranteed.

    fn assert_overriding_user_value_denied(err: QailBuildError, table: &str, column: &str) {
        let text = err.to_string();
        assert!(
            text.contains("OVERRIDING USER VALUE") && text.contains(table) && text.contains(column),
            "{text}"
        );
        assert_eq!(
            err,
            QailBuildError::RlsInsertOverridingUserValueDenied {
                table: table.to_string(),
                column: column.to_string(),
            }
        );
    }

    #[test]
    fn merge_insert_default_in_tenant_position_is_stamped() {
        let query = merge_insert_shape_base("_rls_merge_dt_target", "_rls_merge_dt_source")
            .when_not_matched_insert(
                &["id", "tenant_id"],
                &[Expr::Named("s.id".to_string()), Expr::Default],
            )
            .with_rls(&RlsContext::tenant("tenant-dt"))
            .expect("DEFAULT tenant value should be replaced");

        let sql = query.to_sql();
        assert!(
            sql.ends_with("THEN INSERT (id, tenant_id) VALUES (s.id, 'tenant-dt')"),
            "a DEFAULT tenant value must be replaced by the stamp: {sql}"
        );
    }

    #[test]
    fn merge_update_tenant_to_default_fails_closed() {
        let err = merge_insert_shape_base("_rls_merge_ud_target", "_rls_merge_ud_source")
            .when_matched_update(&[("tenant_id", Expr::Default)])
            .with_rls(&RlsContext::tenant("tenant-ud"))
            .expect_err("tenant column reset must fail closed");

        assert!(
            matches!(err, QailBuildError::RlsTenantColumnMutationDenied { .. }),
            "{err}"
        );
    }

    #[test]
    fn merge_malformed_default_values_arm_is_not_repaired() {
        let mut query = merge_insert_shape_base("_rls_merge_bad_target", "_rls_merge_bad_source")
            .when_not_matched_insert_default_values();
        if let Some(MergeAction::Insert { columns, .. }) = query
            .merge
            .as_mut()
            .and_then(|merge| merge.clauses.first_mut())
            .map(|clause| &mut clause.action)
        {
            columns.push("id".to_string());
        }

        let sql = query
            .with_rls(&RlsContext::tenant("tenant-bad"))
            .expect("scoping leaves the malformed arm for the emitters")
            .to_sql();
        assert!(
            sql.starts_with("/* ERROR: MERGE INSERT DEFAULT VALUES cannot have columns"),
            "{sql}"
        );
    }

    #[test]
    fn insert_overriding_user_value_on_tenant_table_fails_closed() {
        seal_tenant_table("_rls_ouv_orders", "tenant_id");
        let err = Qail::add("_rls_ouv_orders")
            .set_value("total", 100)
            .overriding_user_value()
            .with_rls(&RlsContext::tenant("t-ouv"))
            .expect_err("OVERRIDING USER VALUE must fail closed");
        assert_overriding_user_value_denied(err, "_rls_ouv_orders", "tenant_id");
    }

    #[test]
    fn insert_overriding_user_value_under_global_fails_closed() {
        seal_tenant_table("_rls_ouv_global", "tenant_id");
        let err = Qail::add("_rls_ouv_global")
            .set_value("total", 100)
            .overriding_user_value()
            .with_rls(&RlsContext::global())
            .expect_err("a NULL stamp is not guaranteed either");
        assert_overriding_user_value_denied(err, "_rls_ouv_global", "tenant_id");
    }

    #[test]
    fn insert_select_overriding_user_value_fails_closed() {
        seal_tenant_table("_rls_ouv_sel_target", "tenant_id");
        let mut cmd = Qail::add("_rls_ouv_sel_target")
            .columns(["id", "tenant_id"])
            .overriding_user_value();
        cmd.source_query = Some(Box::new(
            Qail::get("_rls_ouv_sel_unregistered").columns(["id", "tenant_id"]),
        ));
        let err = cmd
            .with_rls(&RlsContext::tenant("t-ouv"))
            .expect_err("INSERT ... SELECT OVERRIDING USER VALUE must fail closed");
        assert_overriding_user_value_denied(err, "_rls_ouv_sel_target", "tenant_id");
    }

    #[test]
    fn insert_overriding_user_value_on_owner_table_fails_closed() {
        seal_owner_table("_rls_ouv_owner_posts", "author_id");
        let err = Qail::add("_rls_ouv_owner_posts")
            .set_value("title", "hi")
            .overriding_user_value()
            .with_rls(&RlsContext::user("u-ouv"))
            .expect_err("owner stamp is not guaranteed either");
        assert_overriding_user_value_denied(err, "_rls_ouv_owner_posts", "author_id");
    }

    #[test]
    fn insert_overriding_system_value_keeps_tenant_stamp() {
        seal_tenant_table("_rls_osv_orders", "tenant_id");
        let query = Qail::add("_rls_osv_orders")
            .set_value("id", 7)
            .set_value("tenant_id", "forged")
            .overriding_system_value()
            .with_rls(&RlsContext::tenant("t-osv"))
            .expect("OVERRIDING SYSTEM VALUE keeps the stamp");
        let payload: Vec<_> = query
            .cages
            .iter()
            .filter(|c| matches!(c.kind, CageKind::Payload))
            .flat_map(|c| c.conditions.iter())
            .collect();
        assert!(payload.iter().any(|c| {
            matches!(&c.left, Expr::Named(n) if n == "tenant_id")
                && matches!(&c.value, Value::String(v) if v == "t-osv")
        }));
        // The preview omits named payload columns (audit E5); assert the clause and values only.
        let sql = query.to_sql();
        assert!(
            sql.contains("OVERRIDING SYSTEM VALUE VALUES (7, 't-osv')"),
            "{sql}"
        );
        assert!(!sql.contains("forged"), "{sql}");
    }

    #[test]
    fn insert_overriding_user_value_bypass_and_unregistered_are_untouched() {
        seal_tenant_table("_rls_ouv_admin", "tenant_id");
        let token = crate::rls::SuperAdminToken::for_system_process("ouv_bypass_test");
        let admin = Qail::add("_rls_ouv_admin")
            .set_value("total", 1)
            .overriding_user_value()
            .with_rls(&RlsContext::super_admin(token))
            .expect("bypass is a no-op");
        assert_eq!(
            admin.overriding,
            Some(crate::ast::OverridingKind::UserValue)
        );

        ensure_initialized();
        let plain = Qail::add("_rls_ouv_unregistered")
            .set_value("total", 1)
            .overriding_user_value()
            .with_rls(&RlsContext::tenant("t-ouv"))
            .expect("unregistered table is not scoped");
        assert!(plain.to_sql().contains("OVERRIDING USER VALUE"));
    }
}

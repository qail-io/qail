//! Database Schema Introspection
//!
//! Extracts schema from live databases into QAIL format.
//! Uses purely AST-native queries via `Qail::get()` — zero raw SQL.

use crate::colors::*;
use anyhow::{Result, anyhow};
use qail_core::ast::{Condition, Expr, JoinKind, Operator, Qail, Value};
use qail_core::migrate::policy::{PolicyPermissiveness, PolicyTarget, RlsPolicy};
use qail_core::migrate::schema::TemporalKey;
use qail_core::migrate::schema::{Deferrable, ExclusionConstraint, FkAction, ForeignKeyOptions};
use qail_core::migrate::schema::{Grant, Privilege, SchemaFunctionDef, SchemaTriggerDef, ViewDef};
use qail_core::migrate::{
    CheckConstraint, Column, ForeignKey, Generated, Index, MultiColumnForeignKey, Schema, Table,
    to_qail_string,
};
use qail_pg::driver::PgDriver;

use crate::util::{parse_pg_url, redact_url};

/// One parsed entry of a Postgres `aclitem[]`, rendered as
/// `grantee=privileges/grantor` (an empty grantee means `PUBLIC`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AclEntry {
    /// Role receiving the privileges; `None` for `PUBLIC`.
    pub grantee: Option<String>,
    /// Raw privilege letters, grant-option markers stripped.
    pub letters: String,
    /// Any privilege carried `WITH GRANT OPTION` (a `*` suffix).
    pub has_grant_option: bool,
}

/// Split a `relacl` text rendering into its entries.
///
/// Postgres renders the array as `{alice=arwd/bob,=r/bob}`. Role names may be
/// double-quoted when they need it, and a quoted name can itself contain a
/// comma or an `=`, so this walks the string rather than splitting on
/// punctuation.
pub(crate) fn parse_acl_array(raw: &str) -> Vec<AclEntry> {
    let trimmed = raw.trim();
    let Some(inner) = trimmed
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .map(str::trim)
    else {
        return Vec::new();
    };
    if inner.is_empty() {
        return Vec::new();
    }

    // Single pass: split on commas outside double quotes, and remember where
    // the `=` separator was. The split point has to be recorded DURING the scan
    // — once the quotes are stripped, a `=` inside a quoted role name is
    // indistinguishable from the separator, and searching afterwards would cut
    // the name in half.
    let mut items: Vec<(String, Option<usize>)> = Vec::new();
    let mut current = String::new();
    let mut eq_at: Option<usize> = None;
    let mut in_quotes = false;
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                // Escaped character inside a quoted name — take it verbatim.
                if let Some(next) = chars.next() {
                    current.push(next);
                }
            }
            '"' => in_quotes = !in_quotes,
            ',' if !in_quotes => {
                items.push((std::mem::take(&mut current), eq_at.take()));
            }
            '=' if !in_quotes && eq_at.is_none() => {
                eq_at = Some(current.len());
                current.push(ch);
            }
            _ => current.push(ch),
        }
    }
    items.push((current, eq_at));

    items
        .into_iter()
        .filter_map(|(item, eq_at)| {
            if item.trim().is_empty() {
                return None;
            }
            // `grantee=privs/grantor`; the grantor half is not modelled.
            let eq_at = eq_at?;
            let grantee = item[..eq_at].trim();
            let privs = item[eq_at + 1..].split('/').next().unwrap_or("");
            Some(AclEntry {
                grantee: (!grantee.is_empty()).then(|| grantee.to_string()),
                letters: privs.replace('*', ""),
                has_grant_option: privs.contains('*'),
            })
        })
        .collect()
}

/// Map Postgres privilege letters onto the modelled [`Privilege`] set.
///
/// Returns `All` when the letters cover every privilege the relation kind can
/// carry, so a fully-granted table round-trips as `grant all` rather than an
/// enumeration that would drift the moment Postgres adds a privilege letter
/// (as 17 did with MAINTAIN).
///
/// Letters with no modelled equivalent — TRUNCATE, REFERENCES, TRIGGER,
/// MAINTAIN — are reported separately rather than dropped, because a silently
/// narrowed grant is exactly the kind of schema drift that looks fine until
/// production denies a query.
pub(crate) fn privileges_from_acl_letters(
    letters: &str,
    relkind: &str,
) -> (Vec<Privilege>, Vec<char>) {
    // Full privilege sets per relation kind (PostgreSQL 17+).
    let full: &str = match relkind {
        "S" => "rwU",
        _ => "arwdDxtm",
    };
    let present: std::collections::BTreeSet<char> = letters.chars().collect();
    if full.chars().all(|c| present.contains(&c)) {
        return (vec![Privilege::All], Vec::new());
    }

    let mut privileges = Vec::new();
    let mut unmodelled = Vec::new();
    for ch in letters.chars() {
        match ch {
            'r' => privileges.push(Privilege::Select),
            'a' => privileges.push(Privilege::Insert),
            'w' => privileges.push(Privilege::Update),
            'd' => privileges.push(Privilege::Delete),
            'U' => privileges.push(Privilege::Usage),
            'X' => privileges.push(Privilege::Execute),
            other => unmodelled.push(other),
        }
    }
    (privileges, unmodelled)
}

fn parse_required_i32(raw: Option<String>, label: &str) -> Result<i32> {
    let raw = raw.ok_or_else(|| anyhow!("Missing {label}"))?;
    raw.trim()
        .parse::<i32>()
        .map_err(|e| anyhow!("Invalid {label} {:?}: {}", raw, e))
}

fn parse_pg_attnum_array(raw: &str, label: &str) -> Result<Vec<i32>> {
    let trimmed = raw.trim();
    let Some(inner) = trimmed.strip_prefix('{').and_then(|s| s.strip_suffix('}')) else {
        return Err(anyhow!("Invalid {label} {:?}", raw));
    };
    if inner.trim().is_empty() {
        return Ok(Vec::new());
    }
    inner
        .split(',')
        .map(|part| {
            part.trim()
                .parse::<i32>()
                .map_err(|e| anyhow!("Invalid {label} {:?}: {}", raw, e))
        })
        .collect()
}

/// Ordinary and partitioned tables: a partitioned parent carries its own
/// ENABLE/FORCE flags, independent of its partitions'.
fn public_rls_status_cmd(public_namespace_oid: String) -> Qail {
    Qail::get("pg_catalog.pg_class")
        .columns(["relname", "relrowsecurity", "relforcerowsecurity"])
        .filter(
            "relkind",
            Operator::In,
            Value::Array(vec![Value::String("r".into()), Value::String("p".into())]),
        )
        .filter("relnamespace", Operator::Eq, public_namespace_oid)
}

fn join_column_eq(left: &str, right: &str) -> Condition {
    Condition {
        left: Expr::Named(left.to_string()),
        op: Operator::Eq,
        value: Value::Column(right.to_string()),
        is_array_unnest: false,
    }
}

fn join_int_eq(left: &str, value: i64) -> Condition {
    Condition {
        left: Expr::Named(left.to_string()),
        op: Operator::Eq,
        value: Value::Int(value),
        is_array_unnest: false,
    }
}

fn table_comment_cmd(public_namespace_oid: String) -> Qail {
    Qail::get("pg_catalog.pg_class")
        .table_alias("c")
        .left_join_conds(
            "pg_catalog.pg_description d",
            vec![
                join_column_eq("d.objoid", "c.oid"),
                join_int_eq("d.objsubid", 0),
            ],
        )
        .columns(["c.relname", "c.relkind", "d.description"])
        .filter("c.relnamespace", Operator::Eq, public_namespace_oid)
}

fn column_comment_cmd(public_namespace_oid: String) -> Qail {
    Qail::get("pg_catalog.pg_attribute")
        .table_alias("a")
        .join(
            JoinKind::Inner,
            "pg_catalog.pg_class c",
            "a.attrelid",
            "c.oid",
        )
        .left_join_conds(
            "pg_catalog.pg_description d",
            vec![
                join_column_eq("d.objoid", "c.oid"),
                join_column_eq("d.objsubid", "a.attnum"),
            ],
        )
        .columns([
            "c.relname",
            "a.attname",
            "a.attnum",
            "a.attisdropped",
            "d.description",
        ])
        .filter("c.relnamespace", Operator::Eq, public_namespace_oid)
}

fn function_comment_cmd(public_namespace_oid: String) -> Qail {
    Qail::get("pg_catalog.pg_proc")
        .table_alias("p")
        .left_join_conds(
            "pg_catalog.pg_description d",
            vec![
                join_column_eq("d.objoid", "p.oid"),
                join_int_eq("d.objsubid", 0),
            ],
        )
        .columns_expr([
            Expr::Named("p.proname".to_string()),
            Expr::FunctionCall {
                name: "pg_catalog.pg_get_function_identity_arguments".to_string(),
                args: vec![Expr::Named("p.oid".to_string())],
                alias: None,
            },
            Expr::Named("d.description".to_string()),
        ])
        .filter("p.pronamespace", Operator::Eq, public_namespace_oid)
}

fn type_comment_cmd(public_namespace_oid: String) -> Qail {
    Qail::get("pg_catalog.pg_type")
        .table_alias("t")
        .left_join_conds(
            "pg_catalog.pg_description d",
            vec![
                join_column_eq("d.objoid", "t.oid"),
                join_int_eq("d.objsubid", 0),
            ],
        )
        .columns(["t.typname", "d.description"])
        .filter("t.typnamespace", Operator::Eq, public_namespace_oid)
}

fn policy_comment_cmd(public_namespace_oid: String) -> Qail {
    Qail::get("pg_catalog.pg_policy")
        .table_alias("p")
        .join(
            JoinKind::Inner,
            "pg_catalog.pg_class c",
            "c.oid",
            "p.polrelid",
        )
        .left_join_conds(
            "pg_catalog.pg_description d",
            vec![
                join_column_eq("d.objoid", "p.oid"),
                join_int_eq("d.objsubid", 0),
            ],
        )
        .columns(["p.polname", "c.relname", "d.description"])
        .filter("c.relnamespace", Operator::Eq, public_namespace_oid)
}

#[derive(Debug, Clone)]
pub(crate) struct IntrospectedKeyColumn {
    pub table: String,
    pub column: String,
    ordinal_position: i32,
}

impl IntrospectedKeyColumn {
    pub(crate) fn new(table: String, column: String, ordinal_position: i32) -> Self {
        Self {
            table,
            column,
            ordinal_position,
        }
    }
}

pub(crate) enum IntrospectedForeignKey {
    Single {
        table: String,
        column: String,
        foreign_key: ForeignKey,
    },
    Multi {
        table: String,
        foreign_key: MultiColumnForeignKey,
    },
}

pub(crate) enum IntrospectedUniqueConstraint {
    Single { table: String, column: String },
    Multi(Box<Index>),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct IntrospectedConstraintIdentity {
    pub table: String,
    pub name: String,
}

impl IntrospectedConstraintIdentity {
    pub(crate) fn new(table: String, name: String) -> Self {
        Self { table, name }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct IntrospectedForeignKeyReference {
    pub constraint: IntrospectedConstraintIdentity,
    pub referenced_constraint: IntrospectedConstraintIdentity,
    pub on_delete: FkAction,
    pub on_update: FkAction,
    pub deferrable: Deferrable,
}

impl IntrospectedForeignKey {
    /// Attach MATCH / ON DELETE column subset / validation state read from pg_constraint.
    pub(crate) fn with_options(mut self, options: Option<&ForeignKeyOptions>) -> Self {
        let Some(options) = options else {
            return self;
        };
        match &mut self {
            IntrospectedForeignKey::Single { foreign_key, .. } => {
                foreign_key.options = options.clone();
            }
            IntrospectedForeignKey::Multi { foreign_key, .. } => {
                foreign_key.options = options.clone();
            }
        }
        self
    }
}

/// Constraint metadata that information_schema does not expose, read from
/// pg_constraint so pull and shadow introspection agree.
#[derive(Debug, Default)]
pub(crate) struct ConstraintCatalog {
    /// `(table, constraint)` → `(not_valid, not_enforced)` for CHECK constraints.
    pub check_states: std::collections::HashMap<(String, String), (bool, bool)>,
    /// `(table, constraint)` → foreign-key options.
    pub fk_options: std::collections::HashMap<(String, String), ForeignKeyOptions>,
    /// Table → EXCLUDE constraints, sorted by name.
    pub exclusions: std::collections::HashMap<String, Vec<ExclusionConstraint>>,
    /// Constraint states the model cannot represent.
    pub unsupported: Vec<String>,
}

/// `server_version_num`, so catalog columns added in newer releases are only
/// selected where they exist (confdelsetcols/indnullsnotdistinct: 15, conenforced: 18).
pub(crate) async fn server_version_num(driver: &mut PgDriver) -> Result<i32> {
    let cmd = Qail::get("pg_catalog.pg_settings")
        .columns(["setting"])
        .filter("name", Operator::Eq, "server_version_num");
    let rows = driver
        .fetch_all(&cmd)
        .await
        .map_err(|e| anyhow!("Failed to query server_version_num: {}", e))?;
    parse_required_i32(
        rows.first().and_then(|row| row.get_string(0)),
        "server_version_num",
    )
}

pub(crate) fn constraint_catalog_cmd(public_namespace_oid: String, version_num: i32) -> Qail {
    let mut columns = vec![
        Expr::Named("con.conname".to_string()),
        Expr::Named("src.relname".to_string()),
        Expr::Named("con.contype".to_string()),
        Expr::Named("con.convalidated".to_string()),
        Expr::Named("con.connoinherit".to_string()),
        Expr::Named("con.confmatchtype".to_string()),
        Expr::FunctionCall {
            name: "pg_catalog.pg_get_constraintdef".to_string(),
            args: vec![Expr::Named("con.oid".to_string())],
            alias: None,
        },
    ];
    if version_num >= 150_000 {
        columns.push(Expr::Named("con.confdelsetcols".to_string()));
    }
    if version_num >= 180_000 {
        columns.push(Expr::Named("con.conenforced".to_string()));
    }
    Qail::get("pg_catalog.pg_constraint")
        .table_alias("con")
        .join(
            JoinKind::Inner,
            "pg_catalog.pg_class src",
            "src.oid",
            "con.conrelid",
        )
        .columns_expr(columns)
        .filter("con.connamespace", Operator::Eq, public_namespace_oid)
}

pub(crate) async fn fetch_constraint_catalog(
    driver: &mut PgDriver,
    public_namespace_oid: &str,
    version_num: i32,
    tables: &std::collections::HashSet<String>,
    attnum_columns: &std::collections::HashMap<(String, i32), String>,
) -> Result<ConstraintCatalog> {
    let cmd = constraint_catalog_cmd(public_namespace_oid.to_string(), version_num);
    let rows = driver
        .fetch_all(&cmd)
        .await
        .map_err(|e| anyhow!("Failed to query constraint state metadata: {}", e))?;

    let mut catalog = ConstraintCatalog::default();
    for row in rows {
        let name = row.text(0);
        let table = row.text(1);
        if !tables.contains(&table) {
            continue;
        }
        let contype = row.text(2);
        let validated = row.text(3) == "t";
        let no_inherit = row.text(4) == "t";
        let match_type = row.text(5);
        let definition = row.text(6);
        let mut next = 7;
        let delete_set_attnums = if version_num >= 150_000 {
            next += 1;
            row.get_string(next - 1)
                .filter(|raw| !raw.trim().is_empty())
        } else {
            None
        };
        // Before PostgreSQL 18 every constraint is enforced.
        let enforced = version_num < 180_000 || row.text(next) == "t";
        // NOT ENFORCED implies not validated; recording both would ask for an
        // ALTER-only NOT VALID the server sets on its own.
        let not_enforced = !enforced;
        let not_valid = enforced && !validated;

        match contype.as_str() {
            "c" => {
                if no_inherit {
                    catalog.unsupported.push(format!(
                        "CHECK constraint {name} on {table} is NO INHERIT; schema.qail cannot express it"
                    ));
                }
                catalog
                    .check_states
                    .insert((table, name), (not_valid, not_enforced));
            }
            "f" => {
                let mut options = ForeignKeyOptions {
                    match_full: match_type == "f",
                    not_valid,
                    not_enforced,
                    ..ForeignKeyOptions::default()
                };
                if match_type == "p" {
                    catalog.unsupported.push(format!(
                        "foreign key {name} on {table} uses MATCH PARTIAL; schema.qail cannot express it"
                    ));
                }
                if let Some(raw) = delete_set_attnums {
                    for attnum in parse_pg_attnum_array(&raw, "pg_constraint.confdelsetcols")? {
                        let column = attnum_columns.get(&(table.clone(), attnum)).ok_or_else(
                            || {
                                anyhow!(
                                    "foreign key {} on {} names unknown ON DELETE column attnum {}",
                                    name,
                                    table,
                                    attnum
                                )
                            },
                        )?;
                        options.on_delete_columns.push(column.clone());
                    }
                }
                catalog.fk_options.insert((table, name), options);
            }
            "x" => {
                catalog
                    .exclusions
                    .entry(table)
                    .or_default()
                    .push(ExclusionConstraint { name, definition });
            }
            "n" if !validated || no_inherit => {
                catalog.unsupported.push(format!(
                    "NOT NULL constraint {name} on {table} is NOT VALID or NO INHERIT; schema.qail cannot express it"
                ));
            }
            _ => {}
        }
    }
    for exclusions in catalog.exclusions.values_mut() {
        exclusions.sort_by(|a, b| a.name.cmp(&b.name));
    }
    catalog.unsupported.sort();
    Ok(catalog)
}

/// Unique indexes (constraint-backed or not) declared NULLS NOT DISTINCT.
pub(crate) async fn fetch_nulls_not_distinct_indexes(
    driver: &mut PgDriver,
    public_namespace_oid: &str,
    version_num: i32,
) -> Result<std::collections::HashSet<String>> {
    if version_num < 150_000 {
        return Ok(std::collections::HashSet::new());
    }
    let cmd = Qail::get("pg_catalog.pg_index")
        .table_alias("i")
        .join(
            JoinKind::Inner,
            "pg_catalog.pg_class c",
            "c.oid",
            "i.indexrelid",
        )
        .columns(["c.relname", "i.indnullsnotdistinct"])
        .filter(
            "c.relnamespace",
            Operator::Eq,
            public_namespace_oid.to_string(),
        );
    let rows = driver
        .fetch_all(&cmd)
        .await
        .map_err(|e| anyhow!("Failed to query index NULLS NOT DISTINCT metadata: {}", e))?;
    Ok(rows
        .iter()
        .filter(|row| row.text(1) == "t")
        .map(|row| row.text(0))
        .collect())
}

/// A NULLS NOT DISTINCT unique constraint cannot be a plain column `unique`
/// flag, so it is carried as a unique index with the flag set.
pub(crate) fn unique_constraint_with_nulls_not_distinct(
    constraint_name: &str,
    unique: IntrospectedUniqueConstraint,
    nulls_not_distinct: bool,
) -> IntrospectedUniqueConstraint {
    if !nulls_not_distinct {
        return unique;
    }
    match unique {
        IntrospectedUniqueConstraint::Single { table, column } => {
            IntrospectedUniqueConstraint::Multi(Box::new(
                Index::new(constraint_name, table, vec![column])
                    .unique()
                    .nulls_not_distinct(),
            ))
        }
        IntrospectedUniqueConstraint::Multi(index) => {
            IntrospectedUniqueConstraint::Multi(Box::new(index.nulls_not_distinct()))
        }
    }
}

/// Apply CHECK states from pg_constraint onto checks attached to columns.
pub(crate) fn apply_check_states<'a>(
    tables: impl Iterator<Item = (&'a String, &'a mut Vec<Column>)>,
    check_states: &std::collections::HashMap<(String, String), (bool, bool)>,
) {
    for (table, columns) in tables {
        for column in columns.iter_mut() {
            let checks = column
                .check
                .iter_mut()
                .chain(column.extra_checks.iter_mut());
            for check in checks {
                let Some(name) = check.name.clone() else {
                    continue;
                };
                if let Some((not_valid, not_enforced)) = check_states.get(&(table.clone(), name)) {
                    check.not_valid = *not_valid;
                    check.not_enforced = *not_enforced;
                }
            }
        }
    }
}

/// Decode a PostgreSQL `name[]` text rendering (`{a,"b c"}`) into its elements.
pub(crate) fn parse_pg_name_array(raw: &str) -> Result<Vec<String>> {
    let trimmed = raw.trim();
    let inner = trimmed
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .ok_or_else(|| anyhow!("Invalid PostgreSQL array {:?}", raw))?;
    let mut out = Vec::new();
    if inner.is_empty() {
        return Ok(out);
    }
    let mut chars = inner.chars().peekable();
    loop {
        let mut item = String::new();
        if chars.peek() == Some(&'"') {
            chars.next();
            let mut closed = false;
            while let Some(ch) = chars.next() {
                match ch {
                    '\\' => {
                        let escaped = chars
                            .next()
                            .ok_or_else(|| anyhow!("Invalid PostgreSQL array {:?}", raw))?;
                        item.push(escaped);
                    }
                    '"' => {
                        closed = true;
                        break;
                    }
                    other => item.push(other),
                }
            }
            if !closed {
                return Err(anyhow!("Invalid PostgreSQL array {:?}", raw));
            }
        } else {
            while let Some(&ch) = chars.peek() {
                if ch == ',' {
                    break;
                }
                item.push(ch);
                chars.next();
            }
        }
        out.push(item);
        match chars.next() {
            None => break,
            Some(',') => continue,
            Some(_) => return Err(anyhow!("Invalid PostgreSQL array {:?}", raw)),
        }
    }
    Ok(out)
}

/// `pg_policies.roles` → policy roles. `{public}` is PUBLIC (no `TO`).
pub(crate) fn policy_roles_from_pg(raw: &str) -> Result<Vec<String>> {
    let roles = parse_pg_name_array(raw)?;
    if roles.len() == 1 && roles[0] == "public" {
        return Ok(Vec::new());
    }
    Ok(roles)
}

/// View storage options from `pg_class.reloptions`.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ViewOptions {
    pub security_invoker: bool,
    pub security_barrier: bool,
    pub check_option: Option<qail_core::ast::ViewCheckOption>,
}

pub(crate) fn parse_view_reloptions(raw: Option<&str>) -> Result<ViewOptions> {
    let mut options = ViewOptions::default();
    let Some(raw) = raw.filter(|raw| !raw.trim().is_empty()) else {
        return Ok(options);
    };
    for entry in parse_pg_name_array(raw)? {
        let (key, value) = entry
            .split_once('=')
            .ok_or_else(|| anyhow!("Invalid view reloption {:?}", entry))?;
        let value = value.trim().to_ascii_lowercase();
        let as_bool = || match value.as_str() {
            "true" | "on" | "yes" | "1" => Ok(true),
            "false" | "off" | "no" | "0" => Ok(false),
            _ => Err(anyhow!("Invalid boolean view reloption {:?}", entry)),
        };
        match key.trim().to_ascii_lowercase().as_str() {
            "security_invoker" => options.security_invoker = as_bool()?,
            "security_barrier" => options.security_barrier = as_bool()?,
            "check_option" => {
                options.check_option = Some(match value.as_str() {
                    "local" => qail_core::ast::ViewCheckOption::Local,
                    "cascaded" => qail_core::ast::ViewCheckOption::Cascaded,
                    _ => return Err(anyhow!("Invalid view check_option {:?}", entry)),
                });
            }
            _ => {
                return Err(anyhow!(
                    "View reloption {:?} is not modelled; refusing a lossy pull",
                    entry
                ));
            }
        }
    }
    Ok(options)
}

/// Partitioned parents, partitions, and INHERITS children. The table model has
/// no partitioning or inheritance, so each becomes an `unsupported` marker.
pub(crate) fn table_hierarchy_cmd(public_namespace_oid: String) -> Qail {
    Qail::get("pg_catalog.pg_class")
        .table_alias("c")
        .left_join_conds(
            "pg_catalog.pg_inherits i",
            vec![join_column_eq("i.inhrelid", "c.oid")],
        )
        .left_join_conds(
            "pg_catalog.pg_class p",
            vec![join_column_eq("p.oid", "i.inhparent")],
        )
        .columns_expr([
            Expr::Named("c.relname".to_string()),
            Expr::Named("c.relkind".to_string()),
            Expr::Named("c.relispartition".to_string()),
            Expr::Named("p.relname".to_string()),
            Expr::FunctionCall {
                name: "pg_catalog.pg_get_partkeydef".to_string(),
                args: vec![Expr::Named("c.oid".to_string())],
                alias: None,
            },
            Expr::FunctionCall {
                name: "pg_catalog.pg_get_expr".to_string(),
                args: vec![
                    Expr::Named("c.relpartbound".to_string()),
                    Expr::Named("c.oid".to_string()),
                ],
                alias: None,
            },
        ])
        .filter("c.relnamespace", Operator::Eq, public_namespace_oid)
        .filter(
            "c.relkind",
            Operator::In,
            Value::Array(vec![Value::String("r".into()), Value::String("p".into())]),
        )
}

pub(crate) fn table_hierarchy_marker(
    table: &str,
    relkind: &str,
    is_partition: bool,
    parent: Option<&str>,
    partition_key: Option<&str>,
    partition_bound: Option<&str>,
) -> Option<String> {
    if relkind == "p" {
        return Some(format!(
            "table {table} is partitioned ({}); partitioning is not modelled",
            partition_key.unwrap_or("unknown key")
        ));
    }
    if is_partition {
        return Some(format!(
            "table {table} is a partition of {} ({}); partitioning is not modelled",
            parent.unwrap_or("unknown parent"),
            partition_bound.unwrap_or("unknown bound")
        ));
    }
    parent.map(|parent| {
        format!("table {table} inherits from {parent}; table inheritance is not modelled")
    })
}

/// Output format for schema generation
#[derive(Clone, Default)]
pub enum SchemaOutputFormat {
    #[default]
    Qail,
}

pub async fn pull_schema(url_str: &str, _format: SchemaOutputFormat) -> Result<()> {
    println!(
        "{} {}",
        "→ Connecting to:".dimmed(),
        redact_url(url_str).yellow()
    );

    let scheme = url_str.split("://").next().unwrap_or("");

    let (schema, lossy) = match scheme {
        "postgres" | "postgresql" => inspect_postgres(url_str).await?,
        _ => {
            return Err(anyhow!(
                "Unsupported database scheme: {} (CLI introspection supports postgres:// and postgresql:// only)",
                scheme
            ));
        }
    };

    let mut schema = schema;
    let preserved = preserve_owner_declarations("schema.qail", &mut schema)?;

    // Always output .qail format now
    let qail = with_lossy_header(&to_qail_string(&schema), &lossy);
    // Consumers parse this file at startup; never write one they would reject.
    qail_core::migrate::parse_qail(&qail)
        .map_err(|e| anyhow!("Pulled schema does not reparse, schema.qail left unchanged: {e}"))?;
    write_atomically("schema.qail", &qail)?;
    if !lossy.is_empty() {
        eprintln!(
            "{} {} database detail(s) could not be represented in schema.qail:",
            "⚠".yellow(),
            lossy.len()
        );
        for note in &lossy {
            eprintln!("    {note}");
        }
        eprintln!(
            "    {}",
            "These stay in the database but will NOT be recreated from schema.qail (listed in its header)."
                .dimmed()
        );
    }
    println!("{}", "✓ Schema synced to schema.qail".green().bold());
    println!("  Tables: {}", schema.tables.len());
    if !preserved.kept.is_empty() {
        println!(
            "  Owner declarations preserved: {}",
            preserved.kept.join(", ")
        );
    }
    for (table, column) in &preserved.dropped {
        println!(
            "{} owner declaration '{}' on table '{}' dropped — the column no longer exists in the database",
            "⚠".yellow(),
            column,
            table
        );
    }

    Ok(())
}

/// Record what the pull could not represent at the top of the file, so the
/// loss travels with the schema instead of only scrolling past on stderr.
pub(crate) fn with_lossy_header(qail: &str, lossy: &[String]) -> String {
    if lossy.is_empty() {
        return qail.to_string();
    }
    let mut out =
        String::from("# LOSSY PULL: not represented below, not recreated from this file:\n");
    for note in lossy {
        out.push_str("#   - ");
        out.push_str(&note.replace(['\r', '\n'], " "));
        out.push('\n');
    }
    out.push('\n');
    out.push_str(qail);
    out
}

/// Write via a uniquely-created sibling temp file + rename so a crash or
/// disk-full mid-write never leaves a truncated `schema.qail` behind, and two
/// concurrent pulls never share a temp file (each `create_new`s its own; the
/// last rename wins whole, never a blend). The existing file's permissions
/// are carried over so replacement does not change its mode.
fn write_atomically(path: &str, content: &str) -> Result<()> {
    use std::io::Write as _;

    let target = std::path::Path::new(path);
    let file_name = target
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| anyhow!("Invalid schema path: {}", path))?;
    let existing_perms = std::fs::metadata(target).ok().map(|m| m.permissions());

    let mut tmp = None;
    let mut file = None;
    for attempt in 0..64u32 {
        let candidate = target.with_file_name(format!(
            ".{}.{}.{}.tmp",
            file_name,
            std::process::id(),
            attempt
        ));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(f) => {
                tmp = Some(candidate);
                file = Some(f);
                break;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => {
                return Err(anyhow!(
                    "Failed to create temp file {}: {}",
                    candidate.display(),
                    e
                ));
            }
        }
    }
    let (tmp, mut file) = match (tmp, file) {
        (Some(t), Some(f)) => (t, f),
        _ => {
            return Err(anyhow!(
                "Could not create a unique temp file beside {}",
                path
            ));
        }
    };

    let written = file
        .write_all(content.as_bytes())
        .and_then(|_| file.sync_all())
        .and_then(|_| match &existing_perms {
            Some(perms) => std::fs::set_permissions(&tmp, perms.clone()),
            None => Ok(()),
        });
    drop(file);
    if let Err(e) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(anyhow!("Failed to write {}: {}", tmp.display(), e));
    }
    if let Err(e) = std::fs::rename(&tmp, target) {
        let _ = std::fs::remove_file(&tmp);
        return Err(anyhow!("Failed to replace {}: {}", path, e));
    }
    Ok(())
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct PreservedOwners {
    /// `table.column` declarations carried forward.
    pub(crate) kept: Vec<String>,
    /// `(table, column)` declarations that could not be carried forward.
    pub(crate) dropped: Vec<(String, String)>,
}

/// `owner <column>` is application metadata with no DDL footprint, so
/// PostgreSQL introspection cannot recover it. A pull that overwrote
/// `schema.qail` without this step would silently demote every owner-scoped
/// table to an unscoped `.with_rls()` no-op. Carry the declarations forward
/// from the existing file whenever the table and column still exist.
pub(crate) fn preserve_owner_declarations(
    existing_path: &str,
    pulled: &mut Schema,
) -> Result<PreservedOwners> {
    // Only a genuinely absent file means "nothing to preserve". Any other
    // failure (permissions, invalid UTF-8, I/O) means we cannot inspect what
    // we are about to overwrite — refuse rather than silently drop metadata.
    let existing = match std::fs::read_to_string(existing_path) {
        Ok(content) => content,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(PreservedOwners::default());
        }
        Err(e) => {
            return Err(anyhow!(
                "Refusing to overwrite {}: cannot read it ({}) so owner declarations cannot be preserved",
                existing_path,
                e
            ));
        }
    };
    let existing = match qail_core::migrate::parse_qail(&existing) {
        Ok(schema) => schema,
        Err(e) => {
            return Err(anyhow!(
                "Refusing to overwrite {}: it does not parse ({}) so owner declarations cannot be preserved",
                existing_path,
                e
            ));
        }
    };
    Ok(merge_owner_declarations(&existing, pulled))
}

pub(crate) fn merge_owner_declarations(existing: &Schema, pulled: &mut Schema) -> PreservedOwners {
    let mut out = PreservedOwners::default();
    let mut names: Vec<&String> = existing.tables.keys().collect();
    names.sort();
    for name in names {
        let Some(column) = existing.tables[name].owner_column.as_deref() else {
            continue;
        };
        match pulled.tables.get_mut(name) {
            Some(table) if table.columns.iter().any(|c| c.name == column) => {
                table.owner_column = Some(column.to_string());
                out.kept.push(format!("{name}.{column}"));
            }
            _ => out.dropped.push((name.clone(), column.to_string())),
        }
    }
    out
}

async fn inspect_postgres(url: &str) -> Result<(Schema, Vec<String>)> {
    let (host, port, user, password, database) = parse_pg_url(url)?;

    let mut driver = if let Some(pwd) = password {
        PgDriver::connect_with_password(&host, port, &user, &database, &pwd)
            .await
            .map_err(|e| anyhow!("Failed to connect: {}", e))?
    } else {
        PgDriver::connect(&host, port, &user, &database)
            .await
            .map_err(|e| anyhow!("Failed to connect: {}", e))?
    };

    // Resolve public namespace OID once; OID columns cannot be filtered with subquery text.
    let public_ns_cmd = Qail::get("pg_catalog.pg_namespace")
        .columns(["oid"])
        .filter("nspname", Operator::Eq, "public");
    let public_ns_rows = driver
        .fetch_all(&public_ns_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query public namespace OID: {}", e))?;
    let public_namespace_oid = public_ns_rows
        .first()
        .map(|r| r.text(0))
        .ok_or_else(|| anyhow!("Public schema not found in pg_namespace"))?;
    let version_num = server_version_num(&mut driver).await?;
    let nulls_not_distinct_indexes =
        fetch_nulls_not_distinct_indexes(&mut driver, &public_namespace_oid, version_num).await?;

    // Pull reads one schema. Objects elsewhere are reported, and references
    // that would bind to a different (same-named) public object refuse.
    let mut lossy: Vec<String> = Vec::new();
    let leaving_fks =
        crate::pull_catalog::foreign_keys_leaving_namespace(&mut driver, &public_namespace_oid)
            .await?;
    if !leaving_fks.is_empty() {
        return Err(anyhow!(
            "Pull reads the public schema only, but these foreign keys reference tables in other schemas: {}. \
             schema.qail cannot qualify them; refusing to write a file that would point them at public tables.",
            leaving_fks.join(", ")
        ));
    }
    lossy.extend(
        crate::pull_catalog::schemas_outside_pull(&mut driver, &public_namespace_oid).await?,
    );
    let column_catalog =
        crate::pull_catalog::fetch_column_catalog(&mut driver, &public_namespace_oid).await?;
    let sequence_catalog =
        crate::pull_catalog::fetch_sequence_catalog(&mut driver, &public_namespace_oid).await?;

    // ── 0. Enums (must be before columns to resolve enum column types) ──
    let enum_cmd = Qail::get("pg_catalog.pg_type")
        .columns(["typname", "oid"])
        .filter("typtype", Operator::Eq, "e") // 'e' = enum type
        .filter("typnamespace", Operator::Eq, public_namespace_oid.clone())
        .order_by("typname", qail_core::ast::SortOrder::Asc);

    let enum_rows = driver
        .fetch_all(&enum_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query enum types: {}", e))?;

    let mut enum_types: Vec<qail_core::migrate::EnumType> = Vec::new();
    let mut enum_names: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    for row in &enum_rows {
        let type_name = row.text(0);
        let oid = row.text(1);

        // Logical enum order is enumsortorder (labels added BEFORE/AFTER an
        // existing one get fractional positions), not OID or physical order.
        let values_cmd = Qail::get("pg_catalog.pg_enum")
            .columns(["enumlabel"])
            .filter("enumtypid", Operator::Eq, oid.clone())
            .order_by("enumsortorder", qail_core::ast::SortOrder::Asc);

        let val_rows = driver
            .fetch_all(&values_cmd)
            .await
            .map_err(|e| anyhow!("Failed to query enum values for {}: {}", type_name, e))?;

        let values: Vec<String> = val_rows.iter().map(|r| r.text(0)).collect();
        enum_names.insert(type_name.clone(), values.clone());
        enum_types.push(qail_core::migrate::EnumType {
            name: type_name,
            values,
        });
    }

    // ── 0b. Base Tables (exclude views/materialized views) ──────────────
    let base_tables_cmd = Qail::get("information_schema.tables")
        .columns(["table_name", "table_type"])
        .filter("table_schema", Operator::Eq, "public");
    let base_table_rows = driver
        .fetch_all(&base_tables_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query table list: {}", e))?;
    let mut base_tables: std::collections::HashSet<String> = std::collections::HashSet::new();
    for row in base_table_rows {
        let table_name = row.text(0);
        let table_type = row.text(1);
        if table_type.eq_ignore_ascii_case("BASE TABLE") && !is_internal_qail_relation(&table_name)
        {
            base_tables.insert(table_name);
        }
    }

    let attnum_cmd = Qail::get("pg_catalog.pg_attribute")
        .table_alias("a")
        .join(
            JoinKind::Inner,
            "pg_catalog.pg_class c",
            "c.oid",
            "a.attrelid",
        )
        .columns(["c.relname", "a.attnum", "a.attname"])
        .filter("c.relnamespace", Operator::Eq, public_namespace_oid.clone())
        .filter("a.attnum", Operator::Gt, 0)
        .filter("a.attisdropped", Operator::Eq, false);
    let attnum_rows = driver
        .fetch_all(&attnum_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query attribute ordinals: {}", e))?;
    let mut attnum_columns = std::collections::HashMap::<(String, i32), String>::new();
    for row in attnum_rows {
        let table = row.text(0);
        if !base_tables.contains(&table) {
            continue;
        }
        let attnum = parse_required_i32(row.get_string(1), "pg_attribute.attnum")?;
        let column = row.text(2);
        attnum_columns.insert((table, attnum), column);
    }

    // ── 0b. PostgreSQL 18 temporal keys (pg_constraint.conperiod) ───────
    let IntrospectedTemporalConstraints {
        keys: mut temporal_keys,
        key_names: temporal_key_names,
        foreign_keys: temporal_fks,
    } = introspect_temporal_constraints(
        &mut driver,
        &public_namespace_oid,
        &base_tables,
        &attnum_columns,
    )
    .await?;

    // CHECK/FK validation and enforcement state, MATCH mode, ON DELETE column
    // subsets, and EXCLUDE constraints are not in information_schema.
    let constraint_catalog = fetch_constraint_catalog(
        &mut driver,
        &public_namespace_oid,
        version_num,
        &base_tables,
        &attnum_columns,
    )
    .await?;

    // ── 1. Columns + Defaults (AST-native) ──────────────────────────────
    let columns_cmd = Qail::get("information_schema.columns")
        .columns([
            "table_name",
            "column_name",
            "udt_name",
            "data_type",
            "character_maximum_length",
            "numeric_precision",
            "numeric_scale",
            "is_nullable",
            "column_default",
            "is_identity",
            "identity_generation",
            "is_generated",
            "generation_expression",
            "ordinal_position",
        ])
        .filter("table_schema", Operator::Eq, "public")
        // Without ORDER BY the view returns heap order, which changes after
        // a re-create; pull must emit columns in table order.
        .order_asc("table_name")
        .order_asc("ordinal_position");

    let rows = driver
        .fetch_all(&columns_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query columns: {}", e))?;

    // Column order is CREATE TABLE order; the view returns rows unordered.
    let mut ordered_columns: std::collections::HashMap<String, Vec<(i32, Column)>> =
        std::collections::HashMap::new();

    // A nextval default is a `serial` only when it uses the exact sequence
    // serial would create for that column; any other sequence is pulled as a
    // sequence plus an explicit default so its settings and name survive.
    let mut plain_serial_sequences: std::collections::HashMap<String, (String, String)> =
        std::collections::HashMap::new();
    let mut identity_options: std::collections::HashMap<
        (String, String),
        qail_core::ast::IdentityOptions,
    > = std::collections::HashMap::new();
    for seq in &sequence_catalog {
        let Some((table, column)) = &seq.owner else {
            continue;
        };
        if seq.identity {
            identity_options.insert((table.clone(), column.clone()), seq.non_default_options());
            continue;
        }
        let column_type = column_catalog
            .get(&(table.clone(), column.clone()))
            .map(|c| c.formatted_type.as_str())
            .unwrap_or_default();
        if seq.is_plain_serial_for(column_type) {
            plain_serial_sequences.insert(seq.name.clone(), (table.clone(), column.clone()));
        }
    }
    let mut foreign_type_columns = Vec::new();

    for row in rows {
        let table_name = row.text(0);
        if !base_tables.contains(&table_name) {
            continue;
        }
        let col_name = row.text(1);
        let udt_name = row.text(2);
        let data_type = row.text(3);
        let char_max_len = row.get_string(4);
        let numeric_precision = row.get_string(5);
        let numeric_scale = row.get_string(6);
        let is_nullable_str = row.text(7);
        let is_nullable = is_nullable_str == "YES";
        let column_default_raw = row.get_string(8);
        let is_identity = row.get_string(9).is_some_and(|s| s == "YES");
        let identity_generation = row.get_string(10);
        let is_generated = row.get_string(11);
        let generation_expression = row.get_string(12);

        let catalog = column_catalog
            .get(&(table_name.clone(), col_name.clone()))
            .ok_or_else(|| {
                anyhow!(
                    "Column {}.{} is missing from pg_attribute",
                    table_name,
                    col_name
                )
            })?;
        if let Some(foreign) = &catalog.foreign_type {
            foreign_type_columns.push(format!("{}.{} ({})", table_name, col_name, foreign));
        }
        let is_serial_default = column_default_raw
            .as_deref()
            .and_then(crate::pull_catalog::nextval_sequence_name)
            .and_then(|seq| plain_serial_sequences.get(&seq))
            .is_some_and(|(table, column)| *table == table_name && *column == col_name);
        let mapped_type = map_pg_column_type(
            &udt_name,
            &data_type,
            char_max_len.as_deref(),
            numeric_precision.as_deref(),
            numeric_scale.as_deref(),
            is_serial_default,
            &enum_names,
        );
        let (col_type, exact) =
            crate::pull_catalog::exact_column_type(mapped_type, &catalog.formatted_type);
        if !exact {
            lossy.push(format!(
                "column {}.{}: declared type {} is pulled as {}",
                table_name,
                col_name,
                catalog.formatted_type,
                col_type.to_pg_type()
            ));
        }

        let mut col = Column::new(&col_name, col_type);
        col.nullable = is_nullable;
        col.generated = introspected_column_generation(
            is_identity,
            identity_generation.as_deref(),
            is_generated.as_deref(),
            generation_expression.as_deref(),
            &catalog.attgenerated,
        )
        .map_err(|e| anyhow!("{}.{}: {}", table_name, col_name, e))?;
        if is_identity
            && let Some(options) = identity_options.get(&(table_name.clone(), col_name.clone()))
        {
            col.identity_options = options.clone();
        }
        if let Some(collation) = &catalog.collation {
            if catalog.custom_collation {
                lossy.push(format!(
                    "column {}.{}: collation \"{}\" is not built in; schema.qail does not create it",
                    table_name, col_name, collation
                ));
            }
            col.collation = Some(collation.clone());
        }

        // Parse default value (skip nextval sequences — those are serial types)
        if let Some(ref default_str) = column_default_raw {
            let d = default_str.trim();
            if !d.is_empty() {
                // For serial/bigserial we intentionally omit explicit nextval()
                // because type already implies sequence-backed default.
                if col.generated.is_none()
                    && !(d.starts_with("nextval(")
                        && matches!(
                            col.data_type,
                            qail_core::migrate::ColumnType::Serial
                                | qail_core::migrate::ColumnType::BigSerial
                        ))
                {
                    // Keep default expression as-is to preserve casts/functions.
                    col.default = Some(d.to_string());
                }
            }
        }

        let ordinal = parse_required_i32(
            row.get_string(13),
            "information_schema.columns.ordinal_position",
        )?;
        ordered_columns
            .entry(table_name)
            .or_default()
            .push((ordinal, col));
    }
    let mut tables: std::collections::HashMap<String, Vec<Column>> = ordered_columns
        .into_iter()
        .map(|(table, mut columns)| {
            columns.sort_by_key(|(ordinal, _)| *ordinal);
            (table, columns.into_iter().map(|(_, col)| col).collect())
        })
        .collect();
    if !foreign_type_columns.is_empty() {
        return Err(anyhow!(
            "Pull reads the public schema only, but these columns use types from other schemas: {}. \
             schema.qail cannot qualify them; refusing to write a file that would bind them to other types.",
            foreign_type_columns.join(", ")
        ));
    }

    // ── 2. Primary Keys (AST-native) ────────────────────────────────────
    let pk_cmd = Qail::get("information_schema.table_constraints")
        .columns(["table_name", "constraint_name", "constraint_type"])
        .filter("table_schema", Operator::Eq, "public")
        .filter("constraint_type", Operator::Eq, "PRIMARY KEY");

    let pk_rows = driver
        .fetch_all(&pk_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query primary keys: {}", e))?;

    let pk_constraint_names: std::collections::HashSet<String> = pk_rows
        .iter()
        .map(|r| r.text(1)) // constraint_name
        .filter(|name| !temporal_key_names.contains(name))
        .collect();

    // ── 3. Key Column Usage (for PK + Unique + FK) (AST-native) ─────────
    let kcu_cmd = Qail::get("information_schema.key_column_usage")
        .columns([
            "table_name",
            "column_name",
            "constraint_name",
            "ordinal_position",
        ])
        .filter("table_schema", Operator::Eq, "public");

    let kcu_rows = driver
        .fetch_all(&kcu_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query key columns: {}", e))?;

    let mut pk_columns: std::collections::HashSet<(String, String)> =
        std::collections::HashSet::new();
    // Track constraint → columns for uniqueness and FK detection
    let mut constraint_columns: std::collections::HashMap<String, Vec<IntrospectedKeyColumn>> =
        std::collections::HashMap::new();
    let mut qualified_constraint_columns: std::collections::HashMap<
        IntrospectedConstraintIdentity,
        Vec<IntrospectedKeyColumn>,
    > = std::collections::HashMap::new();
    for row in &kcu_rows {
        let table = row.text(0);
        let column = row.text(1);
        let constraint = row.text(2);
        let ordinal_position = parse_required_i32(
            row.get_string(3),
            "information_schema.key_column_usage.ordinal_position",
        )?;

        if pk_constraint_names.contains(&constraint) {
            pk_columns.insert((table.clone(), column.clone()));
        }
        constraint_columns
            .entry(constraint.clone())
            .or_default()
            .push(IntrospectedKeyColumn::new(
                table.clone(),
                column.clone(),
                ordinal_position,
            ));
        qualified_constraint_columns
            .entry(IntrospectedConstraintIdentity::new(
                table.clone(),
                constraint,
            ))
            .or_default()
            .push(IntrospectedKeyColumn::new(table, column, ordinal_position));
    }
    sort_introspected_key_columns(&mut constraint_columns);
    sort_qualified_introspected_key_columns(&mut qualified_constraint_columns);

    // Mark primary key columns
    for (table_name, columns) in tables.iter_mut() {
        for col in columns.iter_mut() {
            if pk_columns.contains(&(table_name.clone(), col.name.clone())) {
                col.primary_key = true;
            }
        }
    }

    // ── 4. Unique Constraints (AST-native) ──────────────────────────────
    let unique_cmd = Qail::get("information_schema.table_constraints")
        .columns(["constraint_name", "table_name"])
        .filter("table_schema", Operator::Eq, "public")
        .filter("constraint_type", Operator::Eq, "UNIQUE");

    let unique_rows = driver
        .fetch_all(&unique_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query unique constraints: {}", e))?;

    let mut unique_columns: std::collections::HashSet<(String, String)> =
        std::collections::HashSet::new();
    let mut unique_constraint_indexes = Vec::new();
    for row in unique_rows {
        let constraint_name = row.text(0);
        let table_name = row.text(1);
        if !base_tables.contains(&table_name) || temporal_key_names.contains(&constraint_name) {
            continue;
        }
        // Look up which columns this constraint covers
        if let Some(cols) = constraint_columns.get(&constraint_name)
            && let Some(unique) =
                resolve_introspected_unique_constraint(&constraint_name, &table_name, cols)
        {
            // A unique constraint's backing index carries its name.
            let unique = unique_constraint_with_nulls_not_distinct(
                &constraint_name,
                unique,
                nulls_not_distinct_indexes.contains(&constraint_name),
            );
            match unique {
                IntrospectedUniqueConstraint::Single { table, column } => {
                    unique_columns.insert((table, column));
                }
                IntrospectedUniqueConstraint::Multi(index) => {
                    unique_constraint_indexes.push(*index)
                }
            }
        }
    }

    for (table_name, columns) in tables.iter_mut() {
        for col in columns.iter_mut() {
            if unique_columns.contains(&(table_name.clone(), col.name.clone())) {
                col.unique = true;
            }
        }
    }

    // ── 4b. CHECK Constraints (AST-native) ──────────────────────────────
    let check_cmd = Qail::get("information_schema.check_constraints")
        .columns(["constraint_name", "check_clause"])
        .filter("constraint_schema", Operator::Eq, "public");

    let check_rows = driver
        .fetch_all(&check_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query check constraints: {}", e))?;

    let check_table_cmd = Qail::get("information_schema.table_constraints")
        .columns(["constraint_name", "table_name"])
        .filter("table_schema", Operator::Eq, "public")
        .filter("constraint_type", Operator::Eq, "CHECK");
    let check_table_rows = driver
        .fetch_all(&check_table_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query check constraint table mapping: {}", e))?;
    let mut check_table_map: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    for row in check_table_rows {
        check_table_map.insert(row.text(0), row.text(1));
    }

    // Get constraint-to-column mapping
    let ccu_cmd = Qail::get("information_schema.constraint_column_usage")
        .columns(["table_name", "column_name", "constraint_name"])
        .filter("table_schema", Operator::Eq, "public");

    let ccu_rows = driver
        .fetch_all(&ccu_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query constraint column usage: {}", e))?;

    let mut check_column_map: std::collections::HashMap<String, (String, String)> =
        std::collections::HashMap::new();
    for row in &ccu_rows {
        let table = row.text(0);
        let column = row.text(1);
        let constraint = row.text(2);
        check_column_map.insert(constraint, (table, column));
    }

    // information_schema lists every NOT NULL column as a CHECK as well. Only
    // pg_constraint tells one from a real `CHECK (x IS NOT NULL)`.
    let check_names: std::collections::HashSet<&str> = constraint_catalog
        .check_states
        .keys()
        .map(|(_, name)| name.as_str())
        .collect();

    for row in &check_rows {
        let constraint_name = row.text(0);
        let check_clause = row.text(1);

        if !check_names.contains(constraint_name.as_str()) {
            continue;
        }

        let mut applied = false;
        if let Some((table_name, col_name)) = check_column_map.get(&constraint_name)
            && let Some(columns) = tables.get_mut(table_name.as_str())
            && let Some(expr) = parse_check_expr(&check_clause, col_name)
        {
            for col in columns.iter_mut() {
                if col.name == *col_name {
                    push_column_check(
                        col,
                        qail_core::migrate::CheckConstraint::new(
                            expr.clone(),
                            Some(constraint_name.clone()),
                        ),
                    );
                    applied = true;
                }
            }
        }

        if !applied
            && let Some(table_name) = check_table_map.get(&constraint_name)
            && let Some(columns) = tables.get_mut(table_name.as_str())
            && let Some(col) = columns
                .iter_mut()
                .find(|c| !column_has_check_name(c, &constraint_name))
        {
            push_column_check(
                col,
                qail_core::migrate::CheckConstraint::new(
                    qail_core::migrate::schema::CheckExpr::Sql(check_clause),
                    Some(constraint_name.clone()),
                ),
            );
        }
    }

    apply_check_states(tables.iter_mut(), &constraint_catalog.check_states);

    // Get FK constraint names and referenced constraints. Actions come from
    // pg_constraint below because this view is keyed by bare constraint name.
    let fk_ref_cmd = Qail::get("information_schema.referential_constraints")
        .columns(["constraint_name", "unique_constraint_name"])
        .filter("constraint_schema", Operator::Eq, "public");

    let fk_ref_rows = driver
        .fetch_all(&fk_ref_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query foreign key refs: {}", e))?;

    // Map bare FK constraint name → candidate referenced constraints. PostgreSQL
    // allows duplicate FK names on different tables, so source table identity is
    // added from pg_constraint before resolving.
    let mut fk_ref_candidates: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    for row in fk_ref_rows {
        let fk_constraint = row.text(0);
        if let Some(unique_constraint) = row.get_string(1).filter(|value| !value.trim().is_empty())
        {
            fk_ref_candidates
                .entry(fk_constraint)
                .or_default()
                .push(unique_constraint);
        }
    }
    // ── 5b. Qualified FK source/reference tables + deferrability ─────────
    let fk_catalog_cmd = Qail::get("pg_catalog.pg_constraint")
        .table_alias("con")
        .join(
            JoinKind::Inner,
            "pg_catalog.pg_class src",
            "src.oid",
            "con.conrelid",
        )
        .join(
            JoinKind::Inner,
            "pg_catalog.pg_class ref",
            "ref.oid",
            "con.confrelid",
        )
        .columns([
            "con.conname",
            "src.relname",
            "ref.relname",
            "con.condeferrable",
            "con.condeferred",
            "con.confdeltype",
            "con.confupdtype",
            "con.conkey",
            "con.confkey",
        ])
        .filter("con.contype", Operator::Eq, "f")
        .filter(
            "con.connamespace",
            Operator::Eq,
            public_namespace_oid.clone(),
        );

    let fk_catalog_rows = driver
        .fetch_all(&fk_catalog_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query FK constraint metadata: {}", e))?;

    let mut fk_references = Vec::new();
    let mut table_multi_column_fks: std::collections::HashMap<String, Vec<MultiColumnForeignKey>> =
        std::collections::HashMap::new();
    for row in fk_catalog_rows {
        let constraint_name = row.text(0);
        let source_table = row.text(1);
        let ref_table = row.text(2);
        if !base_tables.contains(&source_table) {
            continue;
        }
        let condeferrable = row.text(3) == "t";
        let condeferred = row.text(4) == "t";
        let on_delete = parse_pg_constraint_fk_action(&row.text(5));
        let on_update = parse_pg_constraint_fk_action(&row.text(6));
        let source_attnums = parse_pg_attnum_array(&row.text(7), "pg_constraint.conkey")?;
        let ref_attnums = parse_pg_attnum_array(&row.text(8), "pg_constraint.confkey")?;
        let status = if condeferred {
            qail_core::migrate::schema::Deferrable::InitiallyDeferred
        } else if condeferrable {
            qail_core::migrate::schema::Deferrable::Deferrable
        } else {
            qail_core::migrate::schema::Deferrable::NotDeferrable
        };

        if let Some(candidates) = fk_ref_candidates.get(&constraint_name)
            && let Some(ref_constraint) = candidates.iter().find(|ref_constraint| {
                qualified_constraint_columns.contains_key(&IntrospectedConstraintIdentity::new(
                    ref_table.clone(),
                    (*ref_constraint).clone(),
                ))
            })
        {
            fk_references.push(IntrospectedForeignKeyReference {
                constraint: IntrospectedConstraintIdentity::new(source_table, constraint_name),
                referenced_constraint: IntrospectedConstraintIdentity::new(
                    ref_table,
                    ref_constraint.clone(),
                ),
                on_delete,
                on_update,
                deferrable: status,
            });
            continue;
        }

        let source_cols = source_attnums
            .iter()
            .enumerate()
            .filter_map(|(idx, attnum)| {
                attnum_columns
                    .get(&(source_table.clone(), *attnum))
                    .map(|column| {
                        IntrospectedKeyColumn::new(source_table.clone(), column.clone(), idx as i32)
                    })
            })
            .collect::<Vec<_>>();
        let ref_cols = ref_attnums
            .iter()
            .enumerate()
            .filter_map(|(idx, attnum)| {
                attnum_columns
                    .get(&(ref_table.clone(), *attnum))
                    .map(|column| {
                        IntrospectedKeyColumn::new(ref_table.clone(), column.clone(), idx as i32)
                    })
            })
            .collect::<Vec<_>>();
        if let Some(resolved) = resolve_introspected_foreign_key(
            &constraint_name,
            &source_cols,
            &ref_cols,
            &on_delete,
            &on_update,
            status,
        ) {
            let resolved = resolved.with_options(
                constraint_catalog
                    .fk_options
                    .get(&(source_table, constraint_name.clone())),
            );
            match resolved {
                IntrospectedForeignKey::Single {
                    table,
                    column,
                    foreign_key,
                } => {
                    if let Some(columns) = tables.get_mut(&table)
                        && let Some(col) = columns.iter_mut().find(|col| col.name == column)
                    {
                        col.foreign_key = Some(foreign_key);
                    }
                }
                IntrospectedForeignKey::Multi { table, foreign_key } => {
                    table_multi_column_fks
                        .entry(table)
                        .or_default()
                        .push(foreign_key);
                }
            }
        }
    }

    // Resolve FK source column → referenced table.column with actions
    for fk_reference in &fk_references {
        let options = constraint_catalog.fk_options.get(&(
            fk_reference.constraint.table.clone(),
            fk_reference.constraint.name.clone(),
        ));
        match resolve_qualified_introspected_foreign_key(
            fk_reference,
            &qualified_constraint_columns,
        )
        .map(|resolved| resolved.with_options(options))
        {
            Some(IntrospectedForeignKey::Single {
                table,
                column,
                foreign_key,
            }) => {
                if let Some(columns) = tables.get_mut(table.as_str()) {
                    for col in columns.iter_mut() {
                        if col.name == column {
                            col.foreign_key = Some(foreign_key.clone());
                        }
                    }
                }
            }
            Some(IntrospectedForeignKey::Multi { table, foreign_key }) => {
                table_multi_column_fks
                    .entry(table)
                    .or_default()
                    .push(foreign_key);
            }
            None => {}
        }
    }

    for (table, constraint_name) in &temporal_fks {
        mark_period_foreign_key(
            table_multi_column_fks.get_mut(table).map(Vec::as_mut_slice),
            table,
            constraint_name,
        )?;
    }

    // ── 6. RLS Status (AST-native) ──────────────────────────────────────
    let rls_cmd = public_rls_status_cmd(public_namespace_oid.clone());

    let rls_rows = driver
        .fetch_all(&rls_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query RLS status: {}", e))?;

    let mut rls_map: std::collections::HashMap<String, (bool, bool)> =
        std::collections::HashMap::new();
    for row in rls_rows {
        let table_name = row.text(0);
        let enable_rls = row.text(1) == "t";
        let force_rls = row.text(2) == "t";
        if enable_rls || force_rls {
            rls_map.insert(table_name, (enable_rls, force_rls));
        }
    }

    // ── 6b. Partitioning / inheritance (not modelled → explicit markers) ──
    let hierarchy_rows = driver
        .fetch_all(&table_hierarchy_cmd(public_namespace_oid.clone()))
        .await
        .map_err(|e| anyhow!("Failed to query table partitioning/inheritance: {}", e))?;
    let mut hierarchy_markers = Vec::new();
    for row in hierarchy_rows {
        let table = row.text(0);
        if !base_tables.contains(&table) {
            continue;
        }
        let parent = row.get_string(3).filter(|s| !s.is_empty());
        let partition_key = row.get_string(4).filter(|s| !s.is_empty());
        let partition_bound = row.get_string(5).filter(|s| !s.is_empty());
        if let Some(marker) = table_hierarchy_marker(
            &table,
            &row.text(1),
            row.text(2) == "t",
            parent.as_deref(),
            partition_key.as_deref(),
            partition_bound.as_deref(),
        ) {
            hierarchy_markers.push(marker);
        }
    }
    hierarchy_markers.dedup();

    // ── 7. Indexes (AST-native) ─────────────────────────────────────────
    let idx_cmd = Qail::get("pg_indexes")
        .columns(["indexname", "tablename", "indexdef", "tablespace"])
        .filter("schemaname", Operator::Eq, "public")
        .order_by("tablename", qail_core::ast::SortOrder::Asc)
        .order_by("indexname", qail_core::ast::SortOrder::Asc);

    let index_rows = driver
        .fetch_all(&idx_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query indexes: {}", e))?;
    let index_storage_params =
        crate::pull_catalog::fetch_index_storage_params(&mut driver, &public_namespace_oid).await?;

    // Index OID -> name map (public schema)
    let idx_class_cmd = Qail::get("pg_catalog.pg_class")
        .columns(["oid", "relname"])
        .filter("relkind", Operator::Eq, "i")
        .filter("relnamespace", Operator::Eq, public_namespace_oid.clone());
    let idx_class_rows = driver
        .fetch_all(&idx_class_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query index class metadata: {}", e))?;
    let mut index_oid_to_name: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    for row in idx_class_rows {
        index_oid_to_name.insert(row.text(0), row.text(1));
    }

    // Constraint-backed index names (PK/UNIQUE/EXCLUSION) should not be
    // re-emitted as plain indexes; those are represented by constraints.
    let conidx_cmd = Qail::get("pg_catalog.pg_constraint")
        .columns(["conindid", "contype"])
        .filter("connamespace", Operator::Eq, public_namespace_oid.clone());
    let conidx_rows = driver
        .fetch_all(&conidx_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query constraint index metadata: {}", e))?;
    let mut constraint_index_names: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    for row in conidx_rows {
        let conindid = row.text(0);
        let contype = row.text(1);
        if matches!(contype.as_str(), "p" | "u" | "x")
            && conindid != "0"
            && let Some(name) = index_oid_to_name.get(&conindid)
        {
            constraint_index_names.insert(name.clone());
        }
    }

    // ── 9. Extensions (AST-native) ──────────────────────────────────────
    let ext_cmd = Qail::get("pg_catalog.pg_extension").columns(["extname", "extversion"]);

    let ext_rows = driver
        .fetch_all(&ext_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query extensions: {}", e))?;

    let mut extensions: Vec<qail_core::migrate::Extension> = Vec::new();
    for row in ext_rows {
        let name = row.text(0);
        // Skip built-in plpgsql extension
        if name == "plpgsql" {
            continue;
        }
        let version = row.get_string(1);
        extensions.push(qail_core::migrate::Extension {
            name,
            schema: None,
            version,
        });
    }

    // ── 10. Sequences (pg_sequence + OWNED BY / identity dependencies) ──
    // Identity sequences belong to their column (identity options); a plain
    // serial sequence is recreated by the `serial` type. Every other sequence
    // is emitted with its settings and ownership.
    let mut sequences: Vec<qail_core::migrate::Sequence> = Vec::new();
    for seq in &sequence_catalog {
        if is_internal_qail_relation(&seq.name)
            || seq.identity
            || plain_serial_sequences.contains_key(&seq.name)
        {
            continue;
        }
        let owned_by = match (&seq.owner, &seq.foreign_owner) {
            (Some((table, column)), _) if base_tables.contains(table) => {
                Some(format!("{table}.{column}"))
            }
            (Some((table, column)), _) => {
                lossy.push(format!(
                    "sequence {}: OWNED BY {}.{} (table not pulled) is not represented",
                    seq.name, table, column
                ));
                None
            }
            (None, Some(foreign)) => {
                lossy.push(format!(
                    "sequence {}: OWNED BY {} (other schema) is not represented",
                    seq.name, foreign
                ));
                None
            }
            (None, None) => None,
        };
        sequences.push(qail_core::migrate::Sequence {
            name: seq.name.clone(),
            data_type: (seq.type_name != "bigint").then(|| seq.type_name.to_string()),
            start: Some(seq.start),
            increment: Some(seq.increment),
            min_value: Some(seq.min_value),
            max_value: Some(seq.max_value),
            cache: (seq.cache != 1).then_some(seq.cache),
            cycle: seq.cycle,
            owned_by,
        });
    }

    // ── 10b. Grants (AST-native) ─────────────────────────────────────────
    //
    // Privileges were previously not introspected at all, which made
    // `schema.qail` silent about who can read what. A relation created without
    // a grant to the application role therefore looked perfectly healthy in the
    // schema and failed only in production, at runtime, as
    // `[42501] permission denied` — with nothing in the schema to diff against.
    //
    // Only non-owner entries are emitted: the owner's ACL is implied by
    // ownership and Postgres recreates it, so recording it would add a line per
    // relation that says nothing.
    let acl_cmd = Qail::get("pg_catalog.pg_class")
        .columns(["relname", "relacl", "relkind", "relowner"])
        .filter("relnamespace", Operator::Eq, public_namespace_oid.clone())
        .filter(
            "relkind",
            Operator::In,
            Value::Array(vec![
                Value::String("r".into()),
                Value::String("v".into()),
                Value::String("m".into()),
                Value::String("S".into()),
            ]),
        );
    let acl_rows = driver
        .fetch_all(&acl_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query relation privileges: {}", e))?;

    // relowner is an OID; resolve to role names so owner entries can be skipped.
    let role_cmd = Qail::get("pg_catalog.pg_roles").columns(["oid", "rolname"]);
    let role_rows = driver
        .fetch_all(&role_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query roles: {}", e))?;
    let role_by_oid: std::collections::HashMap<String, String> = role_rows
        .iter()
        .map(|row| (row.text(0), row.text(1)))
        .collect();

    let mut grants: Vec<Grant> = Vec::new();
    let mut acl_warnings: Vec<String> = Vec::new();
    for row in &acl_rows {
        let relname = row.text(0);
        let relacl = row.text(1);
        let relkind = row.text(2);
        let owner = role_by_oid.get(&row.text(3)).cloned().unwrap_or_default();

        for entry in parse_acl_array(&relacl) {
            let grantee = entry
                .grantee
                .clone()
                .unwrap_or_else(|| "public".to_string());
            if grantee == owner {
                continue;
            }
            let (privileges, unmodelled) = privileges_from_acl_letters(&entry.letters, &relkind);
            if !unmodelled.is_empty() {
                acl_warnings.push(format!(
                    "{relname}: {grantee} holds {} which schema.qail cannot express",
                    unmodelled
                        .iter()
                        .map(|c| match c {
                            'D' => "TRUNCATE",
                            'x' => "REFERENCES",
                            't' => "TRIGGER",
                            'm' => "MAINTAIN",
                            _ => "an unknown privilege",
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            if entry.has_grant_option {
                acl_warnings.push(format!(
                    "{relname}: {grantee} holds WITH GRANT OPTION, which schema.qail cannot express"
                ));
            }
            if !privileges.is_empty() {
                grants.push(Grant::new(privileges, &relname, grantee));
            }
        }
    }
    // Stable order so a pull produces a reviewable diff instead of churn.
    grants.sort_by(|a, b| {
        a.on_object
            .cmp(&b.on_object)
            .then_with(|| a.to_role.cmp(&b.to_role))
    });
    if !acl_warnings.is_empty() {
        eprintln!(
            "{} {} privilege detail(s) could not be represented in schema.qail:",
            "⚠".yellow(),
            acl_warnings.len()
        );
        for warning in &acl_warnings {
            eprintln!("    {warning}");
        }
        eprintln!(
            "    {}",
            "These stay in the database but will NOT be recreated from schema.qail.".dimmed()
        );
    }

    // ── 11. Views (AST-native) ───────────────────────────────────────────
    let view_cmd = Qail::get("pg_views")
        .columns(["viewname", "definition"])
        .filter("schemaname", Operator::Eq, "public");

    let view_rows = driver
        .fetch_all(&view_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query views: {}", e))?;

    // `pg_views` carries no storage options, so read them off pg_class.
    // Dropping security_invoker re-opens the owner-rights RLS bypass;
    // dropping security_barrier lets leaky caller functions see filtered rows;
    // dropping CHECK OPTION lets writes escape the view's WHERE clause.
    let view_opts_cmd = Qail::get("pg_catalog.pg_class")
        .columns(["relname", "reloptions", "oid", "relkind"])
        .filter(
            "relkind",
            Operator::In,
            Value::Array(vec![Value::String("v".into()), Value::String("m".into())]),
        )
        .filter("relnamespace", Operator::Eq, public_namespace_oid.clone());
    let view_opts_rows = driver
        .fetch_all(&view_opts_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query view options: {}", e))?;
    let mut view_options = std::collections::HashMap::new();
    // Creation (OID) order keeps a view after the views it selects from.
    let mut view_oids = std::collections::HashMap::new();
    for row in &view_opts_rows {
        let name = row.text(0);
        let oid = row.text(2).parse::<u64>().unwrap_or(u64::MAX);
        view_oids.insert(name.clone(), oid);
        if row.text(3) != "v" {
            continue;
        }
        let options = parse_view_reloptions(row.get_string(1).as_deref())
            .map_err(|e| anyhow!("View {}: {}", name, e))?;
        view_options.insert(name, options);
    }

    let mut views: Vec<ViewDef> = Vec::new();
    for row in view_rows {
        let name = row.text(0);
        let query = row.text(1).trim().trim_end_matches(';').to_string();
        let mut view = ViewDef::new(&name, query);
        if let Some(options) = view_options.get(&name) {
            view.security_invoker = options.security_invoker;
            view.security_barrier = options.security_barrier;
            view.check_option = options.check_option;
        }
        views.push(view);
    }

    // ── 12. Materialized Views (AST-native) ─────────────────────────────
    let matview_cmd = Qail::get("pg_matviews")
        .columns(["matviewname", "definition"])
        .filter("schemaname", Operator::Eq, "public");

    let matview_rows = driver
        .fetch_all(&matview_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query materialized views: {}", e))?;

    for row in matview_rows {
        let name = row.text(0);
        let query = row.text(1).trim().trim_end_matches(';').to_string();
        views.push(ViewDef::new(&name, query).materialized());
    }
    views.sort_by_key(|view| {
        (
            view_oids.get(&view.name).copied().unwrap_or(u64::MAX),
            view.name.clone(),
        )
    });

    // ── 13. Functions (AST-native) ────────────────────────────────────────
    // 13a: Function metadata from information_schema.routines
    let routine_cmd = Qail::get("information_schema.routines")
        .columns([
            "routine_name",
            "specific_name",
            "routine_definition",
            "external_language",
            "data_type",
        ])
        .filter("routine_schema", Operator::Eq, "public")
        .filter("routine_type", Operator::Eq, "FUNCTION");

    let routine_rows = driver
        .fetch_all(&routine_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query routines: {}", e))?;

    // 13b: Function parameters from information_schema.parameters
    let param_cmd = Qail::get("information_schema.parameters")
        .columns([
            "specific_name",
            "parameter_name",
            "udt_name",
            "parameter_mode",
            "ordinal_position",
            "parameter_default",
        ])
        .filter("specific_schema", Operator::Eq, "public");

    let param_rows = driver
        .fetch_all(&param_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query parameters: {}", e))?;

    // Build parameter map: specific_name → [(ordinal, "name type")]
    let mut param_map: std::collections::HashMap<String, Vec<(i32, String)>> =
        std::collections::HashMap::new();
    for row in param_rows {
        let specific = row.text(0);
        let pname = row.text(1);
        let ptype = row.text(2);
        let mode = row.text(3);
        let ordinal = parse_required_i32(
            row.get_string(4),
            "information_schema.parameters.ordinal_position",
        )?;
        let default = row.get_string(5);

        // Only include IN parameters (skip OUT/INOUT for now)
        if mode != "IN" {
            continue;
        }

        let mut arg_str = if pname.is_empty() {
            ptype
        } else {
            format!("{} {}", pname, ptype)
        };
        if let Some(default) = default {
            let d = default.trim();
            if !d.is_empty() {
                arg_str.push_str(" DEFAULT ");
                arg_str.push_str(d);
            }
        }

        param_map
            .entry(specific)
            .or_default()
            .push((ordinal, arg_str));
    }

    // 13c: Execution properties from pg_proc, joined by routine identity
    // (`specific_name` = proname_oid) so overloads never share properties.
    let mut function_catalog =
        crate::pull_catalog::fetch_function_catalog(&mut driver, &public_namespace_oid).await?;

    // Build functions in creation (OID) order: SQL bodies may call earlier ones.
    let mut functions: Vec<(u32, SchemaFunctionDef)> = Vec::new();
    for row in routine_rows {
        let name = row.text(0);
        let specific = row.text(1);
        let body = row.get_string(2).unwrap_or_default().trim().to_string();
        let language = row.text(3);

        // Skip extension/internal functions that are not user-authored routine bodies.
        if language.eq_ignore_ascii_case("c") || language.eq_ignore_ascii_case("internal") {
            continue;
        }
        let Some(catalog) = function_catalog.remove(&specific) else {
            lossy.push(format!(
                "function {name}: not a plain function (aggregate/window/procedure); not pulled"
            ));
            continue;
        };
        if body.is_empty() {
            lossy.push(format!(
                "function {name}: body is not visible to the pulling role; not pulled"
            ));
            continue;
        }
        if catalog.has_non_in_args {
            lossy.push(format!(
                "function {name}: OUT/INOUT/VARIADIC parameters are not represented; pulled with IN arguments only"
            ));
        }

        // Assemble sorted args from param_map
        let args = if let Some(mut params) = param_map.remove(&specific) {
            params.sort_by_key(|(ord, _)| *ord);
            params.into_iter().map(|(_, s)| s).collect()
        } else {
            Vec::new()
        };

        let oid = specific
            .rsplit('_')
            .next()
            .and_then(|oid| oid.parse::<u32>().ok())
            .ok_or_else(|| anyhow!("Unexpected routine specific_name {:?}", specific))?;
        let mut func = SchemaFunctionDef::new(&name, &catalog.returns, body);
        func.language = language;
        func.args = args;
        func.volatility = catalog.volatility;
        func.options = catalog.options;
        functions.push((oid, func));
    }
    functions.sort_by_key(|(oid, _)| *oid);
    let functions: Vec<SchemaFunctionDef> = functions.into_iter().map(|(_, f)| f).collect();

    // ── 14. Triggers (AST-native) ───────────────────────────────────────
    let trig_cmd = Qail::get("information_schema.triggers")
        .columns([
            "trigger_name",
            "event_object_table",
            "action_timing",
            "event_manipulation",
            "action_statement",
            "action_orientation",
            "action_condition",
            "action_reference_old_table",
            "action_reference_new_table",
        ])
        .filter("trigger_schema", Operator::Eq, "public");

    let trig_rows = driver
        .fetch_all(&trig_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query triggers: {}", e))?;

    let trig_update_cols_cmd = Qail::get("information_schema.triggered_update_columns")
        .columns(["trigger_name", "event_object_table", "event_object_column"])
        .filter("trigger_schema", Operator::Eq, "public");

    let trig_update_rows = driver
        .fetch_all(&trig_update_cols_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query trigger update columns: {}", e))?;

    let mut trig_update_cols_map: std::collections::HashMap<(String, String), Vec<String>> =
        std::collections::HashMap::new();
    for row in trig_update_rows {
        let trig_name = row.text(0);
        let table = row.text(1);
        if !base_tables.contains(&table) {
            continue;
        }
        let col = row.text(2);
        if col.is_empty() {
            continue;
        }
        trig_update_cols_map
            .entry((trig_name, table))
            .or_default()
            .push(col);
    }

    let trigger_catalog =
        crate::pull_catalog::fetch_trigger_catalog(&mut driver, &public_namespace_oid).await?;

    // Group by (trigger_name, table) since each event is a separate row
    struct PulledTrigger {
        timing: String,
        events: Vec<String>,
        action: String,
        for_each_row: bool,
        condition: Option<String>,
        old_table: Option<String>,
        new_table: Option<String>,
    }
    let mut trigger_map: std::collections::BTreeMap<(String, String), PulledTrigger> =
        std::collections::BTreeMap::new();
    for row in trig_rows {
        let name = row.text(0);
        let table = row.text(1);
        if !base_tables.contains(&table) {
            if !trigger_map.contains_key(&(name.clone(), table.clone())) {
                lossy.push(format!(
                    "trigger {name} on {table}: relation is not a pulled table; not pulled"
                ));
                trigger_map.insert(
                    (name, table),
                    PulledTrigger {
                        timing: String::new(),
                        events: Vec::new(),
                        action: String::new(),
                        for_each_row: true,
                        condition: None,
                        old_table: None,
                        new_table: None,
                    },
                );
            }
            continue;
        }
        let orientation = row.text(5);
        let for_each_row = match orientation.to_ascii_uppercase().as_str() {
            "ROW" => true,
            "STATEMENT" => false,
            other => {
                return Err(anyhow!(
                    "Trigger {} on {} has unknown action_orientation {:?}",
                    name,
                    table,
                    other
                ));
            }
        };
        let entry = trigger_map
            .entry((name, table))
            .or_insert_with(|| PulledTrigger {
                timing: row.text(2),
                events: Vec::new(),
                action: row.text(4),
                for_each_row,
                condition: row
                    .get_string(6)
                    .map(|cond| strip_wrapping_parens(cond.trim()).to_string())
                    .filter(|cond| !cond.is_empty()),
                old_table: row.get_string(7).filter(|t| !t.is_empty()),
                new_table: row.get_string(8).filter(|t| !t.is_empty()),
            });
        entry.events.push(row.text(3));
    }

    // information_schema.triggers lists INSERT, UPDATE and DELETE events
    // only. TRUNCATE comes from pg_trigger: as one more event of a trigger
    // listed above, or as the whole trigger when it is the only event.
    let mut truncate_triggers: Vec<(&(String, String), &crate::pull_catalog::TriggerCatalog)> =
        trigger_catalog
            .iter()
            .filter(|(_, catalog)| catalog.fires_on_truncate())
            .collect();
    truncate_triggers.sort_by(|a, b| a.0.cmp(b.0));
    for ((name, table), catalog) in truncate_triggers {
        if let Some(pulled) = trigger_map.get_mut(&(name.clone(), table.clone())) {
            if !pulled.events.is_empty() {
                pulled.events.push("TRUNCATE".to_string());
            }
            continue;
        }
        if !base_tables.contains(table) {
            lossy.push(format!(
                "trigger {name} on {table}: relation is not a pulled table; not pulled"
            ));
            continue;
        }
        match crate::pull_catalog::truncate_only_trigger(catalog) {
            Ok((timing, action)) => {
                trigger_map.insert(
                    (name.clone(), table.clone()),
                    PulledTrigger {
                        timing,
                        events: vec!["TRUNCATE".to_string()],
                        action,
                        for_each_row: false,
                        condition: None,
                        old_table: None,
                        new_table: None,
                    },
                );
            }
            Err(reason) => lossy.push(format!("trigger {name} on {table}: {reason}; not pulled")),
        }
    }

    let mut triggers: Vec<SchemaTriggerDef> = Vec::new();
    for ((name, table), pulled) in trigger_map {
        if pulled.events.is_empty() {
            continue; // relation not pulled (noted above)
        }
        let catalog = trigger_catalog
            .get(&(name.clone(), table.clone()))
            .cloned()
            .unwrap_or_default();
        if catalog.constraint {
            lossy.push(format!(
                "trigger {name} on {table}: CONSTRAINT trigger (deferrable firing) is not represented; not pulled"
            ));
            continue;
        }
        // "EXECUTE FUNCTION func_name('arg', ...)" or "EXECUTE PROCEDURE ...";
        // arguments are kept (`execute f('a', 42)` in schema.qail).
        let action_stmt = &pulled.action;
        let call = action_stmt
            .trim()
            .strip_prefix("EXECUTE FUNCTION ")
            .or_else(|| action_stmt.trim().strip_prefix("EXECUTE PROCEDURE "))
            .ok_or_else(|| {
                anyhow!(
                    "Trigger '{}' on '{}': unrecognised action statement '{}'",
                    name,
                    table,
                    action_stmt
                )
            })?;
        let (exec_fn, exec_args) = qail_core::migrate::parse_trigger_function_call(call)
            .map_err(|e| anyhow!("Trigger '{}' on '{}': {}", name, table, e))?;

        // information_schema returns one row per event in no defined order.
        let mut events = pulled.events;
        events.sort_by_key(|event| {
            ["INSERT", "UPDATE", "DELETE", "TRUNCATE"]
                .iter()
                .position(|known| event.eq_ignore_ascii_case(known))
                .unwrap_or(usize::MAX)
        });
        events.dedup();

        let mut trig = SchemaTriggerDef::new(&name, &table, &exec_fn).execute_args(exec_args);
        trig.timing = pulled.timing;
        trig.events = events.clone();
        trig.for_each_row = pulled.for_each_row;
        trig.condition = pulled.condition;
        trig.old_table = pulled.old_table;
        trig.new_table = pulled.new_table;
        if events.iter().any(|e| e.eq_ignore_ascii_case("UPDATE"))
            && let Some(mut cols) = trig_update_cols_map.remove(&(name.clone(), table.clone()))
        {
            cols.sort();
            cols.dedup();
            trig.update_columns = cols;
        }
        triggers.push(trig);
    }
    // Built from a HashMap; sort so two pulls of one database are identical.
    triggers.sort_by(|a, b| a.table.cmp(&b.table).then_with(|| a.name.cmp(&b.name)));

    // ── 15. RLS Policies (AST-native) ──────────────────────────────────
    let policy_cmd = Qail::get("pg_policies")
        .columns([
            "policyname",
            "tablename",
            "cmd",
            "permissive",
            "roles",
            "qual",
            "with_check",
        ])
        .filter("schemaname", Operator::Eq, "public");

    let policy_rows = driver
        .fetch_all(&policy_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query RLS policies: {}", e))?;

    let mut policies: Vec<RlsPolicy> = Vec::new();
    for row in policy_rows {
        let name = row.text(0);
        let table = row.text(1);
        if !base_tables.contains(&table) {
            continue;
        }
        let cmd_str = row.text(2);
        let permissive_str = row.text(3); // "PERMISSIVE" or "RESTRICTIVE"
        let roles_str = row.text(4); // e.g. "{app_user}" or "{public}"
        let qual = row.get_string(5); // USING expression (raw SQL)
        let with_check = row.get_string(6); // WITH CHECK expression (raw SQL)

        let target = match cmd_str.as_str() {
            "ALL" => PolicyTarget::All,
            "SELECT" => PolicyTarget::Select,
            "INSERT" => PolicyTarget::Insert,
            "UPDATE" => PolicyTarget::Update,
            "DELETE" => PolicyTarget::Delete,
            // Widening an unknown command to ALL would grant more than the database does.
            other => {
                return Err(anyhow!(
                    "Policy {} on {} has unmodelled command {:?}",
                    name,
                    table,
                    other
                ));
            }
        };

        let permissiveness = if permissive_str == "RESTRICTIVE" {
            PolicyPermissiveness::Restrictive
        } else {
            PolicyPermissiveness::Permissive
        };

        // `name[]` text: "{app_user,audit_user}", "{\"space role\"}", "{public}".
        let roles = policy_roles_from_pg(&roles_str)
            .map_err(|e| anyhow!("Policy {} on {}: {}", name, table, e))?;

        // Preserve policy predicates as raw SQL expressions from pg_policies.
        // Parsing/re-serializing can mutate semantics for complex predicates.
        let using_expr = qual.map(qail_core::ast::Expr::Named);
        let with_check_expr = with_check.map(qail_core::ast::Expr::Named);

        let mut policy = RlsPolicy::create(&name, &table).to_roles(roles);
        policy.target = target;
        policy.permissiveness = permissiveness;
        policy.using = using_expr;
        policy.with_check = with_check_expr;
        policies.push(policy);
    }
    policies.sort_by(|a, b| a.table.cmp(&b.table).then_with(|| a.name.cmp(&b.name)));

    // ── 16. Table/Column comments (AST-native joins) ───────────────────
    let table_comment_cmd = table_comment_cmd(public_namespace_oid.clone());

    let table_comment_rows = driver
        .fetch_all(&table_comment_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query table comments: {}", e))?;

    let col_comment_cmd = column_comment_cmd(public_namespace_oid.clone());

    let col_comment_rows = driver
        .fetch_all(&col_comment_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query column comments: {}", e))?;

    let mut comments: Vec<qail_core::migrate::schema::Comment> = Vec::new();
    for row in table_comment_rows {
        let table = row.text(0);
        let relkind = row.text(1);
        let text = normalize_comment_text(&row.get_string(2).unwrap_or_default());
        if relkind == "r" && base_tables.contains(&table) && !text.trim().is_empty() {
            comments.push(qail_core::migrate::schema::Comment::on_table(table, text));
        }
    }
    for row in col_comment_rows {
        let table = row.text(0);
        let column = row.text(1);
        let attnum = parse_required_i32(row.get_string(2), "pg_attribute.attnum")?;
        let attisdropped = row.text(3) == "t";
        let text = normalize_comment_text(&row.get_string(4).unwrap_or_default());
        if attnum > 0
            && !attisdropped
            && base_tables.contains(&table)
            && !text.trim().is_empty()
            && !is_internal_qail_relation(&table)
        {
            comments.push(qail_core::migrate::schema::Comment::on_column(
                table, column, text,
            ));
        }
    }

    let fn_comment_cmd = function_comment_cmd(public_namespace_oid.clone());

    let fn_comment_rows = driver
        .fetch_all(&fn_comment_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query function comments: {}", e))?;
    for row in fn_comment_rows {
        let name = row.text(0);
        let args = row.get_string(1).unwrap_or_default();
        let text = normalize_comment_text(&row.get_string(2).unwrap_or_default());
        if !text.trim().is_empty() {
            comments.push(qail_core::migrate::schema::Comment::on_raw(
                format!("function public.{}({})", name, args),
                text,
            ));
        }
    }

    let type_comment_cmd = type_comment_cmd(public_namespace_oid.clone());

    let type_comment_rows = driver
        .fetch_all(&type_comment_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query type comments: {}", e))?;
    for row in type_comment_rows {
        let typname = row.text(0);
        let text = normalize_comment_text(&row.get_string(1).unwrap_or_default());
        if !text.trim().is_empty() {
            comments.push(qail_core::migrate::schema::Comment::on_raw(
                format!("type public.{}", typname),
                text,
            ));
        }
    }

    let policy_comment_cmd = policy_comment_cmd(public_namespace_oid.clone());

    let policy_comment_rows = driver
        .fetch_all(&policy_comment_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query policy comments: {}", e))?;
    for row in policy_comment_rows {
        let name = row.text(0);
        let table = row.text(1);
        let text = normalize_comment_text(&row.get_string(2).unwrap_or_default());
        if !text.trim().is_empty() && base_tables.contains(&table) {
            comments.push(qail_core::migrate::schema::Comment::on_raw(
                format!("policy {} on public.{}", name, table),
                text,
            ));
        }
    }

    let constraint_comment_cmd = Qail::get("pg_catalog.pg_constraint")
        .table_alias("con")
        .join(
            JoinKind::Inner,
            "pg_catalog.pg_class c",
            "c.oid",
            "con.conrelid",
        )
        .join(
            JoinKind::Left,
            "pg_catalog.pg_description d",
            "d.objoid",
            "con.oid",
        )
        .columns(["con.conname", "c.relname", "d.description"])
        .filter("c.relnamespace", Operator::Eq, public_namespace_oid)
        .filter("d.objsubid", Operator::Eq, 0);

    let constraint_comment_rows = driver
        .fetch_all(&constraint_comment_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query constraint comments: {}", e))?;
    for row in constraint_comment_rows {
        let name = row.text(0);
        let table = row.text(1);
        let text = normalize_comment_text(&row.get_string(2).unwrap_or_default());
        if !text.trim().is_empty() && base_tables.contains(&table) {
            comments.push(qail_core::migrate::schema::Comment::on_raw(
                format!("constraint {} on public.{}", name, table),
                text,
            ));
        }
    }

    // ── Build Schema ────────────────────────────────────────────────────
    let mut schema = Schema::new();
    schema.enums = enum_types;
    schema.extensions = extensions;
    schema.sequences = sequences;
    schema.views = views;
    schema.grants = grants;
    schema.functions = functions;
    schema.triggers = triggers;
    schema.policies = policies;
    schema.comments = comments;

    schema.unsupported = constraint_catalog.unsupported.clone();
    schema.unsupported.extend(hierarchy_markers);
    schema.unsupported.sort();
    schema.unsupported.dedup();
    let mut table_exclusions = constraint_catalog.exclusions;
    for (name, columns) in tables {
        let mut table = Table::new(&name);
        table.columns = columns;
        table.multi_column_fks = table_multi_column_fks.remove(&name).unwrap_or_default();
        table.temporal_keys = temporal_keys.remove(&name).unwrap_or_default();
        table
            .multi_column_fks
            .sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.columns.cmp(&b.columns)));
        table.exclusions = table_exclusions.remove(&name).unwrap_or_default();
        // Apply RLS status
        if let Some((enable, force)) = rls_map.get(&name) {
            table.enable_rls = *enable;
            table.force_rls = *force;
        }
        schema.add_table(table);
    }

    for row in index_rows {
        let name = row.text(0);
        let table = row.text(1);
        let def = row.text(2);

        if !base_tables.contains(&table) {
            continue;
        }

        // Skip indexes owned by constraints (PK/UNIQUE/EXCLUSION).
        if constraint_index_names.contains(&name) {
            continue;
        }

        let is_unique = is_unique_index_definition(&def);
        let (cols, include, where_clause, method) = parse_index_parts(&def);
        let has_expressions = cols.iter().any(|c| !is_simple_index_column(c));

        let mut index = if has_expressions {
            qail_core::migrate::Index::expression(&name, &table, cols)
        } else {
            qail_core::migrate::Index::new(&name, &table, cols)
        };
        if is_unique {
            index.unique = true;
        }
        if let Some(predicate) = where_clause {
            index.where_clause = Some(qail_core::migrate::schema::CheckExpr::Sql(predicate));
        }
        index.include = include;
        index.method = method;
        // parse_index_parts skips the NULLS NOT DISTINCT clause; the catalog flag is authoritative.
        index.nulls_not_distinct = nulls_not_distinct_indexes.contains(&name);
        index.storage_params = index_storage_params.get(&name).cloned().unwrap_or_default();
        if let Some(tablespace) = row.get_string(3).filter(|t| !t.is_empty()) {
            lossy.push(format!(
                "index {name}: TABLESPACE {tablespace} is not represented"
            ));
        }
        schema.add_index(index);
    }
    for index in unique_constraint_indexes {
        schema.add_index(index);
    }
    schema.indexes.sort_by(|a, b| a.name.cmp(&b.name));

    if !schema.unsupported.is_empty() {
        eprintln!(
            "{} {} object(s) cannot be represented in schema.qail; recorded as `unsupported`:",
            "⚠".yellow(),
            schema.unsupported.len()
        );
        for item in &schema.unsupported {
            eprintln!("    {item}");
        }
        eprintln!(
            "    {}",
            "Strict apply and checked diff refuse this schema until they are resolved.".dimmed()
        );
    }

    Ok((schema, lossy))
}

fn map_pg_column_type(
    udt_name: &str,
    data_type: &str,
    char_max_len: Option<&str>,
    numeric_precision: Option<&str>,
    numeric_scale: Option<&str>,
    nextval_default: bool,
    enum_names: &std::collections::HashMap<String, Vec<String>>,
) -> qail_core::migrate::ColumnType {
    if let Some(values) = enum_names.get(udt_name) {
        return qail_core::migrate::ColumnType::Enum {
            name: udt_name.to_string(),
            values: values.clone(),
        };
    }

    if let Some(array_inner) = udt_name.strip_prefix('_') {
        let inner = map_pg_column_type(array_inner, data_type, None, None, None, false, enum_names);
        return qail_core::migrate::ColumnType::Array(Box::new(inner));
    }

    let lower_udt = udt_name.to_ascii_lowercase();
    let lower_data_type = data_type.to_ascii_lowercase();
    match lower_udt.as_str() {
        "int2" | "smallint" => qail_core::migrate::ColumnType::Range("SMALLINT".to_string()),
        "int4" | "integer" => {
            if nextval_default {
                qail_core::migrate::ColumnType::Serial
            } else {
                qail_core::migrate::ColumnType::Int
            }
        }
        "int8" | "bigint" => {
            if nextval_default {
                qail_core::migrate::ColumnType::BigSerial
            } else {
                qail_core::migrate::ColumnType::BigInt
            }
        }
        "varchar" | "bpchar" => {
            let len = match char_max_len {
                Some(raw) => match raw.trim().parse::<u16>() {
                    Ok(len) => Some(len),
                    Err(_) => {
                        return qail_core::migrate::ColumnType::Range(format!(
                            "VARCHAR({})",
                            raw.trim()
                        ));
                    }
                },
                None => None,
            };
            qail_core::migrate::ColumnType::Varchar(len)
        }
        "numeric" => {
            let p = match numeric_precision {
                Some(raw) => match raw.trim().parse::<u8>() {
                    Ok(value) => Some(value),
                    Err(_) => {
                        return qail_core::migrate::ColumnType::Range(format!(
                            "DECIMAL({},{})",
                            raw.trim(),
                            numeric_scale.map(str::trim).unwrap_or("0")
                        ));
                    }
                },
                None => None,
            };
            let s = match numeric_scale {
                Some(raw) => match raw.trim().parse::<u8>() {
                    Ok(value) => Some(value),
                    Err(_) => {
                        return qail_core::migrate::ColumnType::Range(format!(
                            "DECIMAL({},{})",
                            numeric_precision.map(str::trim).unwrap_or("0"),
                            raw.trim()
                        ));
                    }
                },
                None => None,
            };
            qail_core::migrate::ColumnType::Decimal(match (p, s) {
                (Some(p), Some(s)) => Some((p, s)),
                _ => None,
            })
        }
        "float4" | "float8" | "real" => qail_core::migrate::ColumnType::Float,
        "bool" | "boolean" => qail_core::migrate::ColumnType::Bool,
        "json" | "jsonb" => qail_core::migrate::ColumnType::Jsonb,
        "timestamp" | "timestamp without time zone" => qail_core::migrate::ColumnType::Timestamp,
        "timestamptz" | "timestamp with time zone" => qail_core::migrate::ColumnType::Timestamptz,
        "time" | "time without time zone" => qail_core::migrate::ColumnType::Time,
        "date" => qail_core::migrate::ColumnType::Date,
        "uuid" => qail_core::migrate::ColumnType::Uuid,
        "text" => qail_core::migrate::ColumnType::Text,
        "bytea" => qail_core::migrate::ColumnType::Bytea,
        "interval" => qail_core::migrate::ColumnType::Interval,
        "inet" => qail_core::migrate::ColumnType::Inet,
        "cidr" => qail_core::migrate::ColumnType::Cidr,
        "macaddr" => qail_core::migrate::ColumnType::MacAddr,
        _ => {
            let raw = map_pg_base_type_fallback(&lower_udt, &lower_data_type);
            raw.parse()
                .unwrap_or_else(|_| qail_core::migrate::ColumnType::Range(raw.to_uppercase()))
        }
    }
}

fn map_pg_base_type_fallback(udt_name_lower: &str, data_type_lower: &str) -> String {
    match udt_name_lower {
        "character" | "char" | "character varying" => "varchar".to_string(),
        _ if data_type_lower == "character varying" => "varchar".to_string(),
        _ => udt_name_lower.to_string(),
    }
}

pub(crate) fn parse_index_parts(
    def: &str,
) -> (
    Vec<String>,
    Vec<String>,
    Option<String>,
    qail_core::migrate::schema::IndexMethod,
) {
    let Some(start) = find_sql_paren(def, '(') else {
        return (
            Vec::new(),
            Vec::new(),
            None,
            qail_core::migrate::schema::IndexMethod::BTree,
        );
    };

    let before_cols = &def[..start];
    let method = if let Some(using_pos) = before_cols.to_ascii_uppercase().find(" USING ") {
        let method_chunk = before_cols[using_pos + 7..].trim().to_ascii_lowercase();
        match method_chunk.as_str() {
            "hash" => qail_core::migrate::schema::IndexMethod::Hash,
            "gin" => qail_core::migrate::schema::IndexMethod::Gin,
            "gist" => qail_core::migrate::schema::IndexMethod::Gist,
            "brin" => qail_core::migrate::schema::IndexMethod::Brin,
            "spgist" => qail_core::migrate::schema::IndexMethod::SpGist,
            "hnsw" => qail_core::migrate::schema::IndexMethod::Hnsw,
            "ivfflat" => qail_core::migrate::schema::IndexMethod::IvfFlat,
            _ => qail_core::migrate::schema::IndexMethod::BTree,
        }
    } else {
        qail_core::migrate::schema::IndexMethod::BTree
    };

    let Some(end_idx) = find_matching_sql_paren(def, start) else {
        return (Vec::new(), Vec::new(), None, method);
    };

    let trailing = def[end_idx + 1..].trim();
    let where_pos = find_top_level_keyword(trailing, "WHERE");
    let before_where = where_pos
        .and_then(|pos| trailing.get(..pos))
        .unwrap_or(trailing);
    let include = find_top_level_keyword(before_where, "INCLUDE")
        .and_then(|pos| {
            let include_start = before_where[pos + "INCLUDE".len()..].trim_start();
            let paren_start = find_sql_paren(include_start, '(')?;
            let paren_end = find_matching_sql_paren(include_start, paren_start)?;
            Some(split_top_level_csv(
                &include_start[paren_start + 1..paren_end],
            ))
        })
        .unwrap_or_default();
    let where_clause = where_pos.map(|pos| trailing[pos + "WHERE".len()..].trim().to_string());

    let inner = &def[start + 1..end_idx];
    (split_top_level_csv(inner), include, where_clause, method)
}

pub(crate) fn is_unique_index_definition(def: &str) -> bool {
    let mut tokens = def.split_whitespace();
    matches!(
        (tokens.next(), tokens.next(), tokens.next()),
        (Some(create), Some(unique), Some(index))
            if create.eq_ignore_ascii_case("CREATE")
                && unique.eq_ignore_ascii_case("UNIQUE")
                && index.eq_ignore_ascii_case("INDEX")
    )
}

fn find_sql_paren(input: &str, target: char) -> Option<usize> {
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = input.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        match ch {
            '\'' if !in_double => {
                if in_single && chars.peek().is_some_and(|(_, next)| *next == '\'') {
                    chars.next();
                } else {
                    in_single = !in_single;
                }
            }
            '"' if !in_single => {
                if in_double && chars.peek().is_some_and(|(_, next)| *next == '"') {
                    chars.next();
                } else {
                    in_double = !in_double;
                }
            }
            _ if ch == target && !in_single && !in_double => return Some(idx),
            _ => {}
        }
    }

    None
}

fn find_matching_sql_paren(input: &str, start: usize) -> Option<usize> {
    let mut depth = 0_i32;
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = input[start..]
        .char_indices()
        .map(|(idx, ch)| (start + idx, ch))
        .peekable();

    while let Some((idx, ch)) = chars.next() {
        match ch {
            '\'' if !in_double => {
                if in_single && chars.peek().is_some_and(|(_, next)| *next == '\'') {
                    chars.next();
                } else {
                    in_single = !in_single;
                }
            }
            '"' if !in_single => {
                if in_double && chars.peek().is_some_and(|(_, next)| *next == '"') {
                    chars.next();
                } else {
                    in_double = !in_double;
                }
            }
            '(' if !in_single && !in_double => depth += 1,
            ')' if !in_single && !in_double => {
                depth -= 1;
                if depth == 0 {
                    return Some(idx);
                }
            }
            _ => {}
        }
    }

    None
}

fn find_top_level_keyword(input: &str, keyword: &str) -> Option<usize> {
    let mut depth = 0_i32;
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = input.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        match ch {
            '\'' if !in_double => {
                if in_single && chars.peek().is_some_and(|(_, next)| *next == '\'') {
                    chars.next();
                } else {
                    in_single = !in_single;
                }
            }
            '"' if !in_single => {
                if in_double && chars.peek().is_some_and(|(_, next)| *next == '"') {
                    chars.next();
                } else {
                    in_double = !in_double;
                }
            }
            '(' if !in_single && !in_double => depth += 1,
            ')' if !in_single && !in_double && depth > 0 => depth -= 1,
            _ if !in_single
                && !in_double
                && depth == 0
                && input
                    .get(idx..idx + keyword.len())
                    .is_some_and(|candidate| candidate.eq_ignore_ascii_case(keyword))
                && input[..idx]
                    .chars()
                    .next_back()
                    .is_none_or(|prev| !is_ident_char(prev))
                && input[idx + keyword.len()..]
                    .chars()
                    .next()
                    .is_none_or(|next| !is_ident_char(next)) =>
            {
                return Some(idx);
            }
            _ => {}
        }
    }

    None
}

fn split_top_level_csv(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut depth = 0_i32;
    let mut quote: Option<char> = None;
    let mut chars = s.chars().peekable();

    while let Some(ch) = chars.next() {
        if let Some(q) = quote {
            cur.push(ch);
            if ch == q {
                if chars.peek().is_some_and(|next| *next == q) {
                    cur.push(ch);
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => {
                quote = Some(ch);
                cur.push(ch);
            }
            '(' => {
                depth += 1;
                cur.push(ch);
            }
            ')' => {
                depth -= 1;
                cur.push(ch);
            }
            ',' if depth == 0 => {
                let piece = cur.trim();
                if !piece.is_empty() {
                    out.push(piece.to_string());
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }

    let tail = cur.trim();
    if !tail.is_empty() {
        out.push(tail.to_string());
    }
    out
}

fn is_ident_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_'
}

pub(crate) fn is_simple_index_column(s: &str) -> bool {
    let t = s.trim();
    let parts = split_index_column_tokens(t);
    if parts.is_empty() {
        return false;
    }

    let mut end = parts.len();
    if end >= 2
        && parts[end - 2].eq_ignore_ascii_case("NULLS")
        && matches!(
            parts[end - 1].to_ascii_uppercase().as_str(),
            "FIRST" | "LAST"
        )
    {
        end -= 2;
    }
    if end >= 1 && matches!(parts[end - 1].to_ascii_uppercase().as_str(), "ASC" | "DESC") {
        end -= 1;
    }

    end == 1 && is_simple_index_identifier(&parts[0])
}

fn split_index_column_tokens(input: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_double = false;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            '"' => {
                cur.push(ch);
                if in_double && chars.peek().is_some_and(|next| *next == '"') {
                    cur.push('"');
                    chars.next();
                } else {
                    in_double = !in_double;
                }
            }
            _ if !in_double && ch.is_whitespace() => {
                let token = cur.trim();
                if !token.is_empty() {
                    out.push(token.to_string());
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }

    let token = cur.trim();
    if !token.is_empty() {
        out.push(token.to_string());
    }
    out
}

fn is_simple_index_identifier(input: &str) -> bool {
    let mut segment = String::new();
    let mut in_double = false;
    let mut chars = input.chars().peekable();
    let mut saw_segment = false;

    while let Some(ch) = chars.next() {
        match ch {
            '"' => {
                segment.push(ch);
                if in_double && chars.peek().is_some_and(|next| *next == '"') {
                    segment.push('"');
                    chars.next();
                } else {
                    in_double = !in_double;
                }
            }
            '.' if !in_double => {
                if !is_identifier_segment(&segment) {
                    return false;
                }
                saw_segment = true;
                segment.clear();
            }
            _ => segment.push(ch),
        }
    }

    !in_double && is_identifier_segment(&segment) && (saw_segment || !segment.is_empty())
}

fn is_identifier_segment(segment: &str) -> bool {
    let segment = segment.trim();
    if segment.is_empty() {
        return false;
    }
    if segment.starts_with('"') && segment.ends_with('"') && segment.len() >= 2 {
        return true;
    }
    segment
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn is_internal_qail_relation(name: &str) -> bool {
    name.starts_with("_qail_")
}

fn normalize_comment_text(s: &str) -> String {
    s.replace(['\r', '\n'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

pub(crate) fn parse_pg_constraint_fk_action(code: &str) -> FkAction {
    match code {
        "c" => FkAction::Cascade,
        "n" => FkAction::SetNull,
        "d" => FkAction::SetDefault,
        "r" => FkAction::Restrict,
        _ => FkAction::NoAction,
    }
}

pub(crate) fn sort_introspected_key_columns(
    constraints: &mut std::collections::HashMap<String, Vec<IntrospectedKeyColumn>>,
) {
    for cols in constraints.values_mut() {
        cols.sort_by_key(|col| col.ordinal_position);
    }
}

pub(crate) fn sort_qualified_introspected_key_columns(
    constraints: &mut std::collections::HashMap<
        IntrospectedConstraintIdentity,
        Vec<IntrospectedKeyColumn>,
    >,
) {
    for cols in constraints.values_mut() {
        cols.sort_by_key(|col| col.ordinal_position);
    }
}

pub(crate) fn identity_generation_to_generated(
    is_identity: bool,
    identity_generation: Option<&str>,
) -> Option<Generated> {
    if !is_identity {
        return None;
    }

    match identity_generation
        .unwrap_or("ALWAYS")
        .trim()
        .to_ascii_uppercase()
        .as_str()
    {
        "BY DEFAULT" => Some(Generated::ByDefaultIdentity),
        _ => Some(Generated::AlwaysIdentity),
    }
}

/// `attgenerated` is `pg_attribute.attgenerated`: information_schema reports
/// `is_generated = ALWAYS` for both stored (`s`) and virtual (`v`) columns.
pub(crate) fn introspected_column_generation(
    is_identity: bool,
    identity_generation: Option<&str>,
    is_generated: Option<&str>,
    generation_expression: Option<&str>,
    attgenerated: &str,
) -> Result<Option<Generated>> {
    if let Some(generated) = identity_generation_to_generated(is_identity, identity_generation) {
        return Ok(Some(generated));
    }

    let is_generated = is_generated
        .map(|value| value.trim().eq_ignore_ascii_case("ALWAYS"))
        .unwrap_or(false);
    if !is_generated {
        return Ok(None);
    }

    let Some(expression) = generation_expression
        .map(str::trim)
        .filter(|expression| !expression.is_empty())
    else {
        return Ok(None);
    };

    match attgenerated {
        "s" => Ok(Some(Generated::AlwaysStored(expression.to_string()))),
        "v" => Ok(Some(Generated::AlwaysVirtual(expression.to_string()))),
        other => Err(anyhow!(
            "Generated column has unknown pg_attribute.attgenerated {:?}",
            other
        )),
    }
}

pub(crate) fn resolve_introspected_unique_constraint(
    constraint_name: &str,
    table_name: &str,
    columns: &[IntrospectedKeyColumn],
) -> Option<IntrospectedUniqueConstraint> {
    if columns.is_empty() {
        return None;
    }

    let key_table = same_key_column_table(columns)?;
    if key_table != table_name {
        return None;
    }

    if columns.len() == 1 {
        return Some(IntrospectedUniqueConstraint::Single {
            table: table_name.to_string(),
            column: columns[0].column.clone(),
        });
    }

    Some(IntrospectedUniqueConstraint::Multi(Box::new(
        Index::new(
            constraint_name,
            table_name,
            columns.iter().map(|col| col.column.clone()).collect(),
        )
        .unique(),
    )))
}

/// PostgreSQL 18 temporal constraints (`pg_constraint.conperiod`) in `public`.
#[derive(Debug, Default)]
pub(crate) struct IntrospectedTemporalConstraints {
    /// `WITHOUT OVERLAPS` keys by table, sorted by name.
    pub keys: std::collections::HashMap<String, Vec<TemporalKey>>,
    /// Their names; PK/UNIQUE names are index names, unique per schema.
    pub key_names: std::collections::HashSet<String>,
    /// `(table, constraint)` of `PERIOD` foreign keys.
    pub foreign_keys: std::collections::BTreeSet<(String, String)>,
}

/// Read temporal keys and `PERIOD` foreign keys for `tables`. Shared by pull
/// and shadow/drift introspection: information_schema reports both as plain
/// PRIMARY KEY / UNIQUE / FOREIGN KEY, so read that way they compare as
/// equality constraints.
pub(crate) async fn introspect_temporal_constraints(
    driver: &mut PgDriver,
    public_namespace_oid: &str,
    tables: &std::collections::HashSet<String>,
    attnum_columns: &std::collections::HashMap<(String, i32), String>,
) -> Result<IntrospectedTemporalConstraints> {
    let mut temporal = IntrospectedTemporalConstraints::default();
    let conperiod_cmd = Qail::get("information_schema.columns")
        .columns(["column_name"])
        .filter("table_schema", Operator::Eq, "pg_catalog")
        .filter("table_name", Operator::Eq, "pg_constraint")
        .filter("column_name", Operator::Eq, "conperiod");
    let has_conperiod = !driver
        .fetch_all(&conperiod_cmd)
        .await
        .map_err(|e| anyhow!("Failed to probe pg_constraint.conperiod: {}", e))?
        .is_empty();
    if !has_conperiod {
        return Ok(temporal);
    }

    let temporal_cmd = Qail::get("pg_catalog.pg_constraint")
        .table_alias("con")
        .join(
            JoinKind::Inner,
            "pg_catalog.pg_class src",
            "src.oid",
            "con.conrelid",
        )
        .columns(["con.conname", "src.relname", "con.contype", "con.conkey"])
        .filter(
            "con.connamespace",
            Operator::Eq,
            public_namespace_oid.to_string(),
        )
        .filter("con.conperiod", Operator::Eq, true);
    let temporal_rows = driver
        .fetch_all(&temporal_cmd)
        .await
        .map_err(|e| anyhow!("Failed to query temporal constraints: {}", e))?;
    for row in temporal_rows {
        let constraint_name = row.text(0);
        let table = row.text(1);
        if !tables.contains(&table) {
            continue;
        }
        match row.text(2).as_str() {
            contype @ ("p" | "u") => {
                let attnums = parse_pg_attnum_array(&row.text(3), "pg_constraint.conkey")?;
                let mut columns = attnums
                    .iter()
                    .map(|attnum| {
                        attnum_columns
                            .get(&(table.clone(), *attnum))
                            .cloned()
                            .ok_or_else(|| {
                                anyhow!(
                                    "temporal key {} on {} names unknown column #{}",
                                    constraint_name,
                                    table,
                                    attnum
                                )
                            })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let period = columns.pop().ok_or_else(|| {
                    anyhow!(
                        "temporal key {} on {} has no columns",
                        constraint_name,
                        table
                    )
                })?;
                temporal.key_names.insert(constraint_name.clone());
                temporal.keys.entry(table).or_default().push(TemporalKey {
                    name: Some(constraint_name),
                    primary: contype == "p",
                    columns,
                    period,
                });
            }
            "f" => {
                temporal.foreign_keys.insert((table, constraint_name));
            }
            other => {
                return Err(anyhow!(
                    "temporal constraint {} on {} has unexpected type {:?}",
                    constraint_name,
                    table,
                    other
                ));
            }
        }
    }
    for keys in temporal.keys.values_mut() {
        keys.sort_by(|a, b| a.name.cmp(&b.name));
    }
    Ok(temporal)
}

/// Flag the resolved FK `constraint_name` on `table` as `PERIOD`. A PERIOD FK
/// has at least one equality column plus the period, so it resolves as a
/// named multi-column FK; anything else is unmodelled and an error.
pub(crate) fn mark_period_foreign_key(
    table_fks: Option<&mut [MultiColumnForeignKey]>,
    table: &str,
    constraint_name: &str,
) -> Result<()> {
    let fk = table_fks
        .and_then(|fks| {
            fks.iter_mut()
                .find(|fk| fk.name.as_deref() == Some(constraint_name))
        })
        .ok_or_else(|| {
            anyhow!(
                "temporal foreign key {} on {} could not be represented",
                constraint_name,
                table
            )
        })?;
    fk.period = true;
    Ok(())
}

pub(crate) fn resolve_introspected_foreign_key(
    constraint_name: &str,
    fk_list: &[IntrospectedKeyColumn],
    ref_list: &[IntrospectedKeyColumn],
    on_delete: &FkAction,
    on_update: &FkAction,
    deferrable: Deferrable,
) -> Option<IntrospectedForeignKey> {
    if fk_list.is_empty() || fk_list.len() != ref_list.len() {
        return None;
    }

    let fk_table = same_key_column_table(fk_list)?;
    let ref_table = same_key_column_table(ref_list)?;

    if fk_list.len() == 1 {
        return Some(IntrospectedForeignKey::Single {
            table: fk_table.to_string(),
            column: fk_list[0].column.clone(),
            foreign_key: ForeignKey {
                table: ref_table.to_string(),
                column: ref_list[0].column.clone(),
                on_delete: on_delete.clone(),
                on_update: on_update.clone(),
                deferrable,
                options: ForeignKeyOptions::default(),
            },
        });
    }

    Some(IntrospectedForeignKey::Multi {
        table: fk_table.to_string(),
        foreign_key: MultiColumnForeignKey {
            columns: fk_list.iter().map(|col| col.column.clone()).collect(),
            ref_table: ref_table.to_string(),
            ref_columns: ref_list.iter().map(|col| col.column.clone()).collect(),
            on_delete: on_delete.clone(),
            on_update: on_update.clone(),
            deferrable,
            period: false,
            name: if constraint_name.is_empty() {
                None
            } else {
                Some(constraint_name.to_string())
            },
            options: ForeignKeyOptions::default(),
        },
    })
}

pub(crate) fn resolve_qualified_introspected_foreign_key(
    reference: &IntrospectedForeignKeyReference,
    constraint_columns: &std::collections::HashMap<
        IntrospectedConstraintIdentity,
        Vec<IntrospectedKeyColumn>,
    >,
) -> Option<IntrospectedForeignKey> {
    let fk_list = constraint_columns.get(&reference.constraint)?;
    let ref_list = constraint_columns.get(&reference.referenced_constraint)?;

    resolve_introspected_foreign_key(
        &reference.constraint.name,
        fk_list,
        ref_list,
        &reference.on_delete,
        &reference.on_update,
        reference.deferrable.clone(),
    )
}

fn same_key_column_table(cols: &[IntrospectedKeyColumn]) -> Option<&str> {
    let table = cols.first()?.table.as_str();
    cols.iter().all(|col| col.table == table).then_some(table)
}

/// Parse a PostgreSQL check constraint expression into a CheckExpr.
/// Handles patterns like:
///   ((age >= 0) AND (age <= 200))  → Between
///   ((score >= 0))                 → GreaterOrEqual
///   ((col > 0))                    → GreaterThan
pub(crate) fn parse_check_expr(
    clause: &str,
    _col_name: &str,
) -> Option<qail_core::migrate::schema::CheckExpr> {
    use qail_core::migrate::schema::CheckExpr;

    let s = strip_wrapping_parens(clause.trim()).trim().to_string();
    if s.is_empty() {
        return None;
    }

    // Try BETWEEN-style: "col >= low AND col <= high"
    if let Some(and_pos) = s.find(" AND ") {
        let left = strip_wrapping_parens(s[..and_pos].trim());
        let right = strip_wrapping_parens(s[and_pos + 5..].trim());

        if let (Some(l), Some(r)) = (parse_simple_cmp(left), parse_simple_cmp(right)) {
            // col >= low AND col <= high → Between
            if l.0 == r.0 && matches!(l.1, CmpOp::Gte) && matches!(r.1, CmpOp::Lte) {
                return Some(CheckExpr::Between {
                    column: l.0,
                    low: l.2,
                    high: r.2,
                });
            }
            // col >= low AND col <= high but reversed
            if l.0 == r.0 && matches!(l.1, CmpOp::Lte) && matches!(r.1, CmpOp::Gte) {
                return Some(CheckExpr::Between {
                    column: l.0,
                    low: r.2,
                    high: l.2,
                });
            }
            // Two separate comparisons on same column → AND
            if l.0 == r.0 {
                let left_expr = cmp_to_check_expr(l);
                let right_expr = cmp_to_check_expr(r);
                if let (Some(le), Some(re)) = (left_expr, right_expr) {
                    return Some(CheckExpr::And(Box::new(le), Box::new(re)));
                }
            }
        }
    }

    // Single comparison: "col >= val", "col > val", "col <= val", "col < val"
    if let Some(cmp) = parse_simple_cmp(&s) {
        return cmp_to_check_expr(cmp);
    }

    if let Some(expr) = qail_core::migrate::parse_check_expr_fragment(&s)
        && !matches!(&expr, qail_core::migrate::schema::CheckExpr::Sql(_))
    {
        return Some(expr);
    }

    Some(CheckExpr::Sql(s))
}

fn push_column_check(column: &mut Column, check: CheckConstraint) {
    if let Some(name) = check.name.as_deref()
        && column_has_check_name(column, name)
    {
        return;
    }

    if column.check.is_none() {
        column.check = Some(check);
    } else {
        column.extra_checks.push(check);
    }
}

fn column_has_check_name(column: &Column, name: &str) -> bool {
    column
        .checks()
        .any(|check| check.name.as_deref() == Some(name))
}

fn strip_wrapping_parens(mut s: &str) -> &str {
    loop {
        let trimmed = s.trim();
        if !(trimmed.starts_with('(') && trimmed.ends_with(')')) {
            return trimmed;
        }

        let mut depth = 0_i32;
        let mut wraps_all = true;
        for (idx, ch) in trimmed.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 && idx != trimmed.len() - 1 {
                        wraps_all = false;
                        break;
                    }
                }
                _ => {}
            }
            if depth < 0 {
                wraps_all = false;
                break;
            }
        }

        if wraps_all && depth == 0 {
            s = &trimmed[1..trimmed.len() - 1];
            continue;
        }
        return trimmed;
    }
}

#[derive(Debug)]
enum CmpOp {
    Gte,
    Gt,
    Lte,
    Lt,
}

fn parse_simple_cmp(s: &str) -> Option<(String, CmpOp, i64)> {
    let s = strip_wrapping_parens(s.trim());
    // Try >=, <=, >, < in order (longer first)
    let ops: &[(&str, CmpOp)] = &[
        (">=", CmpOp::Gte),
        ("<=", CmpOp::Lte),
        (">", CmpOp::Gt),
        ("<", CmpOp::Lt),
    ];

    for (op_str, op) in ops {
        if let Some(pos) = s.find(op_str) {
            let Some(col) = normalize_simple_check_column_ref(&s[..pos]) else {
                continue;
            };
            let val_str = strip_wrapping_parens(s[pos + op_str.len()..].trim());
            // Strip type casts like ::numeric, ::integer
            let val_clean = if let Some(cast_pos) = val_str.find("::") {
                val_str[..cast_pos].trim()
            } else {
                val_str
            };
            if let Ok(val) = val_clean.parse::<i64>() {
                return Some((
                    col,
                    match op {
                        CmpOp::Gte => CmpOp::Gte,
                        CmpOp::Gt => CmpOp::Gt,
                        CmpOp::Lte => CmpOp::Lte,
                        CmpOp::Lt => CmpOp::Lt,
                    },
                    val,
                ));
            }
        }
    }
    None
}

fn normalize_simple_check_column_ref(raw: &str) -> Option<String> {
    let mut value = strip_wrapping_parens(raw.trim()).trim();
    if let Some(cast_pos) = value.find("::") {
        value = value[..cast_pos].trim();
        value = strip_wrapping_parens(value).trim();
    }
    if value.is_empty() || value.contains('(') || value.contains(')') || value.contains(',') {
        return None;
    }
    let unqualified = value.rsplit('.').next().unwrap_or(value);
    let unquoted = unqualified
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(unqualified);
    (!unquoted.is_empty()
        && unquoted
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_'))
    .then(|| unquoted.to_string())
}

fn cmp_to_check_expr(
    (col, op, val): (String, CmpOp, i64),
) -> Option<qail_core::migrate::schema::CheckExpr> {
    use qail_core::migrate::schema::CheckExpr;
    match op {
        CmpOp::Gte => Some(CheckExpr::GreaterOrEqual {
            column: col,
            value: val,
        }),
        CmpOp::Gt => Some(CheckExpr::GreaterThan {
            column: col,
            value: val,
        }),
        CmpOp::Lte => Some(CheckExpr::LessOrEqual {
            column: col,
            value: val,
        }),
        CmpOp::Lt => Some(CheckExpr::LessThan {
            column: col,
            value: val,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(table: &str, column: &str, ordinal_position: i32) -> IntrospectedKeyColumn {
        IntrospectedKeyColumn::new(table.to_string(), column.to_string(), ordinal_position)
    }

    #[test]
    fn maps_identity_generation_to_generated_variants() {
        assert!(matches!(
            identity_generation_to_generated(true, Some("ALWAYS")),
            Some(Generated::AlwaysIdentity)
        ));
        assert!(matches!(
            identity_generation_to_generated(true, Some("BY DEFAULT")),
            Some(Generated::ByDefaultIdentity)
        ));
    }

    #[test]
    fn ignores_identity_generation_when_column_is_not_identity() {
        assert!(identity_generation_to_generated(false, Some("BY DEFAULT")).is_none());
    }

    #[test]
    fn required_i32_metadata_parsing_fails_closed() {
        assert_eq!(
            parse_required_i32(Some("7".to_string()), "ordinal").unwrap(),
            7
        );
        assert!(parse_required_i32(None, "ordinal").is_err());
        assert!(parse_required_i32(Some("not-an-int".to_string()), "ordinal").is_err());
    }

    #[test]
    fn check_introspection_uses_structured_postgres_expression_parser() {
        use qail_core::migrate::schema::{CheckComparisonOp, CheckExpr};

        let text_any = parse_check_expr(
            "sender_type = ANY (ARRAY['user'::text, 'bot'::text])",
            "sender_type",
        )
        .expect("text ANY should parse");
        assert!(matches!(
            text_any,
            CheckExpr::In { column, values }
                if column == "sender_type" && values == vec!["user".to_string(), "bot".to_string()]
        ));

        let int_any = parse_check_expr("duration_hours = ANY (ARRAY[8, 10, 12])", "duration_hours")
            .expect("integer ANY should parse");
        assert!(matches!(
            int_any,
            CheckExpr::InIntegers { column, values }
                if column == "duration_hours" && values == vec![8, 10, 12]
        ));

        let regex = parse_check_expr(
            "(order_prefix)::text ~ '^[A-Z][A-Z0-9]{1,11}$'::text",
            "order_prefix",
        )
        .expect("regex should parse");
        assert!(matches!(
            regex,
            CheckExpr::Regex { column, pattern }
                if column == "order_prefix" && pattern == "^[A-Z][A-Z0-9]{1,11}$"
        ));

        let compare = parse_check_expr(
            "origin_harbor_id <> destination_harbor_id",
            "origin_harbor_id",
        )
        .expect("column comparison should parse");
        assert!(matches!(
            compare,
            CheckExpr::CompareColumns { left_column, op, right_column }
                if left_column == "origin_harbor_id"
                    && op == CheckComparisonOp::NotEqual
                    && right_column == "destination_harbor_id"
        ));

        let coalesce = parse_check_expr(
            "start_date <= COALESCE(end_date, '2099-12-31'::date)",
            "start_date",
        )
        .expect("coalesce comparison should parse");
        assert!(matches!(
            coalesce,
            CheckExpr::CompareColumnToCoalesce {
                left_column,
                op,
                coalesce_column,
                fallback,
                fallback_cast,
            } if left_column == "start_date"
                && op == CheckComparisonOp::LessOrEqual
                && coalesce_column == "end_date"
                && fallback == "2099-12-31"
                && fallback_cast.as_deref() == Some("date")
        ));

        let text_compare = parse_check_expr("module <> 'charter'::text", "module")
            .expect("text literal comparison should parse");
        assert!(matches!(
            text_compare,
            CheckExpr::TextCompare { column, op, value }
                if column == "module"
                    && op == CheckComparisonOp::NotEqual
                    && value == "charter"
        ));

        let normalized = parse_check_expr("(slug)::text = lower(btrim((slug)::text))", "slug")
            .expect("lower trim equality should parse");
        assert!(matches!(
            normalized,
            CheckExpr::LowerTrimEquals { column } if column == "slug"
        ));

        let casted_numeric = parse_check_expr("(pax_count)::integer > 0", "pax_count")
            .expect("casted numeric comparison should parse");
        assert!(matches!(
            casted_numeric,
            CheckExpr::GreaterThan { column, value } if column == "pax_count" && value == 0
        ));

        let function_length = parse_check_expr("char_length(btrim((name)::text)) > 0", "name")
            .expect("function expression should remain raw SQL");
        assert!(matches!(
            function_length,
            CheckExpr::Sql(sql) if sql == "char_length(btrim((name)::text)) > 0"
        ));

        let function_coalesce = parse_check_expr("COALESCE(count, 1) > 0", "count")
            .expect("function expression should remain raw SQL");
        assert!(matches!(
            function_coalesce,
            CheckExpr::Sql(sql) if sql == "COALESCE(count, 1) > 0"
        ));
    }

    #[test]
    fn pulled_check_keeps_its_grouping_in_schema_qail() {
        use qail_core::migrate::{Column, ColumnType, Schema, Table, parse_qail, to_qail_string};

        // information_schema.check_clauses as PostgreSQL 17 prints them (lab, 2026-11-18).
        let cases = [
            (
                "((cardinality(languages) <= 8) AND ((cardinality(languages) = 0) OR ((array_ndims(languages) = 1) AND (array_to_string(languages, ','::text) ~ '^[a-z]{2}(,[a-z]{2})*$'::text) AND (char_length(array_to_string(languages, ','::text)) = ((3 * cardinality(languages)) - 1)))))",
                "check(cardinality(languages) <= 8 and (cardinality(languages) = 0 or (array_ndims(languages) = 1 and array_to_string(languages, ','::text) ~ '^[a-z]{2}(,[a-z]{2})*$'::text and char_length(array_to_string(languages, ','::text)) = ((3 * cardinality(languages)) - 1))))",
            ),
            (
                "(((a > 0) AND (b > 0)) OR (c > 0))",
                "check((a > 0 and b > 0) or c > 0)",
            ),
            (
                "((a > 0) AND ((b > 0) OR (c > 0)))",
                "check(a > 0 and (b > 0 or c > 0))",
            ),
        ];
        for (clause, expected) in cases {
            let expr = parse_check_expr(clause, "c").expect("pulled CHECK parses");
            let mut schema = Schema::new();
            schema.add_table(
                Table::new("t")
                    .column(Column::new("c", ColumnType::Text).check_named("t_c_check", expr)),
            );
            let printed = to_qail_string(&schema);
            assert!(printed.contains(expected), "{clause}\n{printed}");

            // Printed → parsed → printed is a fixpoint.
            let reparsed = parse_qail(&printed).expect("printed schema parses");
            assert_eq!(to_qail_string(&reparsed), printed, "{clause}");
        }
    }

    #[test]
    fn live_type_mapping_preserves_oversized_typmods_as_raw_contracts() {
        let enum_names = std::collections::HashMap::new();

        assert_eq!(
            map_pg_column_type(
                "varchar",
                "character varying",
                Some("70000"),
                None,
                None,
                false,
                &enum_names,
            ),
            qail_core::migrate::ColumnType::Range("VARCHAR(70000)".to_string())
        );
        assert_eq!(
            map_pg_column_type(
                "numeric",
                "numeric",
                None,
                Some("1000"),
                Some("2"),
                false,
                &enum_names,
            ),
            qail_core::migrate::ColumnType::Range("DECIMAL(1000,2)".to_string())
        );
    }

    #[test]
    fn rls_status_query_is_scoped_to_public_namespace() {
        let cmd = public_rls_status_cmd("2200".to_string());

        assert!(cmd.cages.iter().any(|cage| {
            cage.conditions.iter().any(|condition| {
                matches!(&condition.left, qail_core::ast::Expr::Named(name) if name == "relnamespace")
                    && condition.value == qail_core::ast::Value::String("2200".to_string())
            })
        }));
    }

    #[test]
    fn rls_status_query_includes_partitioned_parents() {
        let (sql, params) =
            qail_pg::protocol::AstEncoder::encode_cmd_sql(&public_rls_status_cmd("2200".into()))
                .expect("encode RLS status query");
        assert!(sql.contains("relkind IN ($1, $2)"), "{sql}");
        let params = params
            .iter()
            .map(|param| String::from_utf8(param.clone().unwrap()).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(params[..2], ["r".to_string(), "p".to_string()], "{sql}");
    }

    #[test]
    fn policy_roles_decode_postgres_name_arrays() {
        assert_eq!(
            policy_roles_from_pg("{app_user,audit_user}").unwrap(),
            vec!["app_user", "audit_user"]
        );
        assert_eq!(
            policy_roles_from_pg(r#"{"space role"}"#).unwrap(),
            vec!["space role"]
        );
        assert_eq!(
            policy_roles_from_pg(r#"{"a,b","q\"x",plain}"#).unwrap(),
            vec!["a,b", "q\"x", "plain"]
        );
        assert!(policy_roles_from_pg("{public}").unwrap().is_empty());
        assert!(policy_roles_from_pg("app_user").is_err());
        assert!(policy_roles_from_pg(r#"{"unterminated}"#).is_err());
    }

    #[test]
    fn view_reloptions_preserve_barrier_and_check_option() {
        let options = parse_view_reloptions(Some(
            "{security_invoker=true,security_barrier=on,check_option=cascaded}",
        ))
        .unwrap();
        assert_eq!(
            options,
            ViewOptions {
                security_invoker: true,
                security_barrier: true,
                check_option: Some(qail_core::ast::ViewCheckOption::Cascaded),
            }
        );
        assert_eq!(
            parse_view_reloptions(Some("{check_option=local,security_barrier=false}"))
                .unwrap()
                .check_option,
            Some(qail_core::ast::ViewCheckOption::Local)
        );
        assert_eq!(parse_view_reloptions(None).unwrap(), ViewOptions::default());
        assert!(parse_view_reloptions(Some("{some_future_option=true}")).is_err());
        assert!(parse_view_reloptions(Some("{check_option=sideways}")).is_err());
    }

    #[test]
    fn partitioning_and_inheritance_become_markers() {
        assert_eq!(
            table_hierarchy_marker("events", "p", false, None, Some("RANGE (created_at)"), None)
                .as_deref(),
            Some("table events is partitioned (RANGE (created_at)); partitioning is not modelled")
        );
        assert!(
            table_hierarchy_marker(
                "events_2026",
                "r",
                true,
                Some("events"),
                None,
                Some("FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')")
            )
            .unwrap()
            .contains("partition of events")
        );
        assert!(
            table_hierarchy_marker("child", "r", false, Some("parent"), None, None)
                .unwrap()
                .contains("inherits from parent")
        );
        assert_eq!(
            table_hierarchy_marker("plain", "r", false, None, None, None),
            None
        );
    }

    #[test]
    fn nulls_not_distinct_unique_constraint_becomes_flagged_index() {
        let single = IntrospectedUniqueConstraint::Single {
            table: "handles".to_string(),
            column: "handle".to_string(),
        };
        let IntrospectedUniqueConstraint::Multi(index) =
            unique_constraint_with_nulls_not_distinct("handles_handle_key", single, true)
        else {
            panic!("NULLS NOT DISTINCT cannot stay a column unique flag");
        };
        assert!(index.unique && index.nulls_not_distinct);
        assert_eq!(index.columns, vec!["handle"]);

        let plain = IntrospectedUniqueConstraint::Single {
            table: "handles".to_string(),
            column: "handle".to_string(),
        };
        assert!(matches!(
            unique_constraint_with_nulls_not_distinct("handles_handle_key", plain, false),
            IntrospectedUniqueConstraint::Single { .. }
        ));
    }

    /// Creates and drops one uniquely named table in `public`.
    #[tokio::test]
    #[ignore = "Requires PostgreSQL at QAIL_TEST_DB_URL"]
    async fn live_pull_keeps_a_check_that_says_not_null() {
        let url = std::env::var("QAIL_TEST_DB_URL").expect("QAIL_TEST_DB_URL");
        let mut driver = PgDriver::connect_url(&url).await.expect("connect");
        let table = format!(
            "not_null_checks_{}_{}",
            std::process::id(),
            crate::time::timestamp_version()
        );
        driver
            .execute_simple(&format!(
                "CREATE TABLE {table} (id INT PRIMARY KEY, plain INT NOT NULL, \
                 owner INT CONSTRAINT {table}_owner_set CHECK (owner IS NOT NULL), \
                 both_ways INT NOT NULL CONSTRAINT {table}_both_set CHECK (both_ways IS NOT NULL))"
            ))
            .await
            .expect("create table");
        let pulled = inspect_postgres(&url).await;
        driver
            .execute_simple(&format!("DROP TABLE {table}"))
            .await
            .expect("drop table");

        let (schema, _) = pulled.expect("pull");
        let read: Vec<(&str, bool, Vec<&str>)> = schema.tables[&table]
            .columns
            .iter()
            .map(|column| {
                let names = column.checks().filter_map(|check| check.name.as_deref());
                (column.name.as_str(), column.nullable, names.collect())
            })
            .collect();
        let (owner_set, both_set) = (format!("{table}_owner_set"), format!("{table}_both_set"));
        assert_eq!(
            read,
            [
                ("id", false, vec![]),
                ("plain", false, vec![]),
                ("owner", true, vec![owner_set.as_str()]),
                ("both_ways", false, vec![both_set.as_str()]),
            ]
        );
    }

    #[test]
    fn constraint_catalog_query_selects_version_gated_columns() {
        use qail_core::transpiler::ToSql;

        let pg17 = constraint_catalog_cmd("2200".into(), 170_000).to_sql();
        assert!(
            pg17.contains("confdelsetcols") && !pg17.contains("conenforced"),
            "{pg17}"
        );
        let pg14 = constraint_catalog_cmd("2200".into(), 140_000).to_sql();
        assert!(!pg14.contains("confdelsetcols"), "{pg14}");
        let pg18 = constraint_catalog_cmd("2200".into(), 180_000).to_sql();
        assert!(pg18.contains("conenforced"), "{pg18}");
    }

    #[test]
    fn comment_introspection_queries_encode_safe_catalog_joins() {
        let cases = [
            (
                table_comment_cmd("2200".to_string()),
                "FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_description d ON d.objoid = c.oid AND d.objsubid = 0",
            ),
            (
                column_comment_cmd("2200".to_string()),
                "FROM pg_catalog.pg_attribute a INNER JOIN pg_catalog.pg_class c ON a.attrelid = c.oid LEFT JOIN pg_catalog.pg_description d ON d.objoid = c.oid AND d.objsubid = a.attnum",
            ),
            (
                function_comment_cmd("2200".to_string()),
                "FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_description d ON d.objoid = p.oid AND d.objsubid = 0",
            ),
            (
                type_comment_cmd("2200".to_string()),
                "FROM pg_catalog.pg_type t LEFT JOIN pg_catalog.pg_description d ON d.objoid = t.oid AND d.objsubid = 0",
            ),
            (
                policy_comment_cmd("2200".to_string()),
                "FROM pg_catalog.pg_policy p INNER JOIN pg_catalog.pg_class c ON c.oid = p.polrelid LEFT JOIN pg_catalog.pg_description d ON d.objoid = p.oid AND d.objsubid = 0",
            ),
        ];

        for (cmd, expected_join) in cases {
            let (sql, _) =
                qail_pg::protocol::AstEncoder::encode_cmd_sql(&cmd).expect("query encodes");
            assert!(sql.contains(expected_join), "{sql}");
        }
    }

    #[test]
    fn maps_stored_generated_expression_to_generated_column() {
        let generated = introspected_column_generation(
            false,
            None,
            Some("ALWAYS"),
            Some("first_name || ' ' || last_name"),
            "s",
        )
        .expect("stored generation");

        assert!(matches!(
            generated,
            Some(Generated::AlwaysStored(expr)) if expr == "first_name || ' ' || last_name"
        ));
    }

    #[test]
    fn maps_virtual_generated_expression_by_attgenerated() {
        // information_schema says ALWAYS for both kinds; attgenerated decides.
        let generated =
            introspected_column_generation(false, None, Some("ALWAYS"), Some("(a * 2)"), "v")
                .expect("virtual generation");
        assert!(matches!(
            generated,
            Some(Generated::AlwaysVirtual(expr)) if expr == "(a * 2)"
        ));

        let err = introspected_column_generation(false, None, Some("ALWAYS"), Some("a"), "x")
            .expect_err("unknown generation kind fails closed");
        assert!(err.to_string().contains("attgenerated"), "{err}");
    }

    #[test]
    fn identity_generation_takes_precedence_over_stored_generation_metadata() {
        let generated = introspected_column_generation(
            true,
            Some("BY DEFAULT"),
            Some("ALWAYS"),
            Some("ignored_expr"),
            "",
        )
        .expect("identity");

        assert!(matches!(generated, Some(Generated::ByDefaultIdentity)));
    }

    #[test]
    fn lossy_header_lists_every_unrepresented_detail() {
        let qail = "# QAIL Schema\n";
        assert_eq!(with_lossy_header(qail, &[]), qail);
        let out = with_lossy_header(
            qail,
            &[
                "schema 'other' is not pulled".to_string(),
                "a\nb".to_string(),
            ],
        );
        assert!(out.starts_with("# LOSSY PULL:"), "{out}");
        assert!(
            out.contains("#   - schema 'other' is not pulled\n"),
            "{out}"
        );
        assert!(out.contains("#   - a b\n"), "{out}");
        assert!(out.ends_with(qail), "{out}");
        qail_core::migrate::parse_qail(&out).expect("header lines are comments");
    }

    #[test]
    fn resolves_duplicate_named_foreign_keys_with_qualified_identity() {
        let mut constraint_columns = std::collections::HashMap::from([
            (
                IntrospectedConstraintIdentity::new("orders".to_string(), "tenant_fk".to_string()),
                vec![key("orders", "tenant_id", 1)],
            ),
            (
                IntrospectedConstraintIdentity::new(
                    "invoices".to_string(),
                    "tenant_fk".to_string(),
                ),
                vec![key("invoices", "tenant_id", 1)],
            ),
            (
                IntrospectedConstraintIdentity::new(
                    "tenants".to_string(),
                    "tenants_pkey".to_string(),
                ),
                vec![key("tenants", "id", 1)],
            ),
        ]);
        sort_qualified_introspected_key_columns(&mut constraint_columns);

        let references = [
            IntrospectedForeignKeyReference {
                constraint: IntrospectedConstraintIdentity::new(
                    "orders".to_string(),
                    "tenant_fk".to_string(),
                ),
                referenced_constraint: IntrospectedConstraintIdentity::new(
                    "tenants".to_string(),
                    "tenants_pkey".to_string(),
                ),
                on_delete: FkAction::Cascade,
                on_update: FkAction::NoAction,
                deferrable: Deferrable::NotDeferrable,
            },
            IntrospectedForeignKeyReference {
                constraint: IntrospectedConstraintIdentity::new(
                    "invoices".to_string(),
                    "tenant_fk".to_string(),
                ),
                referenced_constraint: IntrospectedConstraintIdentity::new(
                    "tenants".to_string(),
                    "tenants_pkey".to_string(),
                ),
                on_delete: FkAction::Restrict,
                on_update: FkAction::NoAction,
                deferrable: Deferrable::NotDeferrable,
            },
        ];

        let resolved: Vec<_> = references
            .iter()
            .map(|reference| {
                resolve_qualified_introspected_foreign_key(reference, &constraint_columns)
                    .expect("duplicate named FK should resolve by table-qualified identity")
            })
            .collect();

        let IntrospectedForeignKey::Single {
            table,
            column,
            foreign_key,
        } = &resolved[0]
        else {
            panic!("expected orders single-column FK");
        };
        assert_eq!(table, "orders");
        assert_eq!(column, "tenant_id");
        assert_eq!(foreign_key.table, "tenants");
        assert_eq!(foreign_key.column, "id");
        assert_eq!(foreign_key.on_delete, FkAction::Cascade);

        let IntrospectedForeignKey::Single {
            table,
            column,
            foreign_key,
        } = &resolved[1]
        else {
            panic!("expected invoices single-column FK");
        };
        assert_eq!(table, "invoices");
        assert_eq!(column, "tenant_id");
        assert_eq!(foreign_key.table, "tenants");
        assert_eq!(foreign_key.column, "id");
        assert_eq!(foreign_key.on_delete, FkAction::Restrict);
    }

    #[test]
    fn resolves_single_column_foreign_key() {
        let resolved = resolve_introspected_foreign_key(
            "trips_schedule_fk",
            &[key("trips", "schedule_id", 1)],
            &[key("schedules", "id", 1)],
            &FkAction::Cascade,
            &FkAction::Restrict,
            Deferrable::InitiallyDeferred,
        )
        .expect("single-column FK should resolve");

        let IntrospectedForeignKey::Single {
            table,
            column,
            foreign_key,
        } = resolved
        else {
            panic!("expected single-column FK");
        };

        assert_eq!(table, "trips");
        assert_eq!(column, "schedule_id");
        assert_eq!(foreign_key.table, "schedules");
        assert_eq!(foreign_key.column, "id");
        assert_eq!(foreign_key.on_delete, FkAction::Cascade);
        assert_eq!(foreign_key.on_update, FkAction::Restrict);
        assert_eq!(foreign_key.deferrable, Deferrable::InitiallyDeferred);
    }

    #[test]
    fn parse_index_parts_preserves_vector_index_methods() {
        let hnsw_def =
            "CREATE INDEX idx_docs_embedding ON documents USING hnsw (embedding vector_l2_ops)";
        let (hnsw_cols, hnsw_include, hnsw_where, hnsw_method) = parse_index_parts(hnsw_def);

        assert_eq!(hnsw_cols, vec!["embedding vector_l2_ops".to_string()]);
        assert!(hnsw_include.is_empty());
        assert_eq!(hnsw_where, None);
        assert_eq!(hnsw_method, qail_core::migrate::schema::IndexMethod::Hnsw);

        let ivfflat_def = "CREATE INDEX idx_docs_embedding_cosine ON documents USING ivfflat (embedding vector_cosine_ops) WHERE tenant_id IS NOT NULL";
        let (ivfflat_cols, ivfflat_include, ivfflat_where, ivfflat_method) =
            parse_index_parts(ivfflat_def);

        assert_eq!(
            ivfflat_cols,
            vec!["embedding vector_cosine_ops".to_string()]
        );
        assert!(ivfflat_include.is_empty());
        assert_eq!(ivfflat_where, Some("tenant_id IS NOT NULL".to_string()));
        assert_eq!(
            ivfflat_method,
            qail_core::migrate::schema::IndexMethod::IvfFlat
        );
    }

    #[test]
    fn parse_index_parts_ignores_literals_inside_columns_and_predicates() {
        let def = "CREATE INDEX idx_docs_expr ON documents USING btree (regexp_replace(title, ')', '', 'g'), lower(slug)) WHERE notes <> 'keep WHERE literal'";

        let (cols, include, where_clause, method) = parse_index_parts(def);

        assert_eq!(
            cols,
            vec![
                "regexp_replace(title, ')', '', 'g')".to_string(),
                "lower(slug)".to_string()
            ]
        );
        assert!(include.is_empty());
        assert_eq!(
            where_clause,
            Some("notes <> 'keep WHERE literal'".to_string())
        );
        assert_eq!(method, qail_core::migrate::schema::IndexMethod::BTree);
    }

    #[test]
    fn parse_index_parts_preserves_covering_include_columns() {
        let def = "CREATE UNIQUE INDEX idx_orders_cover ON orders USING btree (tenant_id, created_at DESC) INCLUDE (status, total_cents) WHERE deleted_at IS NULL";

        let (cols, include, where_clause, method) = parse_index_parts(def);

        assert_eq!(
            cols,
            vec!["tenant_id".to_string(), "created_at DESC".to_string()]
        );
        assert_eq!(
            include,
            vec!["status".to_string(), "total_cents".to_string()]
        );
        assert_eq!(where_clause, Some("deleted_at IS NULL".to_string()));
        assert_eq!(method, qail_core::migrate::schema::IndexMethod::BTree);
    }

    #[test]
    fn parse_index_parts_ignores_include_keyword_inside_predicate() {
        let def = "CREATE INDEX idx_orders_predicate ON orders USING btree (tenant_id) WHERE include(status)";

        let (cols, include, where_clause, _) = parse_index_parts(def);

        assert_eq!(cols, vec!["tenant_id".to_string()]);
        assert!(include.is_empty());
        assert_eq!(where_clause, Some("include(status)".to_string()));
    }

    #[test]
    fn unique_index_detection_uses_create_unique_prefix_only() {
        assert!(is_unique_index_definition(
            "CREATE UNIQUE INDEX idx_users_email ON users USING btree (email)"
        ));
        assert!(!is_unique_index_definition(
            "CREATE INDEX idx_unique_email ON users USING btree (email)"
        ));
        assert!(!is_unique_index_definition(
            "CREATE INDEX idx_users_email ON users USING btree (email) WHERE note = 'UNIQUE'"
        ));
    }

    #[test]
    fn simple_index_column_allows_sort_modifiers_and_quoted_identifiers() {
        assert!(is_simple_index_column("recorded_at DESC"));
        assert!(is_simple_index_column("created_at DESC NULLS LAST"));
        assert!(is_simple_index_column("\"position\""));
        assert!(is_simple_index_column("public.\"position\" ASC"));
        assert!(!is_simple_index_column("lower(email)"));
        assert!(!is_simple_index_column("contact_info->>'email'"));
        assert!(!is_simple_index_column("embedding vector_l2_ops"));
    }

    #[test]
    fn resolves_composite_foreign_key_in_ordinal_order() {
        let mut constraints = std::collections::HashMap::from([
            (
                "trips_schedule_fk".to_string(),
                vec![key("trips", "schedule_id", 2), key("trips", "route_id", 1)],
            ),
            (
                "schedules_route_schedule_key".to_string(),
                vec![
                    key("schedules", "schedule_id", 2),
                    key("schedules", "route_id", 1),
                ],
            ),
        ]);
        sort_introspected_key_columns(&mut constraints);

        let resolved = resolve_introspected_foreign_key(
            "trips_schedule_fk",
            &constraints["trips_schedule_fk"],
            &constraints["schedules_route_schedule_key"],
            &FkAction::Cascade,
            &FkAction::Restrict,
            Deferrable::Deferrable,
        )
        .expect("composite FK should resolve");

        let IntrospectedForeignKey::Multi { table, foreign_key } = resolved else {
            panic!("expected composite FK");
        };

        assert_eq!(table, "trips");
        assert_eq!(foreign_key.name.as_deref(), Some("trips_schedule_fk"));
        assert_eq!(foreign_key.columns, ["route_id", "schedule_id"]);
        assert_eq!(foreign_key.ref_table, "schedules");
        assert_eq!(foreign_key.ref_columns, ["route_id", "schedule_id"]);
        assert_eq!(foreign_key.on_delete, FkAction::Cascade);
        assert_eq!(foreign_key.on_update, FkAction::Restrict);
        assert_eq!(foreign_key.deferrable, Deferrable::Deferrable);
    }

    #[test]
    fn skips_malformed_composite_foreign_key_lengths() {
        let resolved = resolve_introspected_foreign_key(
            "bad_fk",
            &[key("trips", "route_id", 1), key("trips", "schedule_id", 2)],
            &[key("schedules", "route_id", 1)],
            &FkAction::NoAction,
            &FkAction::NoAction,
            Deferrable::NotDeferrable,
        );

        assert!(resolved.is_none());
    }

    #[test]
    fn resolves_single_column_unique_constraint_as_column_flag() {
        let resolved = resolve_introspected_unique_constraint(
            "users_email_key",
            "users",
            &[key("users", "email", 1)],
        )
        .expect("single-column unique should resolve");

        let IntrospectedUniqueConstraint::Single { table, column } = resolved else {
            panic!("expected single-column unique");
        };

        assert_eq!(table, "users");
        assert_eq!(column, "email");
    }

    #[test]
    fn resolves_composite_unique_constraint_as_ordered_unique_index() {
        let mut constraints = std::collections::HashMap::from([(
            "schedules_route_schedule_key".to_string(),
            vec![
                key("schedules", "schedule_id", 2),
                key("schedules", "route_id", 1),
            ],
        )]);
        sort_introspected_key_columns(&mut constraints);

        let resolved = resolve_introspected_unique_constraint(
            "schedules_route_schedule_key",
            "schedules",
            &constraints["schedules_route_schedule_key"],
        )
        .expect("composite unique should resolve");

        let IntrospectedUniqueConstraint::Multi(index) = resolved else {
            panic!("expected composite unique index");
        };

        assert_eq!(index.name, "schedules_route_schedule_key");
        assert_eq!(index.table, "schedules");
        assert_eq!(index.columns, ["route_id", "schedule_id"]);
        assert!(index.unique);
    }

    #[test]
    fn skips_malformed_unique_constraint_mixed_tables() {
        let resolved = resolve_introspected_unique_constraint(
            "bad_unique",
            "schedules",
            &[
                key("schedules", "route_id", 1),
                key("other_table", "schedule_id", 2),
            ],
        );

        assert!(resolved.is_none());
    }

    // ── Privilege introspection ─────────────────────────────────────────
    //
    // Every literal below is a real `relacl` rendering taken from the Sailtix
    // production database, so these lock in the shapes that actually occur.

    #[test]
    fn test_parse_acl_array_real_world_table() {
        let entries =
            parse_acl_array("{qail_masterx=arwdDxtm/qail_masterx,app_user=arwd/qail_masterx}");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].grantee.as_deref(), Some("qail_masterx"));
        assert_eq!(entries[0].letters, "arwdDxtm");
        assert_eq!(entries[1].grantee.as_deref(), Some("app_user"));
        assert_eq!(entries[1].letters, "arwd");
        assert!(!entries[1].has_grant_option);
    }

    #[test]
    fn test_parse_acl_array_public_grantee_and_grant_option() {
        // An empty grantee is PUBLIC; `*` marks WITH GRANT OPTION.
        let entries = parse_acl_array("{=r/bob,alice=a*w/bob}");
        assert_eq!(entries[0].grantee, None);
        assert_eq!(entries[0].letters, "r");
        assert_eq!(entries[1].grantee.as_deref(), Some("alice"));
        assert_eq!(
            entries[1].letters, "aw",
            "grant-option markers are stripped from the letters"
        );
        assert!(entries[1].has_grant_option);
    }

    #[test]
    fn test_parse_acl_array_quoted_role_containing_comma() {
        // Quoted role names may contain the very characters we split on.
        let entries = parse_acl_array("{\"odd,role=x\"=arwd/owner}");
        assert_eq!(entries.len(), 1, "must not split inside a quoted role name");
        assert_eq!(entries[0].grantee.as_deref(), Some("odd,role=x"));
        assert_eq!(entries[0].letters, "arwd");
    }

    #[test]
    fn test_parse_acl_array_empty_and_malformed() {
        assert!(parse_acl_array("{}").is_empty());
        assert!(
            parse_acl_array("").is_empty(),
            "a NULL relacl reads back as empty text"
        );
        assert!(parse_acl_array("not-an-array").is_empty());
    }

    #[test]
    fn test_privileges_from_acl_letters_maps_crud() {
        let (privs, unmodelled) = privileges_from_acl_letters("arwd", "r");
        assert_eq!(
            privs,
            vec![
                Privilege::Insert,
                Privilege::Select,
                Privilege::Update,
                Privilege::Delete
            ]
        );
        assert!(unmodelled.is_empty());
    }

    #[test]
    fn test_privileges_from_acl_letters_collapses_full_set_to_all() {
        // The full table set collapses rather than enumerating, so a new
        // Postgres privilege letter cannot silently narrow the grant.
        let (privs, unmodelled) = privileges_from_acl_letters("arwdDxtm", "r");
        assert_eq!(privs, vec![Privilege::All]);
        assert!(unmodelled.is_empty());

        // Sequences have a different full set.
        let (seq_privs, _) = privileges_from_acl_letters("rwU", "S");
        assert_eq!(seq_privs, vec![Privilege::All]);
    }

    #[test]
    fn test_privileges_from_acl_letters_reports_unmodelled() {
        // TRUNCATE/REFERENCES/TRIGGER have no schema.qail spelling. They must
        // be reported, never silently dropped.
        let (privs, unmodelled) = privileges_from_acl_letters("rDxt", "r");
        assert_eq!(privs, vec![Privilege::Select]);
        assert_eq!(unmodelled, vec!['D', 'x', 't']);
    }

    #[test]
    fn test_select_only_grant_survives_round_trip() {
        // The exact shape of the fix for whatsapp_contacts_platform: a
        // SELECT-only grant on a view must render and reparse intact.
        let (privs, _) = privileges_from_acl_letters("r", "v");
        let mut schema = qail_core::migrate::Schema::new();
        schema.add_grant(Grant::new(privs, "whatsapp_contacts_platform", "app_user"));
        let rendered = qail_core::migrate::to_qail_string(&schema);
        assert!(
            rendered.contains("grant select on whatsapp_contacts_platform to app_user"),
            "grant missing from rendered schema: {rendered}"
        );
    }
}

#[cfg(test)]
mod owner_preservation_tests {
    use super::*;
    use qail_core::migrate::parse_qail;

    #[test]
    fn pull_carries_owner_forward_when_column_survives() {
        let existing = parse_qail(
            "table listings {\n  id UUID primary_key\n  seller_id UUID\n  owner seller_id\n}\n",
        )
        .unwrap();
        // What introspection sees: same table, no owner (PostgreSQL can't know).
        let mut pulled = parse_qail(
            "table listings {\n  id UUID primary_key\n  seller_id UUID\n  title TEXT\n}\n",
        )
        .unwrap();
        let out = merge_owner_declarations(&existing, &mut pulled);
        assert_eq!(out.kept, vec!["listings.seller_id".to_string()]);
        assert!(out.dropped.is_empty());
        assert_eq!(
            pulled.tables["listings"].owner_column.as_deref(),
            Some("seller_id")
        );
        assert!(
            to_qail_string(&pulled).contains("  owner seller_id\n"),
            "round-trips into the rewritten file"
        );
    }

    #[test]
    fn pull_reports_owner_it_cannot_carry_forward() {
        let existing = parse_qail(
            "table listings {\n  id UUID primary_key\n  seller_id UUID\n  owner seller_id\n}\n\
             table gone {\n  id UUID primary_key\n  user_id UUID\n  owner user_id\n}\n",
        )
        .unwrap();
        let mut pulled = parse_qail("table listings {\n  id UUID primary_key\n}\n").unwrap();
        let out = merge_owner_declarations(&existing, &mut pulled);
        assert!(out.kept.is_empty());
        assert_eq!(
            out.dropped,
            vec![
                ("gone".to_string(), "user_id".to_string()),
                ("listings".to_string(), "seller_id".to_string()),
            ]
        );
        assert!(pulled.tables["listings"].owner_column.is_none());
    }

    #[test]
    fn pull_distinguishes_absent_file_from_unreadable_file() {
        let dir = std::env::temp_dir().join(format!(
            "qail_pull_preserve_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let mut pulled = parse_qail("table listings {\n  id UUID primary_key\n}\n").unwrap();

        // Absent → nothing to preserve, proceed.
        let absent = dir.join("schema.qail");
        let out = preserve_owner_declarations(absent.to_str().unwrap(), &mut pulled).unwrap();
        assert_eq!(out, PreservedOwners::default());

        // Unreadable (a directory) → refuse; must not be treated as absent.
        let unreadable = dir.join("schema_dir.qail");
        std::fs::create_dir_all(&unreadable).unwrap();
        let err = preserve_owner_declarations(unreadable.to_str().unwrap(), &mut pulled)
            .expect_err("a read failure other than NotFound must refuse the overwrite");
        assert!(err.to_string().contains("cannot read it"), "{err}");

        // Invalid UTF-8 → refuse as well.
        let binary = dir.join("schema_bin.qail");
        std::fs::write(&binary, [0xff, 0xfe, 0x00]).unwrap();
        let err = preserve_owner_declarations(binary.to_str().unwrap(), &mut pulled)
            .expect_err("invalid UTF-8 must refuse the overwrite");
        assert!(err.to_string().contains("cannot read it"), "{err}");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn write_atomically_replaces_file_and_leaves_no_temp() {
        let dir = std::env::temp_dir().join(format!(
            "qail_pull_atomic_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("schema.qail");
        std::fs::write(&target, "old").unwrap();

        write_atomically(target.to_str().unwrap(), "new").unwrap();
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "new");
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn write_atomically_preserves_existing_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!(
            "qail_pull_perms_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("schema.qail");
        std::fs::write(&target, "old").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o640)).unwrap();

        write_atomically(target.to_str().unwrap(), "new").unwrap();
        let mode = std::fs::metadata(&target).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o640, "replacement must not change the file mode");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn write_atomically_concurrent_writers_never_blend() {
        let dir = std::env::temp_dir().join(format!(
            "qail_pull_concurrent_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("schema.qail");
        let path = target.to_str().unwrap().to_string();

        // Each writer's payload is self-identifying and large enough that a
        // shared temp file would visibly interleave.
        let payloads: Vec<String> = (0..8)
            .map(|i| format!("writer-{i}\n").repeat(2000))
            .collect();
        let handles: Vec<_> = payloads
            .iter()
            .cloned()
            .map(|p| {
                let path = path.clone();
                std::thread::spawn(move || write_atomically(&path, &p))
            })
            .collect();
        for h in handles {
            h.join().unwrap().unwrap();
        }

        let final_content = std::fs::read_to_string(&target).unwrap();
        assert!(
            payloads.contains(&final_content),
            "final file must be exactly one writer's payload, never a blend"
        );
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");

        std::fs::remove_dir_all(&dir).unwrap();
    }
}

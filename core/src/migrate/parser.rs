//! QAIL Schema Parser
//!
//! Parses .qail text format into Schema AST.
//!
//! ## Grammar
//! ```text
//! schema = { table_def | index_def | migration_hint }*
//!
//! table_def = "table" IDENT "{" column_def* "}"
//! column_def = IDENT TYPE constraint*
//! constraint = "primary_key" | "not_null" | "nullable" | "unique" | "default" VALUE
//!
//! index_def = ["unique"] "index" IDENT "on" IDENT "(" IDENT+ ")"
//!
//! migration_hint = "rename" PATH "->" PATH
//!                | "transform" EXPR "->" PATH
//!                | "drop" PATH ["confirm"]
//! ```

use super::policy::{PolicyPermissiveness, PolicyTarget, RlsPolicy};
use super::schema::TemporalKey;
use super::schema::{
    CheckComparisonOp, CheckConstraint, CheckExpr, Column, Comment, Deferrable, EnumType,
    ExclusionConstraint, Extension, FkAction, ForeignKeyOptions, Generated, Grant, Index,
    IndexMethod, MigrationHint, MultiColumnForeignKey, Privilege, ResourceDef, ResourceKind,
    Schema, SchemaFunctionDef, SchemaTriggerDef, Sequence, Table, ViewCheckOption, ViewDef,
};
use super::types::ColumnType;
use crate::ast::Expr;
use std::collections::{HashMap, HashSet};

/// Parse a .qail file into a Schema.
pub fn parse_qail(input: &str) -> Result<Schema, String> {
    let mut schema = Schema::new();
    let mut lines = input.lines().peekable();

    while let Some(line) = lines.next() {
        let line = line.trim();

        // Skip empty lines, # comments, -- comments, and version directives
        if is_blank_or_qail_comment(line) {
            continue;
        }

        if line.starts_with("table ") {
            let (table, consumed) = parse_table(line, &mut lines, &schema.enums)?;
            if schema.tables.contains_key(&table.name) {
                return Err(format!("duplicate table declaration '{}'", table.name));
            }
            schema.add_table(table);
            // consumed lines already processed
            let _ = consumed;
        } else if line.starts_with("unique index ") || line.starts_with("index ") {
            let index = parse_index(line)?;
            if schema
                .indexes
                .iter()
                .any(|existing| existing.name == index.name)
            {
                return Err(format!("duplicate index declaration '{}'", index.name));
            }
            schema.add_index(index);
        } else if line.starts_with("extension ") {
            let ext = parse_extension(line)?;
            schema.add_extension(ext);
        } else if line.starts_with("comment ") {
            let comment = parse_comment(line)?;
            schema.add_comment(comment);
        } else if line.starts_with("sequence ") {
            let seq = parse_sequence(line, &mut lines)?;
            if schema
                .sequences
                .iter()
                .any(|existing| existing.name == seq.name)
            {
                return Err(format!("duplicate sequence declaration '{}'", seq.name));
            }
            schema.add_sequence(seq);
        } else if line.starts_with("enum ") {
            let enum_type = parse_enum(line, &mut lines)?;
            if schema
                .enums
                .iter()
                .any(|existing| existing.name == enum_type.name)
            {
                return Err(format!("duplicate enum declaration '{}'", enum_type.name));
            }
            schema.add_enum(enum_type);
        } else if line.starts_with("view ") || line.starts_with("materialized view ") {
            let view = parse_view(line, &mut lines)?;
            if schema
                .views
                .iter()
                .any(|existing| existing.name == view.name)
            {
                return Err(format!("duplicate view declaration '{}'", view.name));
            }
            schema.add_view(view);
        } else if line.starts_with("function ") {
            let func = parse_function(line, &mut lines)?;
            if schema
                .functions
                .iter()
                .any(|existing| existing.name == func.name && existing.args == func.args)
            {
                return Err(format!(
                    "duplicate function declaration '{}({})'",
                    func.name,
                    func.args.join(", ")
                ));
            }
            schema.add_function(func);
        } else if line.starts_with("trigger ") {
            let trigger = parse_trigger(line)?;
            if schema
                .triggers
                .iter()
                .any(|existing| existing.name == trigger.name && existing.table == trigger.table)
            {
                return Err(format!(
                    "duplicate trigger declaration '{} on {}'",
                    trigger.name, trigger.table
                ));
            }
            schema.add_trigger(trigger);
        } else if line.starts_with("grant ") || line.starts_with("revoke ") {
            let grant = parse_grant(line)?;
            schema.add_grant(grant);
        } else if line.starts_with("rename ") {
            let hint = parse_rename(line)?;
            schema.add_hint(hint);
        } else if line.starts_with("transform ") {
            let hint = parse_transform(line)?;
            schema.add_hint(hint);
        } else if line.starts_with("drop ") {
            let hint = parse_drop(line)?;
            schema.add_hint(hint);
        } else if line.starts_with("bucket ") {
            let res = parse_resource(line, &mut lines, ResourceKind::Bucket)?;
            if schema
                .resources
                .iter()
                .any(|existing| existing.name == res.name)
            {
                return Err(format!("duplicate resource declaration '{}'", res.name));
            }
            schema.add_resource(res);
        } else if line.starts_with("queue ") {
            let res = parse_resource(line, &mut lines, ResourceKind::Queue)?;
            if schema
                .resources
                .iter()
                .any(|existing| existing.name == res.name)
            {
                return Err(format!("duplicate resource declaration '{}'", res.name));
            }
            schema.add_resource(res);
        } else if line.starts_with("topic ") {
            let res = parse_resource(line, &mut lines, ResourceKind::Topic)?;
            if schema
                .resources
                .iter()
                .any(|existing| existing.name == res.name)
            {
                return Err(format!("duplicate resource declaration '{}'", res.name));
            }
            schema.add_resource(res);
        } else if let Some(rest) = line.strip_prefix("unsupported ") {
            schema.unsupported.push(parse_comment_text(rest.trim())?);
        } else if line.starts_with("policy ") {
            let policy = parse_policy(line, &mut lines)?;
            if schema
                .policies
                .iter()
                .any(|existing| existing.name == policy.name && existing.table == policy.table)
            {
                return Err(format!(
                    "duplicate policy declaration '{} on {}'",
                    policy.name, policy.table
                ));
            }
            schema.add_policy(policy);
        } else {
            return Err(format!("Unknown statement: {}", line));
        }
    }

    Ok(schema)
}

/// Parse schema from a file or modular schema directory.
///
/// `path` may be:
/// - a single `.qail` file
/// - a directory containing one or more `.qail` modules
pub fn parse_qail_file(path: &str) -> Result<Schema, String> {
    let content = crate::schema_source::read_qail_schema_source(path)?;
    parse_qail(&content)
}

fn is_blank_or_qail_comment(line: &str) -> bool {
    let trimmed = line.trim();
    trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with("--")
}

/// Parse a table definition with columns.
fn parse_table<'a, I>(
    first_line: &str,
    lines: &mut std::iter::Peekable<I>,
    enum_types: &[EnumType],
) -> Result<(Table, usize), String>
where
    I: Iterator<Item = &'a str>,
{
    let rest = first_line
        .strip_prefix("table ")
        .ok_or("Expected 'table' prefix")?;
    let (name_part, after_open) = rest
        .split_once('{')
        .ok_or_else(|| "table declaration requires an opening '{'".to_string())?;
    if !after_open.trim().is_empty() {
        return Err("trailing content after table opening brace".to_string());
    }
    let name = name_part.trim().to_string();

    if name.is_empty() {
        return Err("Table name required".to_string());
    }
    // The header is `table <name> {` and nothing else. Anything after the
    // name would otherwise be swallowed INTO the name and reach DDL as
    // `CREATE TABLE listings owner=seller_id (...)`. Table attributes
    // (`enable_rls`, `force_rls`, `owner <col>`) live inside the block.
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '"')
    {
        return Err(format!(
            "Invalid table header '{}': attributes belong inside the block (e.g. `owner seller_id`)",
            name
        ));
    }

    let mut table = Table::new(&name);
    let mut consumed = 0;
    let mut found_closing_brace = false;
    let mut seen_columns = HashSet::new();

    for line in lines.by_ref() {
        consumed += 1;
        let line = line.trim();

        if let Some(after_close) = line.strip_prefix('}') {
            if !after_close.trim().is_empty() {
                return Err("trailing content after table closing brace".to_string());
            }
            found_closing_brace = true;
            break;
        }

        if is_blank_or_qail_comment(line) {
            continue;
        }

        // Table-level multi-column foreign key
        if line == "foreign_key"
            || line.starts_with("foreign_key ")
            || line.starts_with("foreign_key(")
        {
            let fk = parse_multi_column_fk(line)?;
            table.multi_column_fks.push(fk);
            continue;
        }

        // Table-level PostgreSQL 18 temporal key
        if line.starts_with("primary_key (")
            || line.starts_with("primary_key(")
            || line.starts_with("unique (")
            || line.starts_with("unique(")
        {
            let key = parse_temporal_key(line)?;
            table.temporal_keys.push(key);
            continue;
        }

        // `exclusion <name> EXCLUDE ...`: the third token is the SQL keyword, so
        // a column named `exclusion` (whose next token is a type) is unaffected.
        if let Some(exclusion) = parse_exclusion_line(line)? {
            if table
                .exclusions
                .iter()
                .any(|existing| existing.name == exclusion.name)
            {
                return Err(format!(
                    "duplicate exclusion constraint '{}' in table '{}'",
                    exclusion.name, name
                ));
            }
            table.exclusions.push(exclusion);
            continue;
        }

        // Table-level RLS directives
        if line == "enable_rls" {
            table.enable_rls = true;
            continue;
        }
        if line == "force_rls" {
            table.force_rls = true;
            continue;
        }
        if let Some(owner) = line.strip_prefix("owner ") {
            let owner = owner.trim();
            if owner.is_empty() || !owner.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                return Err(format!(
                    "Invalid owner column '{}' for table '{}'",
                    owner, name
                ));
            }
            if table.owner_column.is_some() {
                return Err(format!("Duplicate owner declaration for table '{}'", name));
            }
            table.owner_column = Some(owner.to_string());
            continue;
        }

        let col = parse_column(line, enum_types)?;
        if !seen_columns.insert(col.name.clone()) {
            return Err(format!(
                "duplicate column '{}' in table '{}'",
                col.name, name
            ));
        }
        table.columns.push(col);
    }

    if !found_closing_brace {
        return Err(format!("Unclosed table definition '{}'", name));
    }
    if let Some(owner) = table.owner_column.as_deref()
        && !table.columns.iter().any(|c| c.name == owner)
    {
        return Err(format!(
            "Owner column '{}' is not declared in table '{}'",
            owner, name
        ));
    }

    Ok((table, consumed))
}

/// `exclusion <name> EXCLUDE USING ...` inside a table block.
pub(crate) fn parse_exclusion_line(line: &str) -> Result<Option<ExclusionConstraint>, String> {
    let Some(rest) = line.strip_prefix("exclusion ") else {
        return Ok(None);
    };
    let rest = rest.trim_start();
    let Some((name, definition)) = rest.split_once(char::is_whitespace) else {
        return Ok(None);
    };
    let definition = definition.trim();
    let starts_with_exclude = definition
        .get(..7)
        .is_some_and(|keyword| keyword.eq_ignore_ascii_case("EXCLUDE"))
        && definition
            .get(7..)
            .is_some_and(|tail| tail.starts_with(char::is_whitespace));
    if !starts_with_exclude {
        return Ok(None);
    }
    if !is_native_identifier(name) {
        return Err(format!("invalid exclusion constraint name '{}'", name));
    }
    Ok(Some(ExclusionConstraint {
        name: name.to_string(),
        definition: definition.to_string(),
    }))
}

/// Parse a column definition.
fn parse_column(line: &str, enum_types: &[EnumType]) -> Result<Column, String> {
    let parts: Vec<&str> = line.split_whitespace().collect();

    if parts.len() < 2 {
        return Err(format!("Invalid column: {}", line));
    }

    let name = parts[0].to_string();
    let (data_type, type_end) = parse_column_type_prefix(&parts, enum_types, &name)?;

    let mut col = Column::new(&name, data_type);

    let mut i = type_end;
    let mut seen_primary_key = false;
    let mut nullability_option: Option<&str> = None;
    let mut seen_default = false;
    let mut seen_unique = false;
    let mut seen_generated = false;
    while i < parts.len() {
        match parts[i] {
            "primary_key" => {
                if seen_primary_key {
                    return Err(format!(
                        "duplicate primary_key option for column '{}'",
                        name
                    ));
                }
                if nullability_option == Some("nullable") {
                    return Err(format!(
                        "primary_key conflicts with nullable for column '{}'",
                        name
                    ));
                }
                seen_primary_key = true;
                col = col
                    .try_primary_key()
                    .map_err(|e| format!("{} (column '{}')", e, name))?;
            }
            "not_null" => {
                if let Some(existing) = nullability_option {
                    return Err(format!(
                        "conflicting nullability options '{}' and 'not_null' for column '{}'",
                        existing, name
                    ));
                }
                nullability_option = Some("not_null");
                col.nullable = false;
            }
            "nullable" => {
                if seen_primary_key {
                    return Err(format!(
                        "nullable conflicts with primary_key for column '{}'",
                        name
                    ));
                }
                if let Some(existing) = nullability_option {
                    return Err(format!(
                        "conflicting nullability options '{}' and 'nullable' for column '{}'",
                        existing, name
                    ));
                }
                nullability_option = Some("nullable");
                col.nullable = true;
            }
            "unique" => {
                if seen_unique {
                    return Err(format!("duplicate unique option for column '{}'", name));
                }
                seen_unique = true;
                col = col
                    .try_unique()
                    .map_err(|e| format!("{} (column '{}')", e, name))?;
            }
            "default" if i + 1 < parts.len() => {
                if seen_default {
                    return Err(format!("duplicate default option for column '{}'", name));
                }
                seen_default = true;
                let mut default_parts = Vec::new();
                i += 1;
                default_parts.push(parts[i]);
                while i + 1 < parts.len() && !is_column_constraint_keyword(parts[i + 1]) {
                    i += 1;
                    default_parts.push(parts[i]);
                }
                col.default = Some(default_parts.join(" "));
            }
            "default" => {
                return Err(format!("default requires a value for column '{}'", name));
            }
            s if s == "generated_identity"
                || s == "generated_by_default_identity"
                || s.starts_with("generated_identity(")
                || s.starts_with("generated_by_default_identity(") =>
            {
                if seen_generated {
                    return Err(format!("duplicate generated option for column '{}'", name));
                }
                seen_generated = true;
                let by_default = s.starts_with("generated_by_default_identity");
                col.generated = Some(if by_default {
                    Generated::ByDefaultIdentity
                } else {
                    Generated::AlwaysIdentity
                });
                if s.contains('(') {
                    let keyword = if by_default {
                        "generated_by_default_identity"
                    } else {
                        "generated_identity"
                    };
                    let inner = collect_paren_option(&parts, &mut i, keyword, &name)?;
                    col.identity_options = parse_identity_options(&inner, &name)?;
                }
            }
            s if s.starts_with("generated_stored(") || s.starts_with("generated_virtual(") => {
                if seen_generated {
                    return Err(format!("duplicate generated option for column '{}'", name));
                }
                seen_generated = true;
                let keyword = if s.starts_with("generated_stored(") {
                    "generated_stored"
                } else {
                    "generated_virtual"
                };
                let inner = collect_paren_option(&parts, &mut i, keyword, &name)?;
                if inner.is_empty() {
                    return Err(format!(
                        "{keyword} expression is empty for column '{}'",
                        name
                    ));
                }
                col.generated = Some(if keyword == "generated_stored" {
                    Generated::AlwaysStored(inner)
                } else {
                    Generated::AlwaysVirtual(inner)
                });
            }
            "collate" if i + 1 < parts.len() => {
                if col.collation.is_some() {
                    return Err(format!("duplicate collate option for column '{}'", name));
                }
                i += 1;
                col.collation = Some(parse_collation_token(parts[i], &name)?);
            }
            "collate" => {
                return Err(format!(
                    "collate requires a collation for column '{}'",
                    name
                ));
            }
            "references" => {
                let fk_str = if i + 1 < parts.len() {
                    i += 1;
                    parts[i]
                } else {
                    return Err(format!(
                        "foreign key reference target is required for column '{}'",
                        name
                    ));
                };

                let (table, column) = parse_fk_reference_target(fk_str)?;
                col = col.references(table, column);
                col = apply_fk_action_options(col, &parts, &mut i)?;
            }
            s if s.starts_with("references(") => {
                let inner = s
                    .strip_prefix("references(")
                    .and_then(|s| s.strip_suffix(')'))
                    .ok_or_else(|| format!("invalid foreign key reference target: {}", s))?;
                let (table, column) = inner
                    .split_once('.')
                    .ok_or_else(|| format!("invalid foreign key reference target: {}", s))?;
                if !is_native_table_ref(table.trim()) || !is_native_identifier(column.trim()) {
                    return Err(format!("invalid foreign key reference target: {}", s));
                }
                col = col.references(table.trim(), column.trim());
                col = apply_fk_action_options(col, &parts, &mut i)?;
            }
            s if s.starts_with("check(") => {
                // Parse check(expr) — expression may contain nested parens and spaces.
                // Keep consuming tokens until the outer `check(` parenthesis is balanced.
                let mut check_str = s.to_string();
                let mut quote = None;
                let mut depth = paren_delta_ignoring_quotes(s, &mut quote);

                while (depth > 0 || quote.is_some()) && i + 1 < parts.len() {
                    i += 1;
                    check_str.push(' ');
                    check_str.push_str(parts[i]);
                    depth += paren_delta_ignoring_quotes(parts[i], &mut quote);
                }
                if quote.is_some() {
                    return Err(format!(
                        "unterminated quote in check expression for column '{}'",
                        name
                    ));
                }
                if depth != 0 {
                    return Err(format!("unclosed check expression for column '{}'", name));
                }

                // Strip "check(" and trailing ")"
                let inner = check_str
                    .strip_prefix("check(")
                    .and_then(|s| s.strip_suffix(')'))
                    .ok_or_else(|| format!("invalid check expression for column '{}'", name))?
                    .trim();
                if inner.is_empty() {
                    return Err(format!("check expression is empty for column '{}'", name));
                }
                let expr = parse_check_expr_from_qail(inner).ok_or_else(|| {
                    format!("invalid check expression for column '{}': {}", name, inner)
                })?;
                push_column_check(&mut col, CheckConstraint::new(expr, None));
            }
            "check_name" if i + 1 < parts.len() => {
                i += 1;
                if let Some(check) = last_column_check_mut(&mut col) {
                    if check.name.is_some() {
                        return Err(format!("duplicate check_name for column '{}'", name));
                    }
                    check.name = Some(parts[i].to_string());
                } else {
                    return Err(format!(
                        "check_name requires a preceding check expression for column '{}'",
                        name
                    ));
                }
            }
            "check_name" => {
                return Err(format!("check_name requires a name for column '{}'", name));
            }
            // Foreign-key state is consumed right after `references`; here the
            // token belongs to the most recent CHECK.
            state @ ("not_valid" | "not_enforced") => {
                let Some(check) = last_column_check_mut(&mut col) else {
                    return Err(format!(
                        "{} requires a preceding check or foreign key for column '{}'",
                        state, name
                    ));
                };
                let flag = if state == "not_valid" {
                    &mut check.not_valid
                } else {
                    &mut check.not_enforced
                };
                if *flag {
                    return Err(format!("duplicate {} for column '{}'", state, name));
                }
                *flag = true;
            }
            _ => {
                return Err(format!(
                    "unknown column option '{}' for column '{}'",
                    parts[i], name
                ));
            }
        }
        i += 1;
    }

    Ok(col)
}

fn paren_delta_ignoring_quotes(raw: &str, quote: &mut Option<char>) -> i32 {
    let mut delta = 0i32;
    let mut chars = raw.chars().peekable();

    while let Some(ch) = chars.next() {
        if let Some(q) = *quote {
            if ch == q {
                if chars.peek().is_some_and(|next| *next == q) {
                    chars.next();
                } else {
                    *quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => *quote = Some(ch),
            '(' => delta += 1,
            ')' => delta -= 1,
            _ => {}
        }
    }

    delta
}

/// Join `parts[*i..]` until the `keyword(...)` group is balanced; returns the
/// trimmed text inside the parentheses and leaves `*i` on its last token.
fn collect_paren_option(
    parts: &[&str],
    i: &mut usize,
    keyword: &str,
    column: &str,
) -> Result<String, String> {
    let first = parts[*i];
    let mut text = first.to_string();
    let mut quote = None;
    let mut depth = paren_delta_ignoring_quotes(first, &mut quote);
    while (depth > 0 || quote.is_some()) && *i + 1 < parts.len() {
        *i += 1;
        text.push(' ');
        text.push_str(parts[*i]);
        depth += paren_delta_ignoring_quotes(parts[*i], &mut quote);
    }
    if quote.is_some() {
        return Err(format!(
            "unterminated quote in {keyword} expression for column '{column}'"
        ));
    }
    if depth != 0 {
        return Err(format!(
            "unclosed {keyword} expression for column '{column}'"
        ));
    }
    let inner = text
        .strip_prefix(keyword)
        .and_then(|s| s.strip_prefix('('))
        .and_then(|s| s.strip_suffix(')'))
        .ok_or_else(|| format!("invalid {keyword} expression for column '{column}'"))?;
    Ok(inner.trim().to_string())
}

/// `start N increment N minvalue N maxvalue N cache N cycle` (any order, each once).
fn parse_identity_options(raw: &str, column: &str) -> Result<crate::ast::IdentityOptions, String> {
    let mut options = crate::ast::IdentityOptions::default();
    let tokens: Vec<&str> = raw.split_whitespace().collect();
    let mut seen = HashSet::new();
    let mut i = 0;
    while i < tokens.len() {
        let key = tokens[i];
        if !seen.insert(key) {
            return Err(format!(
                "duplicate identity option '{key}' for column '{column}'"
            ));
        }
        if key == "cycle" {
            options.cycle = true;
            i += 1;
            continue;
        }
        let value = tokens
            .get(i + 1)
            .and_then(|v| v.parse::<i64>().ok())
            .ok_or_else(|| {
                format!("identity option '{key}' requires an integer for column '{column}'")
            })?;
        match key {
            "start" => options.start = Some(value),
            "increment" => options.increment = Some(value),
            "minvalue" => options.min_value = Some(value),
            "maxvalue" => options.max_value = Some(value),
            "cache" => options.cache = Some(value),
            _ => {
                return Err(format!(
                    "unknown identity option '{key}' for column '{column}'"
                ));
            }
        }
        i += 2;
    }
    if options.is_empty() {
        return Err(format!("empty identity options for column '{column}'"));
    }
    Ok(options)
}

/// `"C"` (doubled quotes escape) or a bare `name` / `schema.name`.
fn parse_collation_token(token: &str, column: &str) -> Result<String, String> {
    if let Some(inner) = token.strip_prefix('"').and_then(|t| t.strip_suffix('"')) {
        let mut out = String::new();
        let mut chars = inner.chars().peekable();
        while let Some(ch) = chars.next() {
            if ch == '"' && chars.next() != Some('"') {
                return Err(format!("invalid collation '{token}' for column '{column}'"));
            }
            out.push(ch);
        }
        if out.is_empty() {
            return Err(format!("empty collation for column '{column}'"));
        }
        return Ok(out);
    }
    let valid = !token.is_empty()
        && token
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'));
    if !valid {
        return Err(format!("invalid collation '{token}' for column '{column}'"));
    }
    Ok(token.to_string())
}

fn parse_column_type_prefix(
    parts: &[&str],
    enum_types: &[EnumType],
    column_name: &str,
) -> Result<(ColumnType, usize), String> {
    let max_end = parts.len().min(5);
    for end in (2..=max_end).rev() {
        let type_str = parts[1..end].join(" ");
        if let Ok(data_type) = type_str.parse::<ColumnType>() {
            return Ok((data_type, end));
        }
        if let Some(et) = enum_types.iter().find(|e| e.name == type_str) {
            return Ok((
                ColumnType::Enum {
                    name: et.name.clone(),
                    values: et.values.clone(),
                },
                end,
            ));
        }
    }

    Err(format!(
        "Unknown column type '{}' for column '{}'",
        parts[1], column_name
    ))
}

/// Parse an index definition.
fn parse_index(line: &str) -> Result<Index, String> {
    let (is_unique, rest) = if let Some(rest) = line.strip_prefix("unique index ") {
        (true, rest)
    } else {
        (
            false,
            line.strip_prefix("index ")
                .ok_or("Expected 'index' prefix")?,
        )
    };
    let (concurrently, rest) = if let Some(rest) = rest.strip_prefix("concurrently ") {
        (true, rest)
    } else {
        (false, rest)
    };

    let parts: Vec<&str> = rest.splitn(2, " on ").collect();
    if parts.len() != 2 {
        return Err(format!("Invalid index: {}", line));
    }

    let name = parts[0].trim().to_string();
    if name.is_empty() {
        return Err("index name is required".to_string());
    }
    if !is_native_table_ref(&name) {
        return Err(format!("invalid index name '{}'", name));
    }
    let rest = parts[1];

    let paren_start = rest.find('(').ok_or("Missing ( in index")?;
    let paren_end = find_matching_paren(rest, paren_start).ok_or("Missing ) in index")?;

    let before_cols = rest[..paren_start].trim();
    let (table, method) = if let Some((tbl, method)) = before_cols.split_once(" using ") {
        (
            tbl.trim().to_string(),
            Some(parse_index_method_str(method)?),
        )
    } else {
        (before_cols.to_string(), None)
    };
    if table.trim().is_empty() {
        return Err("index table is required".to_string());
    }
    if !is_native_table_ref(&table) {
        return Err(format!("invalid index table '{}'", table));
    }
    let cols_str = &rest[paren_start + 1..paren_end];
    let columns: Vec<String> = split_top_level_csv(cols_str)?;
    if columns.is_empty() {
        return Err("index columns are required".to_string());
    }

    // Detect expression indexes: columns contain parentheses like "(lower(email))"
    let has_expressions = columns
        .iter()
        .any(|c| c.starts_with('(') || c.contains("("));

    let mut index = if has_expressions {
        Index::expression(&name, &table, columns)
    } else {
        Index::new(&name, &table, columns)
    };
    if is_unique {
        index.unique = true;
    }
    if let Some(method) = method {
        index.method = method;
    }
    if concurrently {
        index.concurrently = true;
    }

    let mut trailing = rest[paren_end + 1..].trim();
    if let Some(include_rest) = trailing.strip_prefix("include ") {
        let include_rest = include_rest.trim_start();
        if !include_rest.starts_with('(') {
            return Err("index include clause requires column list".to_string());
        }
        let include_end =
            find_matching_paren(include_rest, 0).ok_or("Missing ) in index include")?;
        let include_cols = split_top_level_csv(&include_rest[1..include_end])?;
        if include_cols.is_empty() {
            return Err("index include columns are required".to_string());
        }
        index.include = include_cols;
        trailing = include_rest[include_end + 1..].trim();
    }

    if let Some(rest) = trailing.strip_prefix("nulls_not_distinct")
        && (rest.is_empty() || rest.starts_with(char::is_whitespace))
    {
        if !index.unique {
            return Err(format!(
                "nulls_not_distinct requires a unique index: {}",
                index.name
            ));
        }
        index.nulls_not_distinct = true;
        trailing = rest.trim();
    }
    // `with (...)` follows `nulls_not_distinct`, as in PostgreSQL's index syntax.
    if let Some(with_rest) = trailing.strip_prefix("with ") {
        let with_rest = with_rest.trim_start();
        if !with_rest.starts_with('(') {
            return Err("index with clause requires a parameter list".to_string());
        }
        let with_end = find_matching_paren(with_rest, 0).ok_or("Missing ) in index with")?;
        let params = split_top_level_csv(&with_rest[1..with_end])?;
        if params.is_empty() {
            return Err("index with parameters are required".to_string());
        }
        for param in &params {
            let valid = param.split_once('=').is_some_and(|(key, value)| {
                is_native_identifier(key.trim()) && !value.trim().is_empty()
            });
            if !valid {
                return Err(format!("invalid index storage parameter '{}'", param));
            }
        }
        index.storage_params = params
            .iter()
            .map(|param| {
                let (key, value) = param.split_once('=').unwrap_or((param, ""));
                format!("{}={}", key.trim(), value.trim())
            })
            .collect();
        trailing = with_rest[with_end + 1..].trim();
    }

    if let Some(pred) = trailing.strip_prefix("where ") {
        let pred = pred.trim();
        if pred.is_empty() {
            return Err("index where clause is empty".to_string());
        }
        index.where_clause = Some(CheckExpr::Sql(pred.to_string()));
    } else if !trailing.is_empty() {
        return Err("trailing content after index definition".to_string());
    }

    Ok(index)
}

fn split_top_level_csv(s: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut depth = 0usize;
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
                if depth == 0 {
                    return Err("unbalanced parentheses in index columns".to_string());
                }
                depth -= 1;
                cur.push(ch);
            }
            ',' if depth == 0 => {
                let piece = cur.trim();
                if piece.is_empty() {
                    return Err("empty index column or expression".to_string());
                }
                out.push(piece.to_string());
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }

    if quote.is_some() {
        return Err("unterminated quote in index columns".to_string());
    }
    if depth != 0 {
        return Err("unbalanced parentheses in index columns".to_string());
    }
    let tail = cur.trim();
    if tail.is_empty() {
        if !s.trim().is_empty() {
            return Err("empty index column or expression".to_string());
        }
    } else {
        out.push(tail.to_string());
    }
    Ok(out)
}

/// Parse a rename hint.
fn parse_rename(line: &str) -> Result<MigrationHint, String> {
    // rename users.username -> users.name
    let rest = line
        .strip_prefix("rename ")
        .ok_or("Expected 'rename' prefix")?;
    let (from, to) = rest
        .split_once("->")
        .ok_or_else(|| format!("Invalid rename: {}", line))?;
    let from = from.trim();
    let to = to.trim();
    if from.is_empty() || to.is_empty() {
        return Err(format!(
            "rename requires non-empty source and target: {}",
            line
        ));
    }

    Ok(MigrationHint::Rename {
        from: from.to_string(),
        to: to.to_string(),
    })
}

/// Parse a transform hint.
fn parse_transform(line: &str) -> Result<MigrationHint, String> {
    // transform age * 12 -> age_months
    let rest = line
        .strip_prefix("transform ")
        .ok_or("Expected 'transform' prefix")?;
    let (expression, target) = rest
        .split_once("->")
        .ok_or_else(|| format!("Invalid transform: {}", line))?;
    let expression = expression.trim();
    let target = target.trim();
    if expression.is_empty() || target.is_empty() {
        return Err(format!(
            "transform requires non-empty expression and target: {}",
            line
        ));
    }

    Ok(MigrationHint::Transform {
        expression: expression.to_string(),
        target: target.to_string(),
    })
}

/// Parse a drop hint.
fn parse_drop(line: &str) -> Result<MigrationHint, String> {
    // drop temp_table confirm
    let rest = line.strip_prefix("drop ").ok_or("Expected 'drop' prefix")?;
    let confirmed = rest.ends_with(" confirm");
    let target = if confirmed {
        rest.strip_suffix(" confirm")
            .ok_or("Expected 'confirm' suffix")?
            .trim()
            .to_string()
    } else {
        rest.trim().to_string()
    };
    if target.is_empty() {
        return Err("drop requires a target".to_string());
    }

    Ok(MigrationHint::Drop { target, confirmed })
}

/// Parse an extension definition.
/// Syntax: `extension "uuid-ossp"` or `extension pgcrypto`
///         `extension "uuid-ossp" schema public version "1.1"`
fn parse_extension(line: &str) -> Result<Extension, String> {
    let rest = line
        .strip_prefix("extension ")
        .ok_or("Expected 'extension' prefix")?
        .trim();
    let parts = split_extension_tokens(rest)?;

    if parts.is_empty() {
        return Err("extension requires a name".to_string());
    }

    let mut ext = Extension::new(&parts[0]);
    let mut i = 1;
    let mut seen_options = HashSet::new();
    while i < parts.len() {
        match parts[i].as_str() {
            "schema" if i + 1 < parts.len() => {
                if !seen_options.insert("schema") {
                    return Err("duplicate extension option: schema".to_string());
                }
                ext = ext.schema(&parts[i + 1]);
                i += 2;
            }
            "version" if i + 1 < parts.len() => {
                if !seen_options.insert("version") {
                    return Err("duplicate extension option: version".to_string());
                }
                ext = ext.version(&parts[i + 1]);
                i += 2;
            }
            _ => return Err(format!("Unknown extension option: {}", parts[i])),
        }
    }

    Ok(ext)
}

fn split_extension_tokens(rest: &str) -> Result<Vec<String>, String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut chars = rest.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            '"' if in_quotes => {
                if chars.peek().is_some_and(|next| *next == '"') {
                    current.push('"');
                    chars.next();
                } else {
                    in_quotes = false;
                }
            }
            '"' => in_quotes = true,
            c if c.is_whitespace() && !in_quotes => {
                if !current.is_empty() {
                    parts.push(std::mem::take(&mut current));
                }
            }
            c => current.push(c),
        }
    }
    if in_quotes {
        return Err("unterminated quoted extension token".to_string());
    }
    if !current.is_empty() {
        parts.push(current);
    }

    Ok(parts)
}

/// Parse a comment definition.
/// Syntax: `comment on users "User accounts table"`
///         `comment on users.email "Primary contact email"`
fn parse_comment(line: &str) -> Result<Comment, String> {
    let rest = line
        .strip_prefix("comment on ")
        .ok_or_else(|| "comment must use 'comment on <target> \"text\"'".to_string())?
        .trim();

    let quote_start = rest
        .find('"')
        .ok_or_else(|| "comment text must be quoted".to_string())?;
    let target_str = rest[..quote_start].trim();
    if target_str.is_empty() {
        return Err("comment target is required".to_string());
    }
    let text = parse_comment_text(&rest[quote_start..])?;

    if is_comment_raw_target(target_str) {
        Ok(Comment::on_raw(target_str, text))
    } else if target_str.contains('.') {
        let (table, column) = target_str
            .rsplit_once('.')
            .ok_or_else(|| "invalid comment target".to_string())?;
        let table = table.trim();
        let column = column.trim();
        if table.is_empty() || column.is_empty() {
            return Err("invalid comment target".to_string());
        }
        if !is_native_table_ref(table) || !is_native_identifier(column) {
            return Err("invalid comment target".to_string());
        }
        Ok(Comment::on_column(table, column, text))
    } else {
        if !is_native_table_ref(target_str) {
            return Err("invalid comment target".to_string());
        }
        Ok(Comment::on_table(target_str, text))
    }
}

fn parse_comment_text(raw: &str) -> Result<String, String> {
    let mut chars = raw.char_indices().peekable();
    match chars.next() {
        Some((_, '"')) => {}
        _ => return Err("comment text must be quoted".to_string()),
    }

    let mut text = String::new();
    while let Some((idx, ch)) = chars.next() {
        if ch == '"' {
            if chars.peek().is_some_and(|(_, next)| *next == '"') {
                text.push('"');
                chars.next();
                continue;
            }

            let after = idx + ch.len_utf8();
            if !raw[after..].trim().is_empty() {
                if raw[after..].contains('"') {
                    text.push('"');
                    continue;
                }
                return Err("trailing content after comment text".to_string());
            }
            return Ok(text);
        }
        text.push(ch);
    }

    Err("unterminated comment text".to_string())
}

fn is_comment_raw_target(target: &str) -> bool {
    let t = target.trim().to_ascii_lowercase();
    t.starts_with("function ")
        || t.starts_with("type ")
        || t.starts_with("policy ")
        || t.starts_with("constraint ")
        || t.starts_with("index ")
        || t.starts_with("sequence ")
        || t.starts_with("view ")
        || t.starts_with("materialized view ")
        || t.starts_with("schema ")
}

/// Parse a sequence definition.
/// Single-line: `sequence order_number_seq`
/// Multi-line:  `sequence order_number_seq { start 1000 increment 1 cache 10 }`
fn parse_sequence<'a, I: Iterator<Item = &'a str>>(
    first_line: &str,
    lines: &mut std::iter::Peekable<I>,
) -> Result<Sequence, String> {
    let rest = first_line
        .strip_prefix("sequence ")
        .ok_or("Expected 'sequence' prefix")?
        .trim();

    if rest.contains('{') {
        let name = rest
            .split('{')
            .next()
            .ok_or_else(|| "sequence name is missing before '{'".to_string())?
            .trim();
        if name.is_empty() {
            return Err("sequence name is missing before '{'".to_string());
        }
        if !is_native_table_ref(name) {
            return Err(format!("invalid sequence name '{}'", name));
        }
        let mut seq = Sequence::new(name);

        let mut tokens_str = rest.split('{').nth(1).unwrap_or("").to_string();
        let mut found_closing_brace = tokens_str.contains('}');

        if !found_closing_brace {
            for line in lines.by_ref() {
                let line = line.trim();
                if is_blank_or_qail_comment(line) {
                    continue;
                }
                tokens_str.push(' ');
                tokens_str.push_str(line);
                if line.contains('}') {
                    found_closing_brace = true;
                    break;
                }
            }
        }
        if !found_closing_brace {
            return Err(format!("Unclosed sequence block '{}'", name));
        }

        let Some(close_idx) = tokens_str.find('}') else {
            return Err(format!("Unclosed sequence block '{}'", name));
        };
        if !tokens_str[close_idx + 1..].trim().is_empty() {
            return Err("trailing content after sequence block".to_string());
        }
        let tokens_str = &tokens_str[..close_idx];
        let tokens: Vec<&str> = tokens_str.split_whitespace().collect();

        let mut i = 0;
        let mut seen_options = HashSet::new();
        while i < tokens.len() {
            match tokens[i] {
                "start" if i + 1 < tokens.len() => {
                    record_sequence_option(&mut seen_options, "start")?;
                    seq.start = Some(tokens[i + 1].parse().map_err(|_| "invalid start value")?);
                    i += 2;
                }
                "increment" if i + 1 < tokens.len() => {
                    record_sequence_option(&mut seen_options, "increment")?;
                    seq.increment = Some(
                        tokens[i + 1]
                            .parse()
                            .map_err(|_| "invalid increment value")?,
                    );
                    i += 2;
                }
                "minvalue" if i + 1 < tokens.len() => {
                    record_sequence_option(&mut seen_options, "minvalue")?;
                    seq.min_value = Some(tokens[i + 1].parse().map_err(|_| "invalid minvalue")?);
                    i += 2;
                }
                "maxvalue" if i + 1 < tokens.len() => {
                    record_sequence_option(&mut seen_options, "maxvalue")?;
                    seq.max_value = Some(tokens[i + 1].parse().map_err(|_| "invalid maxvalue")?);
                    i += 2;
                }
                "cache" if i + 1 < tokens.len() => {
                    record_sequence_option(&mut seen_options, "cache")?;
                    seq.cache = Some(tokens[i + 1].parse().map_err(|_| "invalid cache value")?);
                    i += 2;
                }
                "cycle" => {
                    record_sequence_option(&mut seen_options, "cycle")?;
                    seq.cycle = true;
                    i += 1;
                }
                "owned_by" if i + 1 < tokens.len() => {
                    record_sequence_option(&mut seen_options, "owned_by")?;
                    if !is_native_column_ref(tokens[i + 1]) {
                        return Err(format!(
                            "invalid sequence owned_by reference '{}'",
                            tokens[i + 1]
                        ));
                    }
                    seq.owned_by = Some(tokens[i + 1].to_string());
                    i += 2;
                }
                "as" if i + 1 < tokens.len() => {
                    record_sequence_option(&mut seen_options, "as")?;
                    if !is_native_identifier(tokens[i + 1]) {
                        return Err(format!("invalid sequence data type '{}'", tokens[i + 1]));
                    }
                    seq.data_type = Some(tokens[i + 1].to_string());
                    i += 2;
                }
                _ => return Err(format!("Unknown sequence option: {}", tokens[i])),
            }
        }

        Ok(seq)
    } else {
        if rest.is_empty() {
            return Err("sequence name is required".to_string());
        }
        if !is_native_table_ref(rest) {
            return Err(format!("invalid sequence name '{}'", rest));
        }
        Ok(Sequence::new(rest))
    }
}

fn record_sequence_option(
    seen_options: &mut HashSet<&'static str>,
    option: &'static str,
) -> Result<(), String> {
    if !seen_options.insert(option) {
        return Err(format!("duplicate sequence option: {option}"));
    }
    Ok(())
}

fn push_column_check(col: &mut Column, check: CheckConstraint) {
    if col.check.is_none() {
        col.check = Some(check);
    } else {
        col.extra_checks.push(check);
    }
}

fn last_column_check_mut(col: &mut Column) -> Option<&mut CheckConstraint> {
    if let Some(check) = col.extra_checks.last_mut() {
        Some(check)
    } else {
        col.check.as_mut()
    }
}

/// Parse a standalone ENUM type definition.
/// Syntax: `enum status { active, inactive, pending }`
///         or multi-line block
fn parse_enum<'a, I: Iterator<Item = &'a str>>(
    first_line: &str,
    lines: &mut std::iter::Peekable<I>,
) -> Result<EnumType, String> {
    let rest = first_line
        .strip_prefix("enum ")
        .ok_or("Expected 'enum' prefix")?
        .trim();

    if rest.contains('{') {
        let name = rest
            .split('{')
            .next()
            .ok_or_else(|| "enum name is missing before '{'".to_string())?
            .trim();
        if name.is_empty() {
            return Err("enum name is missing before '{'".to_string());
        }

        let mut values_str = rest.split('{').nth(1).unwrap_or("").to_string();

        if enum_body_before_closing_brace(&values_str)?.is_none() {
            for line in lines.by_ref() {
                let line = line.trim();
                if is_blank_or_qail_comment(line) {
                    continue;
                }
                values_str.push(' ');
                values_str.push_str(line);
                if enum_body_before_closing_brace(&values_str)?.is_some() {
                    break;
                }
            }
        }

        let values_str = enum_body_before_closing_brace(&values_str)?
            .ok_or_else(|| format!("enum '{}' is missing closing '}}'", name))?;
        let values = parse_enum_values(values_str)?;

        if values.is_empty() {
            return Err(format!("enum '{}' must have at least one value", name));
        }

        Ok(EnumType::new(name, values))
    } else {
        Err("enum definition requires { values }".to_string())
    }
}

fn enum_body_before_closing_brace(raw: &str) -> Result<Option<&str>, String> {
    let mut quote: Option<char> = None;
    let mut chars = raw.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '}' => {
                let rest = &raw[idx + ch.len_utf8()..];
                if !rest.trim().is_empty() {
                    return Err("trailing content after enum block".to_string());
                }
                return Ok(Some(&raw[..idx]));
            }
            _ => {}
        }
    }

    Ok(None)
}

fn parse_enum_values(raw: &str) -> Result<Vec<String>, String> {
    let mut values = Vec::new();
    let mut quote: Option<char> = None;
    let mut start = 0;
    let mut chars = raw.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            ',' => {
                push_enum_value(&mut values, &raw[start..idx])?;
                start = idx + ch.len_utf8();
            }
            _ => {}
        }
    }

    push_enum_value(&mut values, &raw[start..])?;
    let mut seen = HashSet::new();
    for value in &values {
        if !seen.insert(value) {
            return Err(format!("duplicate enum value '{}'", value));
        }
    }
    Ok(values)
}

fn push_enum_value(values: &mut Vec<String>, raw: &str) -> Result<(), String> {
    if raw.trim().is_empty() {
        return Err("enum value is empty".to_string());
    }

    let value = parse_enum_value(raw)?;
    values.push(value);
    Ok(())
}

fn parse_enum_value(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    let Some(quote) = trimmed.chars().next().filter(|ch| matches!(ch, '\'' | '"')) else {
        return Ok(trimmed.to_string());
    };

    let mut value = String::new();
    let mut chars = trimmed.char_indices();
    chars.next();
    let mut chars = chars.peekable();

    while let Some((idx, ch)) = chars.next() {
        if ch == quote {
            if chars.peek().is_some_and(|(_, next)| *next == quote) {
                value.push(quote);
                chars.next();
                continue;
            }

            let after = idx + ch.len_utf8();
            if !trimmed[after..].trim().is_empty() {
                return Err(format!("invalid enum value token '{}'", trimmed));
            }
            return Ok(value);
        }

        value.push(ch);
    }

    Err(format!("unterminated quoted enum value '{}'", trimmed))
}

/// Strip a PostgreSQL 18 `period <col>` marker from the last column of a key
/// list. A marker anywhere else is an error.
fn strip_period_marker(columns: &mut [String]) -> Result<bool, String> {
    let split = |col: &str| -> Option<String> {
        let (keyword, rest) = col.split_once(char::is_whitespace)?;
        keyword
            .eq_ignore_ascii_case("period")
            .then(|| rest.trim().to_string())
    };
    let last = columns.len().saturating_sub(1);
    let mut period = false;
    for (i, col) in columns.iter_mut().enumerate() {
        if let Some(name) = split(col) {
            if i != last {
                return Err(format!(
                    "`period` must mark the last key column, not '{name}'"
                ));
            }
            *col = name;
            period = true;
        }
    }
    Ok(period)
}

/// Parse a table-level PostgreSQL 18 temporal key.
/// Syntax: `primary_key (a, b, during without_overlaps) [constraint name]`
/// or the same with `unique`.
fn parse_temporal_key(line: &str) -> Result<TemporalKey, String> {
    let (primary, rest) = if let Some(rest) = line.strip_prefix("primary_key") {
        (true, rest)
    } else if let Some(rest) = line.strip_prefix("unique") {
        (false, rest)
    } else {
        return Err(format!("expected primary_key or unique key: '{}'", line));
    };
    let rest = rest.trim();
    let inner_start = rest
        .strip_prefix('(')
        .ok_or_else(|| format!("table key missing '(': '{}'", line))?;
    let close = inner_start
        .find(')')
        .ok_or_else(|| format!("table key missing ')': '{}'", line))?;
    let mut columns: Vec<String> = inner_start[..close]
        .split(',')
        .map(|col| col.trim().to_string())
        .collect();
    let last = columns
        .pop()
        .ok_or_else(|| format!("table key has no columns: '{}'", line))?;
    let period = last
        .strip_suffix("without_overlaps")
        .map(str::trim)
        .filter(|col| !col.is_empty())
        .ok_or_else(|| {
            format!(
                "table-level key needs `<range_column> without_overlaps` last (only temporal keys are table-level): '{}'",
                line
            )
        })?
        .to_string();
    if columns.is_empty() {
        return Err(format!(
            "temporal key needs at least one column before the period: '{}'",
            line
        ));
    }
    let mut seen = HashSet::new();
    for col in columns.iter().chain(std::iter::once(&period)) {
        if !is_native_identifier(col) {
            return Err(format!("invalid temporal key column '{}'", col));
        }
        if !seen.insert(col.as_str()) {
            return Err(format!("duplicate temporal key column '{}'", col));
        }
    }
    let trailing = inner_start[close + 1..].trim();
    let name = if trailing.is_empty() {
        None
    } else {
        let name = trailing
            .strip_prefix("constraint ")
            .map(str::trim)
            .filter(|name| is_native_identifier(name))
            .ok_or_else(|| format!("unexpected text after temporal key: '{}'", trailing))?;
        Some(name.to_string())
    };
    Ok(TemporalKey {
        name,
        primary,
        columns,
        period,
    })
}

/// Parse a table-level multi-column foreign key.
/// Syntax: `foreign_key (a, b) references other_table(x, y)`
pub(crate) fn parse_multi_column_fk(line: &str) -> Result<MultiColumnForeignKey, String> {
    let rest = line.strip_prefix("foreign_key").unwrap_or(line).trim();

    // Extract local columns from (...)
    let local_start = rest.find('(').ok_or("foreign_key missing ( for columns")?;
    let local_end = rest.find(')').ok_or("foreign_key missing ) for columns")?;
    let mut local_cols: Vec<String> = rest[local_start + 1..local_end]
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();
    let local_period = strip_period_marker(&mut local_cols)?;
    if local_cols.is_empty() || local_cols.iter().any(|col| col.is_empty()) {
        return Err("foreign_key local columns are required".to_string());
    }
    let mut seen_local_cols = HashSet::new();
    for col in &local_cols {
        if !is_native_identifier(col) {
            return Err(format!("invalid foreign_key local column '{}'", col));
        }
        if !seen_local_cols.insert(col) {
            return Err(format!("duplicate foreign_key local column '{}'", col));
        }
    }

    // After first ) find "references"
    let after_locals = rest[local_end + 1..].trim();
    let ref_part = after_locals
        .strip_prefix("references")
        .ok_or("foreign_key missing 'references' keyword")?
        .trim();

    // Extract ref table and ref columns from table(cols)
    let ref_paren_start = ref_part.find('(').ok_or("foreign_key ref missing (")?;
    let ref_paren_end = ref_part.find(')').ok_or("foreign_key ref missing )")?;

    let ref_table = ref_part[..ref_paren_start].trim().to_string();
    if ref_table.is_empty() {
        return Err("foreign_key referenced table is required".to_string());
    }
    if !is_native_table_ref(&ref_table) {
        return Err(format!(
            "invalid foreign_key referenced table '{}'",
            ref_table
        ));
    }
    let mut ref_cols: Vec<String> = ref_part[ref_paren_start + 1..ref_paren_end]
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();
    let ref_period = strip_period_marker(&mut ref_cols)?;
    if local_period != ref_period {
        return Err("foreign_key `period` must mark the last column on both sides".to_string());
    }
    let trailing = ref_part[ref_paren_end + 1..].trim();
    if ref_cols.is_empty() || ref_cols.iter().any(|col| col.is_empty()) {
        return Err("foreign_key referenced columns are required".to_string());
    }
    let mut seen_ref_cols = HashSet::new();
    for col in &ref_cols {
        if !is_native_identifier(col) {
            return Err(format!("invalid foreign_key referenced column '{}'", col));
        }
        if !seen_ref_cols.insert(col) {
            return Err(format!("duplicate foreign_key referenced column '{}'", col));
        }
    }
    if local_cols.len() != ref_cols.len() {
        return Err("foreign_key local/ref column counts must match".to_string());
    }

    let mut fk = MultiColumnForeignKey::new(local_cols, ref_table, ref_cols);
    fk.period = local_period;
    if !trailing.is_empty() {
        apply_multi_column_fk_options(&mut fk, trailing)?;
    }

    Ok(fk)
}

fn apply_multi_column_fk_options(
    fk: &mut MultiColumnForeignKey,
    trailing: &str,
) -> Result<(), String> {
    let parts: Vec<&str> = trailing.split_whitespace().collect();
    let mut i = 0;
    let mut seen_name = false;
    let mut seen_on_delete = false;
    let mut seen_on_update = false;
    let mut seen_deferrable = false;
    let mut seen_state = HashSet::new();

    while i < parts.len() {
        if apply_fk_state_token(&mut fk.options, parts[i], &mut seen_state)? {
            i += 1;
            continue;
        }
        match parts[i] {
            "constraint" | "name" if i + 1 < parts.len() => {
                if seen_name {
                    return Err("duplicate foreign_key constraint name".to_string());
                }
                let name = parts[i + 1];
                if !is_native_identifier(name) {
                    return Err(format!("invalid foreign_key constraint name '{}'", name));
                }
                seen_name = true;
                fk.name = Some(name.to_string());
                i += 2;
            }
            "constraint" | "name" => {
                return Err(format!("{} requires a constraint name", parts[i]));
            }
            "on_delete" if i + 1 < parts.len() => {
                if seen_on_delete {
                    return Err("duplicate on_delete action".to_string());
                }
                seen_on_delete = true;
                let (action, columns) = parse_fk_on_delete_token(parts[i + 1])?;
                fk.on_delete = action;
                fk.options.on_delete_columns = columns;
                i += 2;
            }
            "on_update" if i + 1 < parts.len() => {
                if seen_on_update {
                    return Err("duplicate on_update action".to_string());
                }
                seen_on_update = true;
                fk.on_update = parse_fk_action_str(parts[i + 1])?;
                i += 2;
            }
            "on_delete" | "on_update" => {
                return Err(format!("{} requires a foreign key action", parts[i]));
            }
            "deferrable" => {
                if seen_deferrable {
                    return Err("duplicate foreign_key deferrable option".to_string());
                }
                seen_deferrable = true;
                fk.deferrable = Deferrable::Deferrable;
                i += 1;
            }
            "initially_deferred" => {
                if seen_deferrable {
                    return Err("duplicate foreign_key deferrable option".to_string());
                }
                seen_deferrable = true;
                fk.deferrable = Deferrable::InitiallyDeferred;
                i += 1;
            }
            "initially_immediate" => {
                if seen_deferrable {
                    return Err("duplicate foreign_key deferrable option".to_string());
                }
                seen_deferrable = true;
                fk.deferrable = Deferrable::InitiallyImmediate;
                i += 1;
            }
            unknown => {
                return Err(format!(
                    "unknown foreign_key option '{}' after references",
                    unknown
                ));
            }
        }
    }

    Ok(())
}

/// Parse a view definition.
/// Syntax: `view name $$ SELECT ... $$`
///     or: `materialized view name $$ SELECT ... $$`
///     or multi-line block
fn parse_view<'a, I: Iterator<Item = &'a str>>(
    first_line: &str,
    lines: &mut std::iter::Peekable<I>,
) -> Result<ViewDef, String> {
    let materialized = first_line.starts_with("materialized ");
    let rest = if materialized {
        first_line
            .strip_prefix("materialized view ")
            .ok_or("Expected 'materialized view' prefix")?
            .trim()
    } else {
        first_line
            .strip_prefix("view ")
            .ok_or("Expected 'view' prefix")?
            .trim()
    };

    if let Some((dollar_pos, delimiter)) = find_dollar_delimiter(rest) {
        // `view <name> [security_invoker] [security_barrier]
        //  [check_option local|cascaded] $$ … $$`. security_invoker makes the
        // view evaluate its base tables with the caller's rights so their RLS
        // still applies (see ViewDef::security_invoker).
        let mut header = rest[..dollar_pos].split_whitespace();
        let name = header.next().unwrap_or("");
        if name.is_empty() {
            return Err("view name is required".to_string());
        }
        if !is_native_table_ref(name) {
            return Err(format!("invalid view name '{}'", name));
        }
        let mut security_invoker = false;
        let mut security_barrier = false;
        let mut check_option = None;
        while let Some(option) = header.next() {
            match option {
                "security_invoker" if !security_invoker => security_invoker = true,
                "security_barrier" if !security_barrier => security_barrier = true,
                "check_option" if check_option.is_none() => {
                    check_option = Some(match header.next() {
                        Some("local") => ViewCheckOption::Local,
                        Some("cascaded") => ViewCheckOption::Cascaded,
                        other => {
                            return Err(format!(
                                "view '{}' check_option must be local or cascaded, got {:?}",
                                name, other
                            ));
                        }
                    });
                }
                other => {
                    return Err(format!(
                        "unknown or duplicate view option '{}' on '{}'",
                        other, name
                    ));
                }
            }
        }
        if materialized && (security_barrier || check_option.is_some()) {
            return Err(format!(
                "materialized view '{}' cannot use security_barrier or check_option",
                name
            ));
        }
        let body = collect_dollar_body(
            &rest[dollar_pos + delimiter.len()..],
            lines,
            &delimiter,
            "view",
        )?;

        let mut view = ViewDef::new(name, body.trim());
        if materialized {
            view = view.materialized();
        }
        if security_invoker {
            view = view.security_invoker();
        }
        if security_barrier {
            view = view.security_barrier();
        }
        if let Some(option) = check_option {
            view = view.check_option(option);
        }
        Ok(view)
    } else {
        Err("view body must be wrapped in a dollar-quoted block".to_string())
    }
}

/// Parse a function definition.
/// Syntax: `function name(args) returns type language lang $$ body $$`
fn parse_function<'a, I: Iterator<Item = &'a str>>(
    first_line: &str,
    lines: &mut std::iter::Peekable<I>,
) -> Result<SchemaFunctionDef, String> {
    let rest = first_line
        .strip_prefix("function ")
        .ok_or("Expected 'function' prefix")?
        .trim();

    // Extract name and args
    let paren_start = rest.find('(').ok_or("function missing (")?;
    let paren_end = find_matching_paren(rest, paren_start).ok_or("function missing )")?;

    let name = rest[..paren_start].trim();
    if name.is_empty() {
        return Err("function name is required".to_string());
    }
    if !is_native_table_ref(name) {
        return Err(format!("invalid function name '{}'", name));
    }
    let args_str = &rest[paren_start + 1..paren_end];
    let args = split_function_args(args_str)?;
    validate_function_args(&args)?;

    let after_args = rest[paren_end + 1..].trim();

    let (body_start_idx, delimiter) = find_dollar_delimiter(after_args)
        .ok_or_else(|| "function body must be wrapped in a dollar-quoted block".to_string())?;
    let header = after_args[..body_start_idx].trim();
    let (returns, language, volatility, options) = parse_function_header(header)?;

    let body = collect_dollar_body(
        &after_args[body_start_idx + delimiter.len()..],
        lines,
        &delimiter,
        "function",
    )?
    .trim()
    .to_string();

    let mut func = SchemaFunctionDef::new(name, &returns, body);
    func.language = language;
    func.args = args;
    func.volatility = volatility;
    func.options = options;

    Ok(func)
}

/// Function header option keywords that follow `language`/volatility.
const FUNCTION_OPTION_KEYWORDS: &[&str] = &[
    "strict",
    "security_definer",
    "leakproof",
    "parallel",
    "cost",
    "rows",
    "set",
];

/// Parse a qail double-quoted string starting at `raw[0]`; returns the
/// unescaped value and the byte length consumed.
fn parse_qail_quoted_prefix(raw: &str) -> Option<(String, usize)> {
    let mut chars = raw.char_indices().peekable();
    if chars.next()?.1 != '"' {
        return None;
    }
    let mut value = String::new();
    while let Some((idx, ch)) = chars.next() {
        if ch == '"' {
            if chars.peek().is_some_and(|(_, next)| *next == '"') {
                chars.next();
                value.push('"');
                continue;
            }
            return Some((value, idx + 1));
        }
        value.push(ch);
    }
    None
}

fn find_matching_paren(raw: &str, open_idx: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut chars = raw[open_idx..].char_indices().peekable();

    while let Some((relative_idx, ch)) = chars.next() {
        let idx = open_idx + relative_idx;

        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => depth += 1,
            ')' => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(idx);
                }
            }
            _ => {}
        }
    }

    None
}

fn split_function_args(args: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut chars = args.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => depth += 1,
            ')' => {
                if depth == 0 {
                    return Err("unbalanced parentheses in function arguments".to_string());
                }
                depth -= 1;
            }
            ',' if depth == 0 => {
                let arg = args[start..idx].trim();
                if arg.is_empty() {
                    return Err("empty function argument".to_string());
                }
                out.push(arg.to_string());
                start = idx + ch.len_utf8();
            }
            _ => {}
        }
    }

    if quote.is_some() {
        return Err("unterminated quote in function arguments".to_string());
    }
    if depth != 0 {
        return Err("unbalanced parentheses in function arguments".to_string());
    }
    let arg = args[start..].trim();
    if arg.is_empty() {
        if !args.trim().is_empty() {
            return Err("empty function argument".to_string());
        }
    } else {
        out.push(arg.to_string());
    }

    Ok(out)
}

fn validate_function_args(args: &[String]) -> Result<(), String> {
    let mut seen_names = HashSet::new();
    for arg in args {
        let Some(name) = function_arg_name(arg)? else {
            continue;
        };
        let key = name.to_ascii_lowercase();
        if !seen_names.insert(key) {
            return Err(format!("duplicate function argument '{}'", name));
        }
    }
    Ok(())
}

fn function_arg_name(arg: &str) -> Result<Option<&str>, String> {
    let mut parts = arg.split_whitespace();
    let Some(first) = parts.next() else {
        return Ok(None);
    };
    let second = parts.next();
    let name = if matches!(
        first.to_ascii_lowercase().as_str(),
        "in" | "out" | "inout" | "variadic"
    ) {
        let Some(name) = second else {
            return Err(format!(
                "function argument mode '{}' requires a name",
                first
            ));
        };
        name
    } else if second.is_some() {
        first
    } else {
        return Ok(None);
    };
    if !is_native_identifier(name) {
        return Err(format!("invalid function argument name '{}'", name));
    }
    Ok(Some(name))
}

#[derive(Debug)]
struct HeaderWord {
    start: usize,
    end: usize,
    depth: usize,
}

type FunctionHeader = (String, String, Option<String>, crate::ast::FunctionOptions);

fn parse_function_header(header: &str) -> Result<FunctionHeader, String> {
    let words = header_word_spans(header);
    let returns_matches: Vec<usize> = words
        .iter()
        .enumerate()
        .filter_map(|(idx, word)| {
            (word.depth == 0 && header[word.start..word.end].eq_ignore_ascii_case("returns"))
                .then_some(idx)
        })
        .collect();
    if returns_matches.len() > 1 {
        return Err("function has duplicate returns clauses".to_string());
    }
    let language_matches: Vec<usize> = words
        .iter()
        .enumerate()
        .filter_map(|(idx, word)| {
            (word.depth == 0 && header[word.start..word.end].eq_ignore_ascii_case("language"))
                .then_some(idx)
        })
        .collect();
    if language_matches.len() > 1 {
        return Err("function has duplicate language clauses".to_string());
    }
    let returns_idx = returns_matches.first().copied();
    let language_idx = language_matches.first().copied();
    let volatility_matches: Vec<usize> = words
        .iter()
        .enumerate()
        .filter_map(|(idx, word)| {
            if word.depth != 0 {
                return None;
            }
            matches!(
                header[word.start..word.end].to_ascii_lowercase().as_str(),
                "volatile" | "stable" | "immutable"
            )
            .then_some(idx)
        })
        .collect();
    if volatility_matches.len() > 1 {
        return Err("function has duplicate volatility clauses".to_string());
    }
    let volatility_idx = volatility_matches.first().copied();
    let option_idxs: Vec<usize> = words
        .iter()
        .enumerate()
        .filter_map(|(idx, word)| {
            (word.depth == 0
                && FUNCTION_OPTION_KEYWORDS
                    .contains(&header[word.start..word.end].to_ascii_lowercase().as_str()))
            .then_some(idx)
        })
        .collect();

    let returns_idx = returns_idx.ok_or_else(|| "function missing returns clause".to_string())?;
    let start = words[returns_idx].end;
    let end = [language_idx, volatility_idx]
        .into_iter()
        .flatten()
        .chain(option_idxs.iter().copied())
        .filter(|next_idx| *next_idx > returns_idx)
        .min()
        .map(|next_idx| words[next_idx].start)
        .unwrap_or(header.len());
    let returns = header[start..end].trim();
    if returns.is_empty() {
        return Err("function returns clause requires a type".to_string());
    }

    let language_idx =
        language_idx.ok_or_else(|| "function missing language clause".to_string())?;
    let language = words
        .get(language_idx + 1)
        .map(|word| header[word.start..word.end].to_string())
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| "function language clause requires a language".to_string())?;
    if !is_native_identifier(&language) {
        return Err(format!("invalid function language '{}'", language));
    }

    let volatility =
        volatility_idx.map(|idx| header[words[idx].start..words[idx].end].to_ascii_lowercase());

    let mut covered = vec![false; words.len()];
    covered[returns_idx] = true;
    for (idx, word) in words.iter().enumerate() {
        if word.start >= start && word.end <= end {
            covered[idx] = true;
        }
    }
    covered[language_idx] = true;
    if let Some(language_value_idx) = language_idx.checked_add(1)
        && language_value_idx < covered.len()
    {
        covered[language_value_idx] = true;
    }
    if let Some(idx) = volatility_idx {
        covered[idx] = true;
    }

    let mut options = crate::ast::FunctionOptions::default();
    let mut seen_options = HashSet::new();
    for &idx in &option_idxs {
        if covered[idx] {
            // A value word of an earlier option (e.g. `set "rows TO 5"`).
            continue;
        }
        let keyword = header[words[idx].start..words[idx].end].to_ascii_lowercase();
        if keyword != "set" && !seen_options.insert(keyword.clone()) {
            return Err(format!("function has duplicate {keyword} clauses"));
        }
        covered[idx] = true;
        let value_word = words.get(idx + 1);
        let mut take_value = |label: &str| -> Result<String, String> {
            let word = value_word.ok_or_else(|| format!("function {label} requires a value"))?;
            covered[idx + 1] = true;
            Ok(header[word.start..word.end].to_string())
        };
        match keyword.as_str() {
            "strict" => options.strict = true,
            "security_definer" => options.security_definer = true,
            "leakproof" => options.leakproof = true,
            "parallel" => {
                let value = take_value("parallel")?.to_ascii_lowercase();
                if !matches!(value.as_str(), "safe" | "restricted" | "unsafe") {
                    return Err(format!("invalid function parallel mode '{value}'"));
                }
                options.parallel = Some(value);
            }
            "cost" | "rows" => {
                let value = take_value(&keyword)?;
                if !value.parse::<f64>().is_ok_and(|n| n.is_finite() && n > 0.0) {
                    return Err(format!("invalid function {keyword} '{value}'"));
                }
                if keyword == "cost" {
                    options.cost = Some(value);
                } else {
                    options.rows = Some(value);
                }
            }
            _ => {
                let word = value_word.ok_or("function set requires a quoted setting")?;
                let (value, consumed) = parse_qail_quoted_prefix(&header[word.start..])
                    .ok_or("function set requires a quoted setting")?;
                let value_end = word.start + consumed;
                for (other_idx, other) in words.iter().enumerate() {
                    if other.start >= word.start && other.end <= value_end {
                        covered[other_idx] = true;
                    }
                }
                if value.trim().is_empty() {
                    return Err("function set setting is empty".to_string());
                }
                options.config.push(value);
            }
        }
    }

    for (idx, word) in words.iter().enumerate() {
        if !covered[idx] {
            return Err(format!(
                "unknown function header token '{}'",
                &header[word.start..word.end]
            ));
        }
    }

    Ok((returns.to_string(), language, volatility, options))
}

fn header_word_spans(header: &str) -> Vec<HeaderWord> {
    let mut words = Vec::new();
    let mut start: Option<usize> = None;
    let mut start_depth = 0usize;
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut chars = header.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        if ch.is_whitespace() {
            if let Some(word_start) = start.take() {
                words.push(HeaderWord {
                    start: word_start,
                    end: idx,
                    depth: start_depth,
                });
            }
            continue;
        }

        if start.is_none() {
            start = Some(idx);
            start_depth = depth;
        }

        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }

    if let Some(word_start) = start {
        words.push(HeaderWord {
            start: word_start,
            end: header.len(),
            depth: start_depth,
        });
    }

    words
}

fn find_dollar_delimiter(raw: &str) -> Option<(usize, String)> {
    let mut search_start = 0;
    while let Some(relative_open) = raw[search_start..].find('$') {
        let open = search_start + relative_open;
        let tag_start = open + 1;
        let relative_close = raw[tag_start..].find('$')?;
        let close = tag_start + relative_close;
        let tag = &raw[tag_start..close];
        if tag
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        {
            return Some((open, raw[open..=close].to_string()));
        }
        search_start = tag_start;
    }

    None
}

fn collect_dollar_body<'a, I: Iterator<Item = &'a str>>(
    first_fragment: &str,
    lines: &mut std::iter::Peekable<I>,
    delimiter: &str,
    kind: &str,
) -> Result<String, String> {
    let mut body = String::new();
    if let Some(closing) = first_fragment.find(delimiter) {
        body.push_str(&first_fragment[..closing]);
        let trailing = &first_fragment[closing + delimiter.len()..];
        if !trailing.trim().is_empty() {
            return Err(format!(
                "{kind} body has trailing content after closing delimiter"
            ));
        }
        return Ok(body);
    }

    body.push_str(first_fragment);
    for line in lines.by_ref() {
        if let Some(closing) = line.find(delimiter) {
            body.push('\n');
            body.push_str(&line[..closing]);
            let trailing = &line[closing + delimiter.len()..];
            if !trailing.trim().is_empty() {
                return Err(format!(
                    "{kind} body has trailing content after closing delimiter"
                ));
            }
            return Ok(body);
        }
        body.push('\n');
        body.push_str(line);
    }

    Err(format!(
        "{kind} body is missing closing delimiter {delimiter}"
    ))
}

/// Parse a trigger definition.
/// Syntax: `trigger name on table before|after insert|update|delete execute function_name`
fn parse_trigger(line: &str) -> Result<SchemaTriggerDef, String> {
    let rest = line
        .strip_prefix("trigger ")
        .ok_or("Expected 'trigger' prefix")?
        .trim();
    let parts: Vec<&str> = rest.split_whitespace().collect();

    if parts.len() < 6 {
        return Err("trigger requires: name on table timing event execute func".to_string());
    }

    let name = parts[0];
    if !is_native_identifier(name) {
        return Err(format!("invalid trigger name '{}'", name));
    }

    // Find "on" keyword
    let on_idx = parts
        .iter()
        .position(|&p| p == "on")
        .ok_or("trigger missing 'on' keyword")?;
    let table = parts.get(on_idx + 1).ok_or("trigger missing table name")?;
    if !is_native_table_ref(table) {
        return Err(format!("invalid trigger table '{}'", table));
    }

    let timing = parts
        .get(on_idx + 2)
        .ok_or("trigger missing timing")?
        .to_uppercase();
    if !matches!(timing.as_str(), "BEFORE" | "AFTER") {
        return Err(format!("unsupported trigger timing: {timing}"));
    }

    // Collect events (INSERT, UPDATE, DELETE, etc.) until "execute"
    let mut events = Vec::new();
    let mut update_columns = Vec::new();
    let mut exec_idx = None;
    for (j, part) in parts.iter().enumerate().skip(on_idx + 3) {
        if part.eq_ignore_ascii_case("execute") {
            exec_idx = Some(j);
            break;
        }
    }

    let exec_idx = exec_idx.ok_or("trigger missing 'execute' keyword")?;
    let mut event_tokens = &parts[on_idx + 3..exec_idx];

    // Clauses between the events and `execute`:
    // `for_each_statement`, `old_table <name>`, `new_table <name>`.
    let mut for_each_row = true;
    let mut old_table = None;
    let mut new_table = None;
    if let Some(clause_start) = event_tokens.iter().position(|tok| {
        matches!(
            *tok,
            "for_each_statement" | "for_each_row" | "old_table" | "new_table"
        )
    }) {
        let clause_tokens = &event_tokens[clause_start..];
        event_tokens = &event_tokens[..clause_start];
        let mut seen_clauses = HashSet::new();
        let mut j = 0;
        while j < clause_tokens.len() {
            let clause = clause_tokens[j];
            let key = if clause.starts_with("for_each_") {
                "for_each"
            } else {
                clause
            };
            if !seen_clauses.insert(key) {
                return Err(format!("duplicate trigger clause '{}'", clause));
            }
            match clause {
                "for_each_statement" => for_each_row = false,
                "for_each_row" => for_each_row = true,
                "old_table" | "new_table" => {
                    let name = clause_tokens
                        .get(j + 1)
                        .ok_or_else(|| format!("trigger {clause} requires a name"))?;
                    if !is_native_identifier(name) {
                        return Err(format!("invalid trigger {clause} name '{}'", name));
                    }
                    if clause == "old_table" {
                        old_table = Some(name.to_string());
                    } else {
                        new_table = Some(name.to_string());
                    }
                    j += 1;
                }
                other => return Err(format!("unknown trigger clause '{}'", other)),
            }
            j += 1;
        }
    }

    let mut chunks: Vec<Vec<&str>> = Vec::new();
    let mut current = Vec::new();
    for tok in event_tokens {
        if tok.eq_ignore_ascii_case("or") {
            if !current.is_empty() {
                chunks.push(current);
                current = Vec::new();
            }
            continue;
        }
        current.push(*tok);
    }
    if !current.is_empty() {
        chunks.push(current);
    }

    let mut seen_events = HashSet::new();
    for chunk in chunks {
        if chunk.is_empty() {
            continue;
        }
        if chunk.len() >= 3
            && chunk[0].eq_ignore_ascii_case("update")
            && chunk[1].eq_ignore_ascii_case("of")
        {
            if !seen_events.insert("UPDATE".to_string()) {
                return Err("duplicate trigger event: UPDATE".to_string());
            }
            events.push("UPDATE".to_string());
            let before_count = update_columns.len();
            let mut seen_cols = HashSet::new();
            let cols = chunk[2..].join(" ");
            for col in cols.split(',') {
                let c = col.trim();
                if c.is_empty() {
                    return Err("trigger update of contains an empty column".to_string());
                }
                if !seen_cols.insert(c.to_string()) {
                    return Err(format!("duplicate trigger update column '{}'", c));
                }
                if !is_native_identifier(c) {
                    return Err(format!("invalid trigger update column '{}'", c));
                }
                update_columns.push(c.to_string());
            }
            if update_columns.len() == before_count {
                return Err("trigger update of requires at least one column".to_string());
            }
            continue;
        }
        let event = chunk.join(" ").to_uppercase();
        if !matches!(event.as_str(), "INSERT" | "UPDATE" | "DELETE" | "TRUNCATE") {
            return Err(format!("unsupported trigger event: {event}"));
        }
        if !seen_events.insert(event.clone()) {
            return Err(format!("duplicate trigger event: {event}"));
        }
        events.push(event);
    }
    if events.is_empty() {
        return Err("trigger requires at least one event".to_string());
    }

    // Arguments may contain spaces, so the call is the raw text after the
    // `execute` token, not the remaining whitespace tokens. `parts` are
    // subslices of `rest`, so the pointer difference is a byte offset.
    let exec_tok = parts[exec_idx];
    let call_start = exec_tok.as_ptr() as usize - rest.as_ptr() as usize + exec_tok.len();
    let call = rest[call_start..].trim();
    if call.is_empty() {
        return Err("trigger missing function name".to_string());
    }
    // `execute f('a', 42) when (cond)`: the call, then an optional WHEN.
    let (func_name, func_args, after_call) = split_trigger_function_call(call)?;
    let mut condition = None;
    let after_call = after_call.trim();
    if !after_call.is_empty() {
        let Some(raw) = after_call
            .strip_prefix("when")
            .filter(|raw| raw.starts_with(char::is_whitespace))
        else {
            return Err("trailing content after trigger function".to_string());
        };
        // Take the raw text so whitespace inside literals survives.
        let raw = raw.trim();
        let close = find_matching_paren(raw, 0)
            .filter(|close| raw.starts_with('(') && *close == raw.len() - 1)
            .ok_or("trigger when condition must be wrapped in parentheses")?;
        let inner = raw[1..close].trim();
        if inner.is_empty() {
            return Err("trigger when condition is empty".to_string());
        }
        condition = Some(inner.to_string());
    }

    let mut trigger = SchemaTriggerDef::new(name, *table, func_name);
    trigger.timing = timing;
    trigger.events = events;
    trigger.update_columns = update_columns;
    trigger.for_each_row = for_each_row;
    trigger.old_table = old_table;
    trigger.new_table = new_table;
    trigger.condition = condition;
    trigger.execute_args = func_args;

    Ok(trigger)
}

/// Parse a trigger function call: `func`, `func()`, or `func('a', 42)`.
///
/// Accepts what `pg_get_triggerdef` prints after `EXECUTE FUNCTION` (and so
/// what `qail pull` writes): single-quoted strings with `''` escapes. Also
/// accepts unsigned numeric constants, which PostgreSQL converts to strings;
/// an integer that fits `int4` is stored as PostgreSQL prints it (`007` →
/// `"7"`). Bare identifiers are rejected: PostgreSQL case-folds them, so
/// they must be written quoted.
pub fn parse_trigger_function_call(call: &str) -> Result<(String, Vec<String>), String> {
    let (name, args, rest) = split_trigger_function_call(call)?;
    if !rest.trim().is_empty() {
        return Err("trailing content after trigger function".to_string());
    }
    Ok((name, args))
}

/// Parse the leading function call; returns name, arguments and the text
/// after the call (empty, or a clause that follows it).
fn split_trigger_function_call(call: &str) -> Result<(String, Vec<String>, &str), String> {
    let call = call.trim();
    let name_end = call
        .find(|ch: char| ch == '(' || ch.is_whitespace())
        .unwrap_or(call.len());
    let name = &call[..name_end];
    if !is_native_table_ref(name) {
        return Err(format!("invalid trigger function '{}'", name));
    }
    let rest = call[name_end..].trim_start();
    let Some(mut rest) = rest.strip_prefix('(') else {
        return Ok((name.to_string(), Vec::new(), rest));
    };

    let mut args = Vec::new();
    rest = rest.trim_start();
    if let Some(after) = rest.strip_prefix(')') {
        rest = after;
    } else {
        loop {
            let (arg, after) = parse_trigger_function_arg(rest, name)?;
            args.push(arg);
            let after = after.trim_start();
            if let Some(after) = after.strip_prefix(',') {
                rest = after.trim_start();
            } else if let Some(after) = after.strip_prefix(')') {
                rest = after;
                break;
            } else {
                return Err(format!(
                    "trigger function '{}' arguments must be separated by ',' and closed by ')'",
                    name
                ));
            }
        }
    }
    Ok((name.to_string(), args, rest.trim_start()))
}

/// Parse one trigger argument; returns its string value and the remaining input.
fn parse_trigger_function_arg<'a>(input: &'a str, func: &str) -> Result<(String, &'a str), String> {
    if let Some(body) = input.strip_prefix('\'') {
        let mut value = String::new();
        let mut chars = body.char_indices();
        while let Some((i, ch)) = chars.next() {
            if ch != '\'' {
                value.push(ch);
                continue;
            }
            if body[i + 1..].starts_with('\'') {
                value.push('\'');
                chars.next();
                continue;
            }
            return Ok((value, &body[i + 1..]));
        }
        return Err(format!(
            "unterminated string argument in trigger function '{}'",
            func
        ));
    }

    let end = input
        .find(|ch: char| ch == ',' || ch == ')' || ch.is_whitespace())
        .unwrap_or(input.len());
    let token = &input[..end];
    let is_numeric = match token.split_once('.') {
        None => !token.is_empty() && token.bytes().all(|b| b.is_ascii_digit()),
        Some((int, frac)) => {
            !frac.is_empty()
                && int.bytes().all(|b| b.is_ascii_digit())
                && frac.bytes().all(|b| b.is_ascii_digit())
        }
    };
    if !is_numeric {
        return Err(format!(
            "unsupported argument '{}' in trigger function '{}' (use a quoted string or an unsigned number)",
            token, func
        ));
    }
    // PostgreSQL's grammar turns an int4 constant into its printed form and
    // keeps every other numeric constant as written.
    let value = match token.parse::<i32>() {
        Ok(n) if !token.contains('.') => n.to_string(),
        _ => token.to_string(),
    };
    Ok((value, &input[end..]))
}

/// Parse GRANT/REVOKE.
/// Syntax: `grant select, insert on users to app_role`
///     or: `revoke all on users from public`
fn parse_grant(line: &str) -> Result<Grant, String> {
    let is_revoke = line.starts_with("revoke ");
    let rest = if is_revoke {
        line.strip_prefix("revoke ")
            .ok_or("Expected 'revoke' prefix")?
    } else {
        line.strip_prefix("grant ")
            .ok_or("Expected 'grant' prefix")?
    }
    .trim();

    // Find "on" keyword
    let on_idx = rest
        .find(" on ")
        .ok_or("grant/revoke missing 'on' keyword")?;
    let privs_str = &rest[..on_idx].trim();
    let after_on = rest[on_idx + 4..].trim();

    // Find "to" or "from" keyword
    let (obj_str, role_str) = if is_revoke {
        split_grant_subject(after_on, "from")
            .ok_or_else(|| "revoke missing 'from' keyword".to_string())?
    } else {
        split_grant_subject(after_on, "to")
            .ok_or_else(|| "grant missing 'to' keyword".to_string())?
    };
    if obj_str.trim().is_empty() {
        return Err("grant/revoke object is required".to_string());
    }
    if role_str.trim().is_empty() {
        return Err("grant/revoke role is required".to_string());
    }

    let mut privileges = Vec::new();
    let mut seen_privileges = HashSet::new();
    for raw_privilege in privs_str.split(',') {
        let privilege_key = raw_privilege.trim().to_uppercase();
        let privilege = parse_privilege(raw_privilege)?;
        if privilege_key == "ALL" && !seen_privileges.is_empty()
            || privilege_key != "ALL" && seen_privileges.contains("ALL")
        {
            return Err("ALL privilege cannot be combined with specific privileges".to_string());
        }
        if !seen_privileges.insert(privilege_key.clone()) {
            return Err(format!("duplicate grant/revoke privilege: {privilege_key}"));
        }
        privileges.push(privilege);
    }

    if is_revoke {
        Ok(Grant::revoke(privileges, obj_str.trim(), role_str.trim()))
    } else {
        Ok(Grant::new(privileges, obj_str.trim(), role_str.trim()))
    }
}

fn split_grant_subject(after_on: &str, keyword: &str) -> Option<(String, String)> {
    let parts: Vec<&str> = after_on.split_whitespace().collect();
    let idx = parts
        .iter()
        .position(|part| part.eq_ignore_ascii_case(keyword))?;
    Some((parts[..idx].join(" "), parts[idx + 1..].join(" ")))
}

fn parse_privilege(raw: &str) -> Result<Privilege, String> {
    match raw.trim().to_uppercase().as_str() {
        "ALL" => Ok(Privilege::All),
        "SELECT" => Ok(Privilege::Select),
        "INSERT" => Ok(Privilege::Insert),
        "UPDATE" => Ok(Privilege::Update),
        "DELETE" => Ok(Privilege::Delete),
        "USAGE" => Ok(Privilege::Usage),
        "EXECUTE" => Ok(Privilege::Execute),
        "" => Err("grant/revoke privilege is empty".to_string()),
        other => Err(format!("unknown grant/revoke privilege: {other}")),
    }
}

/// Parse QAIL FK action string to FkAction enum.
/// Accepts: cascade, set_null, set_default, restrict, no_action
fn parse_fk_action_str(s: &str) -> Result<FkAction, String> {
    match s {
        "cascade" => Ok(FkAction::Cascade),
        "set_null" => Ok(FkAction::SetNull),
        "set_default" => Ok(FkAction::SetDefault),
        "restrict" => Ok(FkAction::Restrict),
        "no_action" => Ok(FkAction::NoAction),
        other => Err(format!("unknown foreign key action: {other}")),
    }
}

/// `on_delete` token: an action, optionally with a column subset written as
/// `set_null(a,b)` / `set_default(a)` (PostgreSQL 15+).
fn parse_fk_on_delete_token(token: &str) -> Result<(FkAction, Vec<String>), String> {
    let Some((action, rest)) = token.split_once('(') else {
        return Ok((parse_fk_action_str(token)?, Vec::new()));
    };
    let action = parse_fk_action_str(action)?;
    if !matches!(action, FkAction::SetNull | FkAction::SetDefault) {
        return Err(format!(
            "on_delete column list requires set_null or set_default: {token}"
        ));
    }
    let inner = rest
        .strip_suffix(')')
        .ok_or_else(|| format!("unclosed on_delete column list: {token}"))?;
    let columns = inner
        .split(',')
        .map(|col| col.trim().to_string())
        .collect::<Vec<_>>();
    if columns.iter().any(|col| !is_native_identifier(col)) {
        return Err(format!("invalid on_delete column list: {token}"));
    }
    Ok((action, columns))
}

/// Shared parsing for the FK state tokens accepted after a column FK and a
/// table-level `foreign_key` line. Returns false when `token` is not one.
fn apply_fk_state_token(
    options: &mut ForeignKeyOptions,
    token: &str,
    seen: &mut HashSet<&'static str>,
) -> Result<bool, String> {
    let key = match token {
        "match_full" => "match_full",
        "not_valid" => "not_valid",
        "not_enforced" => "not_enforced",
        _ => return Ok(false),
    };
    if !seen.insert(key) {
        return Err(format!("duplicate foreign key option '{}'", key));
    }
    match key {
        "match_full" => options.match_full = true,
        "not_valid" => options.not_valid = true,
        _ => options.not_enforced = true,
    }
    Ok(true)
}

fn apply_fk_action_options(
    mut col: Column,
    parts: &[&str],
    i: &mut usize,
) -> Result<Column, String> {
    let mut seen_on_delete = false;
    let mut seen_on_update = false;
    let mut seen_deferrable = false;
    let mut seen_state = HashSet::new();
    while *i + 1 < parts.len() {
        if let Some(fk) = col.foreign_key.as_mut()
            && apply_fk_state_token(&mut fk.options, parts[*i + 1], &mut seen_state)?
        {
            *i += 1;
            continue;
        }
        match parts[*i + 1] {
            "on_delete" if *i + 2 < parts.len() => {
                if seen_on_delete {
                    return Err("duplicate on_delete action".to_string());
                }
                seen_on_delete = true;
                let (action, columns) = parse_fk_on_delete_token(parts[*i + 2])?;
                col = col.on_delete(action);
                if let Some(fk) = col.foreign_key.as_mut() {
                    fk.options.on_delete_columns = columns;
                }
                *i += 2;
            }
            "on_update" if *i + 2 < parts.len() => {
                if seen_on_update {
                    return Err("duplicate on_update action".to_string());
                }
                seen_on_update = true;
                let action = parse_fk_action_str(parts[*i + 2])?;
                col = col.on_update(action);
                *i += 2;
            }
            "on_delete" | "on_update" => {
                return Err(format!("{} requires a foreign key action", parts[*i + 1]));
            }
            "deferrable" => {
                if seen_deferrable {
                    return Err("duplicate foreign key deferrable option".to_string());
                }
                seen_deferrable = true;
                col = col.deferrable();
                *i += 1;
            }
            "initially_deferred" => {
                if seen_deferrable {
                    return Err("duplicate foreign key deferrable option".to_string());
                }
                seen_deferrable = true;
                col = col.initially_deferred();
                *i += 1;
            }
            "initially_immediate" => {
                if seen_deferrable {
                    return Err("duplicate foreign key deferrable option".to_string());
                }
                seen_deferrable = true;
                col = col.initially_immediate();
                *i += 1;
            }
            _ => break,
        }
    }

    Ok(col)
}

fn parse_fk_reference_target(raw: &str) -> Result<(&str, &str), String> {
    let paren_start = raw
        .find('(')
        .ok_or_else(|| format!("invalid foreign key reference target: {raw}"))?;
    let paren_end = raw[paren_start + 1..]
        .find(')')
        .map(|idx| paren_start + 1 + idx)
        .ok_or_else(|| format!("invalid foreign key reference target: {raw}"))?;
    if !raw[paren_end + 1..].trim().is_empty() {
        return Err(format!(
            "trailing content in foreign key reference target: {raw}"
        ));
    }

    let table = raw[..paren_start].trim();
    let column = raw[paren_start + 1..paren_end].trim();
    if !is_native_table_ref(table) || !is_native_identifier(column) {
        return Err(format!("invalid foreign key reference target: {raw}"));
    }

    Ok((table, column))
}

fn is_native_table_ref(value: &str) -> bool {
    let mut parts = value.split('.');
    let Some(first) = parts.next() else {
        return false;
    };
    !first.is_empty() && is_native_identifier(first) && parts.all(is_native_identifier)
}

fn is_native_column_ref(value: &str) -> bool {
    let parts: Vec<&str> = value.split('.').collect();
    parts.len() >= 2 && parts.iter().all(|part| is_native_identifier(part))
}

fn is_native_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

fn parse_index_method_str(s: &str) -> Result<IndexMethod, String> {
    match s.trim().to_ascii_lowercase().as_str() {
        "btree" => Ok(IndexMethod::BTree),
        "hash" => Ok(IndexMethod::Hash),
        "gin" => Ok(IndexMethod::Gin),
        "gist" => Ok(IndexMethod::Gist),
        "brin" => Ok(IndexMethod::Brin),
        "spgist" => Ok(IndexMethod::SpGist),
        "hnsw" => Ok(IndexMethod::Hnsw),
        "ivfflat" => Ok(IndexMethod::IvfFlat),
        "" => Err("index method is empty".to_string()),
        other => Err(format!("unknown index method: {other}")),
    }
}

fn is_column_constraint_keyword(token: &str) -> bool {
    matches!(
        token,
        "primary_key"
            | "not_null"
            | "nullable"
            | "unique"
            | "default"
            | "generated_identity"
            | "generated_by_default_identity"
            | "references"
            | "on_delete"
            | "on_update"
            | "deferrable"
            | "initially_deferred"
            | "initially_immediate"
            | "check_name"
            | "match_full"
            | "not_valid"
            | "not_enforced"
            | "collate"
    ) || token.starts_with("check(")
        || token.starts_with("generated_stored(")
        || token.starts_with("generated_virtual(")
        || token.starts_with("generated_identity(")
        || token.starts_with("generated_by_default_identity(")
}

/// Parse a QAIL check expression string into a CheckExpr.
/// Supports:
///   "col >= 0"           → GreaterOrEqual
///   "col > 0"            → GreaterThan
///   "col <= 100"         → LessOrEqual
///   "col < 100"          → LessThan
///   "col between 0 200"  → Between
///   "col >= 0 and col <= 200" → And(GreaterOrEqual, LessOrEqual)
pub fn parse_check_expr_fragment(s: &str) -> Option<CheckExpr> {
    parse_check_expr_from_qail(s)
}

thread_local! {
    static CHECK_PARSE_302: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Runs `f` with CHECK expressions read as qail 3.0.2 and earlier read them:
/// leaf forms tried first, then a split on the first `and`, then on `or`.
/// That reading is wrong (`a and b or c` became `a and (b or c)`, and a
/// literal cast could swallow an arm), but migration receipts stored by those
/// releases hold checksums of it. Only receipt checks use this, to recognise
/// an unchanged file that was applied by them.
pub fn with_qail_302_check_parse<T>(f: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            CHECK_PARSE_302.with(|flag| flag.set(self.0));
        }
    }
    let _restore = Restore(CHECK_PARSE_302.with(|flag| flag.replace(true)));
    f()
}

fn check_parse_302() -> bool {
    CHECK_PARSE_302.with(std::cell::Cell::get)
}

fn parse_check_expr_from_qail(s: &str) -> Option<CheckExpr> {
    if check_parse_302() {
        return parse_check_expr_from_qail_302(s);
    }
    let s = strip_wrapping_check_parens(s.trim()).trim();

    // Boolean operators split before any leaf form is tried, loosest first
    // (SQL: OR, then AND, then NOT). A leaf tried first can swallow the rest:
    // `x <> 'a'::text or y IS NULL` read as a literal cast to a type named
    // "text or y IS NULL", and the OR arm was gone from the built CHECK.
    if let Some(or_pos) = find_top_level_operator(s, " or ") {
        let left = parse_check_expr_from_qail(&s[..or_pos])?;
        let right = parse_check_expr_from_qail(&s[or_pos + 4..])?;
        return Some(CheckExpr::Or(Box::new(left), Box::new(right)));
    }
    if let Some(and_pos) = find_top_level_conjunction(s) {
        let left = parse_check_expr_from_qail(&s[..and_pos])?;
        let right = parse_check_expr_from_qail(&s[and_pos + 5..])?;
        return Some(CheckExpr::And(Box::new(left), Box::new(right)));
    }
    if let Some(operand) = strip_not_prefix(s) {
        let inner = parse_check_expr_from_qail(operand)?;
        return Some(CheckExpr::Not(Box::new(inner)));
    }
    parse_check_leaf(s, None)
}

/// The qail 3.0.2 reading (see [`with_qail_302_check_parse`]). Frozen.
fn parse_check_expr_from_qail_302(s: &str) -> Option<CheckExpr> {
    let s = strip_wrapping_check_parens(s.trim()).trim();
    parse_check_leaf(s, Some(split_check_302))
}

/// 3.0.2's boolean split, which it ran between its two groups of leaf forms.
/// `Some(result)` when it split (`result` is `None` if an operand failed).
fn split_check_302(s: &str) -> Option<Option<CheckExpr>> {
    if let Some(and_pos) = find_top_level_operator(s, " and ") {
        return Some((|| {
            let left = parse_check_expr_from_qail_302(&s[..and_pos])?;
            let right = parse_check_expr_from_qail_302(&s[and_pos + 5..])?;
            Some(CheckExpr::And(Box::new(left), Box::new(right)))
        })());
    }
    if let Some(or_pos) = find_top_level_operator(s, " or ") {
        return Some((|| {
            let left = parse_check_expr_from_qail_302(&s[..or_pos])?;
            let right = parse_check_expr_from_qail_302(&s[or_pos + 4..])?;
            Some(CheckExpr::Or(Box::new(left), Box::new(right)))
        })());
    }
    None
}

type CheckSplit302 = fn(&str) -> Option<Option<CheckExpr>>;

/// One CHECK operand with no top-level `and` / `or` left (or, for 3.0.2, the
/// whole expression with its split run between the two groups of forms).
fn parse_check_leaf(s: &str, split_302: Option<CheckSplit302>) -> Option<CheckExpr> {
    // Try "col between low high"
    let parts: Vec<&str> = s.split_whitespace().collect();
    if parts.len() == 4 && parts[1] == "between" {
        let col = parts[0].to_string();
        let low = parts[2].parse::<i64>().ok()?;
        let high = parts[3].parse::<i64>().ok()?;
        return Some(CheckExpr::Between {
            column: col,
            low,
            high,
        });
    }

    // Try "col in [a, b, \"c,d\"]"
    if let Some(expr) = parse_check_in_expr(s) {
        return Some(expr);
    }

    // Try Postgres introspection form:
    //   (col)::text = ANY (ARRAY[('a'::varchar)::text, ('b'::varchar)::text])
    if let Some(expr) = parse_postgres_any_array_check_expr(s) {
        return Some(expr);
    }

    // Try Postgres regex check form: (col)::text ~ 'pattern'::text
    if let Some(expr) = parse_postgres_regex_check_expr(s) {
        return Some(expr);
    }

    // Try production-safe Postgres forms:
    //   col <> 'literal'::text
    //   col <= COALESCE(other_col, 'literal'::date)
    //   (col)::text = lower(btrim((col)::text))
    if let Some(expr) = parse_postgres_text_compare_check_expr(s) {
        return Some(expr);
    }
    if let Some(expr) = parse_postgres_coalesce_compare_check_expr(s) {
        return Some(expr);
    }
    if let Some(expr) = parse_postgres_lower_trim_check_expr(s) {
        return Some(expr);
    }

    if let Some(split) = split_302
        && let Some(result) = split(s)
    {
        return result;
    }

    // Try simple comparisons: "col >= val", "col > val", etc.
    type CheckExprConstructor = fn(String, i64) -> CheckExpr;
    let ops: &[(&str, CheckExprConstructor)] = &[
        (">=", |col, val| CheckExpr::GreaterOrEqual {
            column: col,
            value: val,
        }),
        ("<=", |col, val| CheckExpr::LessOrEqual {
            column: col,
            value: val,
        }),
        (">", |col, val| CheckExpr::GreaterThan {
            column: col,
            value: val,
        }),
        ("<", |col, val| CheckExpr::LessThan {
            column: col,
            value: val,
        }),
    ];

    for (op, constructor) in ops {
        if let Some(pos) = s.find(op) {
            let Some(col) = parse_postgres_any_check_column(&s[..pos]) else {
                continue;
            };
            let Some(val) = parse_check_integer_literal(&s[pos + op.len()..]) else {
                continue;
            };
            return Some(constructor(col, val));
        }
    }

    // Try simple column-to-column comparisons:
    //   origin_harbor_id <> destination_harbor_id
    //   (start_time)::time without time zone < (end_time)::time without time zone
    if let Some(expr) = parse_column_comparison_check_expr(s) {
        return Some(expr);
    }

    // Try "length(col) >= min" / "length(col) <= max"
    if s.starts_with("length(") {
        let inner_end = s.find(')')?;
        let col = s[7..inner_end].to_string();
        let rest = s[inner_end + 1..].trim();
        if let Some(val_str) = rest.strip_prefix(">=") {
            let min = val_str.trim().parse::<usize>().ok()?;
            return Some(CheckExpr::MinLength { column: col, min });
        }
        if let Some(val_str) = rest.strip_prefix("<=") {
            let max = val_str.trim().parse::<usize>().ok()?;
            return Some(CheckExpr::MaxLength { column: col, max });
        }
    }

    // Try "col not_null"
    if parts.len() == 2 && parts[1] == "not_null" {
        return Some(CheckExpr::NotNull {
            column: parts[0].to_string(),
        });
    }

    if s.is_empty() {
        None
    } else {
        Some(CheckExpr::Sql(s.to_string()))
    }
}

fn strip_wrapping_check_parens(mut s: &str) -> &str {
    loop {
        let trimmed = s.trim();
        if !trimmed.starts_with('(') || !trimmed.ends_with(')') {
            return trimmed;
        }

        let Some(close) = find_matching_paren(trimmed, 0) else {
            return trimmed;
        };
        if close != trimmed.len() - 1 {
            return trimmed;
        }
        s = &trimmed[1..close];
    }
}

fn parse_check_integer_literal(raw: &str) -> Option<i64> {
    let mut value = raw.trim();
    if let Some(cast_pos) = find_top_level_type_cast(value) {
        value = value[..cast_pos].trim();
    }
    value = strip_wrapping_check_parens(value).trim();
    if let Some(cast_pos) = find_top_level_type_cast(value) {
        value = value[..cast_pos].trim();
        value = strip_wrapping_check_parens(value).trim();
    }

    value.parse::<i64>().ok().or_else(|| {
        let parsed = value.parse::<f64>().ok()?;
        if parsed.is_finite()
            && parsed.fract() == 0.0
            && parsed >= i64::MIN as f64
            && parsed <= i64::MAX as f64
        {
            Some(parsed as i64)
        } else {
            None
        }
    })
}

fn find_top_level_type_cast(s: &str) -> Option<usize> {
    let mut quote: Option<char> = None;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut chars = s.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            ':' if paren_depth == 0 && bracket_depth == 0 && s[idx..].starts_with("::") => {
                return Some(idx);
            }
            _ => {}
        }
    }

    None
}

fn parse_postgres_any_array_check_expr(s: &str) -> Option<CheckExpr> {
    let eq_pos = find_top_level_equality(s)?;
    let column = parse_postgres_any_check_column(&s[..eq_pos])?;
    let raw_values = &s[eq_pos + 1..];

    if let Some(values) = parse_postgres_any_text_array_values(raw_values)
        && !values.is_empty()
    {
        return Some(CheckExpr::In { column, values });
    }

    if let Some(values) = parse_postgres_any_integer_array_values(raw_values)
        && !values.is_empty()
    {
        return Some(CheckExpr::InIntegers { column, values });
    }

    None
}

fn parse_postgres_regex_check_expr(s: &str) -> Option<CheckExpr> {
    let regex_pos = find_top_level_regex_operator(s)?;
    let column = parse_postgres_any_check_column(&s[..regex_pos])?;
    let pattern = parse_postgres_text_literal(&s[regex_pos + 1..])?;
    Some(CheckExpr::Regex { column, pattern })
}

fn parse_postgres_text_compare_check_expr(s: &str) -> Option<CheckExpr> {
    let (op_pos, op, op_len) = find_top_level_comparison_operator(s)?;
    if !matches!(op, CheckComparisonOp::Equal | CheckComparisonOp::NotEqual) {
        return None;
    }
    let column = parse_postgres_any_check_column(&s[..op_pos])?;
    let value = parse_postgres_text_literal(&s[op_pos + op_len..])?;
    Some(CheckExpr::TextCompare { column, op, value })
}

fn parse_postgres_coalesce_compare_check_expr(s: &str) -> Option<CheckExpr> {
    let (op_pos, op, op_len) = find_top_level_comparison_operator(s)?;
    let left_column = parse_postgres_any_check_column(&s[..op_pos])?;
    let (coalesce_column, fallback, fallback_cast) =
        parse_postgres_coalesce_check_rhs(&s[op_pos + op_len..])?;
    Some(CheckExpr::CompareColumnToCoalesce {
        left_column,
        op,
        coalesce_column,
        fallback,
        fallback_cast,
    })
}

fn parse_postgres_lower_trim_check_expr(s: &str) -> Option<CheckExpr> {
    let eq_pos = find_top_level_equality(s)?;
    let column = parse_postgres_any_check_column(&s[..eq_pos])?;
    let rhs_column = parse_lower_btrim_column(&s[eq_pos + 1..])?;
    if rhs_column == column {
        Some(CheckExpr::LowerTrimEquals { column })
    } else {
        None
    }
}

fn find_top_level_equality(s: &str) -> Option<usize> {
    let mut quote: Option<char> = None;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut chars = s.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            '=' if paren_depth == 0 && bracket_depth == 0 => {
                let before = s[..idx].chars().next_back();
                let after = s[idx + ch.len_utf8()..].chars().next();
                if !matches!(before, Some('>' | '<' | '!' | '=')) && !matches!(after, Some('=')) {
                    return Some(idx);
                }
            }
            _ => {}
        }
    }

    None
}

fn find_top_level_regex_operator(s: &str) -> Option<usize> {
    let mut quote: Option<char> = None;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut chars = s.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            '~' if paren_depth == 0 && bracket_depth == 0 => {
                let before = s[..idx].chars().next_back();
                if !matches!(before, Some('!')) {
                    return Some(idx);
                }
            }
            _ => {}
        }
    }

    None
}

fn parse_column_comparison_check_expr(s: &str) -> Option<CheckExpr> {
    let (op_pos, op, op_len) = find_top_level_comparison_operator(s)?;
    let left_column = parse_postgres_any_check_column(&s[..op_pos])?;
    let right_column = parse_postgres_any_check_column(&s[op_pos + op_len..])?;
    Some(CheckExpr::CompareColumns {
        left_column,
        op,
        right_column,
    })
}

fn find_top_level_comparison_operator(s: &str) -> Option<(usize, CheckComparisonOp, usize)> {
    let mut quote: Option<char> = None;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut chars = s.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            '<' if paren_depth == 0 && bracket_depth == 0 => {
                if s[idx..].starts_with("<=") {
                    return Some((idx, CheckComparisonOp::LessOrEqual, 2));
                }
                if s[idx..].starts_with("<>") {
                    return Some((idx, CheckComparisonOp::NotEqual, 2));
                }
                return Some((idx, CheckComparisonOp::LessThan, 1));
            }
            '>' if paren_depth == 0 && bracket_depth == 0 => {
                if s[idx..].starts_with(">=") {
                    return Some((idx, CheckComparisonOp::GreaterOrEqual, 2));
                }
                return Some((idx, CheckComparisonOp::GreaterThan, 1));
            }
            '!' if paren_depth == 0 && bracket_depth == 0 && s[idx..].starts_with("!=") => {
                return Some((idx, CheckComparisonOp::NotEqual, 2));
            }
            '=' if paren_depth == 0 && bracket_depth == 0 => {
                return Some((idx, CheckComparisonOp::Equal, 1));
            }
            _ => {}
        }
    }

    None
}

fn parse_postgres_any_check_column(raw: &str) -> Option<String> {
    let column = strip_postgres_type_casts(raw);
    if is_native_identifier(column) {
        Some(column.to_string())
    } else {
        None
    }
}

fn parse_postgres_coalesce_check_rhs(raw: &str) -> Option<(String, String, Option<String>)> {
    let raw = strip_wrapping_check_parens(raw.trim()).trim();
    let args = parse_single_function_call_args(raw, "COALESCE")?;
    if args.len() != 2 {
        return None;
    }
    let column = parse_postgres_any_check_column(&args[0])?;
    let (fallback, fallback_cast) = parse_postgres_text_literal_with_cast(&args[1])?;
    Some((column, fallback, fallback_cast))
}

fn parse_lower_btrim_column(raw: &str) -> Option<String> {
    let lower_args = parse_single_function_call_args(raw, "lower")?;
    if lower_args.len() != 1 {
        return None;
    }
    let btrim_args = parse_single_function_call_args(&lower_args[0], "btrim")?;
    if btrim_args.len() != 1 {
        return None;
    }
    parse_postgres_any_check_column(&btrim_args[0])
}

fn parse_single_function_call_args(raw: &str, name: &str) -> Option<Vec<String>> {
    let raw = strip_wrapping_check_parens(raw.trim()).trim();
    let args = strip_case_insensitive_prefix(raw, name)?.trim_start();
    if !args.starts_with('(') {
        return None;
    }
    let close = find_matching_paren(args, 0)?;
    if !args[close + 1..].trim().is_empty() {
        return None;
    }
    split_function_args(&args[1..close]).ok()
}

fn strip_postgres_type_casts(mut value: &str) -> &str {
    loop {
        let trimmed = strip_wrapping_check_parens(value.trim()).trim();
        let without_cast = find_top_level_type_cast(trimmed)
            .map(|cast_pos| trimmed[..cast_pos].trim())
            .unwrap_or(trimmed);
        let unwrapped = strip_wrapping_check_parens(without_cast).trim();
        if unwrapped.len() == value.trim().len() {
            return unwrapped;
        }
        value = unwrapped;
    }
}

fn parse_postgres_any_text_array_values(raw: &str) -> Option<Vec<String>> {
    let raw = raw.trim();
    let any_args = strip_case_insensitive_prefix(raw, "ANY")?.trim_start();
    let open = any_args.find('(')?;
    if !any_args[..open].trim().is_empty() {
        return None;
    }
    let close = find_matching_paren(any_args, open)?;
    if !any_args[close + 1..].trim().is_empty() {
        return None;
    }

    let array_expr = strip_postgres_type_casts(&any_args[open + 1..close]);
    let after_array = strip_case_insensitive_prefix(array_expr, "ARRAY")?.trim_start();
    if !after_array.starts_with('[') {
        return None;
    }

    let body = list_body_before_closing_bracket(&after_array[1..])?;
    let mut values = Vec::new();
    for item in split_top_level_csv(body).ok()? {
        values.push(parse_postgres_text_array_item(&item)?);
    }

    let mut seen = HashSet::new();
    if values.iter().any(|value| !seen.insert(value)) {
        return None;
    }

    Some(values)
}

fn parse_postgres_any_integer_array_values(raw: &str) -> Option<Vec<i64>> {
    let raw = raw.trim();
    let any_args = strip_case_insensitive_prefix(raw, "ANY")?.trim_start();
    let open = any_args.find('(')?;
    if !any_args[..open].trim().is_empty() {
        return None;
    }
    let close = find_matching_paren(any_args, open)?;
    if !any_args[close + 1..].trim().is_empty() {
        return None;
    }

    let array_expr = strip_postgres_type_casts(&any_args[open + 1..close]);
    let after_array = strip_case_insensitive_prefix(array_expr, "ARRAY")?.trim_start();
    if !after_array.starts_with('[') {
        return None;
    }

    let body = list_body_before_closing_bracket(&after_array[1..])?;
    let mut values = Vec::new();
    for item in split_top_level_csv(body).ok()? {
        values.push(parse_check_integer_literal(&item)?);
    }

    let mut seen = HashSet::new();
    if values.iter().any(|value| !seen.insert(*value)) {
        return None;
    }

    Some(values)
}

fn parse_postgres_text_array_item(raw: &str) -> Option<String> {
    parse_postgres_text_literal(raw)
}

fn parse_postgres_text_literal(raw: &str) -> Option<String> {
    parse_postgres_text_literal_with_cast(raw).map(|(value, _)| value)
}

fn parse_postgres_text_literal_with_cast(raw: &str) -> Option<(String, Option<String>)> {
    let raw = raw.trim();
    let (value, cast) = if let Some(cast_pos) = find_top_level_type_cast(raw) {
        let value = strip_wrapping_check_parens(raw[..cast_pos].trim()).trim();
        let cast = raw[cast_pos + 2..].trim();
        if cast.is_empty() || !is_safe_postgres_type_cast(cast) {
            return None;
        }
        (value, Some(cast.to_string()))
    } else {
        (raw, None)
    };

    let value = strip_postgres_type_casts(value);
    if !value.starts_with('\'') {
        return None;
    }
    let parsed = parse_enum_value(value).ok()?;
    Some((parsed, cast))
}

fn is_safe_postgres_type_cast(cast: &str) -> bool {
    if check_parse_302() {
        return !cast.is_empty()
            && cast
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.' | ' '));
    }
    // Words of PostgreSQL's multi-word type names. Anything else after the
    // first word is SQL that follows the cast (`::text IS NOT TRUE`).
    const TYPE_NAME_WORDS: &[&str] = &[
        "bit",
        "char",
        "character",
        "day",
        "double",
        "hour",
        "interval",
        "minute",
        "month",
        "national",
        "precision",
        "second",
        "time",
        "timestamp",
        "to",
        "varying",
        "with",
        "without",
        "year",
        "zone",
    ];
    let mut words = cast.split(' ').filter(|word| !word.is_empty());
    let Some(first) = words.next() else {
        return false;
    };
    let mut rest = words.peekable();
    let is_ident = |word: &str| {
        word.chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.'))
    };
    if rest.peek().is_none() {
        return is_ident(first);
    }
    std::iter::once(first).chain(rest).all(|word| {
        TYPE_NAME_WORDS
            .iter()
            .any(|known| word.eq_ignore_ascii_case(known))
    })
}

fn strip_case_insensitive_prefix<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    let head = value.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then_some(&value[prefix.len()..])
}

fn find_top_level_operator(s: &str, operator: &str) -> Option<usize> {
    let mut quote: Option<char> = None;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut chars = s.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            _ => {
                if paren_depth == 0
                    && bracket_depth == 0
                    && s.get(idx..idx + operator.len())
                        .is_some_and(|candidate| candidate.eq_ignore_ascii_case(operator))
                {
                    return Some(idx);
                }
            }
        }
    }

    None
}

/// Top-level ` and ` joining two conditions. The ` and ` of `x BETWEEN a AND b`
/// is part of that operand, not a conjunction.
fn find_top_level_conjunction(s: &str) -> Option<usize> {
    let mut from = 0usize;
    let mut open_betweens = 0usize;
    loop {
        // `from` is always just past a top-level ` and `: depth 0, outside quotes.
        let at = from + find_top_level_operator(&s[from..], " and ")?;
        open_betweens += count_top_level_operator(&s[from..at], " between ");
        if open_betweens == 0 {
            return Some(at);
        }
        open_betweens -= 1;
        from = at + 5;
    }
}

fn count_top_level_operator(s: &str, operator: &str) -> usize {
    let mut count = 0usize;
    let mut from = 0usize;
    while let Some(at) = find_top_level_operator(&s[from..], operator) {
        count += 1;
        from += at + operator.len();
    }
    count
}

/// The operand of a leading `not` (`not x`, `NOT (x)`).
fn strip_not_prefix(s: &str) -> Option<&str> {
    let rest = strip_case_insensitive_prefix(s, "not")?;
    if !rest.starts_with(|ch: char| ch.is_whitespace() || ch == '(') {
        return None;
    }
    let operand = rest.trim();
    (!operand.is_empty()).then_some(operand)
}

/// Whether raw CHECK SQL has an `and` / `or` outside parentheses, brackets
/// and literals, so it must be grouped when it is one operand of another.
pub(crate) fn has_top_level_bool_operator(s: &str) -> bool {
    find_top_level_operator(s, " and ").is_some() || find_top_level_operator(s, " or ").is_some()
}

fn parse_check_in_expr(s: &str) -> Option<CheckExpr> {
    let marker = " in [";
    let pos = s.find(marker)?;
    let column = s[..pos].trim();
    if column.is_empty() {
        return None;
    }

    let values_start = pos + marker.len();
    let values_raw = list_body_before_closing_bracket(&s[values_start..])?;
    let values = parse_enum_values(values_raw).ok()?;
    if values.is_empty() {
        return None;
    }

    Some(CheckExpr::In {
        column: column.to_string(),
        values,
    })
}

fn list_body_before_closing_bracket(raw: &str) -> Option<&str> {
    let mut quote: Option<char> = None;
    let mut chars = raw.char_indices().peekable();

    while let Some((idx, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            ']' => {
                if raw[idx + ch.len_utf8()..].trim().is_empty() {
                    return Some(&raw[..idx]);
                }
                return None;
            }
            _ => {}
        }
    }

    None
}

/// Parse an infrastructure resource declaration.
/// Supports single-line: `bucket avatars`
/// and multi-line block: `bucket avatars { provider s3 region "ap-southeast-1" }`
fn parse_resource<'a, I: Iterator<Item = &'a str>>(
    first_line: &str,
    lines: &mut std::iter::Peekable<I>,
    kind: ResourceKind,
) -> Result<ResourceDef, String> {
    let keyword = kind.to_string();
    let after_keyword = first_line
        .strip_prefix(&keyword)
        .ok_or_else(|| format!("Expected '{}' keyword", keyword))?
        .trim();

    // Extract name (first word after the keyword)
    let (name, rest) = match after_keyword.split_once(|c: char| c.is_whitespace() || c == '{') {
        Some((n, r)) => (n.trim(), r.trim()),
        None => (after_keyword.trim_end_matches('{'), ""),
    };

    if name.is_empty() {
        return Err(format!("Missing name for {} declaration", keyword));
    }

    let mut provider = None;
    let mut properties = HashMap::new();

    // Check if block is on the same line: `bucket avatars { provider s3 }`
    let has_block = first_line.contains('{');
    if !has_block && !rest.is_empty() {
        return Err(format!("Trailing content after {} resource name", keyword));
    }

    if has_block {
        // Collect content until closing brace
        let mut block_content = rest.trim_start_matches('{').to_string();
        let mut found_closing_brace = false;
        let mut content = String::new();

        // If no closing brace on same line, read until we find it
        if let Some(closed_content) = resource_block_content_before_closing(&block_content)? {
            found_closing_brace = true;
            content = closed_content;
        } else {
            for next_line in lines.by_ref() {
                let next_line = next_line.trim();
                if is_blank_or_qail_comment(next_line) {
                    continue;
                }
                block_content.push(' ');
                block_content.push_str(next_line);
                if let Some(closed_content) = resource_block_content_before_closing(&block_content)?
                {
                    found_closing_brace = true;
                    content = closed_content;
                    break;
                }
            }
        }
        if !found_closing_brace {
            return Err(format!("Unclosed {} resource block '{}'", keyword, name));
        }

        // Parse key-value pairs from block content
        let content = content.trim();
        let tokens = split_resource_tokens(content)?;
        let mut tokens = tokens.iter();
        let mut seen_keys = HashSet::new();

        while let Some(key) = tokens.next() {
            if key.is_empty() || key == "}" {
                continue;
            }
            if !seen_keys.insert(key) {
                return Err(format!(
                    "Duplicate resource property '{}' in '{}'",
                    key, name
                ));
            }
            if let Some(value) = tokens.next() {
                if key == "provider" {
                    provider = Some(value.to_string());
                } else {
                    properties.insert(key.to_string(), value.to_string());
                }
            } else {
                return Err(format!(
                    "Resource property '{}' in '{}' requires a value",
                    key, name
                ));
            }
        }
    }

    Ok(ResourceDef {
        name: name.to_string(),
        kind,
        provider,
        properties,
    })
}

fn resource_block_content_before_closing(content: &str) -> Result<Option<String>, String> {
    let mut quote: Option<char> = None;
    let mut escaped = false;

    for (idx, ch) in content.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }

        match quote {
            Some(q) => match ch {
                '\\' => escaped = true,
                c if c == q => quote = None,
                _ => {}
            },
            None => match ch {
                '"' | '\'' => quote = Some(ch),
                '}' => {
                    let rest = &content[idx + ch.len_utf8()..];
                    if !rest.trim().is_empty() {
                        return Err("Trailing content after resource block".to_string());
                    }
                    return Ok(Some(content[..idx].trim().to_string()));
                }
                _ => {}
            },
        }
    }

    Ok(None)
}

fn split_resource_tokens(content: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut escaped = false;

    for ch in content.chars() {
        if escaped {
            current.push(ch);
            escaped = false;
            continue;
        }

        match quote {
            Some(q) => match ch {
                '\\' => escaped = true,
                c if c == q => quote = None,
                c => current.push(c),
            },
            None => match ch {
                '"' | '\'' => quote = Some(ch),
                c if c.is_whitespace() => {
                    if !current.is_empty() {
                        tokens.push(std::mem::take(&mut current));
                    }
                }
                c => current.push(c),
            },
        }
    }

    if escaped {
        current.push('\\');
    }
    if quote.is_some() {
        return Err("Unterminated quoted resource value".to_string());
    }
    if !current.is_empty() {
        tokens.push(current);
    }

    Ok(tokens)
}

/// Parse an RLS policy definition.
///
/// Syntax:
/// ```text
/// policy NAME on TABLE [for TARGET] [to ROLE] [restrictive|permissive]
///   using $$ EXPR $$
///   with_check $$ EXPR $$
/// ```
///
/// Both `using` and `with_check` are optional and may share a line. The `$$`
/// delimiters may span multiple lines (same pattern as views / functions).
/// Anything else after a closing `$$` is an error: text left out here is an
/// access rule the database never gets.
fn parse_policy<'a, I: Iterator<Item = &'a str>>(
    first_line: &str,
    lines: &mut std::iter::Peekable<I>,
) -> Result<RlsPolicy, String> {
    // Parse header: "policy NAME on TABLE [for TARGET] [to ROLE] [restrictive|permissive]"
    let rest = first_line
        .strip_prefix("policy ")
        .ok_or("Expected 'policy' prefix")?
        .trim();
    let parts: Vec<&str> = rest.split_whitespace().collect();

    // Minimum: NAME on TABLE
    if parts.len() < 3 {
        return Err(format!("Invalid policy: {}", first_line));
    }

    let name = parts[0];

    let on_idx = parts
        .iter()
        .position(|&p| p == "on")
        .ok_or_else(|| format!("policy missing 'on' keyword: {}", first_line))?;
    let table = parts
        .get(on_idx + 1)
        .ok_or_else(|| format!("policy missing table name: {}", first_line))?;

    let mut policy = RlsPolicy::create(name, *table);
    parse_policy_clause_tokens(&parts[on_idx + 2..], &mut policy, first_line)?;

    // Consume indented continuation lines (using / with_check)
    while let Some(&next_line) = lines.peek() {
        let trimmed = next_line.trim();
        if is_blank_or_qail_comment(trimmed) {
            lines.next();
            continue;
        }
        // Only continue if the line is indented (part of this policy block)
        if !next_line.starts_with("  ") && !next_line.starts_with('\t') {
            break;
        }

        // Consume the peeked line before processing it
        lines.next();

        if is_policy_header_clause(trimmed) {
            let clause_parts: Vec<&str> = trimmed.split_whitespace().collect();
            parse_policy_clause_tokens(&clause_parts, &mut policy, trimmed)?;
        } else if policy_expr_clause(trimmed).is_some() {
            parse_policy_expr_clauses(trimmed, lines, &mut policy)?;
        } else {
            return Err(format!("Unknown policy continuation line: {}", trimmed));
        }
    }

    Ok(policy)
}

/// `using ..` / `with_check ..` split into its keyword and the text after it.
fn policy_expr_clause(text: &str) -> Option<(&'static str, &str)> {
    ["using", "with_check"].into_iter().find_map(|keyword| {
        let after = text.strip_prefix(keyword)?.strip_prefix(' ')?;
        Some((keyword, after.trim()))
    })
}

/// Read the `using` / `with_check` clauses that start on one line.
fn parse_policy_expr_clauses<'a, I: Iterator<Item = &'a str>>(
    first: &'a str,
    lines: &mut std::iter::Peekable<I>,
    policy: &mut RlsPolicy,
) -> Result<(), String> {
    let mut rest = first;
    while !is_blank_or_qail_comment(rest) {
        let Some((keyword, after_keyword)) = policy_expr_clause(rest) else {
            return Err(format!(
                "policy '{}' has trailing content after closing delimiter: {}",
                policy.name, rest
            ));
        };
        let (body, after_body) = extract_dollar_body(after_keyword, lines)
            .map_err(|err| format!("policy '{}' {}: {}", policy.name, keyword, err))?;
        let clause = if keyword == "using" {
            &mut policy.using
        } else {
            &mut policy.with_check
        };
        // Preserve policy predicate text as-is. Parsing/re-serialization can
        // alter semantics for complex predicates.
        if clause.replace(Expr::Named(body)).is_some() {
            return Err(format!(
                "duplicate policy clause '{}' on '{}'",
                keyword, policy.name
            ));
        }
        if policy_parse_310() {
            break;
        }
        rest = after_body.trim();
    }
    Ok(())
}

thread_local! {
    static POLICY_PARSE_310: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Runs `f` with policies read as qail 3.1.0 and earlier read them: whatever
/// follows a clause's closing `$$` on its line is ignored. That reading is
/// wrong (`using $$ a $$ with_check $$ b $$` lost its `with_check`), but
/// migration receipts stored by those releases hold checksums of it. Only
/// receipt checks use this, to recognise an unchanged file applied by them.
pub fn with_qail_310_policy_parse<T>(f: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            POLICY_PARSE_310.with(|flag| flag.set(self.0));
        }
    }
    let _restore = Restore(POLICY_PARSE_310.with(|flag| flag.replace(true)));
    f()
}

fn policy_parse_310() -> bool {
    POLICY_PARSE_310.with(std::cell::Cell::get)
}

fn is_policy_header_clause(trimmed: &str) -> bool {
    let first = trimmed.split_whitespace().next().unwrap_or("");
    matches!(
        first.to_ascii_lowercase().as_str(),
        "for" | "to" | "restrictive" | "permissive"
    )
}

fn parse_policy_clause_tokens(
    parts: &[&str],
    policy: &mut RlsPolicy,
    source: &str,
) -> Result<(), String> {
    let mut idx = 0;
    while idx < parts.len() {
        match parts[idx].to_ascii_lowercase().as_str() {
            "for" => {
                idx += 1;
                let target_str = parts
                    .get(idx)
                    .ok_or_else(|| format!("policy missing target: {}", source))?;
                policy.target = parse_policy_target(target_str)?;
                idx += 1;
            }
            "to" => {
                idx += 1;
                let (roles, next) = parse_policy_role_list(parts, idx, source)?;
                let mut roles = roles.into_iter();
                policy.role = roles.next();
                policy.additional_roles = roles.collect();
                policy.validate_roles()?;
                idx = next;
            }
            "restrictive" => {
                policy.permissiveness = PolicyPermissiveness::Restrictive;
                idx += 1;
            }
            "permissive" => {
                policy.permissiveness = PolicyPermissiveness::Permissive;
                idx += 1;
            }
            _ => {
                return Err(format!(
                    "Unknown policy clause '{}': {}",
                    parts[idx], source
                ));
            }
        }
    }

    Ok(())
}

/// `to a, b` / `to "space role", b`: a comma-separated role list. Unquoted
/// tokens are split on `,` so `to a,b` reads as two roles; a role whose name
/// contains `,` or spaces must be double-quoted (`""` escapes a quote).
fn parse_policy_role_list(
    parts: &[&str],
    start: usize,
    source: &str,
) -> Result<(Vec<String>, usize), String> {
    let mut roles = Vec::new();
    let mut idx = start;
    let mut expect_role = true;
    while expect_role {
        let Some(first) = parts.get(idx) else {
            return Err(format!("policy missing role after 'to': {}", source));
        };
        let mut token = (*first).to_string();
        idx += 1;
        if token.starts_with('"') {
            while !quoted_role_closed(token.trim_end_matches(',')) {
                let Some(next) = parts.get(idx) else {
                    return Err(format!("unterminated quoted policy role: {}", source));
                };
                token.push(' ');
                token.push_str(next);
                idx += 1;
            }
            expect_role = token.ends_with(',');
            let quoted = token.trim_end_matches(',');
            roles.push(quoted[1..quoted.len() - 1].replace("\"\"", "\""));
        } else {
            expect_role = token.ends_with(',');
            for role in token.split(',').filter(|role| !role.is_empty()) {
                roles.push(role.to_string());
            }
        }
        if !expect_role && parts.get(idx).is_some_and(|next| next.starts_with(',')) {
            return Err(format!("misplaced ',' in policy role list: {}", source));
        }
    }
    if roles.is_empty() {
        return Err(format!("policy missing role after 'to': {}", source));
    }
    Ok((roles, idx))
}

fn quoted_role_closed(token: &str) -> bool {
    if token.len() < 2 || !token.ends_with('"') {
        return false;
    }
    // Inner quotes come in `""` pairs in a closed token.
    token[1..token.len() - 1]
        .replace("\"\"", "")
        .chars()
        .all(|c| c != '"')
}

fn parse_policy_target(target_str: &str) -> Result<PolicyTarget, String> {
    match target_str.to_lowercase().as_str() {
        "all" => Ok(PolicyTarget::All),
        "select" => Ok(PolicyTarget::Select),
        "insert" => Ok(PolicyTarget::Insert),
        "update" => Ok(PolicyTarget::Update),
        "delete" => Ok(PolicyTarget::Delete),
        _ => Err(format!("Unknown policy target: {}", target_str)),
    }
}

/// The text between `$$` markers, consuming continuation lines if needed, and
/// what follows the closing marker on its line.
fn extract_dollar_body<'a, I: Iterator<Item = &'a str>>(
    first_part: &'a str,
    lines: &mut std::iter::Peekable<I>,
) -> Result<(String, &'a str), String> {
    // Strip leading $$
    let after_open = first_part
        .strip_prefix("$$")
        .ok_or("expected $$ to start expression")?
        .trim_start();

    if let Some(pos) = after_open.find("$$") {
        // Single-line: $$ body $$
        Ok((after_open[..pos].trim().to_string(), &after_open[pos + 2..]))
    } else {
        // Multi-line: collect until closing $$
        let mut body = after_open.to_string();
        for line in lines.by_ref() {
            if let Some(pos) = line.find("$$") {
                let before = &line[..pos];
                if !body.is_empty() {
                    body.push('\n');
                }
                body.push_str(before);
                return Ok((body.trim().to_string(), &line[pos + 2..]));
            }
            body.push('\n');
            body.push_str(line);
        }
        Err("missing closing delimiter $$".to_string())
    }
}
#[cfg(test)]
mod tests {
    use super::super::schema::GrantAction;
    use super::*;

    #[test]
    fn test_parse_simple_table() {
        let input = r#"
table users {
  id serial primary_key
  name text not_null
  email text nullable unique
}
"#;
        let schema = parse_qail(input).unwrap();
        assert!(schema.tables.contains_key("users"));
        let table = &schema.tables["users"];
        assert_eq!(table.columns.len(), 3);
        assert!(table.columns[0].primary_key);
        assert!(!table.columns[1].nullable);
        assert!(table.columns[2].unique);
    }

    #[test]
    fn test_parse_table_rejects_malformed_braces() {
        let cases = [
            ("table users\n  id serial primary_key\n}", "opening"),
            (
                "table users {\n  id serial primary_key",
                "Unclosed table definition 'users'",
            ),
            (
                "table users { id serial primary_key }",
                "trailing content after table opening brace",
            ),
            (
                "table users {\n  id serial primary_key\n} trailing",
                "trailing content after table closing brace",
            ),
        ];

        for (input, expected) in cases {
            let err = parse_qail(input).expect_err("malformed table braces should fail");
            assert!(err.contains(expected), "expected '{expected}' in '{err}'");
        }
    }

    #[test]
    fn test_parse_table_rejects_duplicate_columns() {
        let input = r#"
table users {
  id serial primary_key
  id uuid
}
"#;
        let err = parse_qail(input).expect_err("duplicate columns should fail");
        assert!(err.contains("duplicate column 'id' in table 'users'"));
    }

    #[test]
    fn test_parse_table_skips_sql_style_comments_inside_block() {
        let input = r#"
table users {
  -- external auth identifier
  id UUID primary_key
  # display field
  name TEXT
}
"#;
        let schema = parse_qail(input).expect("comments inside table blocks should parse");
        let table = &schema.tables["users"];
        assert_eq!(table.columns.len(), 2);
        assert!(table.columns.iter().any(|col| col.name == "id"));
        assert!(table.columns.iter().any(|col| col.name == "name"));
    }

    #[test]
    fn test_parse_schema_blocks_skip_full_line_comments() {
        let input = r#"
enum order_status {
  -- active order lifecycle states
  pending,
  # terminal success state
  paid
}

sequence order_seq {
  -- production starts above legacy rows
  start 100
  # allocate in small chunks
  increment 5
}

bucket avatars {
  -- storage backend
  provider s3
  # primary deployment region
  region "ap-southeast-1"
}

table docs {
  id UUID primary_key
}

policy docs_all on docs for all
  -- tenant filter is deliberately delegated to SQL
  using $$ true $$
"#;

        let schema = parse_qail(input).expect("comments inside schema blocks should parse");
        assert_eq!(
            schema.enums[0].values,
            vec!["pending".to_string(), "paid".to_string()]
        );
        assert_eq!(schema.sequences[0].start, Some(100));
        assert_eq!(schema.sequences[0].increment, Some(5));
        assert_eq!(schema.resources[0].provider.as_deref(), Some("s3"));
        assert_eq!(
            schema.resources[0]
                .properties
                .get("region")
                .map(String::as_str),
            Some("ap-southeast-1")
        );
        assert_eq!(schema.policies.len(), 1);
        assert!(schema.policies[0].using.is_some());
    }

    #[test]
    fn test_parse_qail_rejects_duplicate_tables() {
        let input = r#"
table users {
  id serial primary_key
}

table users {
  email text
}
"#;
        let err = parse_qail(input).expect_err("duplicate tables should fail");
        assert!(err.contains("duplicate table declaration 'users'"));
    }

    #[test]
    fn test_parse_index() {
        let input = "unique index idx_users_email on users (email)";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.indexes.len(), 1);
        assert!(schema.indexes[0].unique);
        assert_eq!(schema.indexes[0].name, "idx_users_email");
    }

    #[test]
    fn test_parse_index_rejects_missing_shape_parts() {
        for (input, expected) in [
            ("index  on users (email)", "index name is required"),
            (
                "index idx_users_email on  (email)",
                "index table is required",
            ),
            (
                "index idx_users_email on users ()",
                "index columns are required",
            ),
            (
                "index idx_users_email on users (email,)",
                "empty index column or expression",
            ),
            (
                "index idx_users_email on users (,email)",
                "empty index column or expression",
            ),
            (
                "index idx_users_email on users (email,,name)",
                "empty index column or expression",
            ),
        ] {
            let err = parse_qail(input).expect_err("invalid index should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_index_rejects_invalid_identifiers() {
        for (input, expected) in [
            (
                "index bad-name on users (email)",
                "invalid index name 'bad-name'",
            ),
            (
                "index idx_users_email on bad-table (email)",
                "invalid index table 'bad-table'",
            ),
        ] {
            let err = parse_qail(input).expect_err("invalid index identifier should fail");
            assert!(err.contains(expected), "{err}");
        }

        parse_qail("index reporting.idx_users_email on app.users (email)")
            .expect("schema-qualified index refs should parse");
    }

    #[test]
    fn test_parse_index_rejects_trailing_content() {
        let input = "index idx_users_email on users (email) garbage";
        let err = parse_qail(input).expect_err("trailing index content should fail");
        assert!(err.contains("trailing content after index definition"));
    }

    #[test]
    fn test_parse_vector_index_methods() {
        let input = r#"
index idx_docs_embedding_hnsw on documents using hnsw (embedding vector_l2_ops)
index idx_docs_embedding_ivfflat on documents using ivfflat (embedding vector_cosine_ops)
"#;
        let schema = parse_qail(input).unwrap();

        assert_eq!(schema.indexes.len(), 2);
        assert_eq!(schema.indexes[0].method, IndexMethod::Hnsw);
        assert_eq!(
            schema.indexes[0].columns,
            vec!["embedding vector_l2_ops".to_string()]
        );
        assert_eq!(schema.indexes[1].method, IndexMethod::IvfFlat);
        assert_eq!(
            schema.indexes[1].columns,
            vec!["embedding vector_cosine_ops".to_string()]
        );
    }

    #[test]
    fn test_parse_covering_concurrent_partial_index() {
        let input = "unique index concurrently idx_users_email_cover on users using btree (email) include (name, created_at) where deleted_at IS NULL";
        let schema = parse_qail(input).unwrap();

        assert_eq!(schema.indexes.len(), 1);
        let idx = &schema.indexes[0];
        assert!(idx.unique);
        assert!(idx.concurrently);
        assert_eq!(idx.method, IndexMethod::BTree);
        assert_eq!(idx.columns, vec!["email".to_string()]);
        assert_eq!(
            idx.include,
            vec!["name".to_string(), "created_at".to_string()]
        );
        assert!(matches!(
            idx.where_clause.as_ref(),
            Some(CheckExpr::Sql(sql)) if sql == "deleted_at IS NULL"
        ));
    }

    #[test]
    fn test_parse_index_rejects_unknown_method() {
        let input = "index idx_users_email on users using btre (email)";
        let err = parse_qail(input).expect_err("unknown index method should fail");
        assert!(err.contains("unknown index method: btre"));
    }

    #[test]
    fn test_parse_index_rejects_duplicate_names() {
        let input = r#"
index idx_users_email on users (email)
unique index idx_users_email on users (tenant_id, email)
"#;
        let err = parse_qail(input).expect_err("duplicate indexes should fail");
        assert!(err.contains("duplicate index declaration 'idx_users_email'"));
    }

    #[test]
    fn test_parse_rename() {
        let input = "rename users.username -> users.name";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.migrations.len(), 1);
        assert!(matches!(
            &schema.migrations[0],
            MigrationHint::Rename { from, to } if from == "users.username" && to == "users.name"
        ));
    }

    #[test]
    fn test_parse_rename_rejects_empty_paths() {
        for input in ["rename users.username -> ", "rename  -> users.name"] {
            let err = parse_qail(input).expect_err("empty rename paths should fail");
            assert!(err.contains("rename requires non-empty source and target"));
        }
    }

    #[test]
    fn test_parse_transform_rejects_empty_parts() {
        for input in ["transform age * 12 -> ", "transform  -> age_months"] {
            let err = parse_qail(input).expect_err("empty transform parts should fail");
            assert!(err.contains("transform requires non-empty expression and target"));
        }
    }

    #[test]
    fn test_parse_drop_rejects_empty_target() {
        let err = parse_qail("drop  confirm").expect_err("empty drop target should fail");
        assert!(err.contains("drop requires a target"));
    }

    #[test]
    fn test_parse_full_schema() {
        let input = r#"
# User table
table users {
  id serial primary_key
  name text not_null
  email text unique
  created_at timestamptz default now()
}

unique index idx_users_email on users (email)

rename users.username -> users.name
"#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.tables.len(), 1);
        assert_eq!(schema.indexes.len(), 1);
        assert_eq!(schema.migrations.len(), 1);
    }

    #[test]
    fn test_parse_extension() {
        let input = r#"extension "uuid-ossp""#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.extensions.len(), 1);
        assert_eq!(schema.extensions[0].name, "uuid-ossp");
    }

    #[test]
    fn test_parse_extension_with_options() {
        let input = r#"extension "uuid-ossp" schema public version "1.1""#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.extensions[0].name, "uuid-ossp");
        assert_eq!(schema.extensions[0].schema.as_deref(), Some("public"));
        assert_eq!(schema.extensions[0].version.as_deref(), Some("1.1"));
    }

    #[test]
    fn test_parse_extension_round_trips_quoted_tokens() {
        let input = r#"extension "uuid""ossp" schema "tenant schema" version "1.""1""#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.extensions[0].name, r#"uuid"ossp"#);
        assert_eq!(
            schema.extensions[0].schema.as_deref(),
            Some("tenant schema")
        );
        assert_eq!(schema.extensions[0].version.as_deref(), Some(r#"1."1"#));

        let rendered = super::super::schema::to_qail_string(&schema);
        assert!(
            rendered.contains(r#"extension "uuid""ossp" schema "tenant schema" version "1.""1""#)
        );

        let reparsed = parse_qail(&rendered).unwrap();
        assert_eq!(reparsed.extensions, schema.extensions);
    }

    #[test]
    fn test_parse_extension_unquoted() {
        let input = "extension pgcrypto";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.extensions[0].name, "pgcrypto");
    }

    #[test]
    fn test_parse_extension_rejects_unterminated_quote() {
        let input = r#"extension "uuid-ossp"#;
        let err = parse_qail(input).expect_err("unterminated extension quote should fail");
        assert!(err.contains("unterminated quoted extension token"));
    }

    #[test]
    fn test_parse_extension_rejects_duplicate_options() {
        for (input, expected) in [
            (
                "extension pgcrypto schema public schema auth",
                "duplicate extension option: schema",
            ),
            (
                r#"extension "uuid-ossp" version "1.0" version "1.1""#,
                "duplicate extension option: version",
            ),
        ] {
            let err = parse_qail(input).expect_err("duplicate extension option should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_comment_on_table() {
        let input = r#"comment on users "User accounts table""#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.comments.len(), 1);
        assert_eq!(schema.comments[0].text, "User accounts table");
    }

    #[test]
    fn test_parse_comment_on_column() {
        let input = r#"comment on users.email "Primary contact email""#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.comments.len(), 1);
        assert_eq!(schema.comments[0].text, "Primary contact email");
    }

    #[test]
    fn test_parse_comment_rejects_missing_target() {
        let input = r#"comment on "orphaned comment""#;
        let err = parse_qail(input).expect_err("missing comment target should fail");
        assert!(err.contains("comment target is required"));
    }

    #[test]
    fn test_parse_comment_rejects_empty_column_target_segments() {
        for input in [
            r#"comment on users. "missing column""#,
            r#"comment on .email "missing table""#,
        ] {
            let err = parse_qail(input).expect_err("empty comment target segment should fail");
            assert!(err.contains("invalid comment target"));
        }
    }

    #[test]
    fn test_parse_comment_rejects_invalid_targets() {
        for input in [
            r#"comment on bad-table "bad table""#,
            r#"comment on users.bad-column "bad column""#,
        ] {
            let err = parse_qail(input).expect_err("invalid comment target should fail");
            assert!(err.contains("invalid comment target"), "{err}");
        }

        parse_qail(r#"comment on app.users.email "email""#)
            .expect("schema-qualified comment target should parse");
    }

    #[test]
    fn test_parse_comment_round_trips_doubled_quotes() {
        let input = r#"comment on users "He said ""hello""""#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.comments[0].text, r#"He said "hello""#);

        let rendered = super::super::schema::to_qail_string(&schema);
        assert!(rendered.contains(r#"comment on users "He said ""hello""""#));

        let reparsed = parse_qail(&rendered).unwrap();
        assert_eq!(reparsed.comments[0].text, schema.comments[0].text);
    }

    #[test]
    fn test_parse_comment_accepts_pulled_inner_quotes() {
        let input =
            r##"comment on pickup_zones.ribbon_color "Hex color (e.g., "#f97316" for orange)""##;
        let schema = parse_qail(input).expect("pulled comments with inner quotes should parse");
        assert_eq!(
            schema.comments[0].text,
            r##"Hex color (e.g., "#f97316" for orange)"##
        );
    }

    #[test]
    fn test_parse_sequence_simple() {
        let input = "sequence order_number_seq";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.sequences.len(), 1);
        assert_eq!(schema.sequences[0].name, "order_number_seq");
    }

    #[test]
    fn test_parse_sequence_with_options() {
        let input = "sequence order_seq { start 1000 increment 1 cache 10 cycle }";
        let schema = parse_qail(input).unwrap();
        let seq = &schema.sequences[0];
        assert_eq!(seq.name, "order_seq");
        assert_eq!(seq.start, Some(1000));
        assert_eq!(seq.increment, Some(1));
        assert_eq!(seq.cache, Some(10));
        assert!(seq.cycle);
    }

    #[test]
    fn test_parse_rejects_unclosed_sequence_block() {
        let input = r#"
sequence order_seq {
  start 1000
  increment 1
"#;

        let err = parse_qail(input).expect_err("unclosed sequence block should be rejected");
        assert!(err.contains("Unclosed sequence block"));
    }

    #[test]
    fn test_parse_sequence_rejects_missing_name() {
        let input = "sequence { start 1 }";
        let err = parse_qail(input).expect_err("missing sequence name should fail");
        assert!(err.contains("sequence name is missing before '{'"));
    }

    #[test]
    fn test_parse_sequence_rejects_invalid_name() {
        for (input, expected) in [
            ("sequence bad-name", "invalid sequence name 'bad-name'"),
            (
                "sequence bad name { start 1 }",
                "invalid sequence name 'bad name'",
            ),
        ] {
            let err = parse_qail(input).expect_err("invalid sequence name should fail");
            assert!(err.contains(expected), "{err}");
        }

        parse_qail("sequence billing.order_ids { start 1 }")
            .expect("schema-qualified sequence names should parse");
    }

    #[test]
    fn test_parse_sequence_rejects_duplicate_names() {
        let input = r#"
sequence order_ids
sequence order_ids { start 100 }
"#;
        let err = parse_qail(input).expect_err("duplicate sequences should fail");
        assert!(err.contains("duplicate sequence declaration 'order_ids'"));
    }

    #[test]
    fn test_parse_sequence_rejects_trailing_content_after_block() {
        let input = "sequence order_seq { start 1 } }";
        let err = parse_qail(input).expect_err("extra sequence content should fail");
        assert!(err.contains("trailing content after sequence block"));
    }

    #[test]
    fn test_parse_sequence_rejects_duplicate_options() {
        for (input, expected) in [
            (
                "sequence order_seq { start 1 start 2 }",
                "duplicate sequence option: start",
            ),
            (
                "sequence order_seq { cycle cycle }",
                "duplicate sequence option: cycle",
            ),
            (
                "sequence order_seq { owned_by users.id owned_by orders.id }",
                "duplicate sequence option: owned_by",
            ),
        ] {
            let err = parse_qail(input).expect_err("duplicate sequence option should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_sequence_rejects_invalid_option_values() {
        for (input, expected) in [
            (
                "sequence order_seq { owned_by bad-table.id }",
                "invalid sequence owned_by reference 'bad-table.id'",
            ),
            (
                "sequence order_seq { owned_by users }",
                "invalid sequence owned_by reference 'users'",
            ),
            (
                "sequence order_seq { as big-int }",
                "invalid sequence data type 'big-int'",
            ),
        ] {
            let err = parse_qail(input).expect_err("invalid sequence option value should fail");
            assert!(err.contains(expected), "{err}");
        }

        parse_qail("sequence billing.order_ids { owned_by app.orders.id as bigint }")
            .expect("schema-qualified owned_by refs should parse");
    }

    #[test]
    fn test_parse_full_schema_with_extensions() {
        let input = r#"
extension "uuid-ossp"
extension pgcrypto

table users {
  id uuid primary_key
  name text not_null
}

sequence order_seq { start 1000 increment 1 }

comment on users "User accounts"
comment on users.name "Full name"
"#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.extensions.len(), 2);
        assert_eq!(schema.tables.len(), 1);
        assert_eq!(schema.sequences.len(), 1);
        assert_eq!(schema.comments.len(), 2);
    }

    // ======================== Phase 2 Tests ========================

    #[test]
    fn test_parse_enum_inline() {
        let input = "enum status { active, inactive, pending }";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.enums.len(), 1);
        assert_eq!(schema.enums[0].name, "status");
        assert_eq!(
            schema.enums[0].values,
            vec!["active", "inactive", "pending"]
        );
    }

    #[test]
    fn test_parse_enum_quoted_values_with_commas_and_quotes() {
        let input =
            r#"enum status { "needs review", "card,bank", "quote "" ok", 'single '' ok', "" }"#;
        let schema = parse_qail(input).unwrap();

        assert_eq!(
            schema.enums[0].values,
            vec![
                "needs review".to_string(),
                "card,bank".to_string(),
                "quote \" ok".to_string(),
                "single ' ok".to_string(),
                String::new(),
            ]
        );
    }

    #[test]
    fn test_parse_enum_rejects_trailing_content_after_block() {
        let input = "enum status { active } garbage";
        let err = parse_qail(input).expect_err("trailing enum content should fail");
        assert!(err.contains("trailing content after enum block"));
    }

    #[test]
    fn test_parse_enum_rejects_missing_name() {
        let input = "enum { active }";
        let err = parse_qail(input).expect_err("missing enum name should fail");
        assert!(err.contains("enum name is missing before '{'"));
    }

    #[test]
    fn test_parse_enum_rejects_duplicate_values() {
        let input = "enum order_status { pending, paid, pending }";
        let err = parse_qail(input).expect_err("duplicate enum values should fail");
        assert!(err.contains("duplicate enum value 'pending'"));
    }

    #[test]
    fn test_parse_enum_rejects_duplicate_names() {
        let input = r#"
enum status { pending, approved }
enum status { draft, archived }
"#;
        let err = parse_qail(input).expect_err("duplicate enum declarations should fail");
        assert!(err.contains("duplicate enum declaration 'status'"));
    }

    #[test]
    fn test_parse_enum_rejects_empty_unquoted_values() {
        for input in [
            "enum order_status { pending,, paid }",
            "enum order_status { pending, }",
        ] {
            let err = parse_qail(input).expect_err("empty enum values should fail");
            assert!(err.contains("enum value is empty"), "{err}");
        }
    }

    #[test]
    fn test_enum_to_qail_string_round_trips_quoted_values() {
        let input = r#"enum status { "needs review", "card,bank", "quote "" ok", plain }"#;
        let schema = parse_qail(input).unwrap();
        let output = super::super::schema::to_qail_string(&schema);
        let reparsed = parse_qail(&output).unwrap();

        assert_eq!(reparsed.enums[0].values, schema.enums[0].values);
        assert!(
            output.contains(r#"enum status { "needs review", "card,bank", "quote "" ok", plain }"#)
        );
    }

    #[test]
    fn test_parse_enum_multiline() {
        let input = r#"
enum booking_status {
  draft,
  confirmed,
  cancelled,
  completed
}
"#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.enums[0].name, "booking_status");
        assert_eq!(schema.enums[0].values.len(), 4);
        assert_eq!(schema.enums[0].values[0], "draft");
        assert_eq!(schema.enums[0].values[3], "completed");
    }

    #[test]
    fn test_parse_expression_index() {
        let input = "index idx_users_email_lower on users ((lower(email)))";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.indexes.len(), 1);
        let idx = &schema.indexes[0];
        assert_eq!(idx.name, "idx_users_email_lower");
        assert!(!idx.expressions.is_empty());
        assert_eq!(idx.expressions[0], "(lower(email))");
    }

    #[test]
    fn test_parse_expression_index_ignores_commas_and_parens_inside_literals() {
        let input = r#"
index idx_docs_meta on docs (metadata->>'a,b', lower(title))
index idx_docs_regex on docs (regexp_replace(title, ')', '', 'g'))
"#;
        let schema = parse_qail(input).unwrap();

        assert_eq!(schema.indexes[0].expressions[0], "metadata->>'a,b'");
        assert_eq!(schema.indexes[0].expressions[1], "lower(title)");
        assert_eq!(
            schema.indexes[1].expressions[0],
            "regexp_replace(title, ')', '', 'g')"
        );
    }

    #[test]
    fn test_parse_multi_column_fk() {
        let input = r#"
table bookings {
  id serial primary_key
  route_id integer not_null
  schedule_id integer not_null
  foreign_key (route_id, schedule_id) references schedules(route_id, schedule_id)
}
"#;
        let schema = parse_qail(input).unwrap();
        let table = &schema.tables["bookings"];
        assert_eq!(table.multi_column_fks.len(), 1);
        let fk = &table.multi_column_fks[0];
        assert_eq!(fk.columns, vec!["route_id", "schedule_id"]);
        assert_eq!(fk.ref_table, "schedules");
        assert_eq!(fk.ref_columns, vec!["route_id", "schedule_id"]);
    }

    #[test]
    fn test_parse_multi_column_fk_options_roundtrip() {
        let input = r#"
table bookings {
  id serial primary_key
  route_id integer not_null
  schedule_id integer not_null
  foreign_key (route_id, schedule_id) references schedules(route_id, schedule_id) constraint fk_bookings_schedule on_delete cascade on_update restrict initially_deferred
}
"#;
        let schema = parse_qail(input).unwrap();
        let table = &schema.tables["bookings"];
        assert_eq!(table.multi_column_fks.len(), 1);
        let fk = &table.multi_column_fks[0];
        assert_eq!(fk.name.as_deref(), Some("fk_bookings_schedule"));
        assert!(matches!(fk.on_delete, FkAction::Cascade));
        assert!(matches!(fk.on_update, FkAction::Restrict));
        assert!(matches!(fk.deferrable, Deferrable::InitiallyDeferred));

        let rendered = super::super::schema::to_qail_string(&schema);
        assert!(rendered.contains("constraint fk_bookings_schedule"));
        assert!(rendered.contains("on_delete cascade"));
        assert!(rendered.contains("on_update restrict"));
        assert!(rendered.contains("initially_deferred"));

        let reparsed = parse_qail(&rendered).unwrap();
        let reparsed_fk = &reparsed.tables["bookings"].multi_column_fks[0];
        assert_eq!(reparsed_fk.name, fk.name);
        assert_eq!(reparsed_fk.on_delete, fk.on_delete);
        assert_eq!(reparsed_fk.on_update, fk.on_update);
        assert_eq!(reparsed_fk.deferrable, fk.deferrable);
    }

    #[test]
    fn test_parse_single_column_fk_deferrable_roundtrip() {
        let input = r#"
table bookings {
  id serial primary_key
  user_id uuid references users(id) on_delete cascade initially_immediate
}
"#;
        let schema = parse_qail(input).unwrap();
        let fk = schema.tables["bookings"].columns[1]
            .foreign_key
            .as_ref()
            .expect("foreign key should parse");
        assert!(matches!(fk.on_delete, FkAction::Cascade));
        assert!(matches!(fk.deferrable, Deferrable::InitiallyImmediate));

        let rendered = super::super::schema::to_qail_string(&schema);
        assert!(rendered.contains("on_delete cascade initially_immediate"));

        let reparsed = parse_qail(&rendered).unwrap();
        let reparsed_fk = reparsed.tables["bookings"].columns[1]
            .foreign_key
            .as_ref()
            .expect("foreign key should reparse");
        assert_eq!(reparsed_fk.on_delete, fk.on_delete);
        assert_eq!(reparsed_fk.deferrable, fk.deferrable);
    }

    #[test]
    fn test_parse_column_name_starting_with_foreign_key() {
        let input = r#"
table audits {
  foreign_key_id uuid
}
"#;
        let schema = parse_qail(input).unwrap();
        let table = &schema.tables["audits"];
        assert_eq!(table.columns.len(), 1);
        assert_eq!(table.columns[0].name, "foreign_key_id");
        assert!(table.multi_column_fks.is_empty());
    }

    #[test]
    fn test_parse_multi_column_fk_rejects_invalid_shapes() {
        for (input, expected) in [
            (
                "table bookings {\n  foreign_key () references schedules(id)\n}",
                "foreign_key local columns are required",
            ),
            (
                "table bookings {\n  foreign_key (route_id) references (id)\n}",
                "foreign_key referenced table is required",
            ),
            (
                "table bookings {\n  foreign_key (route_id,) references schedules(id)\n}",
                "foreign_key local columns are required",
            ),
            (
                "table bookings {\n  foreign_key (route-id) references schedules(id)\n}",
                "invalid foreign_key local column 'route-id'",
            ),
            (
                "table bookings {\n  foreign_key (route_id) references bad-table(id)\n}",
                "invalid foreign_key referenced table 'bad-table'",
            ),
            (
                "table bookings {\n  foreign_key (route_id) references schedules(bad-id)\n}",
                "invalid foreign_key referenced column 'bad-id'",
            ),
            (
                "table bookings {\n  foreign_key (route_id, route_id) references schedules(id, schedule_id)\n}",
                "duplicate foreign_key local column 'route_id'",
            ),
            (
                "table bookings {\n  foreign_key (route_id, schedule_id) references schedules(id, id)\n}",
                "duplicate foreign_key referenced column 'id'",
            ),
            (
                "table bookings {\n  foreign_key (route_id, schedule_id) references schedules(id)\n}",
                "foreign_key local/ref column counts must match",
            ),
            (
                "table bookings {\n  foreign_key (route_id) references schedules(id) bananas cascade\n}",
                "unknown foreign_key option 'bananas' after references",
            ),
        ] {
            let err = parse_qail(input).expect_err("invalid multi-column fk should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_full_schema_phase2() {
        let input = r#"
enum status { active, inactive }

table users {
  id serial primary_key
  name text not_null
  status text not_null
}

index idx_name_lower on users ((lower(name)))
"#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.enums.len(), 1);
        assert_eq!(schema.tables.len(), 1);
        assert_eq!(schema.indexes.len(), 1);
        assert!(!schema.indexes[0].expressions.is_empty());
    }

    // ======================== Phase 3 Tests ========================

    #[test]
    fn test_parse_view() {
        let input = "view active_users $$ SELECT * FROM users WHERE active = true $$";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.views.len(), 1);
        assert_eq!(schema.views[0].name, "active_users");
        assert!(schema.views[0].query.contains("SELECT * FROM users"));
        assert!(!schema.views[0].materialized);
        // Owner-rights is still the parse default — it is Postgres's default,
        // and silently flipping it would change the meaning of every existing
        // schema on the next apply.
        assert!(!schema.views[0].security_invoker);
    }

    #[test]
    fn test_parse_view_security_invoker() {
        let input = "view tenant_rows security_invoker $$ SELECT * FROM orders $$";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.views.len(), 1);
        assert_eq!(schema.views[0].name, "tenant_rows");
        assert!(schema.views[0].security_invoker);
        assert!(schema.views[0].query.contains("SELECT * FROM orders"));
    }

    #[test]
    fn test_view_security_invoker_round_trips_through_qail_text() {
        // pull → schema.qail → apply must preserve the flag; dropping it on a
        // round-trip would silently re-open the RLS bypass it exists to close.
        let input = "view tenant_rows security_invoker $$ SELECT * FROM orders $$";
        let schema = parse_qail(input).unwrap();
        let rendered = crate::migrate::schema::to_qail_string(&schema);
        assert!(
            rendered.contains("view tenant_rows security_invoker"),
            "security_invoker lost when rendering back to qail: {rendered}"
        );
        let reparsed = parse_qail(&rendered).unwrap();
        assert!(reparsed.views[0].security_invoker);
    }

    #[test]
    fn test_parse_view_name_ending_in_security_invoker_is_not_a_modifier() {
        // A view legitimately NAMED `..._security_invoker` must not have its
        // name eaten by the modifier check.
        let input = "view audit_security_invoker $$ SELECT 1 $$";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.views[0].name, "audit_security_invoker");
        assert!(!schema.views[0].security_invoker);
    }

    #[test]
    fn test_parse_materialized_view() {
        let input = r#"
materialized view booking_stats $$
  SELECT route_id, count(*) as total
  FROM bookings
  GROUP BY route_id
$$
"#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.views[0].name, "booking_stats");
        assert!(schema.views[0].materialized);
        assert!(schema.views[0].query.contains("GROUP BY"));
    }

    #[test]
    fn test_parse_view_with_tagged_dollar_delimiter() {
        let input = r#"
view debug_sql $qail$
  SELECT '$$literal$$' AS sample
$qail$
"#;
        let schema = parse_qail(input).unwrap();
        let rendered = super::super::schema::to_qail_string(&schema);
        let reparsed = parse_qail(&rendered).unwrap();

        assert_eq!(schema.views[0].name, "debug_sql");
        assert!(schema.views[0].query.contains("$$literal$$"));
        assert_eq!(reparsed.views[0].query, schema.views[0].query);
    }

    #[test]
    fn test_parse_view_rejects_missing_name() {
        let input = "view $$ SELECT 1 $$";
        let err = parse_qail(input).expect_err("missing view name should fail");
        assert!(err.contains("view name is required"));
    }

    #[test]
    fn test_parse_view_rejects_invalid_name() {
        let input = "materialized view bad-name $$ SELECT 1 $$";
        let err = parse_qail(input).expect_err("invalid view name should fail");
        assert!(err.contains("invalid view name 'bad-name'"));

        parse_qail("view reporting.active_users $$ SELECT 1 $$")
            .expect("schema-qualified view names should parse");
    }

    #[test]
    fn test_parse_view_rejects_duplicate_names() {
        let input = r#"
view active_users $$ SELECT 1 $$
materialized view active_users $$ SELECT 2 $$
"#;
        let err = parse_qail(input).expect_err("duplicate views should fail");
        assert!(err.contains("duplicate view declaration 'active_users'"));
    }

    #[test]
    fn test_parse_function() {
        let input = "function set_updated_at() returns trigger language plpgsql $$ BEGIN NEW.updated_at = now(); RETURN NEW; END; $$";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.functions.len(), 1);
        assert_eq!(schema.functions[0].name, "set_updated_at");
        assert_eq!(schema.functions[0].returns, "trigger");
        assert_eq!(schema.functions[0].language, "plpgsql");
        assert!(schema.functions[0].body.contains("RETURN NEW"));
    }

    #[test]
    fn test_parse_function_with_volatility() {
        let input = "function is_super_admin() returns boolean language plpgsql stable $$ BEGIN RETURN true; END; $$";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.functions.len(), 1);
        assert_eq!(schema.functions[0].name, "is_super_admin");
        assert_eq!(schema.functions[0].volatility.as_deref(), Some("stable"));
    }

    #[test]
    fn test_parse_function_rejects_missing_name() {
        let input = "function () returns int language sql $$ SELECT 1 $$";
        let err = parse_qail(input).expect_err("missing function name should fail");
        assert!(err.contains("function name is required"));
    }

    #[test]
    fn test_parse_function_rejects_invalid_name() {
        let input = "function bad-name() returns int language sql $$ SELECT 1 $$";
        let err = parse_qail(input).expect_err("invalid function name should fail");
        assert!(err.contains("invalid function name 'bad-name'"));

        parse_qail("function util.normalize_email(email text) returns text language sql $$ SELECT lower(email) $$")
            .expect("schema-qualified function names should parse");
    }

    #[test]
    fn test_parse_function_rejects_missing_header_fields() {
        for (input, expected) in [
            (
                "function f() language sql $$ SELECT 1 $$",
                "function missing returns clause",
            ),
            (
                "function f() returns language sql $$ SELECT 1 $$",
                "function returns clause requires a type",
            ),
            (
                "function f() returns int $$ SELECT 1 $$",
                "function missing language clause",
            ),
        ] {
            let err = parse_qail(input).expect_err("missing function header field should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_function_rejects_duplicate_header_fields() {
        for (input, expected) in [
            (
                "function f() returns int returns text language sql $$ SELECT 1 $$",
                "function has duplicate returns clauses",
            ),
            (
                "function f() returns int language sql language plpgsql $$ SELECT 1 $$",
                "function has duplicate language clauses",
            ),
            (
                "function f() returns int language sql stable immutable $$ SELECT 1 $$",
                "function has duplicate volatility clauses",
            ),
        ] {
            let err = parse_qail(input).expect_err("duplicate function header field should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_function_rejects_unknown_header_tokens() {
        let input = "function f() returns int language sql security definer $$ SELECT 1 $$";
        let err = parse_qail(input).expect_err("unknown function header token should fail");
        assert!(
            err.contains("unknown function header token 'security'"),
            "{err}"
        );
    }

    #[test]
    fn test_parse_function_rejects_invalid_language() {
        let input = "function f() returns int language bad-lang $$ SELECT 1 $$";
        let err = parse_qail(input).expect_err("invalid function language should fail");
        assert!(err.contains("invalid function language 'bad-lang'"));
    }

    #[test]
    fn test_parse_function_args_with_nested_type_parentheses() {
        let input = r#"
function normalize_amount(amount numeric(10,2), labels text[]) returns numeric language sql $$
  SELECT amount
$$
"#;
        let schema = parse_qail(input).unwrap();
        let func = &schema.functions[0];

        assert_eq!(
            func.args,
            vec![
                "amount numeric(10,2)".to_string(),
                "labels text[]".to_string()
            ]
        );
        assert_eq!(func.returns, "numeric");
        assert_eq!(func.language, "sql");
    }

    #[test]
    fn test_parse_function_rejects_empty_args() {
        for input in [
            "function f(a int,) returns int language sql $$ SELECT a $$",
            "function f(,a int) returns int language sql $$ SELECT a $$",
            "function f(a int,,b int) returns int language sql $$ SELECT a $$",
        ] {
            let err = parse_qail(input).expect_err("empty function arg should fail");
            assert!(err.contains("empty function argument"), "{err}");
        }
    }

    #[test]
    fn test_parse_function_rejects_duplicate_arg_names() {
        for input in [
            "function f(email text, email text) returns text language sql $$ SELECT email $$",
            "function f(IN email text, email text) returns text language sql $$ SELECT email $$",
        ] {
            let err = parse_qail(input).expect_err("duplicate function arg should fail");
            assert!(err.contains("duplicate function argument 'email'"), "{err}");
        }
    }

    #[test]
    fn test_parse_function_rejects_invalid_arg_names() {
        for input in [
            "function f(bad-name text) returns text language sql $$ SELECT bad_name $$",
            "function f(IN bad-name text) returns text language sql $$ SELECT bad_name $$",
        ] {
            let err = parse_qail(input).expect_err("invalid function arg should fail");
            assert!(
                err.contains("invalid function argument name 'bad-name'"),
                "{err}"
            );
        }

        let err = parse_qail("function f(IN) returns text language sql $$ SELECT 1 $$")
            .expect_err("mode-only function arg should fail");
        assert!(
            err.contains("function argument mode 'IN' requires a name"),
            "{err}"
        );
    }

    #[test]
    fn test_parse_function_returns_table_with_nested_type_parentheses() {
        let input = r#"
function report_amounts() returns table(id uuid, amount numeric(10,2), language text) language sql stable $$
  SELECT id, amount, language FROM reports
$$
"#;
        let schema = parse_qail(input).unwrap();
        let func = &schema.functions[0];

        assert_eq!(
            func.returns,
            "table(id uuid, amount numeric(10,2), language text)"
        );
        assert_eq!(func.language, "sql");
        assert_eq!(func.volatility.as_deref(), Some("stable"));
    }

    #[test]
    fn test_function_to_qail_string_round_trips_body_with_dollar_delimiter() {
        let input = r#"
function debug_notice() returns void language plpgsql $qail$
BEGIN
  RAISE NOTICE $$hello$$;
END;
$qail$
"#;
        let schema = parse_qail(input).unwrap();
        let rendered = super::super::schema::to_qail_string(&schema);
        let reparsed = parse_qail(&rendered).unwrap();

        assert!(rendered.contains("$qail$"));
        assert_eq!(reparsed.functions[0].body, schema.functions[0].body);
    }

    #[test]
    fn test_parse_function_rejects_duplicate_signatures() {
        let input = r#"
function normalize_email(email text) returns text language sql $$ SELECT lower(email) $$
function normalize_email(email text) returns text language sql $$ SELECT trim(email) $$
"#;
        let err = parse_qail(input).expect_err("duplicate function signatures should fail");
        assert!(err.contains("duplicate function declaration 'normalize_email(email text)'"));
    }

    #[test]
    fn test_parse_function_allows_overloads() {
        let input = r#"
function normalize_email(email text) returns text language sql $$ SELECT lower(email) $$
function normalize_email(email text, fallback text) returns text language sql $$ SELECT lower(email) $$
"#;
        let schema = parse_qail(input).expect("function overloads should parse");
        assert_eq!(schema.functions.len(), 2);
    }

    #[test]
    fn test_parse_trigger() {
        let input = "trigger trg_updated_at on users before update execute set_updated_at";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.triggers.len(), 1);
        assert_eq!(schema.triggers[0].name, "trg_updated_at");
        assert_eq!(schema.triggers[0].table, "users");
        assert_eq!(schema.triggers[0].timing, "BEFORE");
        assert_eq!(schema.triggers[0].events, vec!["UPDATE"]);
        assert_eq!(schema.triggers[0].execute_function, "set_updated_at");
    }

    #[test]
    fn test_parse_trigger_rejects_missing_event() {
        let input = "trigger trg_updated_at on users before execute set_updated_at";
        let err = parse_qail(input).expect_err("missing trigger event should fail");
        assert!(err.contains("trigger requires at least one event"));
    }

    #[test]
    fn test_parse_trigger_rejects_invalid_timing() {
        let input = "trigger trg_updated_at on users during update execute set_updated_at";
        let err = parse_qail(input).expect_err("invalid trigger timing should fail");
        assert!(err.contains("unsupported trigger timing: DURING"));
    }

    #[test]
    fn test_parse_trigger_rejects_invalid_event() {
        let input = "trigger trg_updated_at on users before banana execute set_updated_at";
        let err = parse_qail(input).expect_err("invalid trigger event should fail");
        assert!(err.contains("unsupported trigger event: BANANA"));
    }

    #[test]
    fn test_parse_trigger_rejects_invalid_identifiers() {
        for (input, expected) in [
            (
                "trigger bad-name on users before update execute set_updated_at",
                "invalid trigger name 'bad-name'",
            ),
            (
                "trigger trg_updated_at on bad-table before update execute set_updated_at",
                "invalid trigger table 'bad-table'",
            ),
            (
                "trigger trg_updated_at on users before update execute bad-func",
                "invalid trigger function 'bad-func'",
            ),
            (
                "trigger trg_updated_at on users before update of bad-name execute set_updated_at",
                "invalid trigger update column 'bad-name'",
            ),
        ] {
            let err = parse_qail(input).expect_err("invalid trigger identifier should fail");
            assert!(err.contains(expected), "{err}");
        }

        parse_qail("trigger trg_updated_at on app.users before update execute util.touch")
            .expect("schema-qualified trigger refs should parse");
    }

    #[test]
    fn test_parse_trigger_rejects_trailing_content() {
        let input = "trigger trg_updated_at on users before update execute set_updated_at garbage";
        let err = parse_qail(input).expect_err("trailing trigger content should fail");
        assert!(err.contains("trailing content after trigger function"));
    }

    /// The lines `qail pull` wrote for engine schema.qail (engine 4a29985b)
    /// that stopped the engine at startup on 2026-10-04.
    const PULLED_TRIGGERS_WITH_ARGS: &str = "\
trigger inventory_changes_closure on rotation_segment_inventory after update of closure_id execute inventory_changes_capture_inventory('closure')
trigger inventory_changes_odyssey_active on odysseys after update of is_active execute inventory_changes_capture_odyssey('odyssey_active')
trigger inventory_changes_availability_source on odysseys after update of availability_source execute inventory_changes_capture_odyssey('availability_source')
trigger inventory_changes_manual_capacity on rotation_segment_inventory after update of manual_capacity execute inventory_changes_capture_inventory('manual_capacity')
trigger inventory_changes_manual_capacity_insert on rotation_segment_inventory after insert execute inventory_changes_capture_inventory('manual_capacity')
";

    #[test]
    fn test_parse_trigger_pulled_function_args() {
        let schema = parse_qail(PULLED_TRIGGERS_WITH_ARGS).expect("pulled trigger lines parse");
        let got: Vec<String> = schema
            .triggers
            .iter()
            .map(|t| {
                format!(
                    "{} {:?} of {:?} -> {}{:?}",
                    t.name, t.events, t.update_columns, t.execute_function, t.execute_args
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                r#"inventory_changes_closure ["UPDATE"] of ["closure_id"] -> inventory_changes_capture_inventory["closure"]"#,
                r#"inventory_changes_odyssey_active ["UPDATE"] of ["is_active"] -> inventory_changes_capture_odyssey["odyssey_active"]"#,
                r#"inventory_changes_availability_source ["UPDATE"] of ["availability_source"] -> inventory_changes_capture_odyssey["availability_source"]"#,
                r#"inventory_changes_manual_capacity ["UPDATE"] of ["manual_capacity"] -> inventory_changes_capture_inventory["manual_capacity"]"#,
                r#"inventory_changes_manual_capacity_insert ["INSERT"] of [] -> inventory_changes_capture_inventory["manual_capacity"]"#,
            ]
        );
        assert!(schema.triggers.iter().all(|t| t.timing == "AFTER"));
    }

    #[test]
    fn test_pulled_trigger_lines_round_trip_byte_identical() {
        let schema = parse_qail(PULLED_TRIGGERS_WITH_ARGS).expect("pulled trigger lines parse");
        let rendered = crate::migrate::to_qail_string(&schema);
        for line in PULLED_TRIGGERS_WITH_ARGS.lines() {
            assert!(
                rendered.contains(line),
                "lost line {line:?} in:\n{rendered}"
            );
        }
        let reparsed = parse_qail(&rendered).expect("rendered schema reparses");
        assert_eq!(reparsed.triggers, schema.triggers);
    }

    /// Function arguments and the clauses gap-pull-types keeps (statement
    /// level, transition tables, WHEN) on one line, as pull writes them.
    #[test]
    fn test_trigger_args_with_clauses_round_trip_byte_identical() {
        let input = "\
table seats {
  id INT primary_key
  status TEXT
}

trigger seats_audit on seats after update for_each_statement old_table old_rows new_table new_rows execute capture_changes('closure', '42')
trigger seats_status on seats before update execute guard_status('it''s', '7') when (old.status IS DISTINCT FROM new.status)
";
        let schema = parse_qail(input).expect("trigger lines with args and clauses parse");
        let audit = &schema.triggers[0];
        assert_eq!(audit.execute_args, ["closure", "42"]);
        assert!(!audit.for_each_row);
        assert_eq!(audit.old_table.as_deref(), Some("old_rows"));
        assert_eq!(audit.new_table.as_deref(), Some("new_rows"));
        let status = &schema.triggers[1];
        assert_eq!(status.execute_args, ["it's", "7"]);
        assert_eq!(
            status.condition.as_deref(),
            Some("old.status IS DISTINCT FROM new.status")
        );

        let rendered = crate::migrate::to_qail_string(&schema);
        for line in input.lines().filter(|line| line.starts_with("trigger ")) {
            assert!(
                rendered.contains(line),
                "lost line {line:?} in:\n{rendered}"
            );
        }
        assert_eq!(
            parse_qail(&rendered).expect("reparses").triggers,
            schema.triggers
        );

        for bad in [
            "trigger t on seats before update execute f('a') when",
            "trigger t on seats before update execute f('a') when old.x = 1",
            "trigger t on seats before update execute f('a') unless (true)",
        ] {
            assert!(parse_trigger(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn test_parse_trigger_function_call_forms() {
        for (call, name, args) in [
            ("touch", "touch", vec![]),
            ("touch()", "touch", vec![]),
            ("touch ( )", "touch", vec![]),
            ("util.touch('a')", "util.touch", vec!["a"]),
            ("f('a', 'b c')", "f", vec!["a", "b c"]),
            ("f('it''s', '')", "f", vec!["it's", ""]),
            ("f('a,b)', ')')", "f", vec!["a,b)", ")"]),
            ("f('execute x')", "f", vec!["execute x"]),
            ("f(42, 007, 1.50, .5)", "f", vec!["42", "7", "1.50", ".5"]),
            ("f(99999999999)", "f", vec!["99999999999"]),
            ("f( 'a' ,1 )", "f", vec!["a", "1"]),
        ] {
            let (got_name, got_args) =
                parse_trigger_function_call(call).unwrap_or_else(|e| panic!("{call}: {e}"));
            assert_eq!(got_name, name, "{call}");
            assert_eq!(got_args, args, "{call}");
        }
    }

    #[test]
    fn test_parse_trigger_function_call_rejects_malformed() {
        for (call, expected) in [
            ("f('a)", "unterminated string argument"),
            ("f('a'", "must be separated by ',' and closed by ')'"),
            ("f('a' 'b')", "must be separated by ',' and closed by ')'"),
            ("f('a',)", "unsupported argument ''"),
            ("f(,'a')", "unsupported argument ''"),
            ("f(closure)", "unsupported argument 'closure'"),
            ("f(-1)", "unsupported argument '-1'"),
            ("f(1.)", "unsupported argument '1.'"),
            ("f('a') x", "trailing content after trigger function"),
            ("f x", "trailing content after trigger function"),
            ("bad-func('a')", "invalid trigger function 'bad-func'"),
            ("('a')", "invalid trigger function ''"),
        ] {
            let err = parse_trigger_function_call(call).expect_err(call);
            assert!(err.contains(expected), "{call}: {err}");
        }
    }

    #[test]
    fn test_trigger_args_writer_parser_round_trip() {
        // Every value the writer can quote must come back unchanged.
        let mut schema = Schema::new();
        schema.add_trigger(
            SchemaTriggerDef::new("t_args", "users", "util.capture")
                .timing("AFTER")
                .events(vec!["UPDATE".to_string(), "DELETE".to_string()])
                .execute_args(vec![
                    "plain".to_string(),
                    "it's".to_string(),
                    "".to_string(),
                    "a, b) execute c".to_string(),
                    "42".to_string(),
                    "back\\slash".to_string(),
                ]),
        );
        schema.add_trigger(SchemaTriggerDef::new("t_none", "users", "touch"));
        let rendered = crate::migrate::to_qail_string(&schema);
        assert!(
            rendered.contains(
                "execute util.capture('plain', 'it''s', '', 'a, b) execute c', '42', 'back\\slash')\n"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains("before insert execute touch\n"),
            "{rendered}"
        );
        let reparsed = parse_qail(&rendered).expect("rendered triggers reparse");
        assert_eq!(reparsed.triggers, schema.triggers);
    }

    #[test]
    fn test_parse_trigger_rejects_empty_update_of_columns() {
        for (input, expected) in [
            (
                "trigger trg_updated_at on users before update of , execute set_updated_at",
                "trigger update of contains an empty column",
            ),
            (
                "trigger trg_updated_at on users before update of name, execute set_updated_at",
                "trigger update of contains an empty column",
            ),
        ] {
            let err = parse_qail(input).expect_err("empty update-of columns should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_trigger_rejects_duplicate_update_of_columns() {
        let input =
            "trigger trg_updated_at on users before update of name,name execute set_updated_at";
        let err = parse_qail(input).expect_err("duplicate update-of columns should fail");
        assert!(err.contains("duplicate trigger update column 'name'"));
    }

    #[test]
    fn test_parse_trigger_rejects_duplicate_events() {
        for input in [
            "trigger trg_updated_at on users before update or update execute set_updated_at",
            "trigger trg_updated_at on users before update of name or update execute set_updated_at",
        ] {
            let err = parse_qail(input).expect_err("duplicate trigger events should fail");
            assert!(err.contains("duplicate trigger event: UPDATE"), "{err}");
        }
    }

    #[test]
    fn test_parse_trigger_rejects_duplicate_table_scoped_names() {
        let input = r#"
trigger trg_updated_at on users before update execute touch_users
trigger trg_updated_at on users after insert execute touch_users
"#;
        let err = parse_qail(input).expect_err("duplicate trigger should fail");
        assert!(err.contains("duplicate trigger declaration 'trg_updated_at on users'"));
    }

    #[test]
    fn test_parse_trigger_allows_same_name_on_different_tables() {
        let input = r#"
trigger audit_change on users after update execute audit_user
trigger audit_change on posts after update execute audit_post
"#;
        let schema = parse_qail(input).expect("same trigger name on different tables should parse");
        assert_eq!(schema.triggers.len(), 2);
    }

    #[test]
    fn test_parse_grant() {
        let input = "grant select, insert on users to app_role";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.grants.len(), 1);
        assert_eq!(schema.grants[0].privileges.len(), 2);
        assert_eq!(schema.grants[0].on_object, "users");
        assert_eq!(schema.grants[0].to_role, "app_role");
        assert!(matches!(schema.grants[0].action, GrantAction::Grant));
    }

    #[test]
    fn test_parse_revoke() {
        let input = "revoke all on users from public";
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.grants.len(), 1);
        assert!(matches!(schema.grants[0].action, GrantAction::Revoke));
        assert_eq!(schema.grants[0].on_object, "users");
        assert_eq!(schema.grants[0].to_role, "public");
    }

    #[test]
    fn test_parse_grant_rejects_unknown_privilege() {
        let input = "grant selcet on users to app_role";
        let err = parse_qail(input).expect_err("unknown grant privilege should fail");
        assert!(err.contains("unknown grant/revoke privilege: SELCET"));
    }

    #[test]
    fn test_parse_grant_rejects_duplicate_privileges() {
        let input = "grant select, SELECT on users to app_role";
        let err = parse_qail(input).expect_err("duplicate grant privilege should fail");
        assert!(err.contains("duplicate grant/revoke privilege: SELECT"));
    }

    #[test]
    fn test_parse_grant_rejects_all_with_specific_privileges() {
        for input in [
            "grant all, select on users to app_role",
            "revoke select, all on users from app_role",
        ] {
            let err = parse_qail(input).expect_err("mixed ALL grant privileges should fail");
            assert!(err.contains("ALL privilege cannot be combined with specific privileges"));
        }
    }

    #[test]
    fn test_parse_grant_rejects_missing_object_or_role() {
        let missing_object = "grant select on  to app_role";
        let err = parse_qail(missing_object).expect_err("missing grant object should fail");
        assert!(err.contains("grant/revoke object is required"));

        let missing_role = "revoke select on users from ";
        let err = parse_qail(missing_role).expect_err("missing revoke role should fail");
        assert!(err.contains("grant/revoke role is required"));
    }

    #[test]
    fn test_parse_full_phase3_schema() {
        let input = r#"
extension pgcrypto

enum status { active, inactive }

table users {
  id uuid primary_key
  name text not_null
  status text not_null
}

view active_users $$ SELECT * FROM users WHERE status = 'active' $$

function set_updated_at() returns trigger language plpgsql $$ BEGIN NEW.updated_at = now(); RETURN NEW; END; $$

trigger trg_updated on users before insert or update execute set_updated_at

grant select on users to readonly_role
"#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.extensions.len(), 1);
        assert_eq!(schema.enums.len(), 1);
        assert_eq!(schema.tables.len(), 1);
        assert_eq!(schema.views.len(), 1);
        assert_eq!(schema.functions.len(), 1);
        assert_eq!(schema.triggers.len(), 1);
        assert_eq!(schema.grants.len(), 1);
    }

    // ======================== Phase 4 Tests — New Parser Features ========================

    #[test]
    fn test_parse_fk_actions() {
        let input = r#"
table orders {
  id uuid primary_key
  user_id uuid references users(id) on_delete cascade on_update restrict
}
"#;
        let schema = parse_qail(input).unwrap();
        let col = &schema.tables["orders"].columns[1];
        assert_eq!(col.name, "user_id");
        let fk = col.foreign_key.as_ref().unwrap();
        assert_eq!(fk.table, "users");
        assert_eq!(fk.column, "id");
        assert!(matches!(fk.on_delete, FkAction::Cascade));
        assert!(matches!(fk.on_update, FkAction::Restrict));
    }

    #[test]
    fn test_parse_fk_references_dot_form() {
        let input = r#"
table orders {
  id uuid primary_key
  user_id uuid references(users.id) on_delete cascade on_update restrict
}
"#;
        let schema = parse_qail(input).unwrap();
        let fk = schema.tables["orders"].columns[1]
            .foreign_key
            .as_ref()
            .unwrap();
        assert_eq!(fk.table, "users");
        assert_eq!(fk.column, "id");
        assert!(matches!(fk.on_delete, FkAction::Cascade));
        assert!(matches!(fk.on_update, FkAction::Restrict));
    }

    #[test]
    fn test_parse_fk_rejects_unknown_action() {
        let input = r#"
table orders {
  id uuid primary_key
  user_id uuid references users(id) on_delete cascad
}
"#;
        let err = parse_qail(input).expect_err("unknown foreign key action should fail");
        assert!(err.contains("unknown foreign key action: cascad"));
    }

    #[test]
    fn test_parse_fk_rejects_missing_action() {
        let input = r#"
table orders {
  id uuid primary_key
  user_id uuid references users(id) on_delete
}
"#;
        let err = parse_qail(input).expect_err("missing foreign key action should fail");
        assert!(err.contains("on_delete requires a foreign key action"));
    }

    #[test]
    fn test_parse_fk_rejects_duplicate_actions() {
        for (input, expected) in [
            (
                r#"
table orders {
  id uuid primary_key
  user_id uuid references users(id) on_delete cascade on_delete restrict
}
"#,
                "duplicate on_delete action",
            ),
            (
                r#"
table orders {
  id uuid primary_key
  user_id uuid references users(id) on_update cascade on_update restrict
}
"#,
                "duplicate on_update action",
            ),
        ] {
            let err = parse_qail(input).expect_err("duplicate foreign key action should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_fk_rejects_invalid_reference_target() {
        for (input, expected) in [
            (
                r#"
table orders {
  id uuid primary_key
  user_id uuid references
}
"#,
                "foreign key reference target is required",
            ),
            (
                r#"
table orders {
  id uuid primary_key
  user_id uuid referencesusers(id)
}
"#,
                "unknown column option 'referencesusers(id)' for column 'user_id'",
            ),
            (
                r#"
table orders {
  id uuid primary_key
  user_id uuid references users
}
"#,
                "invalid foreign key reference target: users",
            ),
            (
                r#"
table orders {
  id uuid primary_key
  user_id uuid references users()
}
"#,
                "invalid foreign key reference target: users()",
            ),
            (
                r#"
table orders {
  id uuid primary_key
  user_id uuid references users(i-d)
}
"#,
                "invalid foreign key reference target: users(i-d)",
            ),
            (
                r#"
table orders {
  id uuid primary_key
  user_id uuid references bad-table(id)
}
"#,
                "invalid foreign key reference target: bad-table(id)",
            ),
            (
                r#"
table orders {
  id uuid primary_key
  user_id uuid references(users.i-d)
}
"#,
                "invalid foreign key reference target: references(users.i-d)",
            ),
        ] {
            let err = parse_qail(input).expect_err("invalid foreign key target should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_fk_on_delete_only() {
        let input = r#"
table orders {
  id uuid primary_key
  operator_id uuid references operators(id) on_delete set_null
}
"#;
        let schema = parse_qail(input).unwrap();
        let col = &schema.tables["orders"].columns[1];
        let fk = col.foreign_key.as_ref().unwrap();
        assert!(matches!(fk.on_delete, FkAction::SetNull));
        assert!(matches!(fk.on_update, FkAction::NoAction));
    }

    #[test]
    fn test_parse_check_between() {
        let input = r#"
table products {
  id uuid primary_key
  age int check(age between 0 200)
}
"#;
        let schema = parse_qail(input).unwrap();
        let col = &schema.tables["products"].columns[1];
        assert!(col.check.is_some());
        let expr = &col.check.as_ref().unwrap().expr;
        let CheckExpr::Between { column, low, high } = expr else {
            panic!("Expected Between, got {expr:?}");
        };
        assert_eq!(column, "age");
        assert_eq!(*low, 0);
        assert_eq!(*high, 200);
    }

    #[test]
    fn test_parse_check_comparison() {
        let input = r#"
table products {
  id uuid primary_key
  score int check(score >= 0)
}
"#;
        let schema = parse_qail(input).unwrap();
        let col = &schema.tables["products"].columns[1];
        let expr = &col.check.as_ref().unwrap().expr;
        let CheckExpr::GreaterOrEqual { column, value } = expr else {
            panic!("Expected GreaterOrEqual, got {expr:?}");
        };
        assert_eq!(column, "score");
        assert_eq!(*value, 0);
    }

    #[test]
    fn test_parse_postgres_casted_check_comparison() {
        let input = r#"
table partners {
  id uuid primary_key
  credit_balance decimal(15,2) not_null default 0 check(credit_balance >= (0)::numeric) check_name chk_credit_balance
  discount_percent decimal(5,2) not_null default 0 check((discount_percent >= (0)::numeric) AND (discount_percent <= (100)::numeric)) check_name chk_discount_percent
  sender_type text not_null check(sender_type = ANY (ARRAY['user'::text, 'bot'::text, 'agent'::text])) check_name app_chat_messages_sender_type_check
  client_type varchar(30) not_null default 'hotel'::character varying check((client_type)::text = ANY (ARRAY[('hotel'::character varying)::text, ('travel_agent'::character varying)::text])) check_name chk_client_type
  duration_hours int not_null check(duration_hours = ANY (ARRAY[8, 10, 12])) check_name duration_hours_check
  order_prefix text check((order_prefix)::text ~ '^[A-Z][A-Z0-9]{1,11}$'::text) check_name order_prefix_check
  origin_harbor_id uuid check(origin_harbor_id <> destination_harbor_id) check_name origin_destination_check
  end_date date check(end_date >= start_date) check_name end_after_start_check
  start_time time check((start_time)::time without time zone < (end_time)::time without time zone) check_name start_before_end_check
  start_date date check(start_date <= COALESCE(end_date, '2099-12-31'::date)) check_name open_ended_date_check
  module text check(module <> 'charter'::text) check_name module_not_charter_check
  slug text check((slug)::text = lower(btrim((slug)::text))) check_name slug_normalized_check
}
"#;
        let schema = parse_qail(input).unwrap();
        let credit = &schema.tables["partners"].columns[1];
        assert!(matches!(
            credit.check.as_ref().map(|check| &check.expr),
            Some(CheckExpr::GreaterOrEqual { column, value })
                if column == "credit_balance" && *value == 0
        ));

        let discount = &schema.tables["partners"].columns[2];
        let CheckExpr::And(left, right) = &discount.check.as_ref().unwrap().expr else {
            panic!("Expected And, got {:?}", discount.check);
        };
        assert!(matches!(
            left.as_ref(),
            CheckExpr::GreaterOrEqual { column, value }
                if column == "discount_percent" && *value == 0
        ));
        assert!(matches!(
            right.as_ref(),
            CheckExpr::LessOrEqual { column, value }
                if column == "discount_percent" && *value == 100
        ));

        let sender_type = &schema.tables["partners"].columns[3];
        assert!(matches!(
            sender_type.check.as_ref().map(|check| &check.expr),
            Some(CheckExpr::In { column, values })
                if column == "sender_type"
                    && values == &["user".to_string(), "bot".to_string(), "agent".to_string()]
        ));

        let client_type = &schema.tables["partners"].columns[4];
        assert!(matches!(
            client_type.check.as_ref().map(|check| &check.expr),
            Some(CheckExpr::In { column, values })
                if column == "client_type"
                    && values == &["hotel".to_string(), "travel_agent".to_string()]
        ));

        let duration_hours = &schema.tables["partners"].columns[5];
        assert!(matches!(
            duration_hours.check.as_ref().map(|check| &check.expr),
            Some(CheckExpr::InIntegers { column, values })
                if column == "duration_hours" && values == &[8, 10, 12]
        ));

        let order_prefix = &schema.tables["partners"].columns[6];
        assert!(matches!(
            order_prefix.check.as_ref().map(|check| &check.expr),
            Some(CheckExpr::Regex { column, pattern })
                if column == "order_prefix" && pattern == "^[A-Z][A-Z0-9]{1,11}$"
        ));

        let origin_harbor_id = &schema.tables["partners"].columns[7];
        assert!(matches!(
            origin_harbor_id.check.as_ref().map(|check| &check.expr),
            Some(CheckExpr::CompareColumns { left_column, op, right_column })
                if left_column == "origin_harbor_id"
                    && *op == CheckComparisonOp::NotEqual
                    && right_column == "destination_harbor_id"
        ));

        let end_date = &schema.tables["partners"].columns[8];
        assert!(matches!(
            end_date.check.as_ref().map(|check| &check.expr),
            Some(CheckExpr::CompareColumns { left_column, op, right_column })
                if left_column == "end_date"
                    && *op == CheckComparisonOp::GreaterOrEqual
                    && right_column == "start_date"
        ));

        let start_time = &schema.tables["partners"].columns[9];
        assert!(matches!(
            start_time.check.as_ref().map(|check| &check.expr),
            Some(CheckExpr::CompareColumns { left_column, op, right_column })
                if left_column == "start_time"
                    && *op == CheckComparisonOp::LessThan
                    && right_column == "end_time"
        ));

        let start_date = &schema.tables["partners"].columns[10];
        assert!(matches!(
            start_date.check.as_ref().map(|check| &check.expr),
            Some(CheckExpr::CompareColumnToCoalesce {
                left_column,
                op,
                coalesce_column,
                fallback,
                fallback_cast,
            })
                if left_column == "start_date"
                    && *op == CheckComparisonOp::LessOrEqual
                    && coalesce_column == "end_date"
                    && fallback == "2099-12-31"
                    && fallback_cast.as_deref() == Some("date")
        ));

        let module = &schema.tables["partners"].columns[11];
        assert!(matches!(
            module.check.as_ref().map(|check| &check.expr),
            Some(CheckExpr::TextCompare { column, op, value })
                if column == "module"
                    && *op == CheckComparisonOp::NotEqual
                    && value == "charter"
        ));

        let slug = &schema.tables["partners"].columns[12];
        assert!(matches!(
            slug.check.as_ref().map(|check| &check.expr),
            Some(CheckExpr::LowerTrimEquals { column }) if column == "slug"
        ));

        let rendered = super::super::schema::to_qail_string(&schema);
        assert!(rendered.contains("check(duration_hours = ANY (ARRAY[8, 10, 12]))"));
        assert!(rendered.contains("check(origin_harbor_id <> destination_harbor_id)"));
        assert!(rendered.contains("check(end_date >= start_date)"));
        assert!(rendered.contains("check(start_date <= COALESCE(end_date, '2099-12-31'::date))"));
        assert!(rendered.contains("check(module <> 'charter')"));
        assert!(rendered.contains("check(slug = lower(btrim(slug)))"));
    }

    #[test]
    fn test_parse_check_in_round_trips_quoted_values() {
        let input = r#"
table tickets {
  status text check(status in [draft, "needs review", "card,bank", "quote "" ok", ""])
}
"#;
        let schema = parse_qail(input).unwrap();
        let col = &schema.tables["tickets"].columns[0];
        let CheckExpr::In { column, values } = &col.check.as_ref().unwrap().expr else {
            panic!("Expected In, got {:?}", col.check);
        };

        assert_eq!(column, "status");
        assert_eq!(
            values,
            &[
                "draft".to_string(),
                "needs review".to_string(),
                "card,bank".to_string(),
                "quote \" ok".to_string(),
                String::new(),
            ]
        );

        let rendered = super::super::schema::to_qail_string(&schema);
        let reparsed = parse_qail(&rendered).unwrap();
        let CheckExpr::In {
            column: reparsed_column,
            values: reparsed_values,
        } = &reparsed.tables["tickets"].columns[0]
            .check
            .as_ref()
            .unwrap()
            .expr
        else {
            panic!("Expected reparsed In");
        };
        assert_eq!(reparsed_column, column);
        assert_eq!(reparsed_values, values);
        assert!(
            rendered
                .contains(r#"status in [draft, "needs review", "card,bank", "quote "" ok", ""]"#)
        );
    }

    #[test]
    fn test_parse_check_logical_operators_ignore_quoted_values() {
        let input = r#"
table tickets {
  status text check(status in ["needs and review", ready] and score >= 0)
  title text check(title ~ 'rock and roll')
  bad_regex text check(bad_regex ~ "not a sql text literal")
}
"#;
        let schema = parse_qail(input).unwrap();
        let status_check = &schema.tables["tickets"].columns[0]
            .check
            .as_ref()
            .unwrap()
            .expr;
        let CheckExpr::And(left, right) = status_check else {
            panic!("Expected And, got {status_check:?}");
        };
        assert!(matches!(
            left.as_ref(),
            CheckExpr::In { values, .. } if values == &["needs and review".to_string(), "ready".to_string()]
        ));
        assert!(matches!(
            right.as_ref(),
            CheckExpr::GreaterOrEqual { column, value } if column == "score" && *value == 0
        ));

        let title_check = &schema.tables["tickets"].columns[1]
            .check
            .as_ref()
            .unwrap()
            .expr;
        assert!(matches!(
            title_check,
            CheckExpr::Regex { column, pattern } if column == "title" && pattern == "rock and roll"
        ));

        let bad_regex_check = &schema.tables["tickets"].columns[2]
            .check
            .as_ref()
            .unwrap()
            .expr;
        assert!(matches!(
            bad_regex_check,
            CheckExpr::Sql(sql) if sql == "bad_regex ~ \"not a sql text literal\""
        ));
    }

    fn only_check(input: &str) -> CheckExpr {
        let schema = parse_qail(input).unwrap();
        let table = schema.tables.values().next().expect("one table");
        table.columns[0]
            .check
            .as_ref()
            .expect("a check")
            .expr
            .clone()
    }

    fn is_gt(expr: &CheckExpr, col: &str) -> bool {
        matches!(expr, CheckExpr::GreaterThan { column, value } if column == col && *value == 0)
    }

    #[test]
    fn test_parse_check_and_binds_tighter_than_or() {
        // SQL precedence: `a and b or c` is `(a and b) or c`.
        let expr = only_check("table t {\n  a int check(a > 0 and b > 0 or c > 0)\n}\n");
        let CheckExpr::Or(left, right) = &expr else {
            panic!("Expected Or at the top, got {expr:?}");
        };
        let CheckExpr::And(a, b) = left.as_ref() else {
            panic!("Expected And on the left, got {left:?}");
        };
        assert!(
            is_gt(a, "a") && is_gt(b, "b") && is_gt(right, "c"),
            "{expr:?}"
        );

        // `a or b and c` is `a or (b and c)`.
        let expr = only_check("table t {\n  a int check(a > 0 or b > 0 and c > 0)\n}\n");
        let CheckExpr::Or(left, right) = &expr else {
            panic!("Expected Or at the top, got {expr:?}");
        };
        let CheckExpr::And(b, c) = right.as_ref() else {
            panic!("Expected And on the right, got {right:?}");
        };
        assert!(
            is_gt(left, "a") && is_gt(b, "b") && is_gt(c, "c"),
            "{expr:?}"
        );
    }

    #[test]
    fn test_parse_check_keeps_or_inside_and_group() {
        let expr = only_check("table t {\n  a int check(a > 0 and (b > 0 or c > 0))\n}\n");
        let CheckExpr::And(left, right) = &expr else {
            panic!("Expected And at the top, got {expr:?}");
        };
        let CheckExpr::Or(b, c) = right.as_ref() else {
            panic!("Expected Or on the right, got {right:?}");
        };
        assert!(
            is_gt(left, "a") && is_gt(b, "b") && is_gt(c, "c"),
            "{expr:?}"
        );
    }

    #[test]
    fn test_parse_check_text_literal_cast_keeps_or_arm() {
        // Delta 202611100010 wrote this and the lab got `CHECK (pricing_type <> 'per_unit')`:
        // the literal's cast was read as a type named "text or unit_capacity IS NOT NULL".
        for (input, op) in [
            (
                "table t {\n  pricing_type text check(pricing_type <> 'per_unit'::text or unit_capacity IS NOT NULL)\n}\n",
                CheckComparisonOp::NotEqual,
            ),
            (
                "table t {\n  pricing_type text check(pricing_type = 'per_unit'::text or unit_capacity IS NOT NULL)\n}\n",
                CheckComparisonOp::Equal,
            ),
        ] {
            let expr = only_check(input);
            let CheckExpr::Or(left, right) = &expr else {
                panic!("Expected Or, got {expr:?}");
            };
            assert!(
                matches!(
                    left.as_ref(),
                    CheckExpr::TextCompare { column, op: got, value }
                        if column == "pricing_type" && *got == op && value == "per_unit"
                ),
                "{expr:?}"
            );
            assert!(
                matches!(right.as_ref(), CheckExpr::Sql(sql) if sql == "unit_capacity IS NOT NULL"),
                "{expr:?}"
            );
        }

        let expr = only_check(
            "table t {\n  code text check(code ~ '^[A-Z]+$'::text or code IS NULL)\n}\n",
        );
        let CheckExpr::Or(left, right) = &expr else {
            panic!("Expected Or, got {expr:?}");
        };
        assert!(
            matches!(left.as_ref(), CheckExpr::Regex { column, pattern } if column == "code" && pattern == "^[A-Z]+$"),
            "{expr:?}"
        );
        assert!(
            matches!(right.as_ref(), CheckExpr::Sql(sql) if sql == "code IS NULL"),
            "{expr:?}"
        );
    }

    #[test]
    fn test_parse_check_cast_name_is_a_type_not_trailing_sql() {
        let expr =
            only_check("table t {\n  status text check(status = 'x'::text IS NOT TRUE)\n}\n");
        assert!(
            matches!(&expr, CheckExpr::Sql(sql) if sql == "status = 'x'::text IS NOT TRUE"),
            "{expr:?}"
        );

        let expr =
            only_check("table t {\n  code varchar(8) check(code <> 'x'::character varying)\n}\n");
        assert!(
            matches!(&expr, CheckExpr::TextCompare { column, value, .. } if column == "code" && value == "x"),
            "{expr:?}"
        );
    }

    #[test]
    fn test_parse_check_between_and_is_not_a_conjunction() {
        let expr = only_check("table t {\n  x int check(x BETWEEN 1 AND 5 and y > 0)\n}\n");
        let CheckExpr::And(left, right) = &expr else {
            panic!("Expected And, got {expr:?}");
        };
        assert!(
            matches!(left.as_ref(), CheckExpr::Sql(sql) if sql == "x BETWEEN 1 AND 5"),
            "{expr:?}"
        );
        assert!(is_gt(right, "y"), "{expr:?}");
    }

    #[test]
    fn test_qail_302_check_parse_reproduces_the_old_reading() {
        let input = "table t {
  basis text check(basis IS NULL or basis in [a, b])
  a int check(a > 0 and b > 0 or c > 0)
  p text check(p <> 'x'::text or q IS NOT NULL)
}
";
        let sql = |schema: &Schema| -> Vec<String> {
            schema.tables["t"]
                .columns
                .iter()
                .map(|col| {
                    super::super::schema::check_expr_to_sql(&col.check.as_ref().unwrap().expr)
                })
                .collect()
        };
        let as_302 = with_qail_302_check_parse(|| parse_qail(input).unwrap());
        assert_eq!(
            sql(&as_302),
            [
                "basis IS NULL or basis IN ('a', 'b')",
                "(a > 0) AND ((b > 0) OR (c > 0))",
                "p <> 'x'",
            ]
        );
        // The switch is scoped: the next parse reads SQL precedence again.
        assert_eq!(
            sql(&parse_qail(input).unwrap()),
            [
                "(basis IS NULL) OR (basis IN ('a', 'b'))",
                "((a > 0) AND (b > 0)) OR (c > 0)",
                "(p <> 'x') OR (q IS NOT NULL)",
            ]
        );
    }

    #[test]
    fn test_parse_check_not_wraps_its_group() {
        let expr = only_check("table t {\n  a int check(not (a > 0 and b > 0))\n}\n");
        let CheckExpr::Not(inner) = &expr else {
            panic!("Expected Not, got {expr:?}");
        };
        let CheckExpr::And(a, b) = inner.as_ref() else {
            panic!("Expected And inside Not, got {inner:?}");
        };
        assert!(is_gt(a, "a") && is_gt(b, "b"), "{expr:?}");
    }

    #[test]
    fn test_parse_default_expression_with_spaces_and_cast() {
        let input = r#"
table idempotency_keys {
  expires_at timestamptz default (now() + '24:00:00'::interval)
}
"#;
        let schema = parse_qail(input).unwrap();
        let col = &schema.tables["idempotency_keys"].columns[0];
        assert_eq!(
            col.default.as_deref(),
            Some("(now() + '24:00:00'::interval)")
        );
    }

    #[test]
    fn test_parse_default_rejects_missing_value() {
        let input = r#"
table idempotency_keys {
  expires_at timestamptz default
}
"#;
        let err = parse_qail(input).expect_err("missing default value should fail");
        assert!(err.contains("default requires a value for column 'expires_at'"));
    }

    #[test]
    fn test_parse_check_expression_falls_back_to_raw() {
        let input = r#"
table vendors {
  name text check(char_length(btrim(name::text)) > 0)
}
"#;
        let schema = parse_qail(input).unwrap();
        schema
            .validate()
            .expect("raw expression checks should not invent column refs");
        let col = &schema.tables["vendors"].columns[0];
        let expr = &col.check.as_ref().unwrap().expr;
        match expr {
            CheckExpr::Sql(raw) => assert_eq!(raw, "char_length(btrim(name::text)) > 0"),
            other => panic!("Expected raw check expression, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_check_expression_keeps_function_coalesce_as_raw() {
        let input = r#"
table schedule_patterns {
  count int check(COALESCE(count, 1) > 0)
}
"#;
        let schema = parse_qail(input).unwrap();
        schema
            .validate()
            .expect("function expression checks should not invent column refs");
        let col = &schema.tables["schedule_patterns"].columns[0];
        let expr = &col.check.as_ref().unwrap().expr;
        match expr {
            CheckExpr::Sql(raw) => assert_eq!(raw, "COALESCE(count, 1) > 0"),
            other => panic!("Expected raw check expression, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_check_expression_ignores_parentheses_inside_literals() {
        let input = r#"
table vendors {
  code text check(code <> '(')
}
"#;
        let schema = parse_qail(input).unwrap();
        let col = &schema.tables["vendors"].columns[0];
        let expr = &col.check.as_ref().unwrap().expr;
        match expr {
            CheckExpr::TextCompare { column, op, value } => {
                assert_eq!(column, "code");
                assert!(matches!(op, CheckComparisonOp::NotEqual));
                assert_eq!(value, "(");
            }
            other => panic!("Expected text comparison check expression, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_check_rejects_invalid_expression_shape() {
        for (input, expected) in [
            (
                r#"
table tickets {
  id uuid primary_key
  score int check(score >= 0
}
"#,
                "unclosed check expression",
            ),
            (
                r#"
table tickets {
  id uuid primary_key
  score int check()
}
"#,
                "check expression is empty",
            ),
        ] {
            let err = parse_qail(input).expect_err("invalid check expression should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_check_name_rejects_invalid_shape() {
        for (input, expected) in [
            (
                r#"
table tickets {
  id uuid primary_key
  score int check_name positive_score
}
"#,
                "check_name requires a preceding check expression",
            ),
            (
                r#"
table tickets {
  id uuid primary_key
  score int check(score >= 0) check_name
}
"#,
                "check_name requires a name",
            ),
        ] {
            let err = parse_qail(input).expect_err("invalid check name shape should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_multiple_checks_on_one_column() {
        let input = r#"
table products {
  score int check(score >= 0) check_name score_min check(score <= 100) check_name score_max
}
"#;

        let schema = parse_qail(input).expect("multiple checks should parse");
        let table = schema.tables.get("products").expect("products table");
        let score = table
            .columns
            .iter()
            .find(|column| column.name == "score")
            .expect("score column");

        assert_eq!(
            score.check.as_ref().and_then(|check| check.name.as_deref()),
            Some("score_min")
        );
        assert_eq!(score.extra_checks.len(), 1);
        assert_eq!(score.extra_checks[0].name.as_deref(), Some("score_max"));
    }

    #[test]
    fn test_parse_check_rejects_duplicate_name_for_same_check() {
        let input = r#"
table products {
  score int check(score >= 0) check_name score_min check_name score_min_again
}
"#;

        let err = parse_qail(input).expect_err("duplicate check metadata should fail");
        assert!(
            err.contains("duplicate check_name for column 'score'"),
            "{err}"
        );
    }

    #[test]
    fn test_parse_column_rejects_unknown_option() {
        let input = r#"
table users {
  id uuid primary_key
  email text uniq
}
"#;
        let err = parse_qail(input).expect_err("unknown column option should fail");
        assert!(err.contains("unknown column option 'uniq' for column 'email'"));
    }

    #[test]
    fn test_parse_column_accepts_multi_word_type() {
        let input = r#"
table docks {
  latitude DOUBLE PRECISION
  created_at TIMESTAMP WITH TIME ZONE
}
"#;
        let schema = parse_qail(input).expect("multi-word types should parse");
        let table = schema
            .tables
            .get("docks")
            .expect("docks table should parse");
        assert_eq!(table.columns[0].data_type, ColumnType::Float);
        assert_eq!(table.columns[1].data_type, ColumnType::Timestamptz);
    }

    #[test]
    fn test_parse_column_rejects_conflicting_nullability() {
        for (input, expected) in [
            (
                r#"
table users {
  email text not_null nullable
}
"#,
                "conflicting nullability options 'not_null' and 'nullable' for column 'email'",
            ),
            (
                r#"
table users {
  email text nullable not_null
}
"#,
                "conflicting nullability options 'nullable' and 'not_null' for column 'email'",
            ),
            (
                r#"
table users {
  id uuid primary_key nullable
}
"#,
                "nullable conflicts with primary_key for column 'id'",
            ),
            (
                r#"
table users {
  id uuid nullable primary_key
}
"#,
                "primary_key conflicts with nullable for column 'id'",
            ),
        ] {
            let err = parse_qail(input).expect_err("conflicting nullability should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_column_rejects_duplicate_default() {
        let input = r#"
table users {
  status text default 'draft' default 'active'
}
"#;
        let err = parse_qail(input).expect_err("duplicate default should fail");
        assert!(err.contains("duplicate default option for column 'status'"));
    }

    #[test]
    fn test_parse_column_rejects_duplicate_key_options() {
        for (input, expected) in [
            (
                r#"
table users {
  id uuid primary_key primary_key
}
"#,
                "duplicate primary_key option for column 'id'",
            ),
            (
                r#"
table users {
  email text unique unique
}
"#,
                "duplicate unique option for column 'email'",
            ),
        ] {
            let err = parse_qail(input).expect_err("duplicate key option should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_column_rejects_duplicate_generated_options() {
        let input = r#"
table users {
  id bigint generated_identity generated_by_default_identity
}
"#;
        let err = parse_qail(input).expect_err("duplicate generated option should fail");
        assert!(err.contains("duplicate generated option for column 'id'"));
    }

    #[test]
    fn test_parse_enum_column_type() {
        let input = r#"
enum ticket_status { draft, active, cancelled }

table tickets {
  id uuid primary_key
  status ticket_status default 'draft'
}
"#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.enums.len(), 1);
        let col = &schema.tables["tickets"].columns[1];
        assert_eq!(col.name, "status");
        let ColumnType::Enum { name, values } = &col.data_type else {
            panic!("Expected Enum type, got {:?}", col.data_type);
        };
        assert_eq!(name, "ticket_status");
        assert_eq!(values, &["draft", "active", "cancelled"]);
        assert_eq!(col.default.as_deref(), Some("'draft'"));
    }

    #[test]
    fn test_generated_columns_roundtrip_and_emit_sql() {
        use crate::transpiler::{Dialect, ToSql};

        let input = r#"
table people {
  first_name text
  last_name text
  full_name text generated_stored(first_name || ' ' || last_name)
  row_seq bigint generated_by_default_identity
}
"#;
        let schema = parse_qail(input).expect("generated columns should parse");
        let table = &schema.tables["people"];

        assert!(matches!(
            table.columns[2].generated.as_ref(),
            Some(Generated::AlwaysStored(expr)) if expr == "first_name || ' ' || last_name"
        ));
        assert!(matches!(
            table.columns[3].generated.as_ref(),
            Some(Generated::ByDefaultIdentity)
        ));

        let rendered = super::super::schema::to_qail_string(&schema);
        assert!(rendered.contains("generated_stored(first_name || ' ' || last_name)"));
        assert!(rendered.contains("generated_by_default_identity"));

        let reparsed = parse_qail(&rendered).expect("rendered generated columns should parse");
        assert!(matches!(
            reparsed.tables["people"].columns[2].generated.as_ref(),
            Some(Generated::AlwaysStored(expr)) if expr == "first_name || ' ' || last_name"
        ));
        assert!(matches!(
            reparsed.tables["people"].columns[3].generated.as_ref(),
            Some(Generated::ByDefaultIdentity)
        ));

        let sql = super::super::schema::schema_to_commands(&reparsed)
            .into_iter()
            .map(|cmd| cmd.to_sql_with_dialect(Dialect::Postgres))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(sql.contains("GENERATED ALWAYS AS (first_name || ' ' || last_name) STORED"));
        assert!(sql.contains("GENERATED BY DEFAULT AS IDENTITY"));
    }

    #[test]
    fn test_parse_generated_stored_ignores_parentheses_inside_literals() {
        let input = r#"
table labels {
  raw text
  decorated text generated_stored(raw || '(')
}
"#;
        let schema = parse_qail(input).expect("generated expression should parse");
        let table = &schema.tables["labels"];

        assert!(matches!(
            table.columns[1].generated.as_ref(),
            Some(Generated::AlwaysStored(expr)) if expr == "raw || '('"
        ));
    }

    #[test]
    fn test_parse_generated_stored_rejects_invalid_expression() {
        for (input, expected) in [
            (
                r#"
table invoices {
  id uuid primary_key
  total numeric generated_stored(subtotal + tax
}
"#,
                "unclosed generated_stored expression",
            ),
            (
                r#"
table invoices {
  id uuid primary_key
  total numeric generated_stored()
}
"#,
                "generated_stored expression is empty",
            ),
        ] {
            let err = parse_qail(input).expect_err("invalid generated expression should fail");
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_parse_roundtrip_all_features() {
        let input = r#"
extension pgcrypto

enum payment_method { card, va, qris, cash }

sequence invoice_counter { start 1000 increment 1 }

table orders {
  id uuid primary_key default gen_random_uuid()
  method payment_method not_null default 'card'
  user_id uuid references users(id) on_delete cascade
  score int check(score >= 0)
  age int check(age between 0 200)
  enable_rls
  force_rls
}
"#;
        let schema = parse_qail(input).unwrap();
        assert_eq!(schema.extensions.len(), 1);
        assert_eq!(schema.enums.len(), 1);
        assert_eq!(schema.sequences.len(), 1);
        assert_eq!(schema.tables.len(), 1);

        let table = &schema.tables["orders"];
        assert!(table.enable_rls);
        assert!(table.force_rls);

        // Enum column
        let method = &table.columns[1];
        assert!(
            matches!(&method.data_type, ColumnType::Enum { name, .. } if name == "payment_method")
        );
        assert_eq!(method.default.as_deref(), Some("'card'"));

        // FK with cascade
        let user_id = &table.columns[2];
        let fk = user_id.foreign_key.as_ref().unwrap();
        assert!(matches!(fk.on_delete, FkAction::Cascade));

        // CHECK >= 0
        let score = &table.columns[3];
        assert!(matches!(
            &score.check.as_ref().unwrap().expr,
            CheckExpr::GreaterOrEqual { .. }
        ));

        // CHECK between
        let age = &table.columns[4];
        assert!(matches!(
            &age.check.as_ref().unwrap().expr,
            CheckExpr::Between { .. }
        ));
    }

    #[test]
    fn test_parse_booking_migration() {
        let input = r#"
table booking_orders {
  id                    uuid primary_key default gen_random_uuid()
  hold_id               uuid nullable
  connection_id         uuid nullable
  voyage_id             uuid nullable
  operator_id           uuid not_null
  status                text not_null default 'Draft'
  total_fare            bigint not_null
  currency              text not_null default 'IDR'
  nationality           text not_null default 'indo'
  pax_breakdown         jsonb not_null default '{}'
  contact_info          jsonb not_null default '{}'
  pricing_breakdown     jsonb nullable
  passenger_details     jsonb nullable default '[]'
  connection_snapshot   jsonb nullable
  invoice_number        text nullable unique
  booking_number        text nullable
  metadata              jsonb nullable
  user_id               uuid nullable
  agent_id              uuid nullable
  created_at            timestamptz not_null default now()
  updated_at            timestamptz not_null default now()

  enable_rls
  force_rls
}

index idx_booking_orders_operator on booking_orders (operator_id)
index idx_booking_orders_status on booking_orders (status)
index idx_booking_orders_user on booking_orders (user_id)
"#;
        let schema = parse_qail(input).expect("parse_qail should succeed for booking migration");
        assert_eq!(schema.tables.len(), 1);
        let table = &schema.tables["booking_orders"];
        assert!(table.enable_rls);
        assert!(table.force_rls);
        assert_eq!(table.columns.len(), 21);
        assert_eq!(schema.indexes.len(), 3);
    }

    #[test]
    fn parse_text_array_column_does_not_absorb_default_into_type() {
        let input = r#"
table agents {
  id uuid primary_key
  verticals TEXT[] not_null default '{}'::text[]
}
"#;
        let schema = parse_qail(input).expect("array column with default should parse");
        let table = &schema.tables["agents"];
        let verticals = table
            .columns
            .iter()
            .find(|col| col.name == "verticals")
            .expect("verticals column should exist");

        assert_eq!(
            verticals.data_type,
            ColumnType::Array(Box::new(ColumnType::Text))
        );
        assert!(!verticals.nullable);
        assert_eq!(verticals.default.as_deref(), Some("'{}'::text[]"));
    }

    #[test]
    fn test_parse_rejects_invalid_primary_key_type() {
        let input = r#"
table bad_pk {
  id jsonb primary_key
}
"#;
        let err = parse_qail(input).expect_err("JSONB primary key should be rejected");
        assert!(err.contains("cannot be a primary key"));
    }

    #[test]
    fn test_parse_accepts_date_primary_key_type() {
        let input = r#"
table daily_stats {
  date date primary_key
}
"#;
        let schema = parse_qail(input).expect("DATE primary key should be accepted");
        let table = &schema.tables["daily_stats"];
        assert_eq!(table.columns.len(), 1);
        assert!(table.columns[0].primary_key);
    }

    #[test]
    fn test_parse_policy_fallback_keeps_unsupported_expression() {
        let input = r#"
table seo_comparisons {
  id uuid primary_key
}

policy seo_comparisons_admin on seo_comparisons for all
  using $$ status = 'cancelled'::text $$
"#;

        let schema = parse_qail(input).expect("policy parser should fall back to raw expr");
        let policy = schema
            .policies
            .iter()
            .find(|p| p.name == "seo_comparisons_admin")
            .expect("policy missing");

        match policy.using.as_ref() {
            Some(Expr::Named(expr)) => {
                assert!(expr.contains("status = 'cancelled'::text"));
            }
            other => panic!("expected fallback Expr::Named, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_policy_preserves_role_and_restrictive_from_roundtrip_header() {
        let input = r#"
table docs {
  id uuid primary_key
}

policy docs_select on docs for select to app_user restrictive
  using $$ owner_id = current_setting('app.current_user_id')::uuid $$
"#;

        let schema = parse_qail(input).expect("policy should parse");
        let policy = schema.policies.first().expect("policy missing");

        assert_eq!(policy.target, PolicyTarget::Select);
        assert_eq!(policy.role.as_deref(), Some("app_user"));
        assert_eq!(policy.permissiveness, PolicyPermissiveness::Restrictive);

        let sql = crate::transpiler::policy::create_policy_sql(policy);
        assert!(sql.contains("AS RESTRICTIVE"));
        assert!(sql.contains("FOR SELECT"));
        assert!(sql.contains("TO app_user"));

        let rendered = super::super::schema::to_qail_string(&schema);
        assert!(rendered.contains("policy docs_select on docs for select to app_user restrictive"));

        let reparsed = parse_qail(&rendered).expect("rendered policy should parse");
        let reparsed_policy = reparsed.policies.first().expect("reparsed policy missing");
        assert_eq!(reparsed_policy.target, PolicyTarget::Select);
        assert_eq!(reparsed_policy.role.as_deref(), Some("app_user"));
        assert_eq!(
            reparsed_policy.permissiveness,
            PolicyPermissiveness::Restrictive
        );
    }

    #[test]
    fn test_parse_policy_preserves_split_line_role_and_permissiveness_clauses() {
        let input = r#"
table docs {
  id uuid primary_key
}

policy docs_select on docs
  for select
  restrictive
  to app_user
  using $$ owner_id = current_setting('app.current_user_id')::uuid $$
"#;

        let schema = parse_qail(input).expect("policy should parse");
        let policy = schema.policies.first().expect("policy missing");

        assert_eq!(policy.target, PolicyTarget::Select);
        assert_eq!(policy.role.as_deref(), Some("app_user"));
        assert_eq!(policy.permissiveness, PolicyPermissiveness::Restrictive);
    }

    #[test]
    fn test_parse_policy_rejects_unknown_continuation_lines() {
        let input = r#"
policy docs_select on docs
  usng $$ true $$
"#;
        let err = parse_qail(input).expect_err("unknown policy continuation should fail");
        assert!(err.contains("Unknown policy continuation line: usng $$ true $$"));
    }

    /// `(using, with_check)` of the one policy whose clause lines are `clauses`.
    fn policy_clauses(clauses: &str) -> Result<(Option<String>, Option<String>), String> {
        let schema = parse_qail(&format!("policy p on docs for all\n{clauses}\n"))?;
        assert_eq!(schema.policies.len(), 1);
        let text = |expr: &Option<Expr>| expr.as_ref().map(|expr| expr.to_string());
        let policy = &schema.policies[0];
        Ok((text(&policy.using), text(&policy.with_check)))
    }

    #[test]
    fn test_parse_policy_reads_both_clauses_of_one_line() {
        let both = Ok((Some("a = 1".to_string()), Some("b = 2".to_string())));
        for clauses in [
            "  using $$ a = 1 $$ with_check $$ b = 2 $$",
            "  using $$a = 1$$with_check $$b = 2$$",
            "  with_check $$ b = 2 $$ using $$ a = 1 $$",
            "  using $$\n    a = 1\n  $$ with_check $$\n    b = 2\n  $$",
            "  using $$ a = 1 $$ -- who reads\n  with_check $$ b = 2 $$ # who writes",
            "  using $$ a = 1 $$\n  with_check $$ b = 2 $$",
        ] {
            assert_eq!(policy_clauses(clauses), both, "{clauses}");
        }
    }

    #[test]
    fn test_parse_policy_rejects_what_it_would_not_keep() {
        for (clauses, reason) in [
            (
                "  using $$ a = 1 $$ to app_user",
                "trailing content after closing delimiter: to app_user",
            ),
            (
                "  using $$\n  a = 1 $$ and b = 2",
                "trailing content after closing delimiter: and b = 2",
            ),
            ("  using $$ a = 1", "missing closing delimiter $$"),
            (
                "  using $$ a = 1\npolicy q on docs for select",
                "missing closing delimiter $$",
            ),
            (
                "  using $$ a = 1 $$\n  using $$ b = 2 $$",
                "duplicate policy clause 'using'",
            ),
            (
                "  with_check $$ a = 1 $$ with_check $$ b = 2 $$",
                "duplicate policy clause 'with_check'",
            ),
        ] {
            let err = policy_clauses(clauses).expect_err(clauses);
            assert!(err.contains(reason), "{clauses}: {err}");
        }
    }

    #[test]
    fn test_parse_policy_rejects_duplicate_table_scoped_names() {
        let input = r#"
policy tenant_isolation on docs for select
policy tenant_isolation on docs for update
"#;
        let err = parse_qail(input).expect_err("duplicate policy should fail");
        assert!(err.contains("duplicate policy declaration 'tenant_isolation on docs'"));
    }

    #[test]
    fn test_parse_policy_allows_same_name_on_different_tables() {
        let input = r#"
policy tenant_isolation on docs for select
policy tenant_isolation on folders for select
"#;
        let schema = parse_qail(input).expect("same policy name on different tables should parse");
        assert_eq!(schema.policies.len(), 2);
    }

    #[test]
    fn test_parse_rejects_unclosed_resource_block() {
        let input = r#"
bucket avatars {
  provider s3
  region "ap-southeast-1"
"#;

        let err = parse_qail(input).expect_err("unclosed resource block should be rejected");
        assert!(err.contains("Unclosed bucket resource block"));
    }

    #[test]
    fn test_parse_resource_rejects_trailing_content_without_block() {
        let err = parse_qail("bucket avatars provider s3")
            .expect_err("resource trailing content should fail");
        assert!(err.contains("Trailing content after bucket resource name"));
    }

    #[test]
    fn test_parse_resource_rejects_property_without_value() {
        let input = r#"
bucket avatars {
  provider
}
"#;
        let err = parse_qail(input).expect_err("resource property without value should fail");
        assert!(err.contains("Resource property 'provider' in 'avatars' requires a value"));
    }

    #[test]
    fn test_parse_resource_rejects_duplicate_properties() {
        let input = r#"
bucket avatars {
  provider s3
  provider gcs
}
"#;
        let err = parse_qail(input).expect_err("duplicate resource properties should fail");
        assert!(err.contains("Duplicate resource property 'provider' in 'avatars'"));
    }

    #[test]
    fn test_parse_resource_rejects_duplicate_names() {
        let input = r#"
bucket notifications { provider s3 }
queue notifications { provider sqs }
"#;
        let err = parse_qail(input).expect_err("duplicate resources should fail");
        assert!(err.contains("duplicate resource declaration 'notifications'"));
    }

    #[test]
    fn test_parse_resource_preserves_quoted_property_values() {
        let input = r#"
bucket avatars {
  provider s3
  display_name "Profile Images"
  region 'ap southeast 1'
}
"#;

        let schema = parse_qail(input).expect("resource should parse");
        let resource = schema.resources.first().expect("resource missing");

        assert_eq!(resource.provider.as_deref(), Some("s3"));
        assert_eq!(
            resource.properties.get("display_name").map(String::as_str),
            Some("Profile Images")
        );
        assert_eq!(
            resource.properties.get("region").map(String::as_str),
            Some("ap southeast 1")
        );
    }

    #[test]
    fn test_parse_resource_ignores_braces_inside_quoted_values() {
        let input = r#"
bucket avatars {
  provider s3
  label "Profile } Images"
}
"#;

        let schema = parse_qail(input).expect("resource should parse");
        let resource = schema.resources.first().expect("resource missing");

        assert_eq!(
            resource.properties.get("label").map(String::as_str),
            Some("Profile } Images")
        );
    }

    #[test]
    fn test_parse_rejects_invalid_unique_type() {
        let input = r#"
table bad_unique {
  payload jsonb unique
}
"#;
        let err = parse_qail(input).expect_err("JSONB unique should be rejected");
        assert!(err.contains("cannot have UNIQUE"));
    }

    #[test]
    fn test_parse_rejects_unknown_column_type() {
        let input = r#"
table bad_type {
  data mysterytype
}
"#;
        let err = parse_qail(input).expect_err("unknown type should be rejected");
        assert!(err.contains("Unknown column type"));
    }
}

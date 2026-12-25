//! Lock/impact risk preflight for migration apply.

use crate::colors::*;
use crate::migrations::EnforcementMode;
use crate::migrations::apply::split_schema_ident;
use anyhow::{Result, anyhow};
use qail_core::ast::{Action, Expr, JoinKind, Qail};
use qail_pg::driver::PgDriver;
use std::collections::HashMap;

const MIB: i64 = 1024 * 1024;
const GIB: i64 = 1024 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LockLevel {
    None,
    ShareUpdateExclusive,
    /// Blocks writes for as long as an index build runs.
    Share,
    AccessExclusive,
}

impl std::fmt::Display for LockLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => write!(f, "NONE"),
            Self::ShareUpdateExclusive => write!(f, "SHARE UPDATE EXCLUSIVE"),
            Self::Share => write!(f, "SHARE"),
            Self::AccessExclusive => write!(f, "ACCESS EXCLUSIVE"),
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct TableStats {
    est_rows: i64,
    total_bytes: i64,
}

#[derive(Debug, Clone)]
struct RiskEntry {
    step: usize,
    action: Action,
    table: String,
    lock_level: LockLevel,
    est_rows: i64,
    total_bytes: i64,
    score: u8,
    reason: String,
}

/// Fail risky migration plans unless explicitly allowed.
pub async fn preflight_lock_risk(
    driver: &mut PgDriver,
    cmds: &[Qail],
    allow_lock_risk: bool,
    policy_mode: EnforcementMode,
    policy_max_score: u8,
) -> Result<()> {
    let mut stats_cache: HashMap<String, TableStats> = HashMap::new();
    let mut risky = Vec::<RiskEntry>::new();

    for (idx, cmd) in cmds.iter().enumerate() {
        let (lock_level, table) = lock_target(cmd);
        if matches!(lock_level, LockLevel::None) {
            continue;
        }

        let stats = if let Some(existing) = stats_cache.get(table) {
            *existing
        } else {
            let fetched = fetch_table_stats(driver, table).await?;
            stats_cache.insert(table.to_string(), fetched);
            fetched
        };

        let score = risk_score(lock_level, stats);
        let reason = risk_reason(lock_level, stats, score, policy_max_score);
        if let Some(reason) = reason {
            risky.push(RiskEntry {
                step: idx + 1,
                action: cmd.action,
                table: table.to_string(),
                lock_level,
                est_rows: stats.est_rows,
                total_bytes: stats.total_bytes,
                score,
                reason,
            });
        }
    }

    if risky.is_empty() {
        println!("  {} Lock-risk preflight passed", "✓".green());
        return Ok(());
    }

    println!();
    println!("{}", "🚦 Lock Risk Preflight".yellow().bold());
    for entry in &risky {
        println!(
            "  {} [{}] {} {}.{} rows≈{} size≈{} score={} ({})",
            "⚠".yellow(),
            entry.step.to_string().cyan(),
            format!("{}", entry.action).yellow(),
            entry.table.cyan(),
            entry.lock_level.to_string().yellow(),
            format_compact_count(entry.est_rows).red().bold(),
            format_bytes(entry.total_bytes).red().bold(),
            entry.score.to_string().red().bold(),
            entry.reason.red()
        );
    }
    println!();

    match policy_mode {
        EnforcementMode::Allow => {
            println!(
                "{}",
                "⚠️  Proceeding despite lock-risk findings due to migrations.policy.lock_risk=allow"
                    .yellow()
            );
            Ok(())
        }
        EnforcementMode::Deny => Err(anyhow!(
            "Migration blocked by lock-risk policy (migrations.policy.lock_risk=deny, {} risky operation(s)).",
            risky.len()
        )),
        EnforcementMode::RequireFlag => {
            if allow_lock_risk {
                println!(
                    "{}",
                    "⚠️  Proceeding despite lock-risk findings due to --allow-lock-risk".yellow()
                );
                Ok(())
            } else {
                Err(anyhow!(
                    "Migration blocked by lock-risk guardrails ({} risky operation(s)). Re-run with --allow-lock-risk to override.",
                    risky.len()
                ))
            }
        }
    }
}

/// The lock a command takes, and the table it takes it on.
fn lock_target(cmd: &Qail) -> (LockLevel, &str) {
    match (cmd.action, cmd.index_def.as_deref()) {
        // An index command names its table in the definition; `table` is empty.
        (Action::Index, Some(index)) if index.concurrently => {
            (LockLevel::ShareUpdateExclusive, &index.table)
        }
        (Action::Index, Some(index)) => (LockLevel::Share, &index.table),
        _ => (lock_level_for_action(cmd.action), &cmd.table),
    }
}

fn lock_level_for_action(action: Action) -> LockLevel {
    match action {
        Action::Drop
        | Action::AlterDrop
        | Action::AlterType
        | Action::AlterSetNotNull
        | Action::AlterDropNotNull
        | Action::AlterSetDefault
        | Action::AlterDropDefault
        | Action::AlterAddConstraint
        | Action::AlterDropConstraint
        | Action::Alter
        | Action::Mod
        | Action::DropCol
        | Action::RenameCol
        | Action::Truncate => LockLevel::AccessExclusive,
        Action::Index => LockLevel::Share,
        Action::DropIndex => LockLevel::ShareUpdateExclusive,
        _ => LockLevel::None,
    }
}

fn lock_weight(level: LockLevel) -> u8 {
    match level {
        LockLevel::None => 0,
        LockLevel::ShareUpdateExclusive => 55,
        LockLevel::Share => 70,
        LockLevel::AccessExclusive => 85,
    }
}

fn rows_weight(rows: i64) -> u8 {
    match rows {
        r if r >= 50_000_000 => 25,
        r if r >= 10_000_000 => 20,
        r if r >= 1_000_000 => 14,
        r if r >= 100_000 => 8,
        r if r >= 10_000 => 3,
        _ => 0,
    }
}

fn bytes_weight(bytes: i64) -> u8 {
    match bytes {
        b if b >= 100 * GIB => 25,
        b if b >= 10 * GIB => 18,
        b if b >= GIB => 10,
        b if b >= 256 * MIB => 5,
        _ => 0,
    }
}

fn risk_score(level: LockLevel, stats: TableStats) -> u8 {
    lock_weight(level)
        .saturating_add(rows_weight(stats.est_rows))
        .saturating_add(bytes_weight(stats.total_bytes))
}

fn risk_reason(level: LockLevel, stats: TableStats, score: u8, max_score: u8) -> Option<String> {
    if score >= max_score {
        return Some(format!(
            "combined lock + size risk score {} exceeds policy threshold {}",
            score, max_score
        ));
    }

    match level {
        LockLevel::AccessExclusive if stats.est_rows >= 100_000 => {
            Some("ACCESS EXCLUSIVE lock on non-trivial table may block reads/writes".to_string())
        }
        LockLevel::AccessExclusive if stats.total_bytes >= 512 * MIB => {
            Some("ACCESS EXCLUSIVE lock on large relation may cause lock waits".to_string())
        }
        LockLevel::Share if stats.est_rows >= 100_000 || stats.total_bytes >= 512 * MIB => {
            Some("an index build blocks writes to the table until it ends".to_string())
        }
        LockLevel::ShareUpdateExclusive if stats.est_rows >= 20_000_000 => {
            Some("table is very large; maintenance lock window is risky".to_string())
        }
        _ if score >= 90 => Some("combined lock + size risk score is high".to_string()),
        _ => None,
    }
}

async fn fetch_table_stats(driver: &mut PgDriver, table: &str) -> Result<TableStats> {
    let cmd = lock_risk_stats_cmd(table);
    let rows = driver
        .fetch_all(&cmd)
        .await
        .map_err(|e| anyhow!("Failed lock-risk stats query for table '{}': {}", table, e))?;

    if let Some(row) = rows.first() {
        return table_stats_from_row(row, table);
    }

    Ok(TableStats::default())
}

fn lock_risk_stats_cmd(table: &str) -> Qail {
    let (schema, table) = split_schema_ident(table);
    Qail::get("pg_class")
        .table_alias("c")
        .columns_expr([
            Expr::Named("c.reltuples".to_string()),
            Expr::FunctionCall {
                name: "pg_total_relation_size".to_string(),
                args: vec![Expr::Named("c.oid".to_string())],
                alias: None,
            },
        ])
        .join(JoinKind::Inner, "pg_namespace n", "n.oid", "c.relnamespace")
        .where_eq("n.nspname", schema)
        .where_eq("c.relname", table)
        .in_vals("c.relkind", ["r", "p", "m"])
        .limit(1)
}

fn table_stats_from_row(row: &qail_pg::PgRow, table: &str) -> Result<TableStats> {
    let est_rows = required_f64_metadata(row, 0, "reltuples", table)?
        .max(0.0)
        .round() as i64;
    let total_bytes = required_i64_metadata(row, 1, "total relation size", table)?.max(0);
    Ok(TableStats {
        est_rows,
        total_bytes,
    })
}

fn required_f64_metadata(
    row: &qail_pg::PgRow,
    idx: usize,
    label: &str,
    table: &str,
) -> Result<f64> {
    let raw = row
        .get_string(idx)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow!("Missing lock-risk {} metadata for '{}'", label, table))?;
    raw.parse::<f64>().map_err(|e| {
        anyhow!(
            "Invalid lock-risk {} metadata for '{}': {}",
            label,
            table,
            e
        )
    })
}

fn required_i64_metadata(
    row: &qail_pg::PgRow,
    idx: usize,
    label: &str,
    table: &str,
) -> Result<i64> {
    let raw = row
        .get_string(idx)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow!("Missing lock-risk {} metadata for '{}'", label, table))?;
    raw.parse::<i64>().map_err(|e| {
        anyhow!(
            "Invalid lock-risk {} metadata for '{}': {}",
            label,
            table,
            e
        )
    })
}

fn format_compact_count(n: i64) -> String {
    if n >= 1_000_000_000 {
        format!("{:.1}B", (n as f64) / 1_000_000_000.0)
    } else if n >= 1_000_000 {
        format!("{:.1}M", (n as f64) / 1_000_000.0)
    } else if n >= 1_000 {
        format!("{:.1}K", (n as f64) / 1_000.0)
    } else {
        n.to_string()
    }
}

fn format_bytes(n: i64) -> String {
    if n >= GIB {
        format!("{:.1}GiB", (n as f64) / (GIB as f64))
    } else if n >= MIB {
        format!("{:.1}MiB", (n as f64) / (MIB as f64))
    } else if n >= 1024 {
        format!("{:.1}KiB", (n as f64) / 1024.0)
    } else {
        format!("{}B", n)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        LockLevel, TableStats, lock_level_for_action, lock_risk_stats_cmd, lock_target,
        risk_reason, risk_score, table_stats_from_row,
    };
    use crate::migrations::apply::parse_qail_to_commands_strict;
    use qail_core::ast::Action;

    #[test]
    fn lock_level_mapping_for_destructive_alter() {
        assert_eq!(
            lock_level_for_action(Action::AlterType),
            LockLevel::AccessExclusive
        );
        assert_eq!(lock_level_for_action(Action::Get), LockLevel::None);
    }

    #[test]
    fn an_index_build_locks_the_table_it_indexes() {
        let cmds = parse_qail_to_commands_strict(
            "index idx_t_a on t (a)\nunique index concurrently uq_t_b on t (b)\n",
        )
        .unwrap();
        let targets: Vec<_> = cmds.iter().map(lock_target).collect();
        assert_eq!(
            targets,
            [
                (LockLevel::Share, "t"),
                (LockLevel::ShareUpdateExclusive, "t"),
            ]
        );
    }

    #[test]
    fn an_index_build_is_flagged_by_the_size_of_its_table() {
        let flagged = |level, est_rows, total_bytes| {
            let stats = TableStats {
                est_rows,
                total_bytes,
            };
            risk_reason(level, stats, risk_score(level, stats), 90).is_some()
        };
        let mib = 1024 * 1024;
        // A table created in the same file has no stats yet.
        assert!(!flagged(LockLevel::Share, 0, 0));
        assert!(!flagged(LockLevel::Share, 99_999, 200 * mib));
        assert!(flagged(LockLevel::Share, 100_000, 10 * mib));
        // Never analyzed: no row count, but a size.
        assert!(flagged(LockLevel::Share, 0, 512 * mib));
        assert!(!flagged(LockLevel::ShareUpdateExclusive, 100_000, 10 * mib));
    }

    #[test]
    fn high_row_access_exclusive_is_risky() {
        let stats = TableStats {
            est_rows: 500_000,
            total_bytes: 100 * 1024 * 1024,
        };
        let score = risk_score(LockLevel::AccessExclusive, stats);
        assert!(risk_reason(LockLevel::AccessExclusive, stats, score, 90).is_some());
    }

    #[test]
    fn tiny_table_access_exclusive_not_flagged() {
        let stats = TableStats {
            est_rows: 200,
            total_bytes: 16 * 1024,
        };
        let score = risk_score(LockLevel::AccessExclusive, stats);
        assert!(risk_reason(LockLevel::AccessExclusive, stats, score, 90).is_none());
    }

    #[test]
    fn lock_risk_stats_metadata_fails_closed_when_malformed() {
        let valid = qail_pg::PgRow {
            columns: vec![Some(b"123.7".to_vec()), Some(b"4096".to_vec())],
            column_info: None,
        };
        let stats = table_stats_from_row(&valid, "users").expect("valid stats");
        assert_eq!(stats.est_rows, 124);
        assert_eq!(stats.total_bytes, 4096);

        let missing = qail_pg::PgRow {
            columns: vec![None, Some(b"4096".to_vec())],
            column_info: None,
        };
        assert!(table_stats_from_row(&missing, "users").is_err());

        let malformed = qail_pg::PgRow {
            columns: vec![Some(b"not-a-float".to_vec()), Some(b"4096".to_vec())],
            column_info: None,
        };
        assert!(table_stats_from_row(&malformed, "users").is_err());
    }

    #[test]
    fn lock_risk_stats_query_encodes_function_column_safely() {
        let cmd = lock_risk_stats_cmd("tickets");

        let (sql, _) =
            qail_pg::protocol::AstEncoder::encode_cmd_sql(&cmd).expect("stats query encodes");

        assert!(
            sql.contains("PG_TOTAL_RELATION_SIZE(c.oid)"),
            "stats query should encode relation-size function as an AST expression, got: {sql}"
        );
    }

    #[test]
    fn lock_risk_stats_query_looks_in_the_schema_the_table_names() {
        let params = |table: &str| {
            let (_, params) =
                qail_pg::protocol::AstEncoder::encode_cmd_sql(&lock_risk_stats_cmd(table))
                    .expect("stats query encodes");
            params
                .into_iter()
                .flatten()
                .map(|value| String::from_utf8(value).expect("text parameter"))
                .take(2)
                .collect::<Vec<_>>()
        };
        assert_eq!(params("tickets"), ["public", "tickets"]);
        assert_eq!(params("archive.tickets"), ["archive", "tickets"]);
    }
}

//! DELETE SQL generation.

use crate::ast::*;
use crate::transpiler::conditions::{filter_groups_sql, output_expr_sql, returning_clause_sql};
use crate::transpiler::dialect::Dialect;
use crate::transpiler::identifier::render_table_reference;

/// Generate DELETE FROM SQL with optional USING and WHERE clauses.
pub fn build_delete(cmd: &Qail, dialect: Dialect) -> String {
    let generator = dialect.generator();
    let mut sql = super::cte::build_write_with_prefix(cmd, dialect);
    sql.push_str(if cmd.only_table {
        "DELETE FROM ONLY "
    } else {
        "DELETE FROM "
    });
    sql.push_str(&render_table_reference(&cmd.table, generator.as_ref()));

    // USING clause (multi-table delete)
    if !cmd.using_tables.is_empty() {
        sql.push_str(" USING ");
        sql.push_str(
            &cmd.using_tables
                .iter()
                .map(|t| render_table_reference(t, generator.as_ref()))
                .collect::<Vec<_>>()
                .join(", "),
        );
    }

    let where_groups = filter_groups_sql(cmd, generator.as_ref());

    if !where_groups.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_groups.join(" AND "));
    }

    sql.push_str(&returning_clause_sql(cmd, generator.as_ref(), |expr| {
        output_expr_sql(expr, generator.as_ref())
    }));

    sql
}

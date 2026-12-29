//! Type-safe builder methods for compile-time type checking.
//!
//! These methods use `TypedColumn<T>` and `ColumnValue<C>` to enforce
//! that values match column types at compile time.
//!
//! # Example
//! ```ignore
//! use schema::users;
//!
//! // This compiles - i64 matches INT column
//! Qail::get(users::Users).typed_eq(users::age(), 25)
//!
//! // This fails at compile time - &str doesn't match INT column  
//! Qail::get(users::Users).typed_eq(users::age(), "string")
//! ```

use crate::ast::{Condition, Expr, Operator, Qail, Value};
use crate::typed::{ColumnValue, TypedColumn};

impl Qail {
    /// Type-safe equality condition.
    ///
    /// Enforces at compile time that the value type matches the column type.
    ///
    /// # Arguments
    ///
    /// * `col` — Typed column descriptor.
    /// * `value` — Value whose type must match the column's type marker.
    pub fn typed_eq<T, V>(mut self, col: TypedColumn<T>, value: V) -> Self
    where
        V: Into<Value> + ColumnValue<T>,
    {
        let condition = Condition {
            left: Expr::Named(col.name().to_string()),
            op: Operator::Eq,
            value: value.into(),
            is_array_unnest: false,
        };
        self.push_filter_condition(condition);
        self
    }

    /// Type-safe not-equal condition.
    ///
    /// # Arguments
    ///
    /// * `col` — Typed column descriptor.
    /// * `value` — Value whose type must match the column's type marker.
    pub fn typed_ne<T, V>(mut self, col: TypedColumn<T>, value: V) -> Self
    where
        V: Into<Value> + ColumnValue<T>,
    {
        let condition = Condition {
            left: Expr::Named(col.name().to_string()),
            op: Operator::Ne,
            value: value.into(),
            is_array_unnest: false,
        };
        self.push_filter_condition(condition);
        self
    }

    /// Type-safe greater-than condition.
    ///
    /// # Arguments
    ///
    /// * `col` — Typed column descriptor.
    /// * `value` — Value whose type must match the column's type marker.
    pub fn typed_gt<T, V>(mut self, col: TypedColumn<T>, value: V) -> Self
    where
        V: Into<Value> + ColumnValue<T>,
    {
        let condition = Condition {
            left: Expr::Named(col.name().to_string()),
            op: Operator::Gt,
            value: value.into(),
            is_array_unnest: false,
        };
        self.push_filter_condition(condition);
        self
    }

    /// Type-safe less-than condition.
    ///
    /// # Arguments
    ///
    /// * `col` — Typed column descriptor.
    /// * `value` — Value whose type must match the column's type marker.
    pub fn typed_lt<T, V>(mut self, col: TypedColumn<T>, value: V) -> Self
    where
        V: Into<Value> + ColumnValue<T>,
    {
        let condition = Condition {
            left: Expr::Named(col.name().to_string()),
            op: Operator::Lt,
            value: value.into(),
            is_array_unnest: false,
        };
        self.push_filter_condition(condition);
        self
    }

    /// Type-safe greater-than-or-equal condition.
    ///
    /// # Arguments
    ///
    /// * `col` — Typed column descriptor.
    /// * `value` — Value whose type must match the column's type marker.
    pub fn typed_gte<T, V>(mut self, col: TypedColumn<T>, value: V) -> Self
    where
        V: Into<Value> + ColumnValue<T>,
    {
        let condition = Condition {
            left: Expr::Named(col.name().to_string()),
            op: Operator::Gte,
            value: value.into(),
            is_array_unnest: false,
        };
        self.push_filter_condition(condition);
        self
    }

    /// Type-safe less-than-or-equal condition.
    ///
    /// # Arguments
    ///
    /// * `col` — Typed column descriptor.
    /// * `value` — Value whose type must match the column's type marker.
    pub fn typed_lte<T, V>(mut self, col: TypedColumn<T>, value: V) -> Self
    where
        V: Into<Value> + ColumnValue<T>,
    {
        let condition = Condition {
            left: Expr::Named(col.name().to_string()),
            op: Operator::Lte,
            value: value.into(),
            is_array_unnest: false,
        };
        self.push_filter_condition(condition);
        self
    }

    /// Type-safe column selection.
    pub fn typed_column<T>(mut self, col: TypedColumn<T>) -> Self {
        self.columns.push(Expr::Named(col.name().to_string()));
        self
    }

    /// Type-safe filter with custom operator.
    ///
    /// # Arguments
    ///
    /// * `col` — Typed column descriptor.
    /// * `op` — Comparison operator.
    /// * `value` — Value whose type must match the column's type marker.
    pub fn typed_filter<T, V>(mut self, col: TypedColumn<T>, op: Operator, value: V) -> Self
    where
        V: Into<Value> + ColumnValue<T>,
    {
        let condition = Condition {
            left: Expr::Named(col.name().to_string()),
            op,
            value: value.into(),
            is_array_unnest: false,
        };
        self.push_filter_condition(condition);
        self
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::SortOrder;
    use crate::transpiler::ToSql;
    use crate::typed::TypedColumn;

    #[test]
    fn test_typed_eq_compiles() {
        // This should compile - i64 value for i64 column
        let col: TypedColumn<i64> = TypedColumn::new("users", "age");
        let query = Qail::get("users").typed_eq(col, 25i64);
        assert!(!query.cages.is_empty());
    }

    #[test]
    fn test_typed_column() {
        let col: TypedColumn<String> = TypedColumn::new("users", "name");
        let query = Qail::get("users").typed_column(col);
        assert_eq!(query.columns.len(), 1);
    }

    fn id() -> TypedColumn<i64> {
        TypedColumn::new("users", "id")
    }

    #[test]
    fn typed_filter_after_set_value_is_the_where_clause() {
        let cmd = Qail::set("users")
            .set_value("active", true)
            .typed_eq(id(), 7i64);
        assert_eq!(cmd.to_sql(), "UPDATE users SET active = true WHERE id = 7");
    }

    #[test]
    fn typed_filter_after_limit_is_kept() {
        let cmd = Qail::get("users").limit(5).typed_eq(id(), 7i64);
        assert_eq!(cmd.to_sql(), "SELECT * FROM users WHERE id = 7 LIMIT 5");
    }

    #[test]
    fn typed_filter_after_order_by_is_kept() {
        let cmd = Qail::get("users")
            .order_by("id", SortOrder::Asc)
            .typed_eq(id(), 7i64);
        assert_eq!(
            cmd.to_sql(),
            "SELECT * FROM users WHERE id = 7 ORDER BY id ASC"
        );
    }

    #[test]
    fn typed_filter_after_or_filters_narrows_the_result() {
        let cmd = Qail::get("users")
            .or_filter("name", Operator::Eq, "a")
            .or_filter("name", Operator::Eq, "b")
            .typed_eq(id(), 7i64);
        assert_eq!(
            cmd.to_sql(),
            "SELECT * FROM users WHERE (name = 'a' OR name = 'b') AND id = 7"
        );
    }

    #[test]
    fn typed_filter_after_delete_limit_is_kept() {
        let cmd = Qail::del("users").limit(5).typed_eq(id(), 7i64);
        assert_eq!(cmd.to_sql(), "DELETE FROM users WHERE id = 7");
    }

    /// A typed filter on an INSERT was written as a column value. It is a
    /// filter, as `.filter()` is, and a plain INSERT has no WHERE for one.
    #[test]
    fn typed_filter_on_a_plain_insert_is_refused() {
        let cmd = Qail::add("users")
            .set_value("name", "a")
            .typed_eq(id(), 7i64);
        assert_eq!(
            cmd.to_sql(),
            format!(
                "/* ERROR: {} */",
                crate::ast::write_payload::INSERT_FILTER_WITHOUT_CONFLICT_UPDATE
            )
        );
    }

    #[test]
    fn typed_filter_on_an_upsert_is_the_conflict_update_where() {
        let cmd = Qail::add("users")
            .set_value("id", 1i64)
            .set_value("name", "a")
            .on_conflict_update(&["id"], &[("name", Expr::Named("EXCLUDED.name".into()))])
            .typed_eq(id(), 7i64);
        assert_eq!(
            cmd.to_sql(),
            "INSERT INTO users (id, name) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET \
             name = EXCLUDED.name WHERE id = 7"
        );
    }

    /// Every typed filter method builds the command `.filter()` builds,
    /// whatever was called before it.
    #[test]
    fn every_typed_filter_method_matches_the_plain_filter() {
        type Build = fn() -> Qail;
        type Apply = fn(Qail) -> Qail;

        let before: [(&str, Build); 9] = [
            ("nothing", || Qail::get("users")),
            ("filter", || Qail::get("users").eq("active", true)),
            ("limit", || Qail::get("users").limit(5)),
            ("offset", || Qail::get("users").offset(5)),
            ("order_by", || {
                Qail::get("users").order_by("id", SortOrder::Asc)
            }),
            ("group_by", || Qail::get("users").group_by(["name"])),
            ("or_filter", || {
                Qail::get("users")
                    .or_filter("name", Operator::Eq, "a")
                    .or_filter("name", Operator::Eq, "b")
            }),
            ("set_value", || Qail::set("users").set_value("active", true)),
            ("insert set_value", || {
                Qail::add("users").set_value("name", "a")
            }),
        ];
        let typed: [(&str, Operator, Apply); 7] = [
            ("typed_eq", Operator::Eq, |q| q.typed_eq(id(), 7i64)),
            ("typed_ne", Operator::Ne, |q| q.typed_ne(id(), 7i64)),
            ("typed_gt", Operator::Gt, |q| q.typed_gt(id(), 7i64)),
            ("typed_lt", Operator::Lt, |q| q.typed_lt(id(), 7i64)),
            ("typed_gte", Operator::Gte, |q| q.typed_gte(id(), 7i64)),
            ("typed_lte", Operator::Lte, |q| q.typed_lte(id(), 7i64)),
            ("typed_filter", Operator::Ne, |q| {
                q.typed_filter(id(), Operator::Ne, 7i64)
            }),
        ];

        for (prefix, build) in before {
            for (method, op, apply) in typed {
                assert_eq!(
                    apply(build()),
                    build().filter("id", op, 7i64),
                    "{method} after {prefix}"
                );
            }
        }
    }
}

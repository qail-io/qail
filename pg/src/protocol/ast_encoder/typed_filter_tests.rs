//! A typed filter is a WHERE condition on the wire, whatever was called
//! before it.

use super::*;
use qail_core::ast::{Operator, SortOrder};
use qail_core::typed::TypedColumn;

fn encode(cmd: &Qail) -> (String, usize) {
    let (sql, params) = AstEncoder::encode_cmd_sql(cmd).expect("encode");
    (sql, params.len())
}

fn id() -> TypedColumn<i64> {
    TypedColumn::new("users", "id")
}

#[test]
fn typed_filter_after_set_value_is_the_where_clause() {
    let cmd = Qail::set("users")
        .set_value("active", true)
        .typed_eq(id(), 7i64);
    assert_eq!(
        encode(&cmd),
        ("UPDATE users SET active = $1 WHERE id = $2".to_string(), 2)
    );
}

#[test]
fn typed_filter_after_limit_is_kept() {
    let cmd = Qail::get("users").limit(5).typed_eq(id(), 7i64);
    assert_eq!(
        encode(&cmd),
        ("SELECT * FROM users WHERE id = $1 LIMIT 5".to_string(), 1)
    );
}

#[test]
fn typed_filter_after_order_by_is_kept() {
    let cmd = Qail::get("users")
        .order_by("id", SortOrder::Asc)
        .typed_eq(id(), 7i64);
    assert_eq!(
        encode(&cmd),
        (
            "SELECT * FROM users WHERE id = $1 ORDER BY id".to_string(),
            1
        )
    );
}

#[test]
fn typed_filter_after_or_filters_narrows_the_result() {
    let cmd = Qail::get("users")
        .or_filter("name", Operator::Eq, "a")
        .or_filter("name", Operator::Eq, "b")
        .typed_eq(id(), 7i64);
    assert_eq!(
        encode(&cmd),
        (
            "SELECT * FROM users WHERE id = $1 AND (name = $2 OR name = $3)".to_string(),
            3
        )
    );
}

#[test]
fn typed_filter_after_delete_limit_is_kept() {
    let cmd = Qail::del("users").limit(5).typed_eq(id(), 7i64);
    assert_eq!(
        encode(&cmd),
        ("DELETE FROM users WHERE id = $1".to_string(), 1)
    );
}

/// A plain INSERT has no WHERE: the typed filter is no longer a column value.
#[test]
fn typed_filter_on_an_insert_is_not_a_column_value() {
    let cmd = Qail::add("users")
        .set_value("name", "a")
        .typed_eq(id(), 7i64);
    assert_eq!(
        encode(&cmd),
        ("INSERT INTO users (name) VALUES ($1)".to_string(), 1)
    );
}

#[test]
fn typed_filter_encodes_as_the_plain_filter_does() {
    type Build = fn() -> Qail;

    let before: [(&str, Build); 6] = [
        ("limit", || Qail::get("users").limit(5)),
        ("order_by", || {
            Qail::get("users").order_by("id", SortOrder::Asc)
        }),
        ("or_filter", || {
            Qail::get("users")
                .or_filter("name", Operator::Eq, "a")
                .or_filter("name", Operator::Eq, "b")
        }),
        ("set_value", || Qail::set("users").set_value("active", true)),
        ("delete limit", || Qail::del("users").limit(5)),
        ("insert set_value", || {
            Qail::add("users").set_value("name", "a")
        }),
    ];

    for (prefix, build) in before {
        let typed = AstEncoder::encode_cmd_sql(&build().typed_gte(id(), 7i64)).expect("typed");
        let plain =
            AstEncoder::encode_cmd_sql(&build().filter("id", Operator::Gte, 7i64)).expect("plain");
        assert_eq!(typed, plain, "typed_gte after {prefix}");
    }
}

//! `Qail::output_index` names the position the wire encoder puts a column at.

use qail_core::Qail;
use qail_core::ast::builders::{ExprExt, col};
use qail_pg::protocol::AstEncoder;

/// The select list of `SELECT … FROM`, split at top-level commas.
fn select_list(sql: &str) -> Vec<String> {
    let body = sql.strip_prefix("SELECT ").expect("a SELECT");
    let end = body.find(" FROM ").expect("a FROM");
    let mut items = Vec::new();
    let mut depth = 0;
    let mut start = 0;
    for (k, c) in body[..end].char_indices() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                items.push(body[start..k].trim().to_string());
                start = k + 1;
            }
            _ => {}
        }
    }
    items.push(body[start..end].trim().to_string());
    items
}

#[test]
fn the_encoded_select_list_puts_each_name_where_output_index_says() {
    const BOOKING: [&str; 3] = ["external_bookings.id", "status", "request_payload"];
    let q = Qail::get("transfer_bookings")
        .columns(BOOKING)
        .column_expr(col("veh.plate_number").with_alias("vehicle_plate"))
        .columns(["transfer_bookings.driver_id"])
        .left_join_as("vehicles", "veh", "transfer_bookings.vehicle_id", "veh.id")
        .order_asc("transfer_bookings.pickup_time")
        .column_expr(col("transfer_bookings.duration_minutes").with_alias("duration_minutes"))
        .column("tenant_id");
    let (sql, _) = AstEncoder::encode_cmd_sql(&q).expect("encodes");
    let items = select_list(&sql);
    assert_eq!(items.len(), 7, "{sql}");
    for (name, expect) in [
        ("id", "external_bookings.id"),
        ("status", "status"),
        ("request_payload", "request_payload"),
        ("vehicle_plate", "AS vehicle_plate"),
        ("driver_id", "transfer_bookings.driver_id"),
        ("duration_minutes", "AS duration_minutes"),
        ("tenant_id", "tenant_id"),
    ] {
        let at = q.output_index(name).expect(name);
        assert!(
            items[at].contains(expect),
            "{name} at {at}: {:?} in {sql}",
            items[at]
        );
    }
}

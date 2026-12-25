//! Tests for build-time validation.

use super::scanner::*;
use super::schema::*;
use super::validate::*;
use crate::migrate::types::ColumnType;

#[test]
fn test_parse_schema() {
    // Format matches qail pull output (space-separated, not colon)
    let content = r#"
# Test schema

table users {
  id UUID primary_key
  name TEXT not_null
  email TEXT unique
}

table posts {
  id UUID
  user_id UUID
  title TEXT
}
"#;
    let schema = Schema::parse(content).unwrap();
    assert!(schema.has_table("users"));
    assert!(schema.has_table("posts"));
    assert!(schema.table("users").unwrap().has_column("id"));
    assert!(schema.table("users").unwrap().has_column("name"));
    assert!(!schema.table("users").unwrap().has_column("foo"));
}

#[test]
fn test_parse_schema_skips_double_dash_comments_in_table_block() {
    let content = r#"
table users {
  id UUID
  -- this is a comment and must not become a column
  email TEXT
}
"#;
    let schema = Schema::parse(content).unwrap();
    let users = schema.table("users").unwrap();
    assert!(users.has_column("id"));
    assert!(users.has_column("email"));
    assert!(!users.has_column("--"));
}

#[test]
fn test_parse_schema_unclosed_table_is_error() {
    let content = r#"
table users {
  id UUID
"#;
    let err = Schema::parse(content).expect_err("unclosed table must fail");
    assert!(err.contains("Unclosed table definition"));
    assert!(err.contains("users"));
}

#[test]
fn test_parse_schema_rejects_duplicate_tables() {
    let content = r#"
table users {
  id UUID
}

table users {
  email TEXT
}
"#;
    let err = Schema::parse(content).expect_err("duplicate table must fail");
    assert!(err.contains("duplicate table declaration 'users'"));
}

#[test]
fn test_parse_schema_rejects_duplicate_columns() {
    let content = r#"
table users {
  id UUID
  id TEXT
}
"#;
    let err = Schema::parse(content).expect_err("duplicate column must fail");
    assert!(err.contains("duplicate column 'id' in table 'users'"));
}

#[test]
fn test_parse_schema_rejects_invalid_column_names() {
    let content = r#"
table users {
  bad-name UUID
}
"#;

    let err = Schema::parse(content).expect_err("invalid column name must fail");
    assert!(err.contains("Invalid column name 'bad-name' in table 'users'"));
}

#[test]
fn test_parse_schema_rejects_column_without_type() {
    let content = r#"
table users {
  id
}
"#;

    let err = Schema::parse(content).expect_err("missing column type must fail");
    assert!(err.contains("Missing type for column 'id' in table 'users'"));
}

#[test]
fn test_parse_schema_rejects_unknown_column_type() {
    let content = r#"
table users {
  id UUUD
}
"#;

    let err = Schema::parse(content).expect_err("unknown column type must fail");
    assert!(err.contains("Unknown column type 'UUUD' for column 'id' in table 'users'"));
}

#[test]
fn test_parse_schema_rejects_unknown_column_option() {
    let content = r#"
table users {
  email TEXT uniq
}
"#;

    let err = Schema::parse(content).expect_err("unknown column option must fail");
    assert!(err.contains("Unknown column option 'uniq' for column 'email' in table 'users'"));
}

#[test]
fn test_parse_schema_rejects_duplicate_column_options() {
    let content = r#"
table users {
  email TEXT unique unique
}
"#;

    let err = Schema::parse(content).expect_err("duplicate column option must fail");
    assert!(err.contains("duplicate column option 'unique' for column 'email' in table 'users'"));
}

#[test]
fn test_parse_schema_rejects_conflicting_nullability_options() {
    let content = r#"
table users {
  email TEXT not_null nullable
}
"#;

    let err = Schema::parse(content).expect_err("conflicting nullability must fail");
    assert!(
        err.contains(
            "conflicting nullability options 'not_null' and 'nullable' for column 'email' in table 'users'"
        ),
        "{err}"
    );
}

#[test]
fn test_parse_schema_rejects_conflicting_generated_options() {
    let content = r#"
table users {
  id UUID generated_identity generated_by_default_identity
}
"#;

    let err = Schema::parse(content).expect_err("conflicting generated options must fail");
    assert!(
        err.contains(
            "conflicting generated options 'generated_identity' and 'generated_by_default_identity' for column 'id' in table 'users'"
        ),
        "{err}"
    );
}

#[test]
fn test_parse_schema_rejects_duplicate_protected_option() {
    let content = r#"
table users {
  password_hash TEXT protected protected
}
"#;

    let err = Schema::parse(content).expect_err("duplicate protected option must fail");
    assert!(err.contains("duplicate protected option for column 'password_hash' in table 'users'"));
}

#[test]
fn test_parse_schema_tracks_references_column_option() {
    let content = r#"
table users {
  id UUID
}

table posts {
  id UUID
  user_id UUID not_null references users(id) on_delete cascade
}
"#;

    let schema = Schema::parse(content).expect("references syntax should parse");
    let posts = schema.table("posts").expect("posts table should exist");
    assert_eq!(posts.foreign_keys.len(), 1);
    assert_eq!(posts.foreign_keys[0].column, "user_id");
    assert_eq!(posts.foreign_keys[0].ref_table, "users");
    assert_eq!(posts.foreign_keys[0].ref_column, "id");
}

#[test]
fn test_parse_schema_rejects_malformed_ref_option() {
    for content in [
        r#"
table posts {
  user_id UUID ref:users
}
"#,
        r#"
table posts {
  user_id UUID ref:.id
}
"#,
        r#"
table posts {
  user_id UUID ref:users.
}
"#,
        r#"
table posts {
  user_id UUID ref:users.id.extra
}
"#,
    ] {
        let err = Schema::parse(content).expect_err("malformed ref option must fail");
        assert!(err.contains("Invalid ref target"));
        assert!(err.contains("column 'user_id' in table 'posts'"));
    }
}

#[test]
fn test_parse_schema_rejects_duplicate_foreign_keys() {
    let content = r#"
table posts {
  user_id UUID ref:users.id references users(id)
}
"#;

    let err = Schema::parse(content).expect_err("duplicate foreign keys must fail");
    assert!(err.contains("duplicate foreign key 'posts.user_id -> users.id'"));
}

#[test]
fn test_parse_schema_rejects_fk_actions_without_reference() {
    let content = r#"
table posts {
  user_id UUID on_delete cascade
}
"#;

    let err = Schema::parse(content).expect_err("fk action without reference must fail");
    assert!(
        err.contains(
            "on_delete requires a preceding foreign key for column 'user_id' in table 'posts'"
        ),
        "{err}"
    );
}

#[test]
fn test_parse_schema_rejects_unknown_fk_action() {
    let content = r#"
table posts {
  user_id UUID references users(id) on_delete cascad
}
"#;

    let err = Schema::parse(content).expect_err("unknown fk action must fail");
    assert!(
        err.contains("unknown foreign key action 'cascad' for column 'user_id' in table 'posts'"),
        "{err}"
    );
}

#[test]
fn test_parse_schema_rejects_duplicate_fk_actions() {
    let content = r#"
table posts {
  user_id UUID references users(id) on_delete cascade on_delete restrict
}
"#;

    let err = Schema::parse(content).expect_err("duplicate fk action must fail");
    assert!(
        err.contains("duplicate on_delete action for column 'user_id' in table 'posts'"),
        "{err}"
    );
}

#[test]
fn test_parse_schema_rejects_malformed_references_target() {
    for content in [
        r#"
table posts {
  user_id UUID references users(id))
}
"#,
        r#"
table posts {
  user_id UUID references users(i-d)
}
"#,
    ] {
        let err = Schema::parse(content).expect_err("malformed references target must fail");
        assert!(err.contains("Invalid foreign key reference target"));
        assert!(err.contains("column 'user_id' in table 'posts'"));
    }
}

#[test]
fn test_parse_schema_allows_default_expression_options() {
    let content = r#"
table users {
  id UUID primary_key default gen_random_uuid()
  created_at timestamptz not_null default now()
}
"#;

    let schema = Schema::parse(content).expect("default expressions should parse");
    assert!(schema.table("users").unwrap().has_column("created_at"));
}

#[test]
fn test_parse_schema_supports_declared_enum_column_type() {
    let content = r#"
enum ticket_status { draft, active, cancelled }

table tickets {
  id UUID
  status ticket_status
}
"#;

    let schema = Schema::parse(content).expect("declared enum type should parse");
    let status = schema
        .table("tickets")
        .and_then(|table| table.column_type("status"))
        .expect("status column should exist");
    let ColumnType::Enum { name, values } = status else {
        panic!("expected enum column type, got {:?}", status);
    };
    assert_eq!(name, "ticket_status");
    assert_eq!(values, &["draft", "active", "cancelled"]);
}

#[test]
fn test_parse_schema_supports_quoted_empty_enum_values() {
    let schema = Schema::parse(
        r#"
enum ticket_status { "", draft }

table tickets {
  status ticket_status
}
"#,
    )
    .expect("quoted empty enum values should parse");
    let status = schema
        .table("tickets")
        .and_then(|table| table.column_type("status"))
        .expect("status column should exist");
    let ColumnType::Enum { values, .. } = status else {
        panic!("expected enum column type, got {:?}", status);
    };
    assert_eq!(values, &["", "draft"]);
}

#[test]
fn test_parse_schema_rejects_invalid_enum_names() {
    let err = Schema::parse("enum bad-name { draft }").expect_err("invalid enum name must fail");
    assert!(err.contains("Invalid enum name 'bad-name'"));

    let schema = Schema::parse(
        r#"
enum app.ticket_status { draft, active }

table tickets {
  status app.ticket_status
}
"#,
    )
    .expect("schema-qualified enum names should parse");
    assert!(schema.table("tickets").unwrap().has_column("status"));
}

#[test]
fn test_parse_schema_rejects_invalid_quoted_enum_value_tokens() {
    let err = Schema::parse(r#"enum status { "draft" "active" }"#)
        .expect_err("quoted enum token with trailing content must fail");
    assert!(err.contains(r#"invalid enum value token '"draft" "active"'"#));
}

#[test]
fn test_parse_schema_rejects_malformed_table_headers() {
    let missing_name = r#"
table {
  id UUID
}
"#;
    let err = Schema::parse(missing_name).expect_err("missing table name must fail");
    assert!(err.contains("Missing name for table declaration"));

    let unknown_option = r#"
table users audit {
  id UUID
}
"#;
    let err = Schema::parse(unknown_option).expect_err("unknown table option must fail");
    assert!(err.contains("Unknown table option 'audit' for 'users'"));

    let duplicate_option = r#"
table users rls rls {
  id UUID
}
"#;
    let err = Schema::parse(duplicate_option).expect_err("duplicate table option must fail");
    assert!(err.contains("Duplicate table option 'rls' for 'users'"));

    let trailing_content = "table users { id UUID }";
    let err = Schema::parse(trailing_content).expect_err("inline table body must fail");
    assert!(err.contains("Trailing content after table opening brace for 'users'"));
}

#[test]
fn test_parse_schema_rejects_invalid_table_names() {
    let content = r#"
table bad-name {
  id UUID
}
"#;

    let err = Schema::parse(content).expect_err("invalid table name must fail");
    assert!(err.contains("Invalid table name 'bad-name'"));

    let schema = Schema::parse(
        r#"
table app.users {
  id UUID
}
"#,
    )
    .expect("schema-qualified table names should parse");
    assert!(schema.has_table("app.users"));
}

#[test]
fn test_parse_schema_rejects_table_before_closing_current_table() {
    let content = r#"
table users {
  id UUID

table posts {
  id UUID
}
"#;

    let err = Schema::parse(content).expect_err("nested table declaration must fail");
    assert!(err.contains("Table declaration encountered before closing table 'users'"));
}

#[test]
fn test_parse_schema_rejects_trailing_table_close_content() {
    let content = r#"
table users {
  id UUID
} trailing
}
"#;

    let err = Schema::parse(content).expect_err("trailing close content must fail");
    assert!(err.contains("Trailing content after table closing brace for 'users'"));
}

#[test]
fn test_parse_schema_tracks_views() {
    let content = r#"
table users {
  id UUID
}

view v_users $$
SELECT id
FROM users
$$

materialized view mv_users $$
SELECT id
FROM users
$$
"#;

    let schema = Schema::parse(content).unwrap();
    assert!(schema.has_table("users"));
    assert!(schema.has_table("v_users"));
    assert!(schema.has_table("mv_users"));
}

#[test]
fn test_parse_schema_rejects_duplicate_views() {
    let content = r#"
view v_users $$
SELECT 1
$$

materialized view v_users $$
SELECT 2
$$
"#;
    let err = Schema::parse(content).expect_err("duplicate view must fail");
    assert!(err.contains("duplicate view declaration 'v_users'"));
}

#[test]
fn test_parse_schema_rejects_invalid_view_names() {
    let content = "view bad-name $$ SELECT 1 $$";
    let err = Schema::parse(content).expect_err("invalid view name must fail");
    assert!(err.contains("Invalid view name 'bad-name'"));

    let schema = Schema::parse("materialized view reporting.active_users $$ SELECT 1 $$")
        .expect("schema-qualified view names should parse");
    assert!(schema.has_table("reporting.active_users"));
}

#[test]
fn test_parse_schema_consumes_multiline_resource_blocks() {
    let content = r#"
bucket avatars {
  provider aws
  region "ap-southeast-1"
}

table files {
  id UUID
}
"#;

    let schema = Schema::parse(content).unwrap();
    let bucket = schema.resources.get("avatars").expect("bucket missing");
    assert_eq!(bucket.kind, "bucket");
    assert_eq!(bucket.provider.as_deref(), Some("aws"));
    assert_eq!(
        bucket.properties.get("region").map(String::as_str),
        Some("ap-southeast-1")
    );
    assert!(schema.has_table("files"));
}

#[test]
fn test_parse_schema_preserves_quoted_resource_values() {
    let content = r#"
bucket avatars {
  provider aws
  display_name "Profile } Images"
  region 'ap southeast 1'
}
"#;

    let schema = Schema::parse(content).unwrap();
    let bucket = schema.resources.get("avatars").expect("bucket missing");
    assert_eq!(
        bucket.properties.get("display_name").map(String::as_str),
        Some("Profile } Images")
    );
    assert_eq!(
        bucket.properties.get("region").map(String::as_str),
        Some("ap southeast 1")
    );
}

#[test]
fn test_parse_schema_rejects_unclosed_resource_blocks() {
    let content = r#"
queue jobs {
  provider sqs
"#;

    let err = Schema::parse(content).expect_err("unclosed resource must fail");
    assert!(err.contains("Unclosed queue resource definition"));
}

#[test]
fn test_parse_schema_rejects_resource_property_without_value() {
    let content = r#"
bucket avatars {
  provider
}
"#;

    let err = Schema::parse(content).expect_err("missing resource value must fail");
    assert!(err.contains("Resource property 'provider' in 'avatars' requires a value"));
}

#[test]
fn test_parse_schema_rejects_duplicate_resource_properties() {
    let content = r#"
bucket avatars {
  provider aws
  provider gcp
}
"#;

    let err = Schema::parse(content).expect_err("duplicate resource property must fail");
    assert!(err.contains("Duplicate resource property 'provider' in 'avatars'"));
}

#[test]
fn test_parse_schema_rejects_duplicate_resource_names() {
    let content = r#"
bucket notifications { provider s3 }
queue notifications { provider sqs }
"#;

    let err = Schema::parse(content).expect_err("duplicate resource name must fail");
    assert!(err.contains("duplicate resource declaration 'notifications'"));
}

#[test]
fn test_parse_schema_rejects_resource_without_name() {
    let content = r#"
bucket { provider s3 }
"#;

    let err = Schema::parse(content).expect_err("missing resource name must fail");
    assert!(err.contains("Missing name for bucket declaration"));
}

#[test]
fn test_parse_schema_rejects_invalid_resource_names() {
    let content = "bucket bad-name { provider s3 }";

    let err = Schema::parse(content).expect_err("invalid resource name must fail");
    assert!(err.contains("Invalid bucket resource name 'bad-name'"));
}

#[test]
fn test_parse_schema_rejects_trailing_resource_content_without_block() {
    let content = "bucket avatars provider s3";

    let err = Schema::parse(content).expect_err("trailing resource content must fail");
    assert!(err.contains("Trailing content after bucket resource name"));
}

#[test]
fn test_parse_qail_migration_supports_explicit_alter_add_column_lines() {
    let mut schema = Schema::parse(
        r#"
table whatsapp_phone_configs {
  id UUID
}
"#,
    )
    .unwrap();

    let changes = schema
        .parse_qail_migration(
            r#"
alter whatsapp_phone_configs add automation_reply_enabled:boolean:default=true
alter whatsapp_phone_configs add ai_reply_enabled:boolean:default=true
"#,
        )
        .expect("explicit alter add-column migration should merge");

    assert_eq!(changes, 2);
    let table = schema
        .table("whatsapp_phone_configs")
        .expect("whatsapp_phone_configs should still exist");
    assert!(table.has_column("automation_reply_enabled"));
    assert!(table.has_column("ai_reply_enabled"));
}

#[test]
fn test_parse_qail_migration_rejects_invalid_explicit_alter_table_name() {
    let mut schema = Schema::default();
    let err = schema
        .parse_qail_migration("alter bad-name add enabled:boolean")
        .expect_err("invalid alter table name must fail");
    assert!(err.contains("invalid alter table name 'bad-name'"));
}

#[test]
fn test_parse_qail_migration_rejects_unknown_explicit_alter_column_type() {
    let mut schema = Schema::default();
    let err = schema
        .parse_qail_migration("alter users add enabled:booleen")
        .expect_err("unknown explicit alter column type must fail");
    assert!(
        err.contains("unknown column type 'booleen' for column 'enabled' in alter 'users'"),
        "{err}"
    );
}

#[test]
fn test_parse_qail_migration_rejects_conflicting_existing_column_type() {
    let mut schema = Schema::parse(
        r#"
table users {
  id UUID
}
"#,
    )
    .unwrap();

    let err = schema
        .parse_qail_migration(
            r#"
table users {
  id TEXT
}
"#,
        )
        .expect_err("conflicting migration column type must fail");
    assert!(
        err.contains("conflicting column type for 'users.id'"),
        "{err}"
    );
}

#[test]
fn test_parse_qail_migration_rejects_conflicting_explicit_alter_column_type() {
    let mut schema = Schema::parse(
        r#"
table users {
  id UUID
}
"#,
    )
    .unwrap();

    let err = schema
        .parse_qail_migration("alter users add id:text")
        .expect_err("conflicting explicit alter column type must fail");
    assert!(
        err.contains("conflicting column type for 'users.id'"),
        "{err}"
    );
}

/// The production shape behind the fix: an APPLIED delta declaring bare
/// `VARCHAR` is re-parsed over the pulled schema, where the same column came
/// back as `VARCHAR(255)`. That is a restatement, not a conflict — erroring
/// here aborted the whole merge and silently dropped every later migration
/// from the validator's schema.
#[test]
fn test_parse_qail_migration_accepts_varchar_length_restatement() {
    let mut schema = Schema::parse(
        r#"
table promotions {
  id UUID
  discount_basis VARCHAR(255)
}
"#,
    )
    .unwrap();

    schema
        .parse_qail_migration("alter promotions add discount_basis:VARCHAR:default='order'")
        .expect("bare VARCHAR over pulled VARCHAR(255) is a restatement, not a conflict");
    // The pulled type is ground truth and must survive the merge untouched.
    assert_eq!(
        schema
            .table("promotions")
            .unwrap()
            .columns
            .get("discount_basis"),
        Some(&ColumnType::Varchar(Some(255))),
    );

    // Same tolerance through the table-block path, and for DECIMAL precision.
    schema
        .parse_qail_migration(
            r#"
table promotions {
  discount_basis VARCHAR
  amount DECIMAL(10, 2)
}
"#,
        )
        .expect("table-block restatement must merge");
    schema
        .parse_qail_migration("alter promotions add amount:DECIMAL")
        .expect("bare DECIMAL over DECIMAL(10,2) is a restatement");

    // Genuinely different types still fail loudly.
    let err = schema
        .parse_qail_migration("alter promotions add discount_basis:text")
        .expect_err("VARCHAR vs TEXT stays a conflict");
    assert!(
        err.contains("conflicting column type for 'promotions.discount_basis'"),
        "{err}"
    );
}

/// An enum that gained values after a migration was applied: the migration's
/// original (smaller) value list is a restatement of the pulled enum, not a
/// conflict. Divergent value sets stay one.
#[test]
fn test_parse_qail_migration_accepts_grown_enum_restatement() {
    let grown = ColumnType::Enum {
        name: "vessel_class".to_string(),
        values: ["LUXURY", "EXECUTIVE", "BUSINESS", "ECONOMY", "PREMIUM"]
            .map(String::from)
            .to_vec(),
    };
    let original = ColumnType::Enum {
        name: "vessel_class".to_string(),
        values: ["LUXURY", "EXECUTIVE", "BUSINESS", "ECONOMY"]
            .map(String::from)
            .to_vec(),
    };
    let divergent = ColumnType::Enum {
        name: "vessel_class".to_string(),
        values: ["LUXURY", "STANDARD"].map(String::from).to_vec(),
    };
    let other_name = ColumnType::Enum {
        name: "cabin_class".to_string(),
        values: ["LUXURY"].map(String::from).to_vec(),
    };

    // Both directions: applied migration older than the pulled schema, and a
    // pending widening delta newer than it.
    assert!(Schema::column_type_is_restatement(&grown, &original));
    assert!(Schema::column_type_is_restatement(&original, &grown));
    assert!(!Schema::column_type_is_restatement(&grown, &divergent));
    assert!(!Schema::column_type_is_restatement(&grown, &other_name));
}

#[test]
fn test_extract_string_arg() {
    assert_eq!(extract_string_arg(r#""users")"#), Some("users".to_string()));
    assert_eq!(
        extract_string_arg(r#""table_name")"#),
        Some("table_name".to_string())
    );
}

#[test]
fn test_scan_file() {
    // Test single-line pattern
    let content = r#"
let query = Qail::get("users").column("id").column("name").eq("active", true);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[0].action, "GET");
    assert!(usages[0].columns.contains(&"id".to_string()));
    assert!(usages[0].columns.contains(&"name".to_string()));
}

#[test]
fn test_scan_file_multiple_qail_chains_same_line() {
    let content = r#"
let a = Qail::get("users").column("id"); let b = Qail::get("orders").column("status");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[1].table, "orders");
}

#[test]
fn test_scan_file_multiline() {
    // Test multi-line chain pattern (common in real code)
    let content = r#"
let query = Qail::get("posts")
    .column("id")
    .column("title")
    .column("author")
    .eq("published", true)
    .order_by("created_at", Desc);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].table, "posts");
    assert_eq!(usages[0].action, "GET");
    assert!(usages[0].columns.contains(&"id".to_string()));
    assert!(usages[0].columns.contains(&"title".to_string()));
    assert!(usages[0].columns.contains(&"author".to_string()));
}

#[test]
fn test_scan_file_multiline_array() {
    // Regression: multi-line array args like .columns(&["a", "b", ...])
    // must NOT truncate the chain — methods after the array must be scanned.
    let content = r#"
let cmd = Qail::get("orders")
    .columns(&[
        "id",
        "booking_number",
        "status",
    ])
    .eq("guest_phone", phone)
    .order_desc("created_at")
    .limit(20);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].table, "orders");
    // Columns from .columns(&[...])
    assert!(usages[0].columns.contains(&"id".to_string()));
    assert!(usages[0].columns.contains(&"booking_number".to_string()));
    assert!(usages[0].columns.contains(&"status".to_string()));
    // Column from .eq() — MUST be captured (was the original bug)
    assert!(
        usages[0].columns.contains(&"guest_phone".to_string()),
        "expected 'guest_phone' from .eq() after multi-line array, got: {:?}",
        usages[0].columns
    );
    // Column from .order_desc()
    assert!(usages[0].columns.contains(&"created_at".to_string()));
}

#[test]
fn test_scan_file_const_array_with_inline_comments_preserves_columns() {
    // Regression: inline `//` comments inside const column arrays must not
    // swallow the rest of the statement during scanner pre-processing.
    let content = r#"
const ORDER_COLUMNS: &[&str] = &[
    "id",                 // 0
    "invoice_number",     // 1
    "status",             // 2
    "total_amount",       // 3
    "created_at",         // 4
];

fn list(uid: &str) {
    let _cmd = qail_core::ast::Qail::get("orders")
        .columns(ORDER_COLUMNS)
        .eq("user_id", uid)
        .order_by("created_at", qail_core::ast::SortOrder::Desc);
}
"#;

    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].table, "orders");
    assert!(usages[0].columns.contains(&"id".to_string()));
    assert!(usages[0].columns.contains(&"invoice_number".to_string()));
    assert!(usages[0].columns.contains(&"status".to_string()));
    assert!(usages[0].columns.contains(&"total_amount".to_string()));
    assert!(usages[0].columns.contains(&"created_at".to_string()));
    assert!(usages[0].columns.contains(&"user_id".to_string()));
}

#[test]
fn test_scan_file_resolves_identity_method_literal_bindings() {
    let content = r#"
fn demo() {
    let table = "users";
    let columns = ["id", "email"];
    let _q = Qail::get(table.clone())
        .columns(columns.as_ref())
        .eq("id", user_id);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].table, "users");
    for expected in ["id", "email"] {
        assert!(
            usages[0].columns.contains(&expected.to_string()),
            "identity method bindings should preserve column {expected}: {:?}",
            usages[0]
        );
    }
}

#[test]
fn test_scan_file_resolves_helper_param_tables_and_columns_from_call_sites() {
    let content = r#"
const USERS_TABLE: &str = "users";
const USERS_COLUMNS: &[&str] = &["id", "email"];
const ORDERS_COLUMNS: &[&str] = &["id", "status"];

async fn fetch_one_by_id(table: &str, columns: &[&str], id: &str) {
    let _cmd = Qail::get(table).columns(columns).eq("id", id).limit(1);
}

async fn demo() {
    fetch_one_by_id(USERS_TABLE, USERS_COLUMNS, "u1").await;
    fetch_one_by_id("orders", ORDERS_COLUMNS, "o1").await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert_eq!(usages[0].table, "users");
    assert!(usages[0].columns.contains(&"id".to_string()));
    assert!(usages[0].columns.contains(&"email".to_string()));
    assert_eq!(usages[1].table, "orders");
    assert!(usages[1].columns.contains(&"id".to_string()));
    assert!(usages[1].columns.contains(&"status".to_string()));
}

#[test]
fn test_scan_file_scopes_local_literal_bindings_by_function() {
    let content = r#"
fn users() {
    let table = "users";
    let columns = ["id", "email"];
    let _cmd = Qail::get(table).columns(columns);
}

fn orders() {
    let table = "orders";
    let columns = ["id", "status"];
    let _cmd = Qail::get(table).columns(columns);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        2,
        "same local binding names in different functions must not fan out: {usages:?}"
    );
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[0].columns, vec!["id", "email"]);
    assert_eq!(usages[1].table, "orders");
    assert_eq!(usages[1].columns, vec!["id", "status"]);
}

#[test]
fn test_scan_file_local_literal_shadowing_uses_nearest_binding() {
    let content = r#"
fn demo() {
    let table = "users";
    let _users = Qail::get(table).column("email");

    let table = "orders";
    let _orders = Qail::get(table).column("status");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        2,
        "shadowed local table binding must not fan out: {usages:?}"
    );
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[1].table, "orders");
}

#[test]
fn test_scan_file_inner_block_literal_binding_does_not_escape_scope() {
    let content = r#"
fn demo(table: &str) {
    {
        let table = "users";
        let _users = Qail::get(table).column("email");
    }

    let _dynamic = Qail::get(table).column("id");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        1,
        "inner block literal binding must not resolve later dynamic query: {usages:?}"
    );
    assert_eq!(usages[0].table, "users");
}

#[test]
fn test_scan_file_function_local_const_does_not_bleed_between_functions() {
    let content = r#"
fn users() {
    const TABLE: &str = "users";
    let _cmd = Qail::get(TABLE).column("email");
}

fn orders() {
    const TABLE: &str = "orders";
    let _cmd = Qail::get(TABLE).column("status");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        2,
        "function-local const table binding must not fan out: {usages:?}"
    );
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[1].table, "orders");
}

#[test]
fn test_scan_file_resolves_aliases_to_literal_bindings() {
    let content = r#"
const BASE_TABLE: &str = "users";
const TABLE: &str = BASE_TABLE;
const BASE_COLUMNS: &[&str] = &["id", "email"];
const COLUMNS: &[&str] = BASE_COLUMNS;

fn demo() {
    let table = TABLE;
    let columns = COLUMNS;
    let _cmd = Qail::get(table).columns(columns);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        1,
        "aliases to const literal bindings should remain statically scannable: {usages:?}"
    );
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[0].columns, vec!["id", "email"]);
}

#[test]
fn test_scan_file_resolves_forward_global_literal_aliases() {
    let content = r#"
const TABLE: &str = BASE_TABLE;
const COLUMNS: &[&str] = BASE_COLUMNS;
const BASE_TABLE: &str = "users";
const BASE_COLUMNS: &[&str] = &["id", "email"];

fn demo() {
    let table = TABLE;
    let columns = COLUMNS;
    let _cmd = Qail::get(table).columns(columns);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        1,
        "global const aliases should not depend on source order: {usages:?}"
    );
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[0].columns, vec!["id", "email"]);
}

#[test]
fn test_scan_file_resolves_forward_function_local_const_aliases() {
    let content = r#"
fn demo() {
    let table = TABLE;
    let columns = COLUMNS;
    let _cmd = Qail::get(table).columns(columns);

    const TABLE: &str = BASE_TABLE;
    const COLUMNS: &[&str] = BASE_COLUMNS;
    const BASE_TABLE: &str = "users";
    const BASE_COLUMNS: &[&str] = &["id", "email"];
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        1,
        "function-local const item aliases should be visible across their block: {usages:?}"
    );
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[0].columns, vec!["id", "email"]);
}

#[test]
fn test_scan_file_resolves_match_literal_branches() {
    let content = r#"
fn demo(kind: &str) {
    let table = match kind {
        "account" => "users",
        "booking" => { "orders" },
        _ => "tenants",
    };
    let _cmd = Qail::get(table).column("id");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        3,
        "match expressions returning literals should enumerate possible static tables: {usages:?}"
    );
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[1].table, "orders");
    assert_eq!(usages[2].table, "tenants");
}

#[test]
fn test_scan_file_resolves_branch_literal_binding_references() {
    let content = r#"
const USERS_TABLE: &str = "users";
const ORDERS_TABLE: &str = "orders";

fn demo(kind: &str, prefer_users: bool) {
    let table = if prefer_users {
        USERS_TABLE
    } else {
        "tenants"
    };
    let match_table = match kind {
        "orders" => ORDERS_TABLE,
        _ => { USERS_TABLE },
    };
    let _if_cmd = Qail::get(table).column("id");
    let _match_cmd = Qail::get(match_table).column("id");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        4,
        "branch expressions returning literal bindings should enumerate static table variants: {usages:?}"
    );
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[1].table, "tenants");
    assert_eq!(usages[2].table, "orders");
    assert_eq!(usages[3].table, "users");
}

#[test]
fn test_scan_file_resolves_nested_if_branch_literal_bindings() {
    let content = r#"
const USERS_TABLE: &str = "users";
const ORDERS_TABLE: &str = "orders";

fn demo(prefer_users: bool) {
    let table = if prefer_users {
        { USERS_TABLE }
    } else {
        ORDERS_TABLE
    };
    let _cmd = Qail::get(table).column("id");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        2,
        "nested if branch blocks returning literal bindings should remain statically scannable: {usages:?}"
    );
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[1].table, "orders");
}

#[test]
fn test_scan_file_resolves_branch_literal_column_arrays() {
    let content = r#"
const FULL_COLUMNS: &[&str] = &["id", "email"];
const STATUS_COLUMNS: &[&str] = &["id", "status"];
const PROFILE_COLUMNS: &[&str] = &["name"];
const CREATED_COLUMNS: &[&str] = &["created_at"];

fn demo(full: bool, kind: &str) {
    let if_columns = if full {
        FULL_COLUMNS
    } else {
        STATUS_COLUMNS
    };
    let match_columns = match kind {
        "profile" => PROFILE_COLUMNS,
        _ => { CREATED_COLUMNS },
    };
    let _if_cmd = Qail::get("users").columns(if_columns);
    let _match_cmd = Qail::get("users").columns(match_columns);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert_eq!(usages[0].columns, vec!["id", "email", "status"]);
    assert_eq!(usages[1].columns, vec!["name", "created_at"]);
}

#[test]
fn test_scan_file_ignores_helper_calls_in_comments_for_param_substitution() {
    let content = r#"
async fn fetch_one(table: &str) {
    let _cmd = Qail::get(table).column("id");
}

async fn demo() {
    fetch_one("users").await;
    // fetch_one("ghost").await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        1,
        "commented helper calls must not create phantom table usages: {usages:?}"
    );
    assert_eq!(usages[0].table, "users");
}

#[test]
fn test_helper_rls_detection_ignores_comments_in_helper_body() {
    let content = r#"
async fn exec_without_rls(cmd: Qail, conn: &mut qail_pg::PooledConnection) {
    // conn.fetch_all_uncached(&cmd.with_rls(ctx)).await;
    let _ = conn.fetch_all_uncached(&cmd).await;
}

async fn demo(conn: &mut qail_pg::PooledConnection) {
    let _ = exec_without_rls(Qail::get("orders").columns(["id"]), conn).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(
        !usages[0].has_rls,
        "commented cmd.with_rls(...) must not mark helper argument as RLS-scoped"
    );
}

#[test]
fn test_scan_file_resolves_generic_helper_function_calls() {
    let content = r#"
async fn fetch_one<T>(table: &str, columns: &[&str], id: T) {
    let _cmd = Qail::get(table).columns(columns).eq("id", id).limit(1);
}

async fn demo() {
    fetch_one::<uuid::Uuid>("users", &["id", "email"], uuid::Uuid::nil()).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1, "generic helper should resolve: {usages:?}");
    assert_eq!(usages[0].table, "users");
    assert!(usages[0].columns.contains(&"email".to_string()));
}

#[test]
fn test_scan_file_resolves_same_named_helper_binding_arguments() {
    let content = r#"
async fn fetch_rows(table: &str, columns: &[&str]) {
    let _cmd = Qail::get(table).columns(columns);
}

async fn demo() {
    let table = "orders";
    let columns = ["id", "status"];
    fetch_rows(table, columns).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1, "helper should resolve: {usages:?}");
    assert_eq!(usages[0].table, "orders");
    assert!(usages[0].columns.contains(&"id".to_string()));
    assert!(usages[0].columns.contains(&"status".to_string()));
}

#[test]
fn test_scan_file_resolves_multiline_helper_calls_like_charters_admin() {
    let content = r#"
const ALIEUS_COLUMNS: &[&str] = &["id", "name"];
const DIATHESI_TEMPLATE_TABLE: &str = "charters_diathesi_templates";
const DIATHESI_TEMPLATE_COLUMNS: &[&str] = &["id", "tenant_id", "drasimos_id"];

async fn fetch_rows(_state: &AppState, _claims: &AdminClaims, _cmd: Qail, _table: &str) {}
async fn execute_write(_state: &AppState, _claims: &AdminClaims, _cmd: Qail, _ctx: &str) {}

async fn fetch_one_by_id(
    state: &AppState,
    claims: &AdminClaims,
    table: &str,
    columns: &[&str],
    id: &str,
) {
    let _ = fetch_rows(
        state,
        claims,
        Qail::get(table).columns(columns).eq("id", id).limit(1),
        table,
    )
    .await;
}

async fn delete_by_id(
    state: &AppState,
    claims: &AdminClaims,
    table: &str,
    id: &str,
) {
    let _ = execute_write(
        state,
        claims,
        Qail::del(table).eq("id", id),
        "delete",
    )
    .await;
}

async fn get_alieus(state: &AppState, claims: &AdminClaims, id: &str) {
    let _ = fetch_one_by_id(state, claims, "charters_alieus", ALIEUS_COLUMNS, id).await;
}

async fn get_template(state: &AppState, claims: &AdminClaims, id: &str) {
    let _ = fetch_one_by_id(
        state,
        claims,
        DIATHESI_TEMPLATE_TABLE,
        DIATHESI_TEMPLATE_COLUMNS,
        id,
    )
    .await;
    let _ = delete_by_id(state, claims, DIATHESI_TEMPLATE_TABLE, id).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert!(
        usages
            .iter()
            .any(|usage| usage.table == "charters_alieus"
                && usage.columns.contains(&"name".to_string())),
        "expected helper call-site substitution to resolve charters_alieus columns, got: {:?}",
        usages
            .iter()
            .map(|usage| (&usage.table, &usage.columns))
            .collect::<Vec<_>>()
    );
    assert!(
        usages
            .iter()
            .any(|usage| usage.table == "charters_diathesi_templates"
                && usage.columns.contains(&"tenant_id".to_string())
                && usage.action == "GET"),
        "expected helper call-site substitution to resolve template GET columns, got: {:?}",
        usages
            .iter()
            .map(|usage| (&usage.table, &usage.columns, &usage.action))
            .collect::<Vec<_>>()
    );
    assert!(
        usages
            .iter()
            .any(|usage| usage.table == "charters_diathesi_templates" && usage.action == "DEL"),
        "expected helper call-site substitution to resolve template delete helper, got: {:?}",
        usages
            .iter()
            .map(|usage| (&usage.table, &usage.action))
            .collect::<Vec<_>>()
    );
}

#[test]
fn test_count_net_delimiters() {
    assert_eq!(count_net_delimiters("foo("), 1);
    assert_eq!(count_net_delimiters("foo()"), 0);
    assert_eq!(count_net_delimiters(".columns(&["), 2);
    assert_eq!(count_net_delimiters("])"), -2);
    assert_eq!(count_net_delimiters(r#""hello(""#), 0); // inside string
    assert_eq!(count_net_delimiters(""), 0);
}

#[test]
fn test_scan_typed_api() {
    let content = r#"
let q = Qail::typed(users::table).column("email");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[0].action, "TYPED");
    assert!(usages[0].columns.contains(&"email".to_string()));
}

#[test]
fn test_scan_typed_api_qualified_marker_struct_table() {
    let content = r#"
let q = Qail::typed(schema::Orders).column("status");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(
        usages[0].table, "orders",
        "qualified typed marker structs should resolve from the marker name, not the module path"
    );
    assert!(usages[0].columns.contains(&"status".to_string()));
}

#[test]
fn test_scan_typed_api_raw_identifier_marker_table() {
    let content = r#"
let q = Qail::typed(r#type::table).column("status");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(
        usages[0].table, "type",
        "raw typed table module identifiers should resolve without the r# prefix"
    );
    assert!(usages[0].columns.contains(&"status".to_string()));
}

#[test]
fn test_scan_typed_api_columns_and_filters() {
    let content = r#"
let q = Qail::typed(orders::table)
    .typed_column(orders::id())
    .typed_columns([orders::status(), orders::tenant_id()])
    .typed_eq(orders::tenant_id(), tenant_id)
    .typed_filter(orders::status(), Operator::Eq, "paid");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].table, "orders");
    assert_eq!(usages[0].action, "TYPED");
    for expected in ["id", "status", "tenant_id"] {
        assert!(
            usages[0].columns.contains(&expected.to_string()),
            "typed API column {expected} should be scanned: {:?}",
            usages[0]
        );
    }
    assert!(
        usages[0].has_explicit_tenant_scope,
        "typed tenant_id filter should count as explicit tenant scope: {:?}",
        usages[0]
    );
}

#[test]
fn test_scan_typed_api_columns_from_local_bindings() {
    let content = r#"
let status = orders::status();
let tenant_scope = orders::tenant_id();
let const_style = orders::currency;
let raw_ident = orders::r#type;
let columns = [orders::id(), status, tenant_scope, const_style, raw_ident];
let q = Qail::typed(orders::table)
    .typed_column(orders::created_at)
    .typed_columns(columns);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].table, "orders");
    for expected in [
        "created_at",
        "id",
        "status",
        "tenant_id",
        "currency",
        "type",
    ] {
        assert!(
            usages[0].columns.contains(&expected.to_string()),
            "typed API binding column {expected} should be scanned: {:?}",
            usages[0]
        );
    }
}

#[test]
fn test_scan_typed_api_columns_from_identity_method_bindings() {
    let content = r#"
fn demo() {
    let status = orders::status();
    let columns = [orders::id(), status];
    let q = Qail::typed(orders::table)
        .typed_columns(columns.as_ref())
        .typed_eq((&orders::tenant_id()).clone(), tenant_id);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].table, "orders");
    for expected in ["id", "status", "tenant_id"] {
        assert!(
            usages[0].columns.contains(&expected.to_string()),
            "typed identity binding column {expected} should be scanned: {:?}",
            usages[0]
        );
    }
}

#[test]
fn test_scan_typed_api_columns_from_branch_bindings() {
    let content = r#"
fn demo(full: bool, kind: &str) {
    let status_cols = [orders::id(), orders::status()];
    let audit_cols = [orders::created_at, orders::updated_at];
    let if_cols = if full {
        [orders::id(), orders::tenant_id()]
    } else {
        status_cols
    };
    let match_cols = match kind {
        "audit" => audit_cols,
        _ => { [orders::currency, orders::r#type] },
    };
    let _if_q = Qail::typed(orders::table).typed_columns(if_cols);
    let _match_q = Qail::typed(orders::table).typed_columns(match_cols);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    for expected in ["id", "tenant_id", "status"] {
        assert!(
            usages[0].columns.contains(&expected.to_string()),
            "typed if-branch column {expected} should be scanned: {:?}",
            usages[0]
        );
    }
    for expected in ["created_at", "updated_at", "currency", "type"] {
        assert!(
            usages[1].columns.contains(&expected.to_string()),
            "typed match-branch column {expected} should be scanned: {:?}",
            usages[1]
        );
    }
}

#[test]
fn test_scan_typed_api_columns_from_helper_substitution() {
    let content = r#"
fn list_orders(cols: impl IntoIterator, scope: TypedColumn<uuid::Uuid>) {
    let q = Qail::typed(orders::table)
        .typed_columns(cols)
        .typed_eq(scope, tenant_id);
}

fn handler() {
    let status = orders::status;
    let cols = [orders::id(), status];
    list_orders(cols, orders::tenant_id());
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].table, "orders");
    for expected in ["id", "status", "tenant_id"] {
        assert!(
            usages[0].columns.contains(&expected.to_string()),
            "typed helper column {expected} should be scanned: {:?}",
            usages[0]
        );
    }
    assert!(
        usages[0].has_explicit_tenant_scope,
        "typed helper tenant scope should be recognized: {:?}",
        usages[0]
    );
}

#[test]
fn test_scan_raw_sql_not_validated() {
    let content = r#"
let q = Qail::raw_sql("SELECT * FROM users");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    // raw_sql should NOT produce a QailUsage — it just emits a warning
    assert_eq!(usages.len(), 0);
}

#[test]
fn test_extract_columns_is_null() {
    let line = r#"Qail::get("t").is_null("deleted_at").is_not_null("name")"#;
    let cols = extract_columns(line);
    assert!(cols.contains(&"deleted_at".to_string()));
    assert!(cols.contains(&"name".to_string()));
}

#[test]
fn test_extract_columns_set_value() {
    let line = r#"Qail::set("orders")
        .set_value("status", "Paid")
        .set_opt("amount", maybe_amount)
        .set_coalesce("notes", "default")"#;
    let cols = extract_columns(line);
    assert!(cols.contains(&"status".to_string()));
    assert!(cols.contains(&"amount".to_string()));
    assert!(cols.contains(&"notes".to_string()));
}

#[test]
fn test_extract_columns_query_builder_surface_methods() {
    let line = r#"Qail::get("orders")
        .or_filter("status", Operator::Eq, "paid")
        .array_elem_contained_in_text("tags", "urgent")
        .group_by(["tenant_id", "status"])
        .distinct_on(["tenant_id"])
        .left_join("order_items", "orders.id", "order_items.order_id")"#;
    let cols = extract_columns(line);

    for expected in [
        "status",
        "tags",
        "tenant_id",
        "orders.id",
        "order_items.order_id",
    ] {
        assert!(
            cols.contains(&expected.to_string()),
            "expected {expected} in extracted columns: {cols:?}"
        );
    }
}

#[test]
fn test_extract_columns_condition_builder_surface_methods() {
    let line = r#"Qail::get("orders")
        .filter_cond(eq("status", "paid"))
        .having_cond(gte("total", 10))
        .inner_join_conds(
            "order_items",
            vec![eq("orders.id", Value::Column("order_items.order_id".to_string()))],
        )"#;
    let cols = extract_columns(line);

    for expected in ["status", "total", "orders.id", "order_items.order_id"] {
        assert!(
            cols.contains(&expected.to_string()),
            "expected {expected} in extracted condition columns: {cols:?}"
        );
    }
}

#[test]
fn test_projection_aliases_are_valid_only_in_order_by() {
    let query = r#"Qail::get("orders")
        .column("tenant_id")
        .column_expr(count().alias("total_orders"))
        .column_expr(sum("total_fare").alias("revenue"))
        .group_by(["tenant_id"])
        .order_by("total_orders", SortOrder::Desc)
        .order_desc("revenue")"#;
    let columns = extract_columns(query);
    assert!(columns.contains(&"tenant_id".to_string()), "{columns:?}");
    assert!(columns.contains(&"total_fare".to_string()), "{columns:?}");
    assert!(
        !columns.contains(&"total_orders".to_string()),
        "{columns:?}"
    );
    assert!(!columns.contains(&"revenue".to_string()), "{columns:?}");

    let with_filter = format!("{query}.eq(\"total_orders\", 3)");
    assert!(extract_columns(&with_filter).contains(&"total_orders".to_string()));

    let bad_source = r#"Qail::get("orders")
        .column_expr(sum("revenue").alias("revenue"))
        .order_asc("revenue")"#;
    assert!(extract_columns(bad_source).contains(&"revenue".to_string()));

    let bad_order = format!("{query}.order_desc(\"typo\")");
    assert!(extract_columns(&bad_order).contains(&"typo".to_string()));
}

#[test]
fn test_extract_columns_expression_projection_surface_methods() {
    let line = r#"Qail::get("orders")
        .column_expr(col("status").with_alias("order_status"))
        .select_expr(sum("total").alias("total_sum"))
        .columns_expr(vec![
            Expr::Aliased { name: "users.email".to_string(), alias: "user_email".to_string() },
            count_filter(vec![eq("payment_status", "paid")]).alias("paid_count"),
        ])"#;
    let cols = extract_columns(line);

    for expected in ["status", "total", "users.email", "payment_status"] {
        assert!(
            cols.contains(&expected.to_string()),
            "expected {expected} in extracted expression columns: {cols:?}"
        );
    }
}

#[test]
fn test_extract_columns_order_by_expr_and_condition_helpers() {
    let line = r#"Qail::get("orders")
        .order_by_expr(col("created_at"), SortOrder::Desc)
        .filter_cond(key_exists("metadata", "priority"))
        .filter_cond(cond(col("status"), Operator::Eq, "paid"))"#;
    let cols = extract_columns(line);

    for expected in ["created_at", "metadata", "status"] {
        assert!(
            cols.contains(&expected.to_string()),
            "expected {expected} in expression/condition columns: {cols:?}"
        );
    }
}

#[test]
fn test_extract_columns_condition_expression_values() {
    let line = r#"Qail::get("orders")
        .filter_cond(eq("status", col("fallback_status")))
        .filter_cond(between("total", col("minimum_total"), col("maximum_total")))"#;
    let cols = extract_columns(line);

    for expected in [
        "status",
        "fallback_status",
        "total",
        "minimum_total",
        "maximum_total",
    ] {
        assert!(
            cols.contains(&expected.to_string()),
            "expected {expected} from condition expression values: {cols:?}"
        );
    }
}

#[test]
fn test_extract_columns_condition_struct_expression_values() {
    let line = r#"Qail::get("orders")
        .filter_cond(Condition {
            left: col("status"),
            op: Operator::Eq,
            value: Value::Expr(Box::new(col("fallback_status"))),
            is_array_unnest: false,
        })
        .filter_cond(Condition {
            left: Expr::Named("total".into()),
            op: Operator::Gt,
            value: Value::Column("minimum_total".into()),
            is_array_unnest: false,
        })"#;
    let cols = extract_columns(line);

    for expected in ["status", "fallback_status", "total", "minimum_total"] {
        assert!(
            cols.contains(&expected.to_string()),
            "expected {expected} from condition struct values: {cols:?}"
        );
    }
}

#[test]
fn test_extract_columns_condition_struct_left_expression_columns() {
    let line = r#"Qail::get("orders")
        .filter_cond(Condition {
            left: Expr::Binary {
                left: Box::new(col("subtotal")),
                op: BinaryOp::Add,
                right: Box::new(col("tax")),
                alias: None,
            },
            op: Operator::Gt,
            value: Value::Expr(Box::new(col("minimum_total"))),
            is_array_unnest: false,
        })"#;
    let cols = extract_columns(line);

    for expected in ["subtotal", "tax", "minimum_total"] {
        assert!(
            cols.contains(&expected.to_string()),
            "expected {expected} from condition struct left expression: {cols:?}"
        );
    }
}

#[test]
fn test_extract_columns_ast_native_helper_builders() {
    let line = r#"Qail::get("orders")
        .column_expr(json("metadata", "priority").alias("priority"))
        .column_expr(string_agg("customer_name", ", ").alias("customers"))
        .column_expr(percentage("delivered_count", "sent_count").alias("delivery_rate"))
        .filter_cond(recent_col("updated_at", "7 days"))
        .filter_cond(in_list("status", ["paid", "refunded"]))
        .set_value("total_quantity", inc("usage_daily_rollups.total_quantity", 1))"#;
    let cols = extract_columns(line);

    for expected in [
        "metadata",
        "customer_name",
        "delivered_count",
        "sent_count",
        "updated_at",
        "status",
        "usage_daily_rollups.total_quantity",
    ] {
        assert!(
            cols.contains(&expected.to_string()),
            "expected {expected} from AST-native helper builders: {cols:?}"
        );
    }
}

#[test]
fn test_extract_columns_string_backed_expr_helpers() {
    let line = r#"Qail::get("orders")
        .column_expr(cast("created_at", "text").alias("created_text"))
        .column_expr(binary("total", BinaryOp::Add, "fee").alias("gross_total"))
        .column_expr(replace("phone", text("+"), text("")).alias("normalized_phone"))
        .column_expr(concat(["first_name", "last_name"]).alias("full_name"))
        .column_expr(coalesce(["nickname", "display_name"]).alias("preferred_name"))
        .column_expr("email".lower().with_alias("email_lower"))"#;
    let cols = extract_columns(line);

    for expected in [
        "created_at",
        "total",
        "fee",
        "phone",
        "first_name",
        "last_name",
        "nickname",
        "display_name",
        "email",
    ] {
        assert!(
            cols.contains(&expected.to_string()),
            "expected {expected} from string-backed expression helpers: {cols:?}"
        );
    }
    assert!(
        !cols.contains(&"+".to_string()),
        "text literal arguments should not be extracted as columns: {cols:?}"
    );
}

#[test]
fn test_extract_columns_returning() {
    let line = r#"Qail::add("orders").returning(["id", "status", "orders.created_at"])"#;
    let cols = extract_columns(line);
    assert!(cols.contains(&"id".to_string()));
    assert!(cols.contains(&"status".to_string()));
    assert!(cols.contains(&"orders.created_at".to_string()));
}

#[test]
fn test_extract_columns_on_conflict() {
    let line = r#"Qail::put("t").on_conflict_update(&["id"], &[("name", Expr::Named("excluded.name".into()))])"#;
    let cols = extract_columns(line);
    assert!(cols.contains(&"id".to_string()));
    assert!(cols.contains(&"name".to_string()));
}

#[test]
fn test_extract_columns_merge_actions() {
    let line = r#"Qail::merge_into("orders")
        .merge_on_column("id", Operator::Eq, "source.order_id")
        .when_matched_update(&[("status", Expr::Named("source.status".into()))])
        .when_not_matched_insert(&["id", "status", "created_at"], &[Expr::Named("source.order_id".into()), col("source.status"), col("source.created_at")])"#;
    let cols = extract_columns(line);

    assert!(cols.contains(&"id".to_string()));
    assert!(cols.contains(&"status".to_string()));
    assert!(cols.contains(&"source.order_id".to_string()));
    assert!(cols.contains(&"source.status".to_string()));
    assert!(cols.contains(&"created_at".to_string()));
    assert!(cols.contains(&"source.created_at".to_string()));
}

#[test]
fn test_scan_file_extracts_related_tables_from_builder_surfaces() {
    let content = r#"
let q = Qail::get("orders")
    .left_join("order_items items", "orders.id", "items.order_id")
    .join_conds(JoinKind::Left, "shipments", vec![])
    .join_on_optional("tenants")
    .update_from(["accounts"]);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    for expected in ["order_items", "shipments", "tenants", "accounts"] {
        assert!(
            usages[0].related_tables.contains(&expected.to_string()),
            "expected related table {expected}: {:?}",
            usages[0].related_tables
        );
    }
}

#[test]
fn test_schema_validation_covers_set_opt_column_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::set("orders")
    .set_opt("statuz", Some("paid"))
    .eq("id", order_id);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("statuz")),
        "set_opt column typo should be schema-validated: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_covers_join_related_table_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .left_join("order_itemz", "orders.id", "order_itemz.order_id");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics
            .iter()
            .any(|d| d.message.contains("order_itemz")),
        "join related table typo should be schema-validated: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_covers_join_conds_related_table_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .join_conds(JoinKind::Left, "shipmentz", vec![]);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("shipmentz")),
        "join_conds related table typo should be schema-validated: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_resolves_primary_table_alias_columns() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .table_alias("o")
    .column("o.statuz");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("statuz")),
        "primary table alias columns should validate against the aliased table: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_resolves_join_alias_columns() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  user_id UUID
}

table users {
  id UUID
  email TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .left_join_as("users", "u", "orders.user_id", "u.id")
    .column("u.emial");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("emial")),
        "join alias columns should validate against the joined table: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_covers_column_expr_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
  total INT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .column_expr(col("statuz").with_alias("order_status"))
    .column_expr(sum("totl").alias("sum_total"));
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("statuz")),
        "column_expr col() typo should be schema-validated: {:?}",
        diagnostics
    );
    assert!(
        diagnostics.iter().any(|d| d.message.contains("totl")),
        "column_expr aggregate typo should be schema-validated: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_covers_expr_aliased_projection_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .column_expr(Expr::Aliased {
        name: "statuz".to_string(),
        alias: "order_status".to_string(),
    });
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("statuz")),
        "Expr::Aliased projection name should be schema-validated: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_resolves_join_alias_expression_columns() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  user_id UUID
}

table users {
  id UUID
  email TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .left_join_as("users", "u", "orders.user_id", "u.id")
    .column_expr(col("u.emial").with_alias("user_email"));
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("emial")),
        "join alias expression columns should validate against the joined table: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_covers_order_by_expr_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  created_at TIMESTAMP
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .order_by_expr(col("cretaed_at"), SortOrder::Desc);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("cretaed_at")),
        "order_by_expr column typo should be schema-validated: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_covers_ast_native_helper_builder_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  metadata JSONB
  customer_name TEXT
  delivered_count INT
  sent_count INT
  updated_at TIMESTAMP
  status TEXT
  total_quantity INT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .column_expr(json("metdata", "priority").alias("priority"))
    .column_expr(string_agg("customer_nmae", ", ").alias("customers"))
    .column_expr(percentage("delivred_count", "sent_cout").alias("delivery_rate"))
    .filter_cond(recent_col("updted_at", "7 days"))
    .filter_cond(in_list("statuz", ["paid", "refunded"]))
    .set_value("total_quantity", inc("total_quanity", 1));
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    for expected in [
        "metdata",
        "customer_nmae",
        "delivred_count",
        "sent_cout",
        "updted_at",
        "statuz",
        "total_quanity",
    ] {
        assert!(
            diagnostics.iter().any(|d| d.message.contains(expected)),
            "AST-native helper typo {expected} should be schema-validated: {:?}",
            diagnostics
        );
    }
}

#[test]
fn test_schema_validation_covers_string_backed_expr_helper_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  created_at TIMESTAMP
  total INT
  fee INT
  phone TEXT
  first_name TEXT
  last_name TEXT
  nickname TEXT
  display_name TEXT
  email TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .column_expr(cast("cretaed_at", "text").alias("created_text"))
    .column_expr(binary("totl", BinaryOp::Add, "feee").alias("gross_total"))
    .column_expr(replace("phoen", text("+"), text("")).alias("normalized_phone"))
    .column_expr(concat(["first_nmae", "last_nmae"]).alias("full_name"))
    .column_expr(coalesce(["nicknmae", "display_nmae"]).alias("preferred_name"))
    .column_expr("emial".lower().with_alias("email_lower"));
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    for expected in [
        "cretaed_at",
        "totl",
        "feee",
        "phoen",
        "first_nmae",
        "last_nmae",
        "nicknmae",
        "display_nmae",
        "emial",
    ] {
        assert!(
            diagnostics.iter().any(|d| d.message.contains(expected)),
            "string-backed expression helper typo {expected} should be schema-validated: {:?}",
            diagnostics
        );
    }
}

#[test]
fn test_schema_validation_covers_on_conflict_update_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
  total INT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::put("orders")
    .on_conflict_update(
        &["id"],
        &[("statuz", Expr::Named("orders.totl".into()))],
    );
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    for expected in ["statuz", "totl"] {
        assert!(
            diagnostics.iter().any(|d| d.message.contains(expected)),
            "on_conflict_update typo {expected} should be schema-validated: {:?}",
            diagnostics
        );
    }
}

#[test]
fn test_schema_validation_covers_chained_expression_builder_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
  total INT
  payment_status TEXT
  amount INT
  refunded_at TIMESTAMP
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .column_expr(
        case_when(eq("status", "paid"), col("total"))
            .when(eq("payment_statuz", "refunded"), col("amunt"))
            .otherwise("refundd_at")
            .alias("status_amount")
    )
    .column_expr(count().filter(vec![eq("paymnt_status", "paid")]).alias("paid_count"));
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    for expected in ["payment_statuz", "amunt", "refundd_at", "paymnt_status"] {
        assert!(
            diagnostics.iter().any(|d| d.message.contains(expected)),
            "chained expression typo {expected} should be schema-validated: {:?}",
            diagnostics
        );
    }
}

#[test]
fn test_schema_validation_covers_merge_condition_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
}

table stage_orders {
  order_id UUID
  status TEXT
  active BOOL
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::merge_into("orders")
    .using_table_as("stage_orders", "s")
    .merge_on_condition(Condition {
        left: Expr::Named("orders.idd".to_string()),
        op: Operator::Eq,
        value: Value::Column("s.order_idd".to_string()),
        is_array_unnest: false,
    })
    .when_matched_update_if(
        vec![eq("s.actve", true)],
        &[("status", Expr::Named("s.status".to_string()))],
    );
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    for expected in ["idd", "order_idd", "actve"] {
        assert!(
            diagnostics.iter().any(|d| d.message.contains(expected)),
            "MERGE condition typo {expected} should be schema-validated: {:?}",
            diagnostics
        );
    }
}

#[test]
fn test_schema_validation_covers_merge_update_value_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
}

table stage_orders {
  order_id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::merge_into("orders")
    .using_table_as("stage_orders", "s")
    .merge_on_column("id", Operator::Eq, "s.order_id")
    .when_matched_update(&[("status", Expr::Named("s.statuz".into()))]);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("statuz")),
        "MERGE update value expressions should validate source columns: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_covers_merge_on_column_alias_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
}

table stage_orders {
  order_id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::merge_into("orders")
    .target_alias("o")
    .using_table_as("stage_orders", "s")
    .merge_on_column("o.idd", Operator::Eq, "s.order_idd");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    for expected in ["idd", "order_idd"] {
        assert!(
            diagnostics.iter().any(|d| d.message.contains(expected)),
            "merge_on_column alias typo {expected} should be schema-validated: {:?}",
            diagnostics
        );
    }
}

#[test]
fn test_schema_validation_covers_merge_query_source_alias_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
}

table stage_orders {
  order_id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::merge_into("orders")
    .using_query_as(Qail::get("stage_orders"), "s")
    .merge_on_column("id", Operator::Eq, "s.order_idd");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("order_idd")),
        "MERGE query source aliases should validate source columns against the query table: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_covers_bound_merge_query_source_alias_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
}

table stage_orders {
  order_id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
let source = Qail::get("stage_orders");
let q = Qail::merge_into("orders")
    .using_query_as(source, "s")
    .merge_on_column("id", Operator::Eq, "s.order_idd");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("order_idd")),
        "bound MERGE query source aliases should validate source columns against the query table: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_resolves_inline_using_table_alias_columns() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
}

table stage_orders {
  order_id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::merge_into("orders")
    .target_alias("o")
    .using_table("stage_orders s")
    .merge_on_column("o.id", Operator::Eq, "s.order_idd");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("order_idd")),
        "inline using_table aliases should validate source columns against the aliased table: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_covers_filter_cond_condition_builder_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .filter_cond(eq("statuz", "paid"));
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("statuz")),
        "filter_cond condition-builder column typo should be schema-validated: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_covers_direct_expr_string_left_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
  payment_status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .filter_cond(cond("statuz".into(), Operator::Eq, "paid"))
    .filter_cond(Condition {
        left: "paymnt_status".into(),
        op: Operator::Eq,
        value: Value::String("paid".to_string()),
        is_array_unnest: false,
    });
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    for expected in ["statuz", "paymnt_status"] {
        assert!(
            diagnostics.iter().any(|d| d.message.contains(expected)),
            "direct Expr string-left typo {expected} should be schema-validated: {:?}",
            diagnostics
        );
    }
}

#[test]
fn test_schema_validation_does_not_treat_expression_col_helpers_as_schema_columns() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  sales_start_date DATE
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("orders")
    .filter_cond(Condition {
        left: Expr::FunctionCall {
            name: "COALESCE".to_string(),
            args: vec![col("sales_start_date"), col("CURRENT_DATE")],
            alias: None,
        },
        op: Operator::Lte,
        value: Value::Expr(Box::new(col("CURRENT_DATE"))),
        is_array_unnest: false,
    });
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        !diagnostics
            .iter()
            .any(|d| d.message.contains("CURRENT_DATE")),
        "SQL expression helper names must not be treated as schema columns: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_covers_qualified_returning_column_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::set("orders")
    .set_value("status", "paid")
    .returning(["orders.statuz"]);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| d.message.contains("statuz")),
        "qualified returning column typos should be schema-validated: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_does_not_treat_set_value_string_literals_as_columns() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::set("orders")
    .set_value("status", "paid")
    .eq("id", order_id);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.is_empty(),
        "set_value string literals should remain values, not schema columns: {:?}",
        diagnostics
    );
}

#[test]
fn test_validate_against_schema_diagnostics_casted_column_no_false_positive() {
    let schema = Schema::parse(
        r#"
table users {
  id TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("users").eq("id::text", "abc");
"#;

    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics.is_empty(),
        "casted column should not produce schema error: {:?}",
        diagnostics
    );
}

#[test]
fn test_validate_against_schema_diagnostics_view_table_name_is_allowed() {
    let schema = Schema::parse(
        r#"
table users {
  id UUID
}

view v_users $$
SELECT id
FROM users
$$
"#,
    )
    .unwrap();

    let content = r#"
let q = Qail::get("v_users").column("v_users.id").eq("v_users.some_projection", "x");
"#;

    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.is_empty(),
        "view-backed query should not fail table validation: {:?}",
        diagnostics
    );
}

#[test]
fn test_cte_cross_chain_detection() {
    // Chain 1 defines CTE "agg" via .to_cte(), chain 2 uses Qail::get("agg")
    // File-level CTE detection means chain 2 IS recognized as a CTE ref
    let content = r#"
let cte = Qail::get("orders").columns(["total"]).to_cte("agg");
let q = Qail::get("agg").columns(["total"]);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    // Chain 1: GET on "orders", not a CTE ref
    assert_eq!(usages[0].table, "orders");
    assert!(!usages[0].is_cte_ref);
    // Chain 2: "agg" is recognized as CTE alias from chain 1
    assert_eq!(usages[1].table, "agg");
    assert!(usages[1].is_cte_ref);
}

#[test]
fn test_cte_alias_from_bound_query_to_cte_call_is_detected() {
    let content = r#"
fn demo() {
    let source = Qail::get("orders").columns(["total"]);
    let _cte = source.to_cte("agg");
    let _read = Qail::get("agg").column("total");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert!(
        usages[1].is_cte_ref,
        "bound query .to_cte(...) should mark later alias refs as CTE refs: {usages:?}"
    );
}

#[test]
fn test_cte_alias_from_string_binding_is_detected() {
    let content = r#"
fn demo() {
    let alias = "agg";
    let source = Qail::get("orders").columns(["total"]);
    let _cte = source.to_cte(alias);
    let _read = Qail::get(alias).column("total");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert!(
        usages[1].is_cte_ref,
        "bound CTE aliases should resolve through string bindings: {usages:?}"
    );
}

#[test]
fn test_cte_alias_from_inline_with_ctes_to_cte_is_visible_to_outer_query() {
    let content = r#"
fn demo() {
    let _read = Qail::get("agg")
        .with_ctes(vec![Qail::get("orders").columns(["total"]).to_cte("agg")])
        .column("total");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert!(
        usages[0].is_cte_ref,
        "inline with_ctes(...to_cte(...)) should mark the outer CTE read: {usages:?}"
    );
    assert_eq!(usages[1].table, "orders");
}

#[test]
fn test_cte_with_inline_detection() {
    // .with("alias", query) should also be detected as CTE
    let content = r#"
let q = Qail::get("results").with("agg", Qail::get("orders"));
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    // "results" is the main table; the nested CTE source query should also
    // be represented so its table/columns are schema-validated.
    assert_eq!(usages.len(), 2);
    // It should NOT be a CTE ref since "results" != "agg"
    assert!(!usages[0].is_cte_ref);
    assert_eq!(usages[1].table, "orders");
    assert!(!usages[1].is_cte_ref);
}

#[test]
fn test_cte_with_qualified_inline_qail_source_detection() {
    let content = r#"
fn demo() {
    let q = Qail::get("results")
        .with("agg", qail_core::ast::Qail::get("orders"));
    let read = Qail::get("agg").column("id");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 3);
    assert_eq!(usages[1].table, "orders");
    assert!(
        usages[2].is_cte_ref,
        "qualified inline Qail CTE source should make later alias reads CTE refs: {usages:?}"
    );
}

#[test]
fn test_cte_with_non_qail_rhs_not_marked_as_cte_alias() {
    let content = r#"
let q = Qail::get("results").with("agg", some_non_qail_value);
let read = Qail::get("agg").column("id");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert_eq!(usages[1].table, "agg");
    assert!(
        !usages[1].is_cte_ref,
        "non-Qail .with() rhs should not create a CTE alias"
    );
}

#[test]
fn test_cte_alias_does_not_bleed_across_functions() {
    let content = r#"
fn define_cte() {
    let _cte = Qail::get("orders").columns(["total"]).to_cte("agg");
}

fn read_real_table() {
    let _read = Qail::get("agg").column("id");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert!(
        !usages[1].is_cte_ref,
        "CTE aliases from another function must not hide real table validation"
    );
}

#[test]
fn test_bound_cte_source_does_not_cross_nested_duplicate_function_name() {
    let content = r#"
fn demo() {
    let source = Qail::get("orders").columns(["total"]);

    fn demo() {
        let _main = Qail::get("results").with("agg", source);
        let _read = Qail::get("agg").column("total");
    }
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 3);
    assert!(
        !usages[2].is_cte_ref,
        "bound CTE source variables must not cross into a different nested function"
    );
}

#[test]
fn test_cte_alias_does_not_apply_before_definition() {
    let content = r#"
fn demo() {
    let _read = Qail::get("agg").column("id");
    let _cte = Qail::get("orders").columns(["total"]).to_cte("agg");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert!(
        !usages[0].is_cte_ref,
        "later CTE aliases must not mark earlier table refs as CTE refs"
    );
}

#[test]
fn test_cte_source_chain_with_same_name_as_alias_validates_table() {
    let schema = Schema::parse(
        r#"
table results {
  id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _cte = Qail::get("agg").column("id").to_cte("agg");
    let _read = Qail::get("results").with_cte(_cte).column("id");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert!(
        !usages[0].is_cte_ref,
        "the CTE source query itself must still validate as a real table: {usages:?}"
    );

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics
            .iter()
            .any(|d| d.message.contains("Table 'agg' not found")),
        "source table matching the CTE alias must not be skipped: {diagnostics:?}"
    );
}

#[test]
fn test_cte_alias_with_bound_qail_source_is_detected() {
    let content = r#"
fn demo() {
    let source = Qail::get("orders").columns(["total"]);
    let _main = Qail::get("results").with("agg", source);
    let _read = Qail::get("agg").column("total");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 3);
    assert!(
        usages[2].is_cte_ref,
        "with(alias, bound_qail_source) should mark later alias refs as CTE refs"
    );
}

#[test]
fn test_schema_validation_catches_nested_cte_source_table_typos() {
    let schema = Schema::parse(
        r#"
table results {
  id UUID
}

table orders {
  id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _q = Qail::get("results")
        .with("agg", Qail::get("ordres").column("id"));
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics
            .iter()
            .any(|d| d.message.contains("Table 'ordres' not found")),
        "nested Qail CTE source queries should be represented in IR: {:?}",
        diagnostics
    );
}

#[test]
fn test_diagnostics_kind_not_based_on_substring() {
    let schema = Schema::parse(
        r#"
table users {
  id UUID
}
"#,
    )
    .unwrap();

    let usages = vec![QailUsage {
        file: "test.rs".to_string(),
        line: 1,
        column: 1,
        table: "RLS AUDIT_users".to_string(),
        is_dynamic_table: false,
        columns: vec!["id".to_string()],
        action: "GET".to_string(),
        related_tables: Vec::new(),
        is_cte_ref: false,
        has_rls: false,
        rls_policy_delegated: false,
        has_explicit_tenant_scope: false,
        file_uses_super_admin: false,
        scope_errors: Vec::new(),
    }];

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics
            .iter()
            .any(|d| matches!(d.kind, ValidationDiagnosticKind::SchemaError)),
        "table error must remain schema-fatal even when text contains 'RLS AUDIT'"
    );
}

#[test]
fn test_schema_validation_unknown_static_table_without_underscore_is_error() {
    let schema = Schema::parse(
        r#"
table users {
  id UUID
}
"#,
    )
    .unwrap();

    let usages = vec![QailUsage {
        file: "test.rs".to_string(),
        line: 1,
        column: 1,
        table: "usersx".to_string(),
        is_dynamic_table: false,
        columns: vec!["id".to_string()],
        action: "GET".to_string(),
        related_tables: Vec::new(),
        is_cte_ref: false,
        has_rls: false,
        rls_policy_delegated: false,
        has_explicit_tenant_scope: false,
        file_uses_super_admin: false,
        scope_errors: Vec::new(),
    }];

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics
            .iter()
            .any(|d| matches!(d.kind, ValidationDiagnosticKind::SchemaError)),
        "static unknown table must fail validation even without underscore"
    );
}

#[test]
fn test_schema_validation_catches_qualified_column_typos() {
    let schema = Schema::parse(
        r#"
table users {
  id UUID
  email TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _q = Qail::get("users").column("users.emial");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics.iter().any(|d| d
            .message
            .contains("Column 'emial' not found in table 'users'")),
        "qualified column typos should remain visible to schema validation: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_catches_qualified_filter_column_typos() {
    let schema = Schema::parse(
        r#"
table users {
  id UUID
  email TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _q = Qail::get("users").eq("users.emial", "x");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics.iter().any(|d| d
            .message
            .contains("Column 'emial' not found in table 'users'")),
        "qualified filter column typos should remain visible to schema validation: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_accepts_public_qualified_source_table_alias() {
    let schema = Schema::parse(
        r#"
table orders rls {
  id UUID
  tenant_id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _q = Qail::get("public.orders")
        .column("public.orders.id")
        .with_rls(&ctx);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics.is_empty(),
        "public-qualified source tables should resolve to bare public schema tables: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_catches_public_qualified_column_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _q = Qail::get("public.orders").column("public.orders.statuz");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics.iter().any(|d| d
            .message
            .contains("Column 'statuz' not found in table 'orders'")),
        "public-qualified column typos should be validated against the public table: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_accepts_bare_source_table_for_public_qualified_schema() {
    let schema = Schema::parse(
        r#"
table public.orders rls {
  id UUID
  tenant_id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _q = Qail::get("orders").column("id");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics
            .iter()
            .any(|d| matches!(d.kind, ValidationDiagnosticKind::RlsWarning)),
        "bare source tables should inherit RLS metadata from public-qualified schema tables: {:?}",
        diagnostics
    );
    assert!(
        !diagnostics
            .iter()
            .any(|d| matches!(d.kind, ValidationDiagnosticKind::SchemaError)),
        "bare source tables should not fail against public-qualified schema tables: {:?}",
        diagnostics
    );
}

#[test]
fn test_source_audit_warns_on_unscoped_export_rls_table() {
    let schema = Schema::parse(
        r#"
table orders rls {
  id UUID
  tenant_id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _q = Qail::export("orders").column("id");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics
            .iter()
            .any(|d| matches!(d.kind, ValidationDiagnosticKind::RlsWarning)),
        "export on RLS table should be scanned and warned when unscoped: {:?}",
        diagnostics
    );
}

#[test]
fn test_source_audit_validates_existing_table_constructor_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _q = Qail::truncate("ordres");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| {
            matches!(d.kind, ValidationDiagnosticKind::SchemaError) && d.message.contains("ordres")
        }),
        "existing-table constructors should be scanned for table typos: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_catches_bare_column_typos_for_public_qualified_schema() {
    let schema = Schema::parse(
        r#"
table public.orders {
  id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _q = Qail::get("orders").column("orders.statuz");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics.iter().any(|d| d
            .message
            .contains("Column 'statuz' not found in table 'public.orders'")),
        "bare column prefixes should validate against public-qualified schema tables: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_catches_merge_action_column_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  status TEXT
}

table staging_orders {
  order_id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _q = Qail::merge_into("orders")
        .using_table("staging_orders")
        .merge_on_column("id", Operator::Eq, "staging.order_id")
        .when_matched_update(&[("statuz", Expr::Named("staging.status".into()))]);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics.iter().any(|d| d
            .message
            .contains("Column 'statuz' not found in table 'orders'")),
        "MERGE target action columns should be represented in IR: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_catches_merge_source_table_typos() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
}

table staging_orders {
  order_id UUID
}
"#,
    )
    .unwrap();

    let content = r#"
fn demo() {
    let _q = Qail::merge_into("orders")
        .using_table("stagin_orders")
        .merge_on_column("id", Operator::Eq, "staging.order_id")
        .when_matched_do_nothing();
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        diagnostics
            .iter()
            .any(|d| d.message.contains("Table 'stagin_orders' not found")),
        "MERGE source tables should be represented in IR: {:?}",
        diagnostics
    );
}

#[test]
fn test_schema_validation_unknown_dynamic_table_is_skipped() {
    let schema = Schema::parse(
        r#"
table users {
  id UUID
}
"#,
    )
    .unwrap();

    let usages = vec![QailUsage {
        file: "test.rs".to_string(),
        line: 1,
        column: 1,
        table: "table_var".to_string(),
        is_dynamic_table: true,
        columns: vec!["id".to_string()],
        action: "GET".to_string(),
        related_tables: Vec::new(),
        is_cte_ref: false,
        has_rls: false,
        rls_policy_delegated: false,
        has_explicit_tenant_scope: false,
        file_uses_super_admin: false,
        scope_errors: Vec::new(),
    }];

    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    assert!(
        !diagnostics
            .iter()
            .any(|d| matches!(d.kind, ValidationDiagnosticKind::SchemaError)),
        "dynamic unresolved table references should be skipped"
    );
}

#[test]
fn test_rls_detection_typed_api() {
    // .rls() from typed API should be detected
    let content = r#"
let q = Qail::get("orders")
    .columns(["id"])
    .rls(&ctx);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(usages[0].has_rls);
}

#[test]
fn test_rls_detection_with_rls() {
    let content = r#"
let q = Qail::get("orders")
    .columns(["id"])
    .with_rls(&ctx);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(usages[0].has_rls);
}

#[test]
fn test_explicit_tenant_scope_detects_payload_setters() {
    let content = r#"
let q = Qail::add("usage_ledger")
    .set_value("tenant_id", tenant_id)
    .set_opt("tenant_id", Some(tenant_id))
    .set_value("metric", "waba_messages");
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(
        usages[0].has_explicit_tenant_scope,
        "tenant_id payload setters should count as explicit tenant scope"
    );
}

#[test]
fn test_explicit_tenant_scope_survives_fallible_builder_chain() {
    let content = r#"
fn build(rls: &RlsContext) -> Result<Qail, String> {
    Ok(Qail::add("usage_ledger")
        .with_rls(rls)
        .map_err(|e| format!("usage ledger query build: {e}"))?
        .set_value("tenant_id", tenant_id)
        .set_value("metric", "waba_messages"))
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(
        usages[0].has_explicit_tenant_scope,
        "fallible builder chains must continue past ? to see tenant payload scope"
    );
}

#[test]
fn test_explicit_tenant_scope_ignores_update_payload_setters() {
    let content = r#"
let q = Qail::set("orders")
    .set_opt("tenant_id", Some(tenant_id))
    .eq("id", order_id);
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(
        !usages[0].has_explicit_tenant_scope,
        "tenant_id update payload setters are not tenant filters"
    );
}

#[test]
fn test_rls_detection_late_with_rls_on_bound_query_var() {
    let content = r#"
async fn demo(conn: &mut qail_pg::PooledConnection, ctx: &qail_core::rls::RlsContext) {
    let cmd = Qail::get("orders")
        .columns(["id"])
        .limit(1);

    let _ = conn.fetch_all_uncached(&cmd.with_rls(ctx)).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(
        usages[0].has_rls,
        "execution-site cmd.with_rls(...) should mark the bound query as RLS-scoped"
    );
}

#[test]
fn test_rls_detection_late_with_rls_does_not_bleed_across_same_var_name() {
    let content = r#"
async fn scoped(conn: &mut qail_pg::PooledConnection, ctx: &qail_core::rls::RlsContext) {
    let cmd = Qail::get("orders").columns(["id"]);
    let _ = conn.fetch_all_uncached(&cmd.with_rls(ctx)).await;
}

async fn unscoped(conn: &mut qail_pg::PooledConnection) {
    let cmd = Qail::get("orders").columns(["id"]);
    let _ = conn.fetch_all_uncached(&cmd).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert!(usages[0].has_rls);
    assert!(
        !usages[1].has_rls,
        "late with_rls on a previous binding must not suppress warnings for a later same-name binding"
    );
}

#[test]
fn test_rls_detection_late_with_rls_requires_exact_method_name() {
    let content = r#"
async fn demo(conn: &mut qail_pg::PooledConnection, ctx: &qail_core::rls::RlsContext) {
    let cmd = Qail::get("orders").columns(["id"]);
    let _ = conn.fetch_all_uncached(&cmd.with_rls_disabled(ctx)).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(
        !usages[0].has_rls,
        "longer method names that only start with with_rls must not mark a query as RLS-scoped"
    );
}

#[test]
fn test_rls_detection_with_rls_policy_in_chain() {
    let content = r#"
async fn demo(conn: &mut qail_pg::PooledConnection, ctx: &qail_core::rls::RlsContext) {
    let cmd = Qail::get("orders").columns(["id"]).with_rls_policy(ctx);
    let _ = conn.fetch_all_uncached(&cmd).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(
        usages[0].has_rls,
        "with_rls_policy declares deliberate policy-delegated scoping and must satisfy the audit"
    );
}

#[test]
fn test_rls_detection_late_with_rls_policy_on_bound_query_var() {
    let content = r#"
async fn demo(conn: &mut qail_pg::PooledConnection, ctx: &qail_core::rls::RlsContext) {
    let cmd = Qail::get("orders").columns(["id"]);
    let _ = conn.fetch_all_uncached(&cmd.with_rls_policy(ctx)).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(
        usages[0].has_rls,
        "a late with_rls_policy on the bound query variable must satisfy the audit"
    );
}

#[test]
fn test_rls_detection_late_rls_on_bound_query_var() {
    let content = r#"
async fn demo(conn: &mut qail_pg::PooledConnection, ctx: &qail_core::rls::RlsContext) {
    let cmd = Qail::get("orders")
        .columns(["id"])
        .limit(1);

    let _ = conn.fetch_all_uncached(&cmd.rls(ctx)).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(
        usages[0].has_rls,
        "execution-site cmd.rls(...) should mark the bound query as RLS-scoped"
    );
}

#[test]
fn test_rls_detection_helper_param_with_rls_on_inline_qail_arg() {
    let content = r#"
async fn exec_with_rls(
    cmd: Qail,
    conn: &mut qail_pg::PooledConnection,
    ctx: &qail_core::rls::RlsContext,
) {
    let _ = conn.fetch_all_uncached(&cmd.with_rls(ctx)).await;
}

async fn demo(
    conn: &mut qail_pg::PooledConnection,
    ctx: &qail_core::rls::RlsContext,
) {
    let _ = exec_with_rls(Qail::get("orders").columns(["id"]).limit(1), conn, ctx).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(
        usages[0].has_rls,
        "passing a Qail chain into a helper that applies cmd.with_rls(...) should count as RLS-scoped"
    );
}

#[test]
fn test_rls_detection_helper_param_with_rls_on_bound_query_var() {
    let content = r#"
async fn exec_with_rls(
    cmd: Qail,
    conn: &mut qail_pg::PooledConnection,
    ctx: &qail_core::rls::RlsContext,
) {
    let _ = conn.fetch_all_uncached(&cmd.with_rls(ctx)).await;
}

async fn scoped(
    conn: &mut qail_pg::PooledConnection,
    ctx: &qail_core::rls::RlsContext,
) {
    let cmd = Qail::get("orders").columns(["id"]).limit(1);
    let _ = exec_with_rls(cmd, conn, ctx).await;
}

async fn unscoped(conn: &mut qail_pg::PooledConnection) {
    let cmd = Qail::get("orders").columns(["id"]).limit(1);
    let _ = consume(cmd).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 2);
    assert!(usages[0].has_rls);
    assert!(
        !usages[1].has_rls,
        "helper-param RLS detection must stay scoped to the call that passes the query into the RLS helper"
    );
}

#[test]
fn test_extract_typed_table_arg() {
    assert_eq!(
        extract_typed_table_arg("users::table)"),
        Some("users".to_string())
    );
    assert_eq!(
        extract_typed_table_arg("users::Users)"),
        Some("users".to_string())
    );
    assert_eq!(
        extract_typed_table_arg("schema::users::table)"),
        Some("users".to_string())
    );
    assert_eq!(
        extract_typed_table_arg("schema::Orders)"),
        Some("orders".to_string())
    );
    assert_eq!(
        extract_typed_table_arg("r#type::table)"),
        Some("type".to_string())
    );
    assert_eq!(
        extract_typed_table_arg("schema::r#type::table)"),
        Some("type".to_string())
    );
    assert_eq!(
        extract_typed_table_arg("Orders)"),
        Some("orders".to_string())
    );
    assert_eq!(extract_typed_table_arg(""), None);
}

#[test]
fn test_sql_migration_ignores_non_ddl_alter_table_mentions() {
    let mut schema = Schema::default();
    schema.tables.insert(
        "users".to_string(),
        TableSchema {
            name: "users".to_string(),
            columns: std::collections::HashMap::new(),
            policies: std::collections::HashMap::new(),
            foreign_keys: vec![],
            rls_enabled: false,
            owner_column: None,
        },
    );

    let sql = r#"
SELECT 'ALTER TABLE users ADD COLUMN injected TEXT' AS note;
-- ALTER TABLE users ADD COLUMN skipped TEXT;
/* ALTER TABLE users ADD COLUMN skipped2 TEXT; */
"#;
    let changes = schema.parse_sql_migration(sql);
    assert_eq!(changes, 0);
    assert!(!schema.table("users").unwrap().has_column("injected"));
}

#[test]
fn test_super_admin_audit_warns_without_explicit_tenant_scope() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
}
"#,
    )
    .unwrap();

    let source = r#"
fn demo() {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("orders").columns(["id"]);
}
"#;
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before unix epoch")
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "qail_build_sa_scope_warn_{}_{}",
        std::process::id(),
        unique
    ));
    std::fs::create_dir_all(&root).expect("create temp root");
    let file = root.join("sa_no_scope.rs");
    std::fs::write(&file, source).expect("write source");
    let usages = scan_source_files(root.to_str().expect("utf8 temp path"));
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    let _ = std::fs::remove_file(&file);
    let _ = std::fs::remove_dir_all(&root);

    assert!(diagnostics.iter().any(|d| {
        matches!(d.kind, ValidationDiagnosticKind::RlsWarning)
            && d.message.contains("no explicit tenant scope")
    }));
}

#[test]
fn test_super_admin_audit_accepts_tenant_id_is_null_scope() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
}
"#,
    )
    .unwrap();

    let source = r#"
fn demo() {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("orders")
        .columns(["id"])
        .is_null("tenant_id");
}
"#;
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before unix epoch")
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "qail_build_sa_scope_null_{}_{}",
        std::process::id(),
        unique
    ));
    std::fs::create_dir_all(&root).expect("create temp root");
    let file = root.join("sa_is_null_scope.rs");
    std::fs::write(&file, source).expect("write source");
    let usages = scan_source_files(root.to_str().expect("utf8 temp path"));
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    let _ = std::fs::remove_file(&file);
    let _ = std::fs::remove_dir_all(&root);

    assert!(
        !diagnostics
            .iter()
            .any(|d| d.message.contains("no explicit tenant scope"))
    );
}

#[test]
fn test_super_admin_audit_accepts_tenant_id_eq_scope() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
}
"#,
    )
    .unwrap();

    let source = r#"
fn demo() {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("orders")
        .columns(["id"])
        .eq("tenant_id", "00000000-0000-0000-0000-000000000000");
}
"#;
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before unix epoch")
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "qail_build_sa_scope_eq_{}_{}",
        std::process::id(),
        unique
    ));
    std::fs::create_dir_all(&root).expect("create temp root");
    let file = root.join("sa_eq_scope.rs");
    std::fs::write(&file, source).expect("write source");
    let usages = scan_source_files(root.to_str().expect("utf8 temp path"));
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    let _ = std::fs::remove_file(&file);
    let _ = std::fs::remove_dir_all(&root);

    assert!(
        !diagnostics
            .iter()
            .any(|d| d.message.contains("no explicit tenant scope"))
    );
}

#[test]
fn test_super_admin_audit_accepts_typed_tenant_id_eq_scope() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let source = r#"
fn demo(tenant_id: uuid::Uuid) {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::typed(orders::table)
        .typed_eq(orders::tenant_id(), tenant_id)
        .typed_filter(orders::status(), Operator::Eq, "paid");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", source, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        !diagnostics
            .iter()
            .any(|d| d.message.contains("no explicit tenant scope")),
        "typed tenant_id equality should count as explicit tenant scope: {:?}",
        diagnostics
    );
}

#[test]
fn test_super_admin_audit_accepts_const_tenant_id_eq_scope() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
}
"#,
    )
    .unwrap();

    let source = r#"
const TENANT_COL: &str = "tenant_id";

fn demo(tenant_id: uuid::Uuid) {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("orders")
        .columns(["id"])
        .eq(TENANT_COL, tenant_id);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", source, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        !diagnostics
            .iter()
            .any(|d| d.message.contains("no explicit tenant scope")),
        "tenant_id constants should count as explicit tenant scope: {:?}",
        diagnostics
    );
}

#[test]
fn test_super_admin_audit_accepts_filter_tenant_id_eq_scope() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
}
"#,
    )
    .unwrap();

    let source = r#"
fn demo(tenant_id: uuid::Uuid) {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("orders")
        .columns(["id"])
        .filter("tenant_id", Operator::Eq, tenant_id);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", source, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        !diagnostics
            .iter()
            .any(|d| d.message.contains("no explicit tenant scope")),
        "tenant_id filter equality should count as explicit tenant scope: {:?}",
        diagnostics
    );
}

#[test]
fn test_super_admin_audit_accepts_filter_cond_tenant_id_eq_scope() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
}
"#,
    )
    .unwrap();

    let source = r#"
fn demo(tenant_id: uuid::Uuid) {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("orders")
        .columns(["id"])
        .filter_cond(eq("tenant_id", tenant_id));
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", source, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        !diagnostics
            .iter()
            .any(|d| d.message.contains("no explicit tenant scope")),
        "tenant_id filter_cond equality should count as explicit tenant scope: {:?}",
        diagnostics
    );
}

#[test]
fn test_super_admin_audit_accepts_filter_cond_condition_struct_tenant_scope() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
}
"#,
    )
    .unwrap();

    let source = r#"
fn demo(tenant_id: uuid::Uuid) {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("orders")
        .columns(["id"])
        .filter_cond(Condition {
            left: col("tenant_id"),
            op: Operator::Eq,
            value: Value::Expr(Box::new(col("tenant_id"))),
            is_array_unnest: false,
        });
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", source, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        !diagnostics
            .iter()
            .any(|d| d.message.contains("no explicit tenant scope")),
        "tenant_id Condition struct equality should count as explicit tenant scope: {:?}",
        diagnostics
    );
}

#[test]
fn test_super_admin_audit_rejects_computed_condition_struct_tenant_scope() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let source = r#"
fn demo(tenant_id: uuid::Uuid) {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("orders")
        .columns(["id"])
        .filter_cond(Condition {
            left: Expr::Binary {
                left: Box::new(col("tenant_id")),
                op: BinaryOp::Concat,
                right: Box::new(col("status")),
                alias: None,
            },
            op: Operator::Eq,
            value: tenant_id.into(),
            is_array_unnest: false,
        });
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", source, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| {
            matches!(d.kind, ValidationDiagnosticKind::RlsWarning)
                && d.message.contains("no explicit tenant scope")
        }),
        "computed tenant_id expressions must not count as explicit tenant scope: {:?}",
        diagnostics
    );
}

#[test]
fn test_super_admin_audit_rejects_function_condition_struct_tenant_scope() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let source = r#"
fn demo(tenant_id: uuid::Uuid) {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("orders")
        .columns(["id"])
        .filter_cond(Condition {
            left: Expr::FunctionCall {
                name: "lower".to_string(),
                args: vec![col("tenant_id")],
                alias: None,
            },
            op: Operator::Eq,
            value: tenant_id.into(),
            is_array_unnest: false,
        });
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", source, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| {
            matches!(d.kind, ValidationDiagnosticKind::RlsWarning)
                && d.message.contains("no explicit tenant scope")
        }),
        "computed tenant_id function expressions must not count as explicit tenant scope: {:?}",
        diagnostics
    );
}

#[test]
fn test_super_admin_audit_accepts_fully_qualified_operator_scope() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let source = r#"
fn demo(tenant_id: uuid::Uuid) {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _string_q = Qail::get("orders")
        .columns(["id"])
        .filter("tenant_id", qail_core::ast::Operator::Eq, tenant_id);
    let _typed_q = Qail::typed(orders::table)
        .typed_filter(orders::tenant_id(), qail_core::ast::Operator::Eq, tenant_id)
        .typed_filter(orders::status(), qail_core::ast::Operator::Eq, "paid");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", source, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert_eq!(usages.len(), 2);
    assert!(usages.iter().all(|usage| usage.has_explicit_tenant_scope));
    assert!(
        !diagnostics
            .iter()
            .any(|d| d.message.contains("no explicit tenant scope")),
        "fully qualified tenant filter operators should count as explicit tenant scope: {:?}",
        diagnostics
    );
}

#[test]
fn test_super_admin_audit_warns_when_update_only_sets_tenant_id() {
    let schema = Schema::parse(
        r#"
table orders {
  id UUID
  tenant_id UUID
  status TEXT
}
"#,
    )
    .unwrap();

    let source = r#"
fn demo(order_id: uuid::Uuid, tenant_id: uuid::Uuid) {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::set("orders")
        .set_value("tenant_id", tenant_id)
        .set_value("status", "paid")
        .eq("id", order_id);
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", source, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| {
            matches!(d.kind, ValidationDiagnosticKind::RlsWarning)
                && d.message.contains("no explicit tenant scope")
        }),
        "tenant_id update payload must not silence SuperAdmin tenant-scope warning: {:?}",
        diagnostics
    );
}

#[test]
fn test_scan_source_files_uses_semantic_scanner() {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before unix epoch")
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "qail_build_scan_route_{}_{}",
        std::process::id(),
        unique
    ));
    std::fs::create_dir_all(&root).expect("create temp root");
    let file = root.join("demo.rs");
    let source = r#"
fn demo() {
    let _q = Qail::get("users").eq("id", 1);
}
    "#;
    std::fs::write(&file, source).expect("write demo.rs");

    let scanned = scan_source_files(root.to_str().expect("utf8 temp path"));
    let _ = std::fs::remove_file(&file);
    let _ = std::fs::remove_dir_all(&root);

    assert_eq!(scanned.len(), 1, "expected exactly one scanned usage");
    let usage = &scanned[0];
    assert_eq!(usage.file, file.display().to_string());
    assert_eq!(usage.table, "users");
    assert_eq!(usage.action, "GET");
    assert!(usage.columns.iter().any(|c| c == "id"));
    assert!(!usage.has_rls);
    assert!(!usage.is_cte_ref);
    assert!(!usage.file_uses_super_admin);
}

#[test]
fn test_scan_source_text_scans_in_memory_buffer() {
    let source = r#"
fn demo() {
    let _q = Qail::typed(users::table)
        .column("id")
        .with_rls(&ctx);
}
    "#;

    let scanned = scan_source_text("virtual.rs", source);
    assert_eq!(scanned.len(), 1, "expected exactly one scanned usage");

    let usage = &scanned[0];
    assert_eq!(usage.file, "virtual.rs");
    assert_eq!(usage.table, "users");
    assert_eq!(usage.action, "TYPED");
    assert!(usage.columns.iter().any(|c| c == "id"));
    assert!(usage.has_rls);
}

#[test]
fn test_scan_file_ignores_qail_markers_in_comments_and_strings() {
    let content = r#"
fn demo() {
    let _fake = "Qail::get(\"ghost\").column(\"id\")";
    // let _also_fake = Qail::set("ghost");
    /* Qail::del("ghost"); */
    let _q = Qail::get("users").column("id");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(
        usages.len(),
        1,
        "expected only real Qail chain to be scanned"
    );
    assert_eq!(usages[0].table, "users");
    assert_eq!(usages[0].action, "GET");
}

#[test]
fn test_scan_file_sees_queries_after_lifetimes_and_labels() {
    // A `'` opens a char literal only as `'x'` or an escape. Read as one, a
    // lifetime or loop label hid everything up to the next apostrophe, or to
    // the end of the file, and the queries in between were never scanned.
    let cases = [
        (
            "anonymous lifetime, no later apostrophe",
            r#"
fn load(conn: &mut PgConnection<'_>) {
    let _q = Qail::get("users").column("id");
}
"#,
        ),
        (
            "'static, next apostrophe in a later comment",
            r#"
fn table() -> &'static str {
    "users"
}

fn load() {
    let _q = Qail::get("users").column("id");
}

// the caller's own rows
"#,
        ),
        (
            "loop label",
            r#"
fn drain(ids: &[i64]) {
    'outer: for id in ids {
        let _q = Qail::get("users").column("id").eq("id", id);
        break 'outer;
    }
}
"#,
        ),
        (
            "char literal holding a double quote",
            r#"
fn quote() -> char {
    '"'
}

fn load() {
    let _q = Qail::get("users").column("id");
}
"#,
        ),
    ];

    let missed = cases
        .iter()
        .filter(|(_, content)| {
            let mut usages = Vec::new();
            scan_file("test.rs", content, &mut usages);
            !(usages.len() == 1 && usages[0].table == "users")
        })
        .map(|(case, _)| *case)
        .collect::<Vec<_>>();
    assert!(missed.is_empty(), "query not scanned: {missed:?}");
}

#[test]
fn test_source_audits_reach_query_after_lifetime() {
    let schema = Schema::parse(
        r#"
table users rls {
  id UUID primary_key
  tenant_id UUID
  email TEXT
}
"#,
    )
    .unwrap();

    let content = r#"
fn load(conn: &mut PgConnection<'_>) {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("users").column("emial");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);

    assert!(
        diagnostics.iter().any(|d| {
            matches!(d.kind, ValidationDiagnosticKind::SchemaError)
                && d.message.contains("Column 'emial' not found")
        }),
        "column typo after a lifetime must fail validation: {diagnostics:?}"
    );
    assert!(
        diagnostics.iter().any(|d| {
            matches!(d.kind, ValidationDiagnosticKind::RlsWarning)
                && d.message.contains("has no .with_rls()")
        }),
        "unscoped query after a lifetime must get the RLS audit: {diagnostics:?}"
    );
    assert!(
        diagnostics.iter().any(|d| {
            matches!(d.kind, ValidationDiagnosticKind::RlsWarning)
                && d.message.contains("SuperAdminToken::for_system_process()")
        }),
        "SuperAdmin call after a lifetime must get the SuperAdmin audit: {diagnostics:?}"
    );
}

#[test]
fn test_extract_columns_ignores_method_markers_inside_string_literals() {
    let line = r#"Qail::get("orders")
        .column("id")
        .eq("note", ".set_value(\"secret\", 1)")
        .filter("status", true)"#;
    let cols = extract_columns(line);

    assert!(cols.contains(&"id".to_string()));
    assert!(cols.contains(&"status".to_string()));
    assert!(
        !cols.contains(&"secret".to_string()),
        "string content must not be parsed as method call"
    );
}

#[test]
fn test_super_admin_allow_comment_in_block_comment_disables_audit_flag() {
    let content = r#"
/*
 qail:allow(super_admin)
*/
fn demo() {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("orders").column("id");
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);

    assert_eq!(usages.len(), 1);
    assert!(
        !usages[0].file_uses_super_admin,
        "allow marker in comments should disable super-admin file flag"
    );
}

#[test]
fn test_super_admin_file_flag_ignores_markers_inside_literals() {
    let content = r#"
fn demo() {
    let _sa = SuperAdminToken::for_system_process("jobs");
    let _fake_allow = "qail:allow(super_admin)";
    let _fake_call = "SuperAdminToken::for_system_process(\"jobs\")";
    let _q = Qail::get("orders").column("id");
}
"#;

    assert!(
        source_uses_super_admin_without_allow(content),
        "string literals must not suppress the real SuperAdmin file flag"
    );

    let commented_call = r#"
fn demo() {
    // SuperAdminToken::for_system_process("jobs");
    let _q = Qail::get("orders").column("id");
}
"#;

    assert!(
        !source_uses_super_admin_without_allow(commented_call),
        "comment-only SuperAdmin markers must not set the file flag"
    );

    let unrelated_call = r#"
fn demo() {
    let _job = JobToken::for_system_process("jobs");
    let _q = Qail::get("orders").column("id");
}
"#;

    assert!(
        !source_uses_super_admin_without_allow(unrelated_call),
        "only SuperAdminToken::for_system_process(...) should set the file flag"
    );
}

fn rls_audit_usage(table: &str, has_rls: bool, delegated: bool) -> QailUsage {
    QailUsage {
        file: "test.rs".to_string(),
        line: 1,
        column: 1,
        table: table.to_string(),
        is_dynamic_table: false,
        columns: vec!["id".to_string()],
        action: "GET".to_string(),
        related_tables: Vec::new(),
        is_cte_ref: false,
        has_rls,
        rls_policy_delegated: delegated,
        has_explicit_tenant_scope: false,
        file_uses_super_admin: false,
        scope_errors: Vec::new(),
    }
}

#[test]
fn rls_audit_flags_with_rls_that_scopes_nothing() {
    // `rls` table with neither tenant_id nor owner= — with_rls() is a runtime
    // no-op here, so a green build would be a false green.
    let schema = Schema::parse("table listings rls {\n  id UUID\n  seller_id UUID\n}\n").unwrap();
    let diagnostics =
        validate_against_schema_diagnostics(&schema, &[rls_audit_usage("listings", true, false)]);
    assert!(
        diagnostics
            .iter()
            .any(|d| d.message.contains("scopes NOTHING")),
        "{diagnostics:?}"
    );
}

#[test]
fn rls_audit_owner_declaration_satisfies_with_rls() {
    let schema =
        Schema::parse("table listings {\n  id UUID\n  seller_id UUID\n  owner seller_id\n}\n")
            .unwrap();
    assert!(
        schema.is_rls_table("listings"),
        "owner= must mark the table RLS"
    );
    let diagnostics =
        validate_against_schema_diagnostics(&schema, &[rls_audit_usage("listings", true, false)]);
    assert!(
        !diagnostics.iter().any(|d| d.message.contains("RLS AUDIT")),
        "{diagnostics:?}"
    );
    // ...and a bare query on it still warns.
    let diagnostics =
        validate_against_schema_diagnostics(&schema, &[rls_audit_usage("listings", false, false)]);
    assert!(
        diagnostics
            .iter()
            .any(|d| d.message.contains("has no .with_rls()")),
        "{diagnostics:?}"
    );
}

#[test]
fn rls_audit_policy_delegation_is_exempt_from_scopes_nothing() {
    let schema = Schema::parse("table listings rls {\n  id UUID\n  seller_id UUID\n}\n").unwrap();
    let diagnostics =
        validate_against_schema_diagnostics(&schema, &[rls_audit_usage("listings", true, true)]);
    assert!(
        !diagnostics
            .iter()
            .any(|d| d.message.contains("scopes NOTHING")),
        "{diagnostics:?}"
    );
}

#[test]
fn schema_owner_option_requires_declared_column() {
    let err = Schema::parse("table listings {\n  id UUID\n  owner seller_id\n}\n")
        .expect_err("owner column must exist");
    assert!(err.contains("Owner column 'seller_id'"), "{err}");
    let err =
        Schema::parse("table listings {\n  id UUID\n  a UUID\n  b UUID\n  owner a\n  owner b\n}\n")
            .expect_err("duplicate owner");
    assert!(err.contains("Duplicate owner declaration"), "{err}");
}

#[test]
fn schema_accepts_composite_foreign_key_from_pull_output() {
    let source = r#"
table invoices {
  id uuid primary_key
  book_tenant_id uuid not_null
  operator_tenant_id uuid not_null
}

table components {
  id uuid primary_key
  invoice_id uuid not_null references invoices(id)
  book_tenant_id uuid not_null
  operator_tenant_id uuid not_null
  foreign_key (invoice_id, book_tenant_id, operator_tenant_id) references invoices(id, book_tenant_id, operator_tenant_id) name components_owner_fk on_delete cascade deferrable
}
"#;
    // Round-trip through the serializer `qail pull` uses, not a hand-written copy.
    let migrate_schema = crate::migrate::parse_qail(source).expect("migrate parser");
    let pulled = crate::migrate::to_qail_string(&migrate_schema);
    assert!(pulled.contains("  foreign_key ("), "{pulled}");

    let schema = Schema::parse(&pulled).expect("build parser accepts pull output");
    let components = schema.table("components").expect("components table");
    assert_eq!(components.columns.len(), 4);
    assert_eq!(components.foreign_keys.len(), 1);
    assert_eq!(components.foreign_keys[0].column, "invoice_id");
}

#[test]
fn schema_composite_foreign_key_may_precede_its_columns() {
    Schema::parse(
        "table child {\n  foreign_key (a, b) references parent(a, b)\n  a UUID\n  b UUID\n}\n",
    )
    .expect("columns declared after the foreign_key line");
}

#[test]
fn schema_composite_foreign_key_fails_closed() {
    let err = Schema::parse(
        "table child {\n  a UUID\n  foreign_key (a, missing) references parent(a, b)\n}\n",
    )
    .expect_err("undeclared local column");
    assert!(
        err.contains("foreign_key column 'missing' is not declared in table 'child'"),
        "{err}"
    );

    let err = Schema::parse(
        "table child {\n  a UUID\n  b UUID\n  foreign_key (a, b) references parent(a)\n}\n",
    )
    .expect_err("column count mismatch");
    assert!(err.contains("column counts must match"), "{err}");
    assert!(err.contains("in table 'child'"), "{err}");

    let err = Schema::parse("table child {\n  a UUID\n  foreign_key (a) parent(a)\n}\n")
        .expect_err("missing references keyword");
    assert!(err.contains("missing 'references'"), "{err}");

    let err = Schema::parse(
        "table child {\n  a UUID\n  foreign_key (a) references parent(a) on_delete explode\n}\n",
    )
    .expect_err("unknown trailing option");
    assert!(err.contains("in table 'child'"), "{err}");
}

#[test]
fn rls_policy_delegation_recognised_in_chain_late_and_helper_forms() {
    let content = r#"
async fn execute_with_policy(cmd: Qail, conn: &mut qail_pg::PooledConnection, ctx: &RlsContext) {
    let _ = conn.fetch_all_uncached(&cmd.with_rls_policy(ctx)).await;
}

async fn chain(conn: &mut qail_pg::PooledConnection, ctx: &RlsContext) {
    let _ = conn.fetch_all_uncached(&Qail::get("harbors").with_rls_policy(ctx)).await;
}

async fn late(conn: &mut qail_pg::PooledConnection, ctx: &RlsContext) {
    let cmd = Qail::get("harbors").columns(["id"]);
    let _ = conn.fetch_all(&cmd.with_rls_policy(ctx)).await;
}

async fn helper(conn: &mut qail_pg::PooledConnection, ctx: &RlsContext) {
    let cmd = Qail::get("harbors").columns(["id"]);
    execute_with_policy(cmd, conn, ctx).await;
}

async fn plain(conn: &mut qail_pg::PooledConnection, ctx: &RlsContext) {
    let _ = conn.fetch_all_uncached(&Qail::get("harbors").with_rls(ctx)).await;
}
"#;
    let mut usages = Vec::new();
    scan_file("test.rs", content, &mut usages);
    assert_eq!(usages.len(), 4, "{usages:#?}");
    assert!(
        usages[0].has_rls && usages[0].rls_policy_delegated,
        "chain form"
    );
    assert!(
        usages[1].has_rls && usages[1].rls_policy_delegated,
        "late form"
    );
    assert!(
        usages[2].has_rls && usages[2].rls_policy_delegated,
        "helper form"
    );
    assert!(
        usages[3].has_rls && !usages[3].rls_policy_delegated,
        "plain with_rls is NOT delegation"
    );

    // And the validator honours all three: no "scopes NOTHING" for delegated forms.
    let schema = Schema::parse("table harbors rls {\n  id UUID\n}\n").unwrap();
    let diagnostics = validate_against_schema_diagnostics(&schema, &usages);
    let nothing: Vec<_> = diagnostics
        .iter()
        .filter(|d| d.message.contains("scopes NOTHING"))
        .collect();
    assert_eq!(nothing.len(), 1, "{diagnostics:?}");
    assert!(nothing[0].message.contains("Qail::get(\"harbors\")"));
}

#[test]
fn migrate_parser_accepts_owner_attribute_and_rejects_header_options() {
    use crate::migrate::parse_qail;
    let schema = parse_qail(
        "table listings {\n  id UUID primary_key\n  seller_id UUID\n  owner seller_id\n}\n",
    )
    .expect("owner attribute parses");
    assert_eq!(
        schema.tables["listings"].owner_column.as_deref(),
        Some("seller_id")
    );

    let err = parse_qail("table listings owner=seller_id {\n  id UUID primary_key\n}\n")
        .expect_err("header options must not be swallowed into the table name");
    assert!(err.contains("Invalid table header"), "{err}");

    let err = parse_qail("table listings {\n  id UUID primary_key\n  owner seller_id\n}\n")
        .expect_err("owner must reference a declared column");
    assert!(err.contains("Owner column 'seller_id'"), "{err}");
}

#[test]
fn load_scope_registries_populates_both_registries_from_migrate_schema() {
    use crate::migrate::parse_qail;
    let schema = parse_qail(
        "table _reg_t_orders {\n  id UUID primary_key\n  tenant_id UUID\n}\n\
         table _reg_o_listings {\n  id UUID primary_key\n  seller_id UUID\n  owner seller_id\n}\n\
         table _reg_both_notes {\n  id UUID primary_key\n  tenant_id UUID\n  user_id UUID\n  owner user_id\n}\n\
         table _reg_none_ref {\n  id UUID primary_key\n}\n",
    )
    .unwrap();
    let counts = crate::rls::init_scope_registries(&schema).expect("not sealed PolicyOnly");
    assert_eq!(counts.tenant, 2);
    assert_eq!(counts.owner, 2);
    assert_eq!(
        crate::rls::tenant::try_lookup_tenant_column("_reg_t_orders"),
        Ok(Some("tenant_id".to_string()))
    );
    assert_eq!(
        crate::rls::owner::try_lookup_owner_column("_reg_o_listings"),
        Ok(Some("seller_id".to_string()))
    );
    assert_eq!(
        crate::rls::owner::try_lookup_owner_column("_reg_both_notes"),
        Ok(Some("user_id".to_string()))
    );
    assert_eq!(
        crate::rls::tenant::try_lookup_tenant_column("_reg_none_ref"),
        Ok(None)
    );
    assert_eq!(
        crate::rls::owner::try_lookup_owner_column("_reg_none_ref"),
        Ok(None)
    );
}

#[test]
fn build_schema_overlay_merge_carries_owner_column() {
    let mut base = Schema::parse("table listings {\n  id UUID\n  seller_id UUID\n}\n").unwrap();
    assert!(base.tables["listings"].owner_column.is_none());
    let overlay = "table listings {\n  id UUID\n  seller_id UUID\n  owner seller_id\n}\n";
    base.parse_qail_migration(overlay).expect("overlay merges");
    assert_eq!(
        base.tables["listings"].owner_column.as_deref(),
        Some("seller_id")
    );
    assert!(base.tables["listings"].rls_enabled);
}

// ── GROUP BY / DISTINCT ON qualifier-scope validation ────────────────────
// Regression for the 2026-08-25 rotation Deploy-A incident: a query grouping
// by "conn.id" (and by a real table never joined in that query) compiled,
// passed schema validation, and failed only at runtime.

fn scope_check_scan(source: &str, tag: &str) -> Vec<QailUsage> {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before unix epoch")
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "qail_build_scope_{}_{}_{}",
        tag,
        std::process::id(),
        unique
    ));
    std::fs::create_dir_all(&root).expect("create temp root");
    let file = root.join("scope_case.rs");
    std::fs::write(&file, source).expect("write source");
    let usages = scan_source_files(root.to_str().expect("utf8 temp path"));
    let _ = std::fs::remove_file(&file);
    let _ = std::fs::remove_dir_all(&root);
    usages
}

fn scope_check_schema() -> Schema {
    Schema::parse(
        r#"
table odyssey_pricing_tiers {
  id UUID
  base_amount NUMERIC
  plan_id UUID
}
table odysseys {
  id UUID
  tenant_id UUID
}
table vessels {
  id UUID
  tenant_id UUID
}
table odyssey_legs {
  id UUID
  odyssey_id UUID
}
"#,
    )
    .unwrap()
}

#[test]
fn group_by_unjoined_alias_is_a_schema_error() {
    // The incident shape: "conn" is not joined anywhere in this query, and
    // "odyssey_legs" is a REAL schema table that is also not joined — both
    // must fail, including the one that exists in the schema.
    let source = r#"
fn demo() {
    let _q = Qail::get("odyssey_pricing_tiers")
        .column("v.tenant_id")
        .inner_join("odysseys", "odyssey_pricing_tiers.plan_id", "odysseys.id")
        .left_join_as("vessels", "v", "odysseys.id", "v.id")
        .group_by(["v.tenant_id", "conn.id", "odyssey_legs.id"]);
}
"#;
    let usages = scope_check_scan(source, "unjoined");
    assert_eq!(usages.len(), 1, "expected one scanned usage");
    let errors = &usages[0].scope_errors;
    assert!(
        errors.iter().any(|e| e.contains("\"conn.id\"")),
        "unknown alias must fail: {errors:?}"
    );
    assert!(
        errors.iter().any(|e| e.contains("\"odyssey_legs.id\"")),
        "real-but-unjoined table must fail: {errors:?}"
    );
    assert!(
        !errors.iter().any(|e| e.contains("v.tenant_id")),
        "joined alias must pass: {errors:?}"
    );

    let diagnostics = validate_against_schema_diagnostics(&scope_check_schema(), &usages);
    assert!(
        diagnostics.iter().any(|d| {
            matches!(d.kind, ValidationDiagnosticKind::SchemaError) && d.message.contains("conn.id")
        }),
        "scope errors must surface as schema errors: {diagnostics:?}"
    );
}

#[test]
fn group_by_in_scope_qualifiers_pass() {
    // FROM table, inline join alias, left_join_as alias, plain joined table,
    // unqualified columns, and expression-ish entries must all stay clean.
    let source = r#"
fn demo() {
    let _q = Qail::get("odyssey_pricing_tiers")
        .column("id")
        .inner_join("odysseys", "odyssey_pricing_tiers.plan_id", "odysseys.id")
        .inner_join_conds(
            "odyssey_legs ol",
            vec![Condition {
                left: col("ol.odyssey_id"),
                op: Operator::Eq,
                value: Value::Column("odysseys.id".to_string()),
                is_array_unnest: false,
            }],
        )
        .left_join_as("vessels", "v", "odysseys.id", "v.id")
        .group_by([
            "odyssey_pricing_tiers.id",
            "odysseys.tenant_id",
            "ol.id",
            "v.tenant_id",
            "base_amount",
            "metadata->>'kind'",
            "amount::text",
        ]);
}
"#;
    let usages = scope_check_scan(source, "inscope");
    assert_eq!(usages.len(), 1, "expected one scanned usage");
    assert!(
        usages[0].scope_errors.is_empty(),
        "in-scope qualifiers must not error: {:?}",
        usages[0].scope_errors
    );
}

#[test]
fn distinct_on_gets_the_same_scope_check() {
    let source = r#"
fn demo() {
    let _q = Qail::get("odysseys")
        .column("id")
        .distinct_on(["ghost.id"]);
}
"#;
    let usages = scope_check_scan(source, "distinct");
    assert_eq!(usages.len(), 1, "expected one scanned usage");
    assert!(
        usages[0]
            .scope_errors
            .iter()
            .any(|e| e.contains("distinct_on") && e.contains("\"ghost.id\"")),
        "distinct_on must be scope-checked: {:?}",
        usages[0].scope_errors
    );
}

#[test]
fn relation_alias_hides_the_original_table_name() {
    let source = r#"
fn demo() {
    let _q = Qail::get("odysseys")
        .table_alias("o")
        .left_join_as("vessels", "v", "o.id", "v.id")
        .group_by(["o.id", "v.id", "odysseys.id", "vessels.id"]);
}
"#;
    let usages = scope_check_scan(source, "alias_hides_target");
    assert_eq!(usages.len(), 1, "expected one scanned usage");
    let errors = &usages[0].scope_errors;
    assert!(
        !errors
            .iter()
            .any(|e| e.contains("\"o.id\"") || e.contains("\"v.id\"")),
        "declared aliases must stay valid: {errors:?}"
    );
    assert!(
        errors.iter().any(|e| e.contains("\"odysseys.id\"")),
        "FROM alias must hide the original table name: {errors:?}"
    );
    assert!(
        errors.iter().any(|e| e.contains("\"vessels.id\"")),
        "JOIN alias must hide the original table name: {errors:?}"
    );
}

#[test]
fn visible_but_unjoined_cte_is_not_in_relation_scope() {
    let source = r#"
fn demo() {
    let cte = Qail::get("odysseys").column("id").to_cte("candidate");
    let _q = Qail::get("odyssey_pricing_tiers")
        .with_cte(cte)
        .column("id")
        .group_by(["candidate.id"]);
}
"#;
    let usages = scope_check_scan(source, "unjoined_cte");
    let usage = usages
        .iter()
        .find(|usage| usage.table == "odyssey_pricing_tiers")
        .expect("outer query usage");
    assert!(
        usage
            .scope_errors
            .iter()
            .any(|e| e.contains("\"candidate.id\"")),
        "a merely visible CTE is not a FROM/JOIN relation: {:?}",
        usage.scope_errors
    );
}

fn migrations_dir_scratch(label: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let root = std::env::temp_dir().join(format!(
        "qail-migrations-dir-{label}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).expect("scratch dir");
    root
}

#[test]
fn migrations_dir_stays_migrations_without_a_declaring_config() {
    let root = migrations_dir_scratch("none");
    let krate = root.join("crate");
    std::fs::create_dir_all(&krate).expect("crate dir");
    // A config that declares nothing is not a declaration.
    std::fs::write(krate.join("qail.toml"), "[project]\nname = \"x\"\n").expect("write config");

    assert_eq!(resolve_migrations_dir_from(&krate), "migrations");

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn migrations_dir_follows_the_nearest_declaring_config() {
    let root = migrations_dir_scratch("declared");
    let krate = root.join("workspace").join("crate");
    std::fs::create_dir_all(&krate).expect("crate dir");
    // The ancestor declares; the crate's own config does not, and must not mask it.
    std::fs::write(
        root.join("workspace").join("qail.toml"),
        "[project]\nname = \"x\"\nmigrations_dir = \"db/deltas\"\n\n[postgres]\nurl = \"${DATABASE_URL}\"\n",
    )
    .expect("write workspace config");
    std::fs::write(krate.join("qail.toml"), "[project]\nname = \"x\"\n")
        .expect("write crate config");

    let resolved = resolve_migrations_dir_from(&krate);
    assert_eq!(
        std::path::Path::new(&resolved),
        root.join("workspace").join("db").join("deltas"),
        "resolved against the declaring file's directory: {resolved}"
    );

    // A malformed value is reported, not silently treated as a declaration.
    std::fs::write(krate.join("qail.toml"), "[project]\nmigrations_dir = 7\n")
        .expect("write bad config");
    let resolved = resolve_migrations_dir_from(&krate);
    assert_eq!(
        std::path::Path::new(&resolved),
        root.join("workspace").join("db").join("deltas"),
        "a bad nearer value falls through to the ancestor: {resolved}"
    );

    let _ = std::fs::remove_dir_all(&root);
}

// ── Replaying the migrations directory over the pulled schema ────────────

/// Merge `files` (path under the migrations directory, content) into `pulled`.
fn merge_files(
    label: &str,
    pulled: &str,
    files: &[(&str, &str)],
) -> (Schema, Result<usize, String>) {
    let root = migrations_dir_scratch(label);
    for (path, content) in files {
        let file = root.join(path);
        std::fs::create_dir_all(file.parent().expect("parent")).expect("migration dir");
        std::fs::write(&file, content).expect("write migration");
    }
    let mut schema = Schema::parse(pulled).expect("pulled schema parses");
    let merged = schema.merge_migrations(root.to_str().expect("utf8 temp path"));
    let _ = std::fs::remove_dir_all(&root);
    (schema, merged)
}

const PULLED_USERS: &str = "table users {\n  id UUID\n  name TEXT\n}\n";

#[test]
fn merge_removes_a_table_a_later_migration_drops() {
    for drop in [
        "drop table operators confirm",
        "drop operators confirm",
        "drop table if exists operators",
    ] {
        let (schema, merged) = merge_files(
            "drop-table",
            PULLED_USERS,
            &[
                ("001_init/up.qail", "table operators {\n  id UUID\n}\n"),
                ("002_drop/expand.qail", drop),
            ],
        );
        merged.expect("merges");
        assert!(!schema.has_table("operators"), "{drop}");
        assert!(schema.has_table("users"));
    }
}

#[test]
fn merge_applies_pending_column_drops_and_renames() {
    for (hint, gone, kept) in [
        ("drop column users.name", "name", "id"),
        ("drop users.name confirm", "name", "id"),
        ("rename users.name -> users.full_name", "name", "full_name"),
        // `alter` lines make the migrator read the file in segments.
        (
            "alter users add full_name:text\n\ndrop column users.name\n",
            "name",
            "full_name",
        ),
    ] {
        let (schema, merged) = merge_files(
            "drop-column",
            PULLED_USERS,
            &[("001_x/contract.qail", hint)],
        );
        merged.expect("merges");
        let users = schema.table("users").expect("users stays");
        assert!(!users.has_column(gone), "{hint}: '{gone}' must be gone");
        assert!(users.has_column(kept), "{hint}: '{kept}' must exist");
    }
}

#[test]
fn merge_rename_already_in_the_pull_keeps_the_pulled_column() {
    let (schema, merged) = merge_files(
        "rename-applied",
        "table users {\n  id UUID\n  full_name VARCHAR(80)\n}\n",
        &[
            (
                "001_init/up.qail",
                "table users {\n  id UUID\n  name TEXT\n}\n",
            ),
            (
                "002_rename/expand.qail",
                "rename users.name -> users.full_name",
            ),
        ],
    );
    merged.expect("merges");
    let users = schema.table("users").expect("users");
    assert!(!users.has_column("name"));
    assert_eq!(
        users.column_type("full_name"),
        Some(&ColumnType::Varchar(Some(80)))
    );
}

#[test]
fn merge_keeps_a_view_dropped_and_declared_in_one_file() {
    let (schema, merged) = merge_files(
        "view",
        "table users {\n  id UUID\n}\nview v_users $$\n  SELECT id FROM users\n$$\nview v_gone $$\n  SELECT id FROM users\n$$\n",
        &[(
            "001_view/expand.qail",
            "view v_users $$\n  SELECT id FROM users WHERE id IS NOT NULL\n$$\n\ndrop view v_users confirm\ndrop view v_gone confirm\n",
        )],
    );
    merged.expect("merges");
    assert!(schema.has_table("v_users"));
    assert!(!schema.has_table("v_gone"));
}

#[test]
fn merge_reads_no_drop_inside_a_function_body() {
    let (schema, merged) = merge_files(
        "function-body",
        PULLED_USERS,
        &[(
            "001_fn/expand.qail",
            "function sweep() returns void language plpgsql $$\nBEGIN\ndrop table users;\nEND;\n$$\n",
        )],
    );
    merged.expect("merges");
    assert!(schema.has_table("users"));
}

#[test]
fn merge_never_applies_rollback_files() {
    let (schema, merged) = merge_files(
        "down",
        "table users {\n  id UUID\n  name TEXT\n  phone TEXT\n}\n",
        &[
            ("001_users.up.qail", PULLED_USERS),
            ("001_users.down.qail", "drop table users\n"),
            ("002_phone.down.sql", "ALTER TABLE users DROP COLUMN phone;"),
        ],
    );
    merged.expect("merges");
    let users = schema.table("users").expect("users stays");
    assert!(users.has_column("phone"));
}

#[test]
fn merge_keeps_the_pulled_type_and_carries_on() {
    for restated in [
        "table users {\n  id UUID\n  name TEXT[]\n}\n",
        "alter users add name:_text",
    ] {
        let (schema, merged) = merge_files(
            "pulled-type",
            PULLED_USERS,
            &[
                ("001_users/up.qail", restated),
                ("002_phone/expand.qail", "alter users add phone:text"),
            ],
        );
        merged.expect("an applied migration cannot stop the merge");
        let users = schema.table("users").expect("users");
        assert_eq!(users.column_type("name"), Some(&ColumnType::Text));
        assert!(
            users.has_column("phone"),
            "{restated}: later migration lost"
        );
    }
}

#[test]
fn merge_rejects_two_migrations_that_disagree_on_a_type() {
    let (_, merged) = merge_files(
        "disagree",
        PULLED_USERS,
        &[
            ("001_phone/expand.qail", "alter users add phone:text"),
            ("002_phone/expand.qail", "alter users add phone:uuid"),
        ],
    );
    let err = merged.expect_err("neither type is known to be live");
    assert!(
        err.contains("conflicting column type for 'users.phone'"),
        "{err}"
    );
}

#[test]
fn merge_takes_the_type_of_a_column_dropped_and_added_again() {
    let (schema, merged) = merge_files(
        "readd",
        PULLED_USERS,
        &[
            ("001_drop/contract.qail", "drop column users.name"),
            ("002_add/expand.qail", "alter users add name:uuid"),
        ],
    );
    merged.expect("merges");
    assert_eq!(
        schema.table("users").expect("users").column_type("name"),
        Some(&ColumnType::Uuid)
    );
}

#[test]
fn merge_starts_after_the_contract_baseline() {
    let (schema, merged) = merge_files(
        "baseline",
        PULLED_USERS,
        &[
            ("001_init/up.qail", "table charters {\n  id UUID\n}\n"),
            (
                "002_contract_baseline/expand.qail",
                "comment on _qail_migrations \"baseline\"",
            ),
            ("003_phone/expand.qail", "alter users add phone:text"),
        ],
    );
    merged.expect("merges");
    assert!(
        !schema.has_table("charters"),
        "a migration before the baseline is history, as in `qail migrate apply`"
    );
    assert!(schema.table("users").expect("users").has_column("phone"));
}

#[test]
fn merge_reads_the_catalog_name_of_an_array_type() {
    let (schema, merged) = merge_files(
        "array",
        PULLED_USERS,
        &[(
            "001_x/expand.qail",
            "alter users add languages:_text:default='{}'",
        )],
    );
    merged.expect("merges");
    assert_eq!(
        schema
            .table("users")
            .expect("users")
            .column_type("languages"),
        Some(&ColumnType::Array(Box::new(ColumnType::Text)))
    );
}

#[test]
fn merge_rejects_a_drop_it_cannot_read() {
    for hint in [
        "drop table bad-name confirm",
        "rename users.name -> people.name",
    ] {
        let (_, merged) = merge_files("bad-drop", PULLED_USERS, &[("001_x/contract.qail", hint)]);
        merged.expect_err(hint);
    }
}

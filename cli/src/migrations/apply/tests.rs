//! Apply module tests.

#[cfg(test)]
mod suite {
    use super::super::backfill::{
        enforce_contract_safety, parse_backfill_spec, split_schema_table,
    };
    use super::super::codegen::{
        commands_to_sql, parse_qail_to_commands_strict, parse_qail_to_sql,
    };
    use super::super::discovery::{
        detect_phase, discover_migrations, normalize_group_key, parse_drop_targets,
    };
    use super::super::types::{
        BackfillTransform, BackfillTransformOp, MigrateDirection, MigrationPhase,
    };
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn test_parse_booking_to_sql() {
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
        let sql = parse_qail_to_sql(input).expect("parse_qail_to_sql should succeed");
        assert!(
            sql.contains("CREATE TABLE IF NOT EXISTS booking_orders"),
            "SQL should contain CREATE TABLE"
        );
        assert!(
            sql.contains("ALTER TABLE booking_orders ENABLE ROW LEVEL SECURITY"),
            "SQL should enable RLS"
        );
        assert!(
            sql.contains("ALTER TABLE booking_orders FORCE ROW LEVEL SECURITY"),
            "SQL should force RLS"
        );
        assert!(
            sql.contains("CREATE INDEX IF NOT EXISTS idx_booking_orders_operator"),
            "SQL should create indexes"
        );
        assert!(
            sql.contains("CREATE INDEX IF NOT EXISTS idx_booking_orders_status"),
            "SQL should create status index"
        );
        assert!(
            sql.contains("CREATE INDEX IF NOT EXISTS idx_booking_orders_user"),
            "SQL should create user index"
        );
    }

    #[test]
    fn test_parse_paren_based_booking() {
        let input = r#"
table orders (
    id                    uuid primary_key default gen_random_uuid(),
    operator_id           uuid,
    status                varchar not_null default 'Draft',
    total_fare            bigint not_null,
    currency              varchar not_null default 'IDR',
    pax_breakdown         jsonb not_null default '{}',
    contact_info          jsonb not_null default '{}',
    created_at            timestamptz not_null default now(),
    updated_at            timestamptz not_null default now()
) enable_rls

index idx_orders_operator on orders (operator_id)
index idx_orders_status on orders (status)
"#;
        let sql = parse_qail_to_sql(input).expect("paren-based parse should succeed");
        assert!(!sql.contains("( ("), "SQL should not have double parens");
        assert!(
            sql.contains("CREATE TABLE IF NOT EXISTS orders"),
            "SQL should contain CREATE TABLE"
        );
        assert!(
            sql.contains("ALTER TABLE orders ENABLE ROW LEVEL SECURITY"),
            "SQL should enable RLS"
        );
        assert!(
            sql.contains("CREATE INDEX IF NOT EXISTS idx_orders_operator"),
            "SQL should create indexes"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_basic() {
        let input = r#"
table users (
    id uuid primary_key,
    name text not null
) enable_rls

index idx_users_name on users (name)
"#;
        let cmds = parse_qail_to_commands_strict(input).expect("strict compile should succeed");
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::Make)),
            "should include CREATE TABLE"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::Index)),
            "should include CREATE INDEX"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::AlterEnableRls)),
            "should include ENABLE RLS"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::AlterForceRls)),
            "should include FORCE RLS"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_preserves_migrate_schema_rls_once() {
        let input = r#"
table docs {
    id uuid primary_key
    tenant_id uuid not_null

    enable_rls
    force_rls
}
"#;

        let cmds = parse_qail_to_commands_strict(input).expect("strict compile should succeed");
        let enable_count = cmds
            .iter()
            .filter(|c| matches!(c.action, qail_core::ast::Action::AlterEnableRls))
            .count();
        let force_count = cmds
            .iter()
            .filter(|c| matches!(c.action, qail_core::ast::Action::AlterForceRls))
            .count();

        assert_eq!(enable_count, 1, "ENABLE RLS should be emitted once");
        assert_eq!(force_count, 1, "FORCE RLS should be emitted once");
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_explicit_alter_add_column_lines() {
        let input = r#"
alter whatsapp_phone_configs add automation_reply_enabled:boolean:default=true
alter whatsapp_phone_configs add ai_reply_enabled:boolean:default=true
ALTER whatsapp_phone_configs ADD fallback_reply_enabled:boolean:default=false
"#;

        let cmds =
            parse_qail_to_commands_strict(input).expect("explicit alter lines should compile");
        assert_eq!(cmds.len(), 3);
        assert!(
            cmds.iter()
                .all(|cmd| matches!(cmd.action, qail_core::ast::Action::Alter)),
            "all commands should compile to ALTER ADD COLUMN"
        );
        assert!(
            cmds.iter().all(|cmd| cmd.table == "whatsapp_phone_configs"),
            "all alter commands should target whatsapp_phone_configs"
        );

        let first_constraints = match &cmds[0].columns[0] {
            qail_core::ast::Expr::Def {
                name, constraints, ..
            } => {
                assert_eq!(name, "automation_reply_enabled");
                constraints
            }
            other => panic!("expected column definition, got {:?}", other),
        };
        assert!(
            first_constraints
                .iter()
                .any(|constraint| matches!(constraint, qail_core::ast::Constraint::Default(val) if val == "true")),
            "first alter command should preserve DEFAULT true"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_mixed_explicit_alter_and_table_blocks() {
        let input = r#"
-- mixed production-style migration
alter tenants add public_booking_enabled:BOOLEAN:default=true
alter tenants add vendor_confirmation_office_hours:JSONB:default='{}'::jsonb

table booking_operator_offers {
  id UUID primary_key default gen_random_uuid()
  order_id UUID not_null
  expires_at TIMESTAMPTZ not_null
}

index idx_booking_operator_offers_due on booking_operator_offers (expires_at)
"#;

        let cmds = parse_qail_to_commands_strict(input)
            .expect("mixed explicit alter and table block should compile");

        assert!(
            cmds.iter()
                .any(|cmd| matches!(cmd.action, qail_core::ast::Action::Alter)),
            "explicit ALTER ADD COLUMN should compile"
        );
        assert!(
            cmds.iter()
                .any(|cmd| matches!(cmd.action, qail_core::ast::Action::Make)),
            "table block should compile"
        );
        assert!(
            cmds.iter()
                .any(|cmd| matches!(cmd.action, qail_core::ast::Action::Index)),
            "index block should compile"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_explicit_check_constraint_replacement() {
        let input = r#"
alter transfer_bookings drop constraint chk_booking_status
alter transfer_bookings add constraint chk_booking_status check(status IN ('requested', 'confirmed', 'acknowledged'))
"#;

        let cmds =
            parse_qail_to_commands_strict(input).expect("explicit constraint lines should compile");
        assert_eq!(cmds.len(), 2);
        assert!(matches!(
            cmds[0].action,
            qail_core::ast::Action::AlterDropConstraint
        ));
        assert_eq!(cmds[0].channel.as_deref(), Some("chk_booking_status"));
        assert!(matches!(
            cmds[1].action,
            qail_core::ast::Action::AlterAddConstraint
        ));
        assert_eq!(cmds[1].channel.as_deref(), Some("chk_booking_status"));
        assert_eq!(
            cmds[1].payload.as_deref(),
            Some("status IN ('requested', 'confirmed', 'acknowledged')")
        );

        let sql = commands_to_sql(&cmds);
        assert!(
            sql.contains("ALTER TABLE transfer_bookings DROP CONSTRAINT chk_booking_status"),
            "drop constraint SQL should render, got: {sql}"
        );
        assert!(
            sql.contains("ALTER TABLE transfer_bookings ADD CONSTRAINT chk_booking_status CHECK (status IN ('requested', 'confirmed', 'acknowledged'))"),
            "add check constraint SQL should render, got: {sql}"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_allows_quoted_check_delimiters() {
        let input = r#"
alter events add constraint events_kind_check check(kind <> 'semi;inside')
"#;

        let cmds = parse_qail_to_commands_strict(input)
            .expect("quoted delimiter in check expression should compile");

        assert_eq!(cmds.len(), 1);
        assert!(matches!(
            cmds[0].action,
            qail_core::ast::Action::AlterAddConstraint
        ));
        assert_eq!(cmds[0].payload.as_deref(), Some("kind <> 'semi;inside'"));
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_constraint_replacement_with_comment() {
        let input = r#"
alter transfer_bookings drop constraint chk_booking_status
alter transfer_bookings add constraint chk_booking_status check(status IN ('requested', 'confirmed', 'acknowledged', 'assigned', 'dispatched', 'en_route', 'completed', 'cancelled', 'no_show'))
alter transfer_bookings drop constraint chk_booking_type
alter transfer_bookings add constraint chk_booking_type check(booking_type IN ('port_transfer', 'airport', 'point_to_point', 'charter', 'transfer', 'full_day'))

comment on transfer_bookings.status "Lifecycle: requested -> confirmed -> acknowledged/assigned -> dispatched -> en_route -> completed"
"#;

        let cmds = parse_qail_to_commands_strict(input)
            .expect("constraint replacement with trailing comment should compile");
        assert_eq!(cmds.len(), 5);
        assert!(matches!(cmds[4].action, qail_core::ast::Action::CommentOn));

        let sql = commands_to_sql(&cmds);
        assert!(
            sql.contains("ALTER TABLE transfer_bookings ADD CONSTRAINT chk_booking_type CHECK (booking_type IN ('port_transfer', 'airport', 'point_to_point', 'charter', 'transfer', 'full_day'))"),
            "booking type check should render, got: {sql}"
        );
        assert!(
            sql.contains("COMMENT ON COLUMN transfer_bookings.status IS 'Lifecycle: requested -> confirmed -> acknowledged/assigned -> dispatched -> en_route -> completed'"),
            "comment should render, got: {sql}"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_rejects_unsafe_check_constraint_expression() {
        let input = r#"
alter transfer_bookings add constraint chk_booking_status check(status = 'requested'; DROP TABLE users)
"#;

        let err = parse_qail_to_commands_strict(input)
            .expect_err("explicit check constraint must reject statement separators");
        assert!(
            err.to_string()
                .contains("check expression cannot contain NUL, statement separators, or comments"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_mixed_enum_alter_and_partial_index() {
        let input = r#"
enum charter_service_type { fishing_charter, boat_charter, yacht_charter }
alter charters_drasimos add service_type:charter_service_type:nullable
index idx_charters_drasimos_service_type on charters_drasimos (service_type) where (service_type IS NOT NULL)
"#;

        let cmds = parse_qail_to_commands_strict(input)
            .expect("mixed enum/alter/index migration should compile");

        assert_eq!(
            cmds.len(),
            3,
            "expected enum create + alter add column + partial index create"
        );
        assert!(
            matches!(cmds[0].action, qail_core::ast::Action::CreateEnum),
            "first command should create enum type"
        );
        assert!(
            matches!(cmds[1].action, qail_core::ast::Action::Alter),
            "second command should alter table add column"
        );
        assert!(
            matches!(cmds[2].action, qail_core::ast::Action::Index),
            "third command should create index"
        );

        match &cmds[1].columns[0] {
            qail_core::ast::Expr::Def {
                name,
                data_type,
                constraints,
            } => {
                assert_eq!(name, "service_type");
                assert_eq!(data_type, "charter_service_type");
                assert!(
                    constraints
                        .iter()
                        .any(|c| matches!(c, qail_core::ast::Constraint::Nullable)),
                    "alter column should preserve nullable constraint"
                );
            }
            other => panic!("expected alter column definition, got {:?}", other),
        }

        let index_def = cmds[2]
            .index_def
            .as_ref()
            .expect("index command should contain index_def");
        assert_eq!(index_def.name, "idx_charters_drasimos_service_type");
        assert_eq!(
            index_def.where_clause.as_deref(),
            Some("(service_type IS NOT NULL)")
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_advanced_column_constraints() {
        let input = r#"
table users {
    id uuid primary_key
    org_id uuid not_null references orgs(id) on_delete cascade on_update restrict
    age int check(age >= 18)
}

table orgs {
    id uuid primary_key
}
"#;

        let cmds = parse_qail_to_commands_strict(input)
            .expect("advanced constraints should compile in strict mode");
        let create_users = cmds
            .iter()
            .find(|c| matches!(c.action, qail_core::ast::Action::Make) && c.table == "users")
            .expect("expected users create command");

        let user_cols = &create_users.columns;
        let org_id = user_cols
            .iter()
            .find_map(|expr| match expr {
                qail_core::ast::Expr::Def {
                    name, constraints, ..
                } if name == "org_id" => Some(constraints),
                _ => None,
            })
            .expect("org_id column should exist");
        let age = user_cols
            .iter()
            .find_map(|expr| match expr {
                qail_core::ast::Expr::Def {
                    name, constraints, ..
                } if name == "age" => Some(constraints),
                _ => None,
            })
            .expect("age column should exist");

        assert!(
            org_id.iter().any(|c| matches!(
                c,
                qail_core::ast::Constraint::References(target)
                if target.contains("orgs(id)") && target.contains("ON DELETE CASCADE")
            )),
            "foreign key actions should be preserved"
        );
        assert!(
            age.iter()
                .any(|c| matches!(c, qail_core::ast::Constraint::Check(vals) if vals.len() == 1)),
            "check constraint should be preserved"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_composite_foreign_keys() {
        let input = r#"
table schedules {
    route_id text not_null
    schedule_id text not_null
}

unique index idx_schedules_route_schedule on schedules (route_id, schedule_id)

table trips {
    route_id text not_null
    schedule_id text not_null
    foreign_key (route_id, schedule_id) references schedules(route_id, schedule_id) constraint fk_trips_schedule on_delete cascade on_update restrict initially_deferred
}
"#;

        let cmds = parse_qail_to_commands_strict(input)
            .expect("composite foreign keys should compile in strict mode");
        let add_fk = cmds
            .iter()
            .find(|cmd| matches!(cmd.action, qail_core::ast::Action::Alter) && cmd.table == "trips")
            .expect("expected deferred composite FK command");

        assert!(
            add_fk.table_constraints.iter().any(|constraint| matches!(
                constraint,
                qail_core::ast::TableConstraint::ForeignKey {
                    name,
                    columns,
                    ref_table,
                    ref_columns,
                    period: false,
                    on_delete,
                    on_update,
                    deferrable,
                    ..
                } if name.as_deref() == Some("fk_trips_schedule")
                    && columns == &["route_id", "schedule_id"]
                    && ref_table == "schedules"
                    && ref_columns == &["route_id", "schedule_id"]
                    && on_delete.as_deref() == Some("CASCADE")
                    && on_update.as_deref() == Some("RESTRICT")
                    && deferrable.as_deref() == Some("DEFERRABLE INITIALLY DEFERRED")
            )),
            "composite FK options should survive strict CLI compilation"
        );

        let sql = commands_to_sql(&cmds);
        assert!(
            sql.contains("ALTER TABLE trips ADD CONSTRAINT fk_trips_schedule FOREIGN KEY (route_id, schedule_id) REFERENCES schedules(route_id, schedule_id) ON DELETE CASCADE ON UPDATE RESTRICT DEFERRABLE INITIALLY DEFERRED"),
            "composite FK SQL should preserve options, got: {sql}"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_validates_migrate_schema() {
        let input = r#"
table schedules {
    route_id text not_null
    schedule_id text not_null
}

table trips {
    route_id text not_null
    schedule_id text not_null
    foreign_key (route_id, schedule_id) references schedules(route_id, schedule_id)
}
"#;

        let err = parse_qail_to_commands_strict(input)
            .expect_err("strict compile should reject invalid schema references");
        let message = err.to_string();
        assert!(message.contains("Schema validation failed"), "{message}");
        assert!(
            message.contains("matching UNIQUE or PRIMARY KEY"),
            "{message}"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_allows_external_fk_target() {
        let input = r#"
table sessions {
    id uuid primary_key
    user_id uuid not_null references users(id)
}
"#;

        let cmds = parse_qail_to_commands_strict(input)
            .expect("delta schema may reference an existing table outside the file");
        let sql = commands_to_sql(&cmds);
        assert!(
            sql.contains("REFERENCES users(id)"),
            "external FK should be preserved in compiled SQL: {sql}"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_policies() {
        let input = r#"
table users (
    id uuid primary_key,
    tenant_id uuid not null
) enable_rls

policy users_isolation on users
    for all
    using (tenant_id = current_setting('app.current_tenant_id')::uuid)
"#;

        let cmds = parse_qail_to_commands_strict(input).expect("policies should compile");
        let policy_cmd = cmds
            .iter()
            .find(|c| matches!(c.action, qail_core::ast::Action::CreatePolicy))
            .expect("expected CREATE POLICY command");
        let policy = policy_cmd
            .policy_def
            .as_ref()
            .expect("policy_def should be present");
        assert_eq!(policy.name, "users_isolation");
        assert_eq!(policy.table, "users");
        assert_eq!(policy.target, qail_core::migrate::policy::PolicyTarget::All);
    }

    #[test]
    fn test_parse_qail_to_commands_strict_rejects_resources_with_guidance() {
        let input = r#"
bucket avatars {
  provider s3
  region "ap-southeast-1"
}
"#;

        let err =
            parse_qail_to_commands_strict(input).expect_err("resources must be rejected in apply");
        let msg = err.to_string();
        assert!(
            msg.contains("infrastructure resources"),
            "error should mention infra resources, got: {}",
            msg
        );
        assert!(
            msg.contains("bucket avatars"),
            "error should include resource identity, got: {}",
            msg
        );
        assert!(
            msg.contains("database-only"),
            "error should include migration guidance, got: {}",
            msg
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_drop_hints() {
        let input = r#"
drop index idx_qail_queue_ref
drop index idx_qail_queue_poll
drop table _qail_queue
"#;

        let cmds = parse_qail_to_commands_strict(input).expect("drop hints should compile");
        assert_eq!(cmds.len(), 3);
        assert!(matches!(cmds[0].action, qail_core::ast::Action::DropIndex));
        assert_eq!(cmds[0].table, "idx_qail_queue_ref");
        assert!(matches!(cmds[1].action, qail_core::ast::Action::DropIndex));
        assert_eq!(cmds[1].table, "idx_qail_queue_poll");
        assert!(matches!(cmds[2].action, qail_core::ast::Action::Drop));
        assert_eq!(cmds[2].table, "_qail_queue");
    }

    #[test]
    fn adjacent_index_lines_keep_their_own_uniqueness() {
        let input = "\
index idx_t_a on t (a)
unique index uq_t_b on t (b)
unique index uq_t_c on t (c)
index idx_t_d on t (d)
";
        let cmds = parse_qail_to_commands_strict(input).expect("index lines should compile");
        let read: Vec<(&str, bool)> = cmds
            .iter()
            .map(|cmd| {
                let index = cmd.index_def.as_deref().expect("index command");
                (index.name.as_str(), index.unique)
            })
            .collect();
        assert_eq!(
            read,
            [
                ("idx_t_a", false),
                ("uq_t_b", true),
                ("uq_t_c", true),
                ("idx_t_d", false),
            ]
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_normalizes_drop_if_exists_hints() {
        let input = r#"
drop index if exists idx_qail_queue_ref
drop table if exists _qail_queue
"#;

        let cmds =
            parse_qail_to_commands_strict(input).expect("drop if exists hints should compile");
        assert_eq!(cmds.len(), 2);
        assert!(matches!(cmds[0].action, qail_core::ast::Action::DropIndex));
        assert_eq!(cmds[0].table, "idx_qail_queue_ref");
        assert!(matches!(cmds[1].action, qail_core::ast::Action::Drop));
        assert_eq!(cmds[1].table, "_qail_queue");
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_rename_hints() {
        let input = "rename users.old_name -> users.new_name";
        let cmds = parse_qail_to_commands_strict(input).expect("rename hints should compile");
        assert_eq!(cmds.len(), 1);
        assert!(matches!(cmds[0].action, qail_core::ast::Action::Mod));
        assert_eq!(cmds[0].table, "users");
        assert!(
            cmds[0].columns.iter().any(
                |c| matches!(c, qail_core::ast::Expr::Named(n) if n == "old_name -> new_name")
            ),
            "rename command should encode 'old_name -> new_name'"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_rejects_cross_table_rename_hints() {
        let input = "rename users.name -> profiles.name";
        let err = parse_qail_to_commands_strict(input).expect_err("cross-table rename must fail");
        let msg = err.to_string();
        assert!(
            msg.contains("same-table"),
            "error should mention same-table constraint, got: {}",
            msg
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_rejects_trigger_function_args() {
        let input = r#"
table inv {
  id int primary_key
}
trigger t_closure on inv after update execute capture('closure')
"#;
        let err = parse_qail_to_commands_strict(input)
            .expect_err("trigger arguments must not be dropped")
            .to_string();
        assert!(
            err.contains("does not support trigger function arguments yet (trigger 't_closure')"),
            "{err}"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_schema_objects() {
        let input = r#"
extension "uuid-ossp"
enum status { active, inactive }
sequence order_seq { start 1000 increment 1 }

table users {
  id uuid primary_key
  tenant_id uuid not_null
  status status not_null
}

view active_users $$ SELECT id FROM users WHERE status = 'active' $$
function set_updated_at() returns trigger language plpgsql $$ BEGIN RETURN NEW; END; $$
trigger trg_users_updated on users before update execute set_updated_at
policy users_isolation on users for select
  using $$ tenant_id = current_setting('app.current_tenant_id')::uuid $$
grant select on users to app_role
revoke insert on users from app_role
comment on users "User accounts"
"#;

        let cmds =
            parse_qail_to_commands_strict(input).expect("schema objects should compile strictly");

        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::CreateExtension)),
            "should include CREATE EXTENSION"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::CreateEnum)),
            "should include CREATE ENUM"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::CreateSequence)),
            "should include CREATE SEQUENCE"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::CreateView)),
            "should include CREATE VIEW"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::CreateFunction)),
            "should include CREATE FUNCTION"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::CreateTrigger)),
            "should include CREATE TRIGGER"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::CreatePolicy)),
            "should include CREATE POLICY"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::CommentOn)),
            "should include COMMENT ON"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::Grant)),
            "should include GRANT"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c.action, qail_core::ast::Action::Revoke)),
            "should include REVOKE"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_extended_drop_hints() {
        let input = r#"
drop view active_users
drop materialized view booking_stats
drop extension pgcrypto
drop sequence order_seq
drop enum status
drop function set_updated_at
drop function price_quote(numeric(12,2), text[])
drop trigger users.trg_users_updated
drop policy users_isolation on users
"#;

        let cmds =
            parse_qail_to_commands_strict(input).expect("extended drop hints should compile");
        assert_eq!(cmds.len(), 9);
        assert!(matches!(cmds[0].action, qail_core::ast::Action::DropView));
        assert!(matches!(
            cmds[1].action,
            qail_core::ast::Action::DropMaterializedView
        ));
        assert!(matches!(
            cmds[2].action,
            qail_core::ast::Action::DropExtension
        ));
        assert!(matches!(
            cmds[3].action,
            qail_core::ast::Action::DropSequence
        ));
        assert!(matches!(cmds[4].action, qail_core::ast::Action::DropEnum));
        assert!(matches!(
            cmds[5].action,
            qail_core::ast::Action::DropFunction
        ));
        assert!(matches!(
            cmds[6].action,
            qail_core::ast::Action::DropFunction
        ));
        assert_eq!(cmds[6].table, "price_quote");
        assert_eq!(
            cmds[6].payload.as_deref(),
            Some("price_quote(numeric(12,2), text[])")
        );
        assert!(matches!(
            cmds[7].action,
            qail_core::ast::Action::DropTrigger
        ));
        assert_eq!(cmds[7].table, "users.trg_users_updated");
        assert!(matches!(cmds[8].action, qail_core::ast::Action::DropPolicy));
        assert_eq!(cmds[8].table, "users");
        assert_eq!(cmds[8].payload.as_deref(), Some("users_isolation"));
    }

    #[test]
    fn test_parse_qail_to_commands_strict_policy_replace_roundtrip() {
        let input = r#"
drop policy tenant_contracts_policy on tenant_contracts

policy tenant_contracts_policy on tenant_contracts for all
  using $$ ((COALESCE(current_setting('app.is_super_admin'::text, true), 'false'::text) = 'true'::text) OR (principal_tenant_id = (NULLIF(current_setting('app.current_tenant_id'::text, true), ''::text))::uuid) OR ((reseller_tenant_id = (NULLIF(current_setting('app.current_tenant_id'::text, true), ''::text))::uuid) AND (is_active = true))) $$

drop policy tenant_isolation on reseller_pricing_overrides

policy tenant_isolation on reseller_pricing_overrides for all
  using $$ (is_super_admin() OR (tenant_id = get_current_tenant_id())) $$
"#;

        let cmds = parse_qail_to_commands_strict(input).expect("policy replacement should compile");

        let first_create_policy_idx = cmds
            .iter()
            .position(|c| matches!(c.action, qail_core::ast::Action::CreatePolicy))
            .expect("expected at least one CREATE POLICY");
        let last_drop_policy_idx = cmds
            .iter()
            .rposition(|c| matches!(c.action, qail_core::ast::Action::DropPolicy))
            .expect("expected at least one DROP POLICY");
        assert!(
            last_drop_policy_idx < first_create_policy_idx,
            "drop policy hints must execute before create policy commands"
        );

        let drop_policies: Vec<_> = cmds
            .iter()
            .filter(|c| matches!(c.action, qail_core::ast::Action::DropPolicy))
            .collect();
        assert_eq!(drop_policies.len(), 2, "expected two drop policy commands");
        assert!(
            drop_policies.iter().any(|c| {
                c.table == "tenant_contracts"
                    && c.payload.as_deref() == Some("tenant_contracts_policy")
            }),
            "expected tenant_contracts policy drop"
        );
        assert!(
            drop_policies.iter().any(|c| {
                c.table == "reseller_pricing_overrides"
                    && c.payload.as_deref() == Some("tenant_isolation")
            }),
            "expected reseller_pricing_overrides policy drop"
        );

        let create_policies: Vec<_> = cmds
            .iter()
            .filter(|c| matches!(c.action, qail_core::ast::Action::CreatePolicy))
            .collect();
        assert_eq!(
            create_policies.len(),
            2,
            "expected two create policy commands"
        );
        assert!(
            create_policies.iter().any(|c| {
                c.policy_def
                    .as_ref()
                    .map(|p| p.name == "tenant_contracts_policy" && p.table == "tenant_contracts")
                    .unwrap_or(false)
            }),
            "expected tenant_contracts policy create"
        );
        assert!(
            create_policies.iter().any(|c| {
                c.policy_def
                    .as_ref()
                    .map(|p| {
                        p.name == "tenant_isolation" && p.table == "reseller_pricing_overrides"
                    })
                    .unwrap_or(false)
            }),
            "expected reseller_pricing_overrides policy create"
        );
    }

    #[test]
    fn test_parse_qail_to_commands_strict_supports_function_args() {
        let input = r#"
function sum_one(v int) returns int language plpgsql $$ BEGIN RETURN v + 1; END; $$
"#;
        let cmds =
            parse_qail_to_commands_strict(input).expect("function args should compile strictly");
        let func = cmds
            .iter()
            .find(|c| matches!(c.action, qail_core::ast::Action::CreateFunction))
            .expect("expected CREATE FUNCTION command");
        let args = func
            .function_def
            .as_ref()
            .expect("function_def should be present")
            .args
            .clone();
        assert_eq!(args, vec!["v int".to_string()]);
    }

    #[test]
    fn test_detect_phase_from_name() {
        assert_eq!(
            detect_phase("20260101010101_add_users.expand.up.qail"),
            MigrationPhase::Expand
        );
        assert_eq!(
            detect_phase("20260101010101_users_backfill.up.qail"),
            MigrationPhase::Backfill
        );
        assert_eq!(
            detect_phase("20260101010101_contract_cleanup.up.qail"),
            MigrationPhase::Contract
        );
        assert_eq!(
            detect_phase("20260101010101_add_tenant_contracts.up.qail"),
            MigrationPhase::Expand
        );
        assert_eq!(
            detect_phase("20260101010101_backfilled_status.up.qail"),
            MigrationPhase::Expand
        );
    }

    #[test]
    fn test_parse_drop_targets_from_sql() {
        let sql = r#"
            ALTER TABLE users DROP COLUMN old_email;
            DROP TABLE IF EXISTS audit_logs;
        "#;
        let (tables, columns) = parse_drop_targets(sql);
        assert_eq!(tables, vec!["audit_logs".to_string()]);
        assert_eq!(
            columns,
            vec![("users".to_string(), "old_email".to_string())]
        );
    }

    #[test]
    fn test_parse_drop_targets_collects_multi_action_drops() {
        let sql = r#"
            ALTER TABLE IF EXISTS ONLY users
                DROP COLUMN old_email,
                DROP COLUMN IF EXISTS old_name;
            DROP TABLE IF EXISTS audit_logs, old_events CASCADE;
            DROP TABLE ONLY archived_events RESTRICT;
        "#;
        let (tables, columns) = parse_drop_targets(sql);
        assert_eq!(
            tables,
            vec![
                "audit_logs".to_string(),
                "old_events".to_string(),
                "archived_events".to_string()
            ]
        );
        assert_eq!(
            columns,
            vec![
                ("users".to_string(), "old_email".to_string()),
                ("users".to_string(), "old_name".to_string())
            ]
        );
    }

    #[test]
    fn test_parse_drop_targets_ignores_quoted_and_dollar_quoted_sql() {
        let sql = r#"
            SELECT 'marker; DROP TABLE fake_table';
            CREATE FUNCTION cleanup_later() RETURNS void AS $$
            BEGIN
                PERFORM 1;
                DROP TABLE audit_logs;
                ALTER TABLE users DROP COLUMN old_email;
            END;
            $$ LANGUAGE plpgsql;
            DROP TABLE real_drop;
        "#;
        let (tables, columns) = parse_drop_targets(sql);
        assert_eq!(tables, vec!["real_drop".to_string()]);
        assert!(columns.is_empty());
    }

    #[test]
    fn test_contract_safety_matches_schema_qualified_qail_refs() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "qail_contract_schema_ref_{}_{}",
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&root).expect("create temp codebase dir");
        fs::write(
            root.join("app.ts"),
            r#"const q = "get app.users fields old_email";"#,
        )
        .expect("write code reference");

        let err = enforce_contract_safety(
            "contract_drop_email",
            "ALTER TABLE app.users DROP COLUMN old_email;",
            Some(root.to_str().expect("temp path utf8")),
            false,
        )
        .expect_err("schema-qualified QAIL refs should block contract drop");

        let _ = fs::remove_dir_all(&root);
        let msg = err.to_string();
        assert!(msg.contains("old_email"), "got: {msg}");
        assert!(msg.contains("app.users"), "got: {msg}");
    }

    #[test]
    fn test_parse_backfill_spec_directives() {
        let content = r#"
-- @backfill.table: users
-- @backfill.pk: id
-- @backfill.set: name_ci = lower(name)
-- @backfill.where: name_ci IS NULL
-- @backfill.chunk_size: 2048
"#;
        let spec = parse_backfill_spec(content, 5000)
            .expect("spec parse should work")
            .expect("spec should exist");
        assert_eq!(spec.table, "users");
        assert_eq!(spec.pk_column, "id");
        assert_eq!(spec.set_column, "name_ci");
        assert_eq!(spec.source_column, "name");
        assert!(matches!(spec.transform, BackfillTransform::Lower));
        assert_eq!(spec.chunk_size, 2048);
        assert_eq!(spec.where_null_column.as_deref(), Some("name_ci"));
    }

    #[test]
    fn test_parse_backfill_spec_nested_set_transform() {
        let content = r#"
-- @backfill.table: users
-- @backfill.pk: id
-- @backfill.set: name_ci = trim(lower(name))
"#;
        let spec = parse_backfill_spec(content, 5000)
            .expect("spec parse should work")
            .expect("spec should exist");
        assert_eq!(spec.source_column, "name");
        assert!(matches!(
            spec.transform,
            BackfillTransform::Pipeline(ref ops)
                if ops
                    == &vec![BackfillTransformOp::Lower, BackfillTransformOp::Trim]
        ));
    }

    #[test]
    fn test_parse_backfill_spec_structured_transform_pipeline() {
        let content = r#"
-- @backfill.table: users
-- @backfill.pk: id
-- @backfill.set_column: name_ci
-- @backfill.set_source: name
-- @backfill.set_transform: lower|trim
"#;
        let spec = parse_backfill_spec(content, 5000)
            .expect("spec parse should work")
            .expect("spec should exist");
        assert_eq!(spec.source_column, "name");
        assert!(matches!(
            spec.transform,
            BackfillTransform::Pipeline(ref ops)
                if ops
                    == &vec![BackfillTransformOp::Lower, BackfillTransformOp::Trim]
        ));
    }

    #[test]
    fn test_parse_backfill_spec_initcap_transform() {
        let content = r#"
-- @backfill.table: users
-- @backfill.pk: id
-- @backfill.set: display_name = initcap(name)
"#;
        let spec = parse_backfill_spec(content, 5000)
            .expect("spec parse should work")
            .expect("spec should exist");
        assert_eq!(spec.set_column, "display_name");
        assert_eq!(spec.source_column, "name");
        assert!(matches!(spec.transform, BackfillTransform::Initcap));
    }

    #[test]
    fn test_parse_backfill_spec_none_when_absent() {
        let content = "table users (id serial primary_key)";
        let spec = parse_backfill_spec(content, 5000).expect("parse should succeed");
        assert!(spec.is_none());
    }

    #[test]
    fn test_backfill_directive_rejects_sql_body() {
        let content = r#"
-- @backfill.table: users
-- @backfill.pk: id
-- @backfill.set: name_ci = lower(name)

ALTER TABLE users ADD COLUMN name_ci text;
"#;
        let result = parse_backfill_spec(content, 5000);
        assert!(
            result.is_err(),
            "Should reject files mixing directives and SQL body"
        );
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains("non-directive body"),
            "Error should mention non-directive body, got: {}",
            msg
        );
    }

    #[test]
    fn test_backfill_directive_allows_comments_only() {
        let content = r#"
-- Backfill name_ci for existing users
-- @backfill.table: users
-- @backfill.pk: id
-- @backfill.set: name_ci = lower(name)
-- @backfill.chunk_size: 1000
"#;
        let spec = parse_backfill_spec(content, 5000)
            .expect("should parse ok")
            .expect("should have a spec");
        assert_eq!(spec.table, "users");
        assert_eq!(spec.chunk_size, 1000);
    }

    #[test]
    fn test_normalize_group_key_underscore_variants() {
        assert_eq!(normalize_group_key("001_users_expand"), "001_users");
        assert_eq!(normalize_group_key("001_users_backfill"), "001_users");
        assert_eq!(normalize_group_key("001_users_contract"), "001_users");
    }

    #[test]
    fn test_normalize_group_key_hyphen_variants() {
        assert_eq!(normalize_group_key("001_users-expand"), "001_users");
        assert_eq!(normalize_group_key("001_users-backfill"), "001_users");
        assert_eq!(normalize_group_key("001_users-contract"), "001_users");
    }

    #[test]
    fn test_normalize_group_key_dot_variants() {
        assert_eq!(normalize_group_key("001_users.expand"), "001_users");
        assert_eq!(normalize_group_key("001_users.backfill"), "001_users");
        assert_eq!(normalize_group_key("001_users.contract"), "001_users");
    }

    #[test]
    fn test_normalize_group_key_no_phase_suffix() {
        assert_eq!(normalize_group_key("001_add_users"), "001_add_users");
        assert_eq!(normalize_group_key("002_orders"), "002_orders");
    }

    #[test]
    fn test_split_schema_table_qualified() {
        let (schema, table) = split_schema_table("analytics.events");
        assert_eq!(schema, "analytics");
        assert_eq!(table, "events");
    }

    #[test]
    fn test_split_schema_table_unqualified() {
        let (schema, table) = split_schema_table("users");
        assert_eq!(schema, "public");
        assert_eq!(table, "users");
    }

    #[test]
    fn test_backfill_directive_allows_hash_comments() {
        let content = r#"
# This is a hash-style comment
-- @backfill.table: users
-- @backfill.pk: id
-- @backfill.set: email_lower = lower(email)
# Another hash comment
"#;
        let spec = parse_backfill_spec(content, 5000)
            .expect("should parse ok with # comments")
            .expect("should have a spec");
        assert_eq!(spec.table, "users");
        assert_eq!(spec.set_column, "email_lower");
        assert_eq!(spec.source_column, "email");
        assert!(matches!(spec.transform, BackfillTransform::Lower));
    }

    #[test]
    fn test_discover_migrations_down_runs_newest_first() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "qail_apply_discovery_down_{}_{}",
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&root).expect("create temp migration dir");

        fs::write(root.join("001_init.down.qail"), "drop table init_table\n").expect("write 001");
        fs::write(root.join("002_users.down.qail"), "drop table users\n").expect("write 002");
        fs::write(root.join("003_orders.down.qail"), "drop table orders\n").expect("write 003");

        let discovered = discover_migrations(&root, MigrateDirection::Down).expect("discover down");
        let names: Vec<String> = discovered.iter().map(|m| m.display_name.clone()).collect();
        assert_eq!(
            names,
            vec![
                "003_orders.down.qail".to_string(),
                "002_users.down.qail".to_string(),
                "001_init.down.qail".to_string()
            ]
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn test_discover_migrations_up_keeps_legacy_subdir_history() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "qail_apply_discovery_legacy_up_{}_{}",
            std::process::id(),
            nanos
        ));

        let legacy = root.join("001_legacy_core");
        let phased = root.join("002_phased_core");
        fs::create_dir_all(&legacy).expect("create legacy migration dir");
        fs::create_dir_all(&phased).expect("create phased migration dir");

        fs::write(
            legacy.join("up.qail"),
            "table legacy_items {\n  id UUID primary_key\n}\n",
        )
        .expect("write legacy up");
        fs::write(
            phased.join("expand.qail"),
            "table phased_items {\n  id UUID primary_key\n}\n",
        )
        .expect("write phased expand");
        fs::write(
            phased.join("up.qail"),
            "table stale_legacy_copy {\n  id UUID primary_key\n}\n",
        )
        .expect("write stale legacy up");

        let discovered = discover_migrations(&root, MigrateDirection::Up).expect("discover up");
        let names: Vec<String> = discovered.iter().map(|m| m.display_name.clone()).collect();
        assert_eq!(
            names,
            vec![
                "001_legacy_core/up.qail".to_string(),
                "002_phased_core/expand.qail".to_string()
            ]
        );
        assert!(discovered.iter().all(|m| m.phase == MigrationPhase::Expand));

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn test_discover_migrations_rejects_legacy_sql_in_phased_subdir() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "qail_apply_discovery_phased_legacy_sql_{}_{}",
            std::process::id(),
            nanos
        ));

        let phased = root.join("001_phased_core");
        fs::create_dir_all(&phased).expect("create phased migration dir");
        fs::write(
            phased.join("expand.qail"),
            "table phased_items {\n  id UUID primary_key\n}\n",
        )
        .expect("write phased expand");
        fs::write(phased.join("up.sql"), "CREATE TABLE raw_items(id uuid);\n")
            .expect("write stale legacy sql");

        let err = match discover_migrations(&root, MigrateDirection::Up) {
            Ok(found) => panic!(
                "expected unsupported SQL error, got {} migration(s)",
                found.len()
            ),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("001_phased_core/up.sql"),
            "error should mention stale legacy SQL path: {err}"
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn test_discover_migrations_rejects_unsupported_sql_files() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "qail_apply_discovery_sql_{}_{}",
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&root).expect("create temp migration dir");
        fs::write(root.join("001_init.up.sql"), "CREATE TABLE users(id int);")
            .expect("write unsupported sql migration");

        let err = match discover_migrations(&root, MigrateDirection::Up) {
            Ok(_) => panic!("unsupported sql migrations must fail closed"),
            Err(err) => err,
        };

        assert!(
            err.to_string()
                .contains(".sql migrations are not supported")
        );
        assert!(err.to_string().contains("001_init.up.sql"));

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn test_debug_idempotency_keys_sql_shape() {
        let input = r#"
table idempotency_keys {
  expires_at TIMESTAMPTZ default (now() + '24:00:00'::interval)
  created_at TIMESTAMPTZ default now()
  idempotency_key TEXT not_null
  endpoint TEXT not_null
  tenant_id UUID not_null
  response_body JSONB not_null default '{}'
  updated_at TIMESTAMPTZ not_null default now()
  id UUID primary_key default gen_random_uuid()
  status_code INT not_null
}
"#;
        let cmds =
            parse_qail_to_commands_strict(input).expect("idempotency snippet should compile");
        let sql = commands_to_sql(&cmds);
        println!("{sql}");
        assert!(
            sql.contains("CREATE TABLE idempotency_keys"),
            "expected create table"
        );
        assert!(
            sql.contains("DEFAULT (now() + '24:00:00'::interval)"),
            "expected interval default preserved"
        );
    }

    /// Native (executed) SQL and preview SQL for every compiled command.
    fn pull_security_sql(input: &str) -> (Vec<String>, String) {
        let cmds = parse_qail_to_commands_strict(input).expect("schema should compile");
        let native = cmds
            .iter()
            .map(|cmd| {
                qail_pg::protocol::AstEncoder::encode_cmd_sql(cmd)
                    .expect("native encode")
                    .0
            })
            .collect();
        (native, commands_to_sql(&cmds))
    }

    #[test]
    fn pull_security_view_security_invoker_reaches_native_encoder() {
        let (native, preview) =
            pull_security_sql("view v_owned security_invoker $$ SELECT 1 AS x $$\n");
        assert!(
            preview.contains("WITH (security_invoker = true)"),
            "{preview}"
        );
        assert!(
            native
                .iter()
                .any(|sql| sql.contains("WITH (security_invoker = true)")),
            "executed SQL dropped security_invoker: {native:?}"
        );
    }

    #[test]
    fn pull_security_view_barrier_and_check_option_compile() {
        let input = r#"
table handles {
  id INT primary_key
  org_id INT
}

view v_barrier security_barrier $$
SELECT id FROM handles
$$

view v_local check_option local $$
SELECT id, org_id FROM handles WHERE (org_id > 0)
$$

view v_all security_invoker security_barrier check_option cascaded $$
SELECT id, org_id FROM handles
$$
"#;
        let (native, preview) = pull_security_sql(input);
        for sql in [
            "CREATE VIEW v_barrier WITH (security_barrier = true) AS SELECT id FROM handles",
            "CREATE VIEW v_local AS SELECT id, org_id FROM handles WHERE (org_id > 0) WITH LOCAL CHECK OPTION",
            "CREATE VIEW v_all WITH (security_invoker = true, security_barrier = true) AS SELECT id, org_id FROM handles WITH CASCADED CHECK OPTION",
        ] {
            assert!(
                native.iter().any(|native| native == sql),
                "{sql}\n{native:?}"
            );
            assert!(preview.contains(sql), "{sql}\n{preview}");
        }
    }

    #[test]
    fn pull_security_policy_role_list_reaches_every_role() {
        let base = r#"
table handles {
  id INT primary_key
  enable_rls
}

"#;
        for header in [
            "policy p_multi on handles for select to app_user, qail_app",
            // Text written by earlier pulls: one token, comma inside.
            "policy p_multi on handles for select to app_user,qail_app",
        ] {
            let input = format!("{base}{header}\n  using $$ true $$\n");
            let (native, preview) = pull_security_sql(&input);
            let expected =
                "CREATE POLICY p_multi ON handles FOR SELECT TO app_user, qail_app USING (true)";
            assert!(native.iter().any(|sql| sql == expected), "{native:?}");
            assert!(preview.contains(expected), "{preview}");
        }
    }

    #[test]
    fn pull_security_exclusion_and_constraint_state_compile_after_create_table() {
        let input = r#"
table rooms {
  id INT primary_key
  tenant_id INT not_null
}

table bookings {
  id INT primary_key check(id > 0) check_name bookings_id_positive not_valid
  tenant_id INT not_null check(tenant_id < 1000000) check_name bookings_tenant_bounded not_enforced
  room_id INT references rooms(id) not_valid
  author_id INT references rooms(id) not_enforced
  starts_at TIMESTAMPTZ not_null
  ends_at TIMESTAMPTZ not_null
  active BOOLEAN not_null default true
  foreign_key (tenant_id, room_id) references rooms(tenant_id, id) constraint bookings_room_fk match_full on_delete set_null(room_id)
  exclusion bookings_no_overlap EXCLUDE USING gist (room_id WITH =, tstzrange(starts_at, ends_at) WITH &&) WHERE (active) DEFERRABLE INITIALLY DEFERRED
}

unique index rooms_tenant_id_id_key on rooms (tenant_id, id)
"#;
        let (native, preview) = pull_security_sql(input);
        let create = native
            .iter()
            .find(|sql| sql.starts_with("CREATE TABLE bookings"))
            .expect("bookings CREATE TABLE");
        // PostgreSQL ignores NOT VALID inside CREATE TABLE.
        assert!(!create.contains("NOT VALID"), "{create}");
        assert!(
            create.contains("author_id INT REFERENCES rooms(id) NOT ENFORCED"),
            "{create}"
        );
        assert!(!create.contains("room_id INT REFERENCES"), "{create}");
        assert!(!create.contains("CHECK (id > 0)"), "{create}");
        for sql in [
            "ALTER TABLE bookings ADD CONSTRAINT bookings_room_fk FOREIGN KEY (tenant_id, room_id) REFERENCES rooms(tenant_id, id) MATCH FULL ON DELETE SET NULL (room_id)",
            "ALTER TABLE bookings ADD CONSTRAINT bookings_id_positive CHECK (id > 0) NOT VALID, ADD CONSTRAINT bookings_tenant_bounded CHECK (tenant_id < 1000000) NOT ENFORCED, ADD FOREIGN KEY (room_id) REFERENCES rooms(id) NOT VALID, ADD CONSTRAINT bookings_no_overlap EXCLUDE USING gist (room_id WITH =, tstzrange(starts_at, ends_at) WITH &&) WHERE (active) DEFERRABLE INITIALLY DEFERRED",
        ] {
            assert!(
                native.iter().any(|native| native == sql),
                "{sql}\n{native:?}"
            );
        }
        assert!(
            preview.contains("MATCH FULL ON DELETE SET NULL (room_id)"),
            "{preview}"
        );
        assert!(preview.contains("CHECK (id > 0) NOT VALID"), "{preview}");
        assert!(
            preview.contains("CONSTRAINT bookings_no_overlap EXCLUDE USING gist"),
            "{preview}"
        );
    }

    #[test]
    fn pull_security_unique_nulls_not_distinct_compiles() {
        let input = r#"
table handles {
  id INT primary_key
  org_id INT
  handle TEXT
}

unique index handles_org_partial on handles (org_id) include (handle) nulls_not_distinct where (id > 0)
"#;
        let (native, preview) = pull_security_sql(input);
        let expected = "CREATE UNIQUE INDEX handles_org_partial ON handles USING btree (org_id) INCLUDE (handle) NULLS NOT DISTINCT WHERE (id > 0)";
        assert!(native.iter().any(|sql| sql == expected), "{native:?}");
        assert!(preview.contains(expected), "{preview}");
    }

    #[test]
    fn pull_security_unsupported_marker_refuses_strict_compile() {
        let input = r#"
unsupported "table events is partitioned (RANGE (created_at)); partitioning is not modelled"

table events {
  id BIGINT not_null
  enable_rls
  force_rls
}
"#;
        let err = parse_qail_to_commands_strict(input)
            .expect_err("a schema with unsupported objects must not compile");
        let err = format!("{err:#}");
        assert!(err.contains("table events is partitioned"), "{err}");
    }

    #[test]
    fn test_strict_compile_attaches_sequence_owner_after_its_table() {
        // The owner table's default needs the sequence, and OWNED BY needs the
        // table: create the sequence first, attach ownership after CREATE TABLE.
        let input = r#"
sequence owner_seq { start 500 cache 5 owned_by owner_t.id }
sequence external_seq { owned_by elsewhere.id }

table owner_t {
  id INT primary_key default nextval('owner_seq'::regclass)
}
"#;
        let cmds = parse_qail_to_commands_strict(input).expect("owned sequence compiles");
        let sql = commands_to_sql(&cmds);
        let create_seq = sql
            .find("CREATE SEQUENCE owner_seq")
            .expect("create sequence");
        let create_table = sql.find("CREATE TABLE owner_t").expect("create table");
        let attach = sql
            .find("ALTER SEQUENCE owner_seq OWNED BY owner_t.id")
            .expect("ownership attached");
        assert!(create_seq < create_table && create_table < attach, "{sql}");
        assert!(
            !sql.contains("CREATE SEQUENCE owner_seq START WITH 500 CACHE 5 OWNED BY"),
            "{sql}"
        );
        // An owner outside this migration already exists: keep it inline.
        assert!(
            sql.contains("CREATE SEQUENCE external_seq OWNED BY elsewhere.id"),
            "{sql}"
        );
    }

    #[test]
    fn test_strict_compile_keeps_pulled_trigger_and_function_properties() {
        let input = r#"
table trig_t {
  id INT primary_key
  val INT
}

function trg_fn() returns trigger language plpgsql security_definer set "search_path TO 'public'" $$
BEGIN RETURN NULL; END
$$

trigger trig_when on trig_t before update of val execute trg_fn when (old.val IS DISTINCT FROM new.val)
trigger trig_rows on trig_t after update for_each_statement old_table old_rows new_table new_rows execute trg_fn
"#;
        let cmds = parse_qail_to_commands_strict(input).expect("pulled triggers compile");
        let sql = commands_to_sql(&cmds);
        assert!(
            sql.contains("SECURITY DEFINER SET search_path TO 'public' AS"),
            "{sql}"
        );
        assert!(
            sql.contains(
                "FOR EACH ROW WHEN (old.val IS DISTINCT FROM new.val) EXECUTE FUNCTION trg_fn()"
            ),
            "{sql}"
        );
        assert!(
            sql.contains(
                "REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT"
            ),
            "{sql}"
        );
    }
}

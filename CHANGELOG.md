# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- **A filter on an INSERT that does not update on conflict is an error.** `.filter()`, `.or_filter()` and the typed filters on `Qail::add(…)` were dropped without a word: `Qail::add("users").set_value("name", "a").filter("id", Operator::Eq, 7)` wrote `INSERT INTO users (name) VALUES ($1)`. An INSERT has a WHERE only on `ON CONFLICT … DO UPDATE`, where the filter restricts the row being updated. With plain VALUES, `DEFAULT VALUES`, INSERT … SELECT or `DO NOTHING` there is no clause for it: the driver now returns `EncodeError::InvalidAst` before anything is sent, also for an INSERT inside a CTE, and `to_sql()` returns `/* ERROR: INSERT has a filter and no ON CONFLICT DO UPDATE to apply it to; set column values with set_value */`. **This can stop a call that passed before.** Set column values with `set_value`, and filter the rows of an INSERT … SELECT on its source query. `with_rls()` and `with_rls_policy()` put no filter on an INSERT and pass as before. In the gateway a filtered create policy still overwrites the inserted value and no longer adds its filter to an INSERT that does not update on conflict; a client query of this shape gets `400 AST_VALIDATION_FAILED`.

### Fixed

- **A typed filter is a WHERE condition wherever it is called.** `typed_eq`, `typed_ne`, `typed_gt`, `typed_lt`, `typed_gte`, `typed_lte` and `typed_filter`, on `Qail`, `TypedQail` and `RlsQuery`, added their condition to whichever part of the query was built last. After `set_value` it became an assignment: `Qail::set("users").set_value("active", true).typed_eq(users::team(), 7)` wrote `UPDATE users SET active = true, team = 7`, with no WHERE: every row was rewritten, `team` included. (On a unique column PostgreSQL refuses that statement instead.) After `limit` the filter was dropped, also on a DELETE. After `order_by` it was dropped or sent as a second sort key. After `or_filter` it joined the OR group and widened the result. The condition now goes where `.filter()` puts it, whatever was called before. **Results change:** a query that lost its typed filter this way now applies it, so it reads or writes fewer rows. On an INSERT the typed filter was written as a column (`INSERT INTO users (name, id) VALUES …`); it is a filter there too, and a filter on an INSERT that does not update on conflict is an error (see Changed). Set values with `set_value`.
- **`to_sql()` writes the filters of an `ON CONFLICT … DO UPDATE`.** The preview left the command's filters out, while the driver sends them as the WHERE of the update, before the conflict guards. Both now write `… DO UPDATE SET status = EXCLUDED.status WHERE (status = 'draft' OR status = 'held') AND orders.tenant_id = 't1'`.
- **The `put` and JSON table previews read their own part of the query.** Both took whichever part was built first: a `put` with a filter before its values previewed the filter as the row, and a JSON table with a limit before its path previewed the default path `$[*]`. Neither is sent by the driver.

## [3.2.0] - 2026-12-29

### Changed

- **A migration that cannot be merged stops the build.** `qail_core::build::validate()` printed `Migration merge failed` as a warning, checked every query against the part merged so far, and printed the success line. One applied delta kept every later one (553 of 616 folders in one consumer) out of the check. The build now fails and names the file.
- **`with_rls()` keeps the filters a query puts on the scope column.** It removed every one of them, whatever the operator, and added its own. `Qail::del("orders").eq("tenant_id", other).with_rls(&me)` deleted the caller's rows, and `is_null("tenant_id")` read them. The scope is now ANDed beside the filter, so a filter for another tenant matches no row. A filter that says exactly what the scope says is still written once, so those queries keep their SQL. A second `with_rls()` for another tenant matches no row either. To read rows a policy grants beyond the caller's own, use `with_rls_policy()`.
- **The lock-risk check sees index builds.** It looked up the size of a table with an empty name and rated a plain `CREATE INDEX` as a lock that lets writes through, so every index passed. A plain build blocks writes until it ends: on a table of 100,000 rows or 512 MiB it now stops `qail migrate apply` and `qail migrate up` unless `--allow-lock-risk` is given or `migrations.policy.lock_risk` is `"allow"`. Smaller tables, and tables created in the same migration, pass as before. A table named with its schema (`archive.orders`) is looked up in that schema, for every statement the check covers.

### Fixed

- **`with_rls()` keeps a caller's condition on an `ON CONFLICT DO UPDATE` guard and on a MERGE branch** (`WHEN … AND`), which it removed the same way. The guard of an earlier `with_rls()` is still replaced. The tenant conditions of a MERGE `ON` are rebuilt as before: a narrower `ON` would send more rows to `NOT MATCHED BY SOURCE`.
- **A hand-written scope on an `UPDATE … FROM` or `DELETE … USING` table is kept.** `with_rls()` took `v.tenant_id` for the target's own column and removed it. These extra tables still get no scope of their own from `with_rls()`.
- **A policy's `with_check` on the same line as `using` is read.** `using $$ a $$ with_check $$ b $$` ended at the first closing `$$`; the rest was dropped without a word, and PostgreSQL then checks writes against `a`. Both clauses are now read, in either order. Any other text after a closing `$$`, a `$$` that is never closed (it ran to the end of the file) and a repeated clause (the last one won) are errors.
- **A `unique index` line keeps its own `unique`.** In a migration without a `table … {` block, the word was read as the end of the index line above it: `index a on t (x)` followed by `unique index b on t (y)` built `a` as UNIQUE and `b` as a plain index. The post-apply check compares names only, so nothing reported it.
- **Receipts written by qail 3.1.0 and earlier still match.** A migration with either of these compiles to different SQL now. Receipt checks in apply, receipt validation and rollback also accept the checksum those releases stored for the unchanged file, and apply names what was read differently, such as `(already applied by qail 3.1.0 or earlier, which left out the policy clause after a closing $$)`. The database of such a migration still holds what that release read: where a lost `with_check` differs from `using`, or an index has the wrong uniqueness, repair it in another migration. In an applied file that is refused now, removing the ignored text (or adding the missing `$$`) keeps its checksum.
- **`qail pull` keeps a CHECK that says `x IS NOT NULL`.** Pull and shadow verification left out every such constraint, without a LOSSY PULL entry, because `information_schema` lists NOT NULL columns the same way. On a nullable column the rule was lost. `pg_constraint` now tells the two apart. A `schema.qail` pulled earlier lacks these constraints: `qail diff --live` stops and names them until it is pulled again. It reported no drift for such a file before, and refused one that declared the constraint.
- **`qail migrate apply` names why it cannot parse a migration** that declares no table. It said only `Could not parse migration into strict AST commands`.
- **Build validation applies the drops and renames of native migrations.** It merged additions only, so a query on a dropped table or column passed. `drop table`, `drop column`, `drop view`, the bare `drop x` forms and `rename t.a -> t.b` are now replayed in version order, read by the migrator's own parser, and a pending drop reports the queries that still use its target.
- **Build validation starts after the last `*_contract_baseline` folder**, as `qail migrate apply` does. Tables that were removed by hand before the baseline no longer come back from the migrations that created them.
- **An applied migration that declares another type than the database has no longer blocks the merge.** Its file cannot be edited, and no migration statement changes the type of an existing column, so the type in `schema.qail` stays and the build prints the difference. Two migrations that disagree on a column missing from `schema.qail` are still an error.
- **Build validation skips flat rollback files** (`001_x.down.qail`, `001_x.down.sql`), which it merged like any other migration.
- **`alter t add c:_text` is read as `TEXT[]`** in build validation, as the migrator already did.

## [3.1.0] - 2026-12-11

3.0.3 was prepared on 2026-11-19 and never published. Its changes ship here.

### Added

- **`Qail::output_index` and `Qail::output_indexes` give a row position by output name.** Rows decode by position. A select list built from a shared constant plus appended columns (`.columns(BOOKING_COLUMNS).column("tenant_id")`) moves every appended position when the constant grows, and a hand-counted index then reads the wrong column without any error. `q.output_index("tenant_id")` takes the position from the finished query: the select list of a `get`, else RETURNING. It returns `OutputIndexError` when no output has that name, when more than one does, when the list has `*` (an empty `get` list is `*`), and when the command has no outputs.

### Changed

- **The MCP Worker caps each invocation at 100 subrequests** (`mcp-worker/wrangler.jsonc`, beside its 200 ms CPU limit). Measured over the 30 days to 2026-10-10: CPU max 61.5 ms, 1.0 subrequests per request. The cap bounds the fan-out of one runaway invocation, where the platform default is 10,000.
- **The gateway reads `policies.yaml` and event triggers with serde-saphyr.** serde_yaml 0.9 depends on unsafe-libyaml, which is unmaintained with no fix (RUSTSEC-2024-0449). Booleans stay strict and merge keys stay rejected. A file with a duplicate map key is now rejected, where the last value used to win, and so is an alias expansion bomb. Quoted `"3"` / `"true"` are now accepted for numeric and bool fields, and `~` for a list reads as empty, like a blank value already did. None of these makes a policy grant more or hide fewer columns.

### Fixed

- **`qail pull` prints a CHECK with its grouping.** `and` / `or` operands were printed bare, so `A AND (B OR (C AND D))` came out `A and B or C and D`, and `(a AND b) OR c` and `a AND (b OR c)` printed the same text. An operand with a different operator, or raw SQL holding `and` / `or`, is now grouped: `a > 0 and (b > 0 or c > 0)`. All 660 CHECKs of a live-schema lab clone pull, parse back and build to the database's meaning.
- **CHECK expressions are read with SQL precedence.** The parser split on the first `and` before `or`, so `a and b or c` built `a AND (b OR c)`. It also tried leaf forms first, so `x <> 'a'::text or y IS NOT NULL` built `x <> 'a'`: the cast was read as a type named `text or y IS NOT NULL`. Now `or` splits first, then `and` (not the one in `BETWEEN .. AND ..`), then `not`, and a cast must name a type. `x IS NULL or x in [..]` is an OR of two operands, and validation checks the column of an `x IS [NOT] NULL` operand.
- **Receipts written by qail 3.0.2 and earlier still match.** A delta whose CHECK those releases read differently compiles to different SQL now, so its stored checksum no longer matched and `qail migrate apply` refused it as drift (2 engine deltas, `x IS NULL or x in [..]`). Receipt checks in apply, receipt validation and rollback also accept the checksum 3.0.2 computes for the unchanged file, and apply prints `(already applied by qail 3.0.2, which read a CHECK in it differently)`. Any other drift still fails.

### Security

- **Cargo.lock moves off the versions with published advisories.** rustls 0.23.46 (RUSTSEC-2026-0346, -0347, -0348, -0349), rustls-webpki 0.103.16 (-0382), webpki-roots 1.0.11 (-0381), ctutils 0.4.7 (-0385), zstd 0.14.3 through async-compression 0.4.51 (-0391, -0398, -0403, -0410), serde_json 1.0.157 (-0649, -0650), url 2.5.9 (-0592) and hyper 1.13.1, which no longer depends on pin-utils (-0441).
- **chrono stays until 4.0.** It is listed unmaintained (RUSTSEC-2026-0543) with no patched version. It is public API in qail-pg (the `chrono` feature, `FromPg` / `ToPg`, `PgRow::datetime`), qail-core (`ColumnValue`, generated column types) and qail-workflow (context timestamps), so removing it is a breaking change. `deny.toml` ignores that one advisory ID; any other advisory still fails the check.

## [3.0.2] - 2026-10-11

### Fixed

- **`qail pull` keeps TRUNCATE triggers.** It listed triggers from `information_schema.triggers`, which shows INSERT, UPDATE and DELETE events only. A trigger whose one event is TRUNCATE was dropped without a LOSSY PULL entry, and `AFTER INSERT OR TRUNCATE` came out as `after insert`. TRUNCATE now comes from `pg_trigger`: as one more event of a listed trigger, or as the whole trigger (`trigger t on x before truncate for_each_statement execute f`). A TRUNCATE-only trigger with a WHEN condition is listed as lossy rather than written.

## [3.0.1] - 2026-10-10

### Changed

- **`PooledConnection::release()` logs a COMMIT the server rolled back.** It discarded `release_checked()`'s error, so a COMMIT answered with `ROLLBACK` (a statement in the transaction had failed, and none of its writes were kept) left no trace; failed resets were already logged. It now emits `pool_release_rolled_back` at warn with the caller's file and line. `release()` is a `#[track_caller]` function returning `impl Future<Output = ()> + Send`, so `conn.release().await` compiles unchanged.

### Fixed

- **Schema validation no longer reports real columns of a compound CHECK as missing.** `Schema::validate()` (run by `qail check` and by `qail migrate apply` on every delta) read the IN column the parser keeps for `x IS NULL or x in [...]`, which is `x IS NULL or x`, and the literal right side of `is_active = false` or `seats = 0` as column names. It now checks the identifiers inside such an expression and skips literals. A plain column reference is checked as before, so validation only got narrower: a schema that passed still passes. The parsed CHECK and the SQL it renders are unchanged, so migration checksums are too.

## [3.0.0] - 2026-10-06

3.0 changes public AST types. Code that builds `Qail`, `Expr` or schema types with struct literals, or matches their enums exhaustively, needs the edits under **Changed (3.0 — migration notes)**. Code that uses the builder methods compiles unchanged.

### Security

- **`ON CONFLICT DO UPDATE` keeps the RLS guard.** 2.x recorded the tenant/owner guard in `OnConflict.where_conditions`, but the native encoder never sent it, so a scoped upsert could overwrite another tenant's conflicting row; `with_rls()` before `on_conflict_update()` also lost the guard. The guard is now encoded (ANDed with command filters) and kept by the conflict builders in either order. A DO UPDATE that lacks a recorded guard, or that assigns a scoped column, is rejected. A conflict with another tenant's row, or a row whose tenant is NULL, now updates 0 rows.
- **`with_rls()` stamps INSERT ... SELECT.** It used to add a VALUES payload that the native encoder rejected, while the preview SQL inserted the row with a NULL tenant. The scope columns are now written into the source projection after the source itself is scoped. Unsupported source shapes return `RlsInsertSelectUnsupported`, and a scoped INSERT changed after `with_rls()` is rejected by both SQL renderers (`RlsAppliedInsertScopeInvalid`).
- **`OVERRIDING USER VALUE` is refused on scoped tables.** PostgreSQL discards supplied identity values under it, so an identity tenant or owner column lost its stamp. `with_rls()` (`RlsInsertOverridingUserValueDenied`), MERGE (`RlsMergeOverridingUserValueDenied`) and the gateway tenant guard reject it; `OVERRIDING SYSTEM VALUE` keeps the stamp.
- **`with_rls()` refuses TRUNCATE and LOCK on registered tables** (`RlsWholeTableActionDenied`).
- **Native `CREATE VIEW` emits `security_invoker`.** The option was dropped on execution, so such a view read RLS tables with its owner's privileges.
- **A cached prepared statement is reused only for identical SQL.** The per-connection cache keyed statements by a 64-bit SipHash of the SQL and reused the name on a key hit without comparing text, so a collision ran one query as another. `42P05` now closes and re-parses the name, and typed prepared handles carry their SQL and error on a mismatch.
- **Gateway caches and allow-lists match on the full AST.** Cache keys hash the whole AST, so the anonymous scope no longer shares keys with a tenant named `_anon`. Allow-list entries are parsed at load and matched by AST equality; SQL or unparsable lines admit nothing and are reported at startup (`docs/src/gateway/auth.md`). Queries that take row locks anywhere in the tree are never cached, and the WebSocket query and live-query surfaces reject them.

### Changed (3.0 — migration notes)

- **`Qail` boxes its DDL definitions.** `index_def`, `function_def`, `trigger_def` and `policy_def` are `Option<Box<..>>`; wrap struct-literal values in `Box::new`. Reads through these fields and the JSON form are unchanged. `Qail` is 984 bytes (2.0.5: 1512); builders move it by value, so deep async call chains need less stack.
- **`Qail` gains fields:** `from_source`, `returning_aliases`, `conflict_update_scope`, `lock_nowait`, `lock_of`, `view_security_barrier` and `view_check_option`. Struct literals without `..Default::default()` must set them.
- **`Expr::JsonAccess.path_segments` is `Vec<(JsonPathSegment, bool)>`, and `"0".into()` is now an object key.** 2.x rendered any segment whose text parses as an integer as an array index (`->0`). `From<&str>` and `From<String>` always build `JsonPathSegment::Key`, which renders `->'0'` and reads NULL on a JSON array, so code that built `(String, bool)` segments with `.into()` keeps compiling but no longer matches array elements. Use `JsonPathSegment::from_path_text` for the 2.x rule (integer text is an index, other text a key) or `JsonPathSegment::Index`. String paths (`.path("items.0.name")`, `json_path`) and plain-string serde segments already apply `from_path_text`.
- **Expression types:** `Expr::Aggregate` gains `args`, `order_by` and `within_group`; `Expr::Window` gains `filter`; `WindowFrame` gains `exclude`. `Expr` gains `ArraySlice`, `Default` and `FunctionArg`, and `Operator`/`BinaryOp` gain the operators listed under Added.
- **Schema and command types:** `TableConstraint` gains `TemporalKey`, `Check` and `Exclude`; `ForeignKey` gains match/ON DELETE/validity options and `period`; `IndexDef` gains `nulls_not_distinct` and `storage_params`; `FunctionDef` gains `options`; `SchemaTriggerDef` gains `execute_args`; `Action` gains `AlterSequence`; `OnConflict` gains `constraint`; `MergeAction::Insert` and `MergeSource::Table` gain fields.
- **`QailBuildError` gains variants:** `RlsAppliedInsertScopeInvalid`, `RlsInsertSelectUnsupported`, `RlsInsertOverridingUserValueDenied`, `RlsMergeOverridingUserValueDenied` and `RlsWholeTableActionDenied`.
- **The text wire writes v1 only when it round-trips exactly.** v1 is the canonical display text, which drops INSERT values, DISTINCT, set operations and locks, so a command could decode as a different one. `encode_cmd_text`/`encode_cmds_text` fall back to v2 AST JSON. A command carrying applied upsert scope uses a versioned envelope (JSON, QWB3 binary, `QAIL-CMD/2` text) that 2.x readers reject. Migration checksums hash what they hashed before, so applied migrations report no drift.
- **RETURNING:** preview SQL and the native encoder agree. No list or an empty list emits nothing, and `returning_all()` emits `RETURNING *`.
- **Decoding refuses lossy conversions.** `Vec<T>` rejects array shapes it cannot hold (more than one dimension, non-default lower bounds, NULL elements); use `PgArray<T>`. chrono conversions error on `infinity` instead of clamping, and ambiguous SQL/Postgres DateStyles and time-zone abbreviations error.
- **`qail pull` writes what the server has.** Columns come in `attnum` order, types use the server's exact names, and function options, trigger WHEN clauses, transition tables and function arguments, view `security_barrier`/`check_option`, NOT VALID/NOT ENFORCED constraints, temporal keys, sequences and index storage parameters are kept. Objects it cannot represent (for example constraint triggers, or schemas other than `public`) are listed in a `LOSSY PULL` header, cross-schema column types stop the pull, and it refuses to write a `schema.qail` that does not parse back. A file pulled by 3.0 can use syntax that 2.x does not parse, so upgrade every reader before pulling with 3.0.
- **Native DDL emits declared VARCHAR and JSON types as written.**

### Added

- **Aggregates and windows:** expression arguments (`SUM(price * quantity)`), `STRING_AGG(value, delimiter)`, aggregate `ORDER BY`, `WITHIN GROUP` with `PERCENTILE_CONT`, `PERCENTILE_DISC` and `MODE`, `FILTER` on aggregates and before `OVER`, `GROUPS` frames, frame `EXCLUDE` and interval `RANGE` offsets.
- **Operators:** `IS [NOT] DISTINCT FROM`, `IS [NOT] TRUE/FALSE/UNKNOWN`, `[NOT] BETWEEN SYMMETRIC`, JSONPath `@?` and `@@` (with `CAST(.. AS jsonpath)`; bare `@@` stays full-text search), range/network `-|-`, `<<`, `>>`, `&<`, `&>`, `<<=`, `>>=`, and bitwise `&`, `|`, `#`, `<<`, `>>` in expressions.
- **Queries:** FROM subqueries and set-returning functions with aliases and `WITH ORDINALITY` (`Qail.from_source`), named (`=>`, `:=`) and `VARIADIC` function arguments, array slices, `INTERSECT ALL`/`EXCEPT ALL`, `NOWAIT`/`SKIP LOCKED`/`FOR ... OF`, CTE `MATERIALIZED`/`NOT MATERIALIZED`, `SEARCH` and `CYCLE`.
- **Writes:** write CTEs (INSERT/UPDATE/DELETE bodies with RETURNING) encoded natively, `ON CONFLICT ON CONSTRAINT`, UPDATE targets `col[int]`, `col[column]` and `col.field`, MERGE `DEFAULT`, `ONLY` and INSERT-arm `OVERRIDING`/`DEFAULT VALUES`, and native TRUNCATE, LOCK and EXPLAIN [ANALYZE].
- **PostgreSQL 18:** `WITHOUT OVERLAPS` keys and `PERIOD` foreign keys through schema text, DDL, pull and post-apply verification, and `RETURNING WITH (OLD AS o, NEW AS n)`.
- **Schema:** exclusion constraints, FK `MATCH FULL` and ON DELETE column lists, `NULLS NOT DISTINCT`, index storage parameters, identity options, column collation, virtual and stored generated columns, sequence options and `OWNED BY` (`Action::AlterSequence`), and trigger function arguments (`execute f('a', 42)`).
- **qail-pg decoding:** `PgArray<T>` and `ArrayDimension` keep dimensions, lower bounds and NULL elements in text and binary; binary NUMERIC accepts ±Infinity; escape-format bytea, `24:00`, infinity timestamps and dates, BC dates, second offsets and German DateStyle decode.

### Fixed

- **The pool reset no longer adopts a stale reply.** A caller future dropped after its request reached the server (client disconnect, caller timeout) left that reply on the socket; the reset read it as its own and pooled the connection with the real reply unread, so the next checkout failed with `completion before BindComplete` and `release_checked` could judge a COMMIT by a stale tag. The reset now sends a marker query with a random token and discards every reply cycle before the marker's. A write future dropped mid-frame leaves the connection marked desynced, so it is destroyed instead of reused.
- **Preview SQL and native encoding agree.** Native SELECT sends HAVING with its binds; explicit GROUP BY keys and ROLLUP/CUBE/GROUPING SETS are kept in both paths; aggregate DISTINCT and FILTER survive the DSL; `Value::Bytes` binds as bytea; INSERT/UPDATE previews share the native payload rules; a dotted `Value::String` in JOIN ON binds as a parameter; `t.*` is emitted unquoted; subscripts on non-column bases are parenthesized; GROUP BY binds sit between WHERE and HAVING binds.
- **Expression aliases are written only at projection boundaries**, never inside GROUP BY, HAVING or nested operands.
- **Unsupported forms fail instead of emitting other SQL:** array-membership operators that rendered as `=`, native JSON_TABLE (clear error; it stays preview-only), nonfinite floats in preview and formatter, and JSON paths after non-column bases.
- **Schema round trips keep security metadata.** Partitioned parents keep RLS flags; policy role arrays round-trip as several roles; checked diff refuses unsupported lines and constraint-state, collation, generation and storage-parameter changes; shadow and drift introspection no longer turn temporal keys into column primary-key or unique flags, and the `migrate up` fingerprint includes temporal keys and PERIOD foreign keys.
- **`parse_qail` accepts trigger function arguments.** `qail pull` wrote `execute f('closure')` but the parser accepted only a bare function name, so a pulled schema with argument triggers failed to parse at application startup. The strict migration compiler rejects trigger arguments instead of dropping them.

## [2.0.5] - 2026-09-26

### Fixed

- **Build validation accepts composite foreign keys.** `qail pull` writes a composite foreign key as a table-level `foreign_key (a, b) references t(x, y)` line, which `qail migrate` reads. The build-time parser behind `qail_core::build::validate()` read the line as a column and failed with `Unknown column type '(a,' for column 'foreign_key'`, so a pulled schema with a composite FK broke every downstream build. The line is now parsed with the migrate grammar; malformed lines, column-count mismatches, unknown options and undeclared local columns fail with the table name. The build schema does not record composite keys: `TableSchema::foreign_keys` holds single-column relations only.
- **The build scanner reads past lifetimes and loop labels.** The scanner behind build-time schema validation, the RLS and SuperAdmin audits and the LSP's schema diagnostics kept its own lexer copy that read every `'` as a char literal running to the next one, so the queries after a lifetime or label (`'_`, `'static`, `'outer:`) were never scanned: a column typo passed validation and an unscoped query on an RLS table got no audit warning. It now uses the fixed `rust_lex` helpers. Builds that run validation check more queries and may report errors and audit warnings that were hidden before.
- **ORDER BY may name a projection alias.** `.order_by("total")` after `.column_expr(count().alias("total"))` is valid PostgreSQL; validation no longer reports the alias as a missing column.

## [2.0.4] - 2026-09-23

### Fixed

- **COPY text export drains a frame's rows in one pass.** `copy_export` and the row-streaming variants drained their pending buffer after every row, so each row moved everything still buffered: a `CopyData` frame holding many complete rows cost O(bytes × rows), and a 16 MiB frame of short rows took minutes. Rows are now parsed in place and the consumed prefix is shifted out once. A failing row still leaves the rows after it buffered, and only the unterminated tail can exceed the 16 MiB row cap.

## [2.0.3] - 2026-09-23

### Fixed

- **The build-time N+1 analyzer reads past lifetimes, loop labels and wrapped calls.** Its lexer took every `'` for a char literal running to the next apostrophe, so a lifetime or label (`DayScope<'_>`, `'outer:`) blanked the code after it up to an apostrophe in a later comment: the queries in between were never checked, and a pure builder could take its caller's body and read as query-executing. A quote now opens a literal only as `'x'` or an escape. An exec call whose argument list wraps onto the next line (`conn.fetch_all(` then the arguments) was invisible, so helpers written that way never counted as query-executing; the arguments are now read across lines before batching and loop dependence are judged.
- **Iterator loops no longer depend on formatting.** A `.map`, `.filter_map` or `.flat_map` on a chain begun by `.iter()`, `.iter_mut()` or `.into_iter()`, with no terminal (`.collect()`, `.next()`, `.find(..)`) since, is a loop across lines and adaptors, and a one-line closure body (`join_all(ids.iter().map(|id| load(conn, *id)))`) is a loop scope bounded by its call, so an id list built inline for one batched query stays clean. A closure-free `.map(fn)` no longer arms a phantom loop that adopted the next unrelated `{`, a later function's signature included.
- **The paced-loop exemption requires waiting on the loop's own path.** A bare `loop` counts as paced only with a directly awaited `.tick()` or `sleep(..)`, or a `select!` whose arms are all `_` with one timer, on the loop body's top level. A sleep in a branch (`None => sleep(..).await`), a `select!` arm that binds data, or a `.tick(` beside an unrelated `.await` no longer exempts every query in the loop. Builds that run the check report more real N+1 sites; across 30 source trees the only diagnostics that disappear are proven false positives.
- **`qail migrate apply` verifies array columns by element type.** `information_schema` reports an array column as `data_type = 'ARRAY'` with the element type in `udt_name` (`_uuid`, `_int4`), so post-apply verification compared an expected `UUID[]` against `ARRAY` and failed the apply. Array columns now match on element type (any number of dimensions); scalar-vs-array and element mismatches still fail, and the drift error names an array as `text[]`.
- **`qail init` links the configuration docs.** The generated config header pointed at `/docs/config`, a 404; it now links `/docs/features/configuration`.

### Security

- **rustls 0.23.45 for RUSTSEC-2026-0285 (GHSA-2mjx-qc3c-rqvc).** rustls before 0.23.45 accepted TLS 1.3 handshake messages sent at the wrong encryption level. The workspace lockfile resolves rustls 0.23.45 with aws-lc-rs 1.18.1 and rustls-webpki 0.103.15, and replaces the yanked chacha20 0.10.0 with 0.10.2. A plain `cargo update -p rustls` stops at 0.23.43; downstream lockfiles need `cargo update -p rustls --precise 0.23.45`.

### Changed

- **Crate homepages, the README and the docs header point at qail.rs.** `dev.qail.io` redirects there; the MCP endpoint stays `https://dev.qail.io/mcp`.

## [2.0.2] - 2026-09-05

### Added

- **Build-time validation reads `[project].migrations_dir`.** `qail_core::build::validate()` merged a literal `migrations/` directory beside `schema.qail`, while `qail migrate` resolved `migrations_dir` from the nearest `qail.toml`, so a crate that keeps its migrations anywhere else needed a symlink for the build and the CLI to read the same files. The validator now walks up from `CARGO_MANIFEST_DIR` and uses the nearest `qail.toml` that declares `[project].migrations_dir`, resolved against that file's directory; a nearer file that declares nothing does not mask an ancestor that does, and with no declaration `migrations/` is used as before. The key is read without `${VAR}` expansion, so a build script without `DATABASE_URL` still resolves it, and both the resolved directory and `qail.toml` are `rerun-if-changed` triggers.

### Fixed

- **rustls crypto provider is installed before any `ClientConfig` is built.** When feature unification enabled both `ring` and `aws-lc-rs` in one binary, rustls could not auto-select a provider and panicked on the first TLS use; `qail-pg` now installs the `aws-lc-rs` provider explicitly, pinned by the TLS negotiation suite in the workspace build.

### Security

- **Pool releases scrub session state before reuse.** Returning a connection to the pool previously ran only `COMMIT` (RLS checkouts) or `ROLLBACK` (raw checkouts), so session-scoped state — `SET`/`SET ROLE`, `LISTEN` registrations, session advisory locks, holdable cursors, temp tables, sequence state — survived into the next caller's checkout and could cross tenant boundaries. Every release path (checked release, rollback-and-release, leaked-connection cleanup) now appends `CLOSE ALL; SET SESSION AUTHORIZATION DEFAULT; RESET ALL; UNLISTEN *; SELECT pg_advisory_unlock_all(); DISCARD TEMP; DISCARD SEQUENCES` to the same simple-query round trip, and the client-side notification queue — including `NOTIFY` frames the server flushes during the release response itself — is cleared before the connection re-enters the pool. `DEALLOCATE ALL` and `DISCARD PLANS` are deliberately omitted so prepared-statement caches survive. The scrub applies to pool releases only; `PgDriver::clear_rls_context` on a standalone connection still runs a plain `COMMIT` and leaves caller-owned session state (advisory locks, listens, temp tables) untouched.
- **The undrained notification queue is bounded.** A server streaming unsolicited `NotificationResponse` frames while the client was blocked in a receive loop could grow the per-connection notification buffer without limit; the 64 MB per-frame cap never bounded the aggregate. Every receive path that buffers notifications — including the dedicated `recv_notification` drain — now fails closed at 8192 undrained notifications, and any single notification over 16 KB (double what a real PostgreSQL server can produce) is rejected outright, bounding worst-case buffered memory. On overflow the connection reports a protocol error, is marked desynced, and is destroyed instead of returning to the pool.
- **COPY text export bounds the cross-frame row accumulator.** `copy_export` and the row-streaming variants accumulated bytes until a newline arrived, so a stream of newline-free `CopyData` frames grew memory without bound. A single text row is now capped at 16 MB, matching the replication `XLogData` cap; oversized rows fail closed with a protocol error.
- **The `sslmode=prefer` plaintext fallback matches an exact sentinel.** The decision to retry in plaintext after a rejected SSLRequest was gated on a substring match against a human-readable message, which a future wording change could have widened until TLS handshake or certificate failures fell back silently. The fallback now requires full-string equality with the one sentinel emitted when the server answers the SSLRequest with a non-`'S'` byte; handshake and certificate failures keep failing closed, and a mock-server suite pins all four negotiation outcomes.

### Removed

- **Unused `postgres-protocol` dependency dropped from `qail-pg`.** The wire codec is fully hand-implemented; the crate was declared but never referenced.

## [2.0.1] - 2026-08-31

### Fixed

- **Build-time migration merge tolerates type restatements.** An applied migration is re-parsed over the pulled schema on every build, and its spelling is often less specific than what the database reports back: bare `VARCHAR` is applied as `VARCHAR(255)` and pulled back with the length, bare `DECIMAL` comes back with a precision, and an enum declared before later `ADD VALUE`s keeps its original value list forever. Each of those raised `conflicting column type`, which aborted the whole merge — `validate()` then ran against a partially merged schema, silently dropping every remaining migration from build-time query validation. Same-family Varchar/Decimal precision restatements and same-name enums whose value sets are supersets/subsets of each other now merge, keeping the pulled type as ground truth; genuinely different types remain a hard error.
- **Migration merge order is deterministic.** `merge_migrations` sorts migration paths before merging instead of relying on filesystem `read_dir` order, so merge results — and, when a file fails to parse, the set of migrations that made it into the schema — no longer vary by platform.

## [2.0.0] - 2026-08-25

### Fixed

- **RLS predicates are always relation-qualified.** `with_rls()` now emits the primary tenant/owner predicate with the relation alias, or the base table name when no alias exists. Joined queries whose primary and joined relations both carry `tenant_id`/owner columns no longer fail at runtime with PostgreSQL `42702` (`column reference is ambiguous`). Qualification also applies to UPDATE/DELETE filters, global `IS NULL` scoping, and `ON CONFLICT DO UPDATE … WHERE`.
- **Schema-qualified scope de-duplication preserves CROSS-join isolation.** `public.orders.tenant_id`, `orders.tenant_id`, and bare `tenant_id` resolve to the same primary scope column, while a schema-qualified joined relation remains distinct. Injecting the primary predicate therefore replaces stale caller scope without deleting the predicate of a registered CROSS-joined relation.
- **Idempotent payload stamps collapse without permitting scope override.** Repeating the exact same `set_value`/`set_coalesce` payload assignment produces one entry, fixing INSERTs built as `.with_rls(ctx)?.set_value("tenant_id", ctx.tenant_id())`. A conflicting duplicate remains in the AST so the PostgreSQL encoder fails closed with `assigns column more than once`; a later builder call cannot silently replace the tenant/owner value injected by `with_rls()`. Qdrant upserts likewise accept an identical repeated point id but continue to reject conflicting ids as `AMBIGUOUS_POINT_ID`.
- **Array-membership JOIN conditions encode correctly on the PostgreSQL wire path.** A JOIN `Condition` with `is_array_unnest` now emits `EXISTS (SELECT 1 FROM unnest(...))`, matching the core transpiler and preventing the invalid `uuid[] = uuid` form that PostgreSQL rejects with `42883`. Unsupported pattern operators fail during encoding instead of degrading into malformed SQL.
- **Build validation rejects out-of-scope aggregate qualifiers.** Qualified `GROUP BY` and `DISTINCT ON` entries must name the active FROM relation, a joined relation, or its declared alias. Unknown aliases, real-but-unjoined tables, alias-hidden relation names, and visible-but-unjoined CTEs are hard schema errors with source locations instead of `42P01` failures at runtime.

## [2.0.0-rc.1] - 2026-08-24

### Removed (2.0 — migration notes)

Every item below is a public surface that 1.x retained for compatibility and 2.0 deletes. Nothing in the workspace consumed them.

- **The agent identity plane.** `RlsContext.agent_id`, `RlsContext::agent`, `RlsContext::tenant_and_agent`, `has_agent`, the `app.current_agent_id` session GUC, and the gateway's `claims["agent_id"]` → RLS mapping. An `agent_id` JWT claim remains an ordinary flattened claim but can no longer alter the derived RLS context (test-enforced), and no context shape emits the agent GUC (test-enforced). Ordinary application columns named `agent_id` and schema/codegen support for them are unaffected. *Migration for DB policies that reference the GUC:* `current_setting('app.current_agent_id', true)` now returns `NULL`, so an `agent_id = current_setting(...)::uuid` OR-branch silently never matches — while `current_setting('app.current_agent_id')` **without** `missing_ok=true` **throws** because the GUC is never set. Audit and migrate such policies (drop the branch, or re-point it at `app.current_user_id`) **before** deploying v2.
- **The function-pointer GSS callback.** `GssTokenProviderEx` is now canonical under the name **`GssTokenProvider`** (`Arc<dyn Fn(GssTokenRequest) -> Result<Vec<u8>, String> + Send + Sync>`), and the setters are `gss_token_provider(...)` on `PgDriverBuilder` and `PoolConfig` (or set the `ConnectOptions.gss_token_provider` field directly). The old stateless `fn(EnterpriseAuthMechanism, Option<&[u8]>)` type and its separate `_ex` setters are gone. *Migration:* wrap the callback in `Arc::new(|req: GssTokenRequest| { ... })`; `GssTokenRequest` carries the mechanism, server token, and a per-handshake `session_id`. The internal system GSS FFI is unchanged.
- **The JWT `user_id` alias for `sub`.** Tokens must carry canonical `sub`; a signed token with only `user_id` is rejected (test-enforced).
- **`auth_mode=compat`.** `default`, `scram_only` and `gssapi_only` remain; `production_strict` semantics are unchanged.
- **The `io_uring` feature alias in `qail-pg`.** `native-io-uring` is the real feature (`--features native-io-uring`). Runtime configuration names — `[postgres].io_uring`, `?io_uring=true`, `QAIL_PG_IO_BACKEND=io_uring` — are unchanged. The gateway's `legacy-raw-tests` feature is renamed `manual-tests` (same gated test files).
- Documentation drift corrected, not removed features: the REST aggregation endpoint is `GET /api/{table}/aggregate` only (the documented `_aggregate` compat alias never had a route), and `qail-pg` cancel keys are bytes-native only (the README's "legacy i32 wrappers" no longer exist).

- **`qail-encoder` crate (C ABI).** The 23 exported C functions, the `libqail_*` static-library release matrix (`build-libs.yml`, the `build-static-libraries` job and its assets in `publish.yml`) and the crate's workspace membership are gone. *Migration:* there is no C ABI in 2.0. Embed via the Rust crates, the WASM binding (`wasm/`), or a SDK; the internal system GSS FFI is unaffected.
- **SQLite, DynamoDB and MongoDB transpilers.** `Dialect::SQLite`, `transpiler::ToDynamo`, `transpiler::ToMongo`, the `sqlite` value of the CLI `--dialect` flag and of the MCP `qail_parse_query` / `qail_transpile_query` `dialect` argument. PostgreSQL is the only SQL target; `ToQdrant` is unchanged. *Migration:* `Dialect` now has the single variant `Postgres`; `to_sql_with_dialect(Dialect::default())` keeps working. Remove any `Dialect::SQLite` match arms and `dialect: "sqlite"` tool arguments.
- **Deprecated SDK aliases.** Swift `FilterOp.neq`; Kotlin `FilterOp.NEQ` and `FilterOp.IS`. *Migration:* `.ne` / `NE`; `IS_NULL` / `IS_NOT_NULL`.
- **RLS registry compatibility conveniences.** The infallible `rls::tenant::lookup_tenant_column` / `rls::owner::lookup_owner_column` (a poisoned registry read as `None`, i.e. "unregistered"), the mode-neutral `register_tenant_table(s)` / `register_owner_table(s)` / `load_tenant_tables` / `load_owner_tables`, the `TenantRegistry` / `OwnerRegistry` types, and `ScopeModeCoordinator`. *Migration:* register at the application boundary with `rls::init_scope_registries(&schema)` or `rls::init_scope_registries_from_tables(tenant, owner)` (or `declare_no_scoped_tables` / `declare_policy_only_isolation`); read with the fallible `rls::tenant::try_lookup_tenant_column` / `rls::owner::try_lookup_owner_column` (`Result<Option<String>, String>`). `rls::tenant::scoping_applies` is now fallible (`Result<bool, String>`) for the same reason.

### Security
- Updated `h2` to `0.4.16`, fixing RUSTSEC-2026-0258 (unbounded empty DATA frames).
- Updated the TypeScript SDK's transitive `nanoid` dependency to `3.3.18`, fixing GHSA-2v37-7h3g-55p8.

### Added
- **Owner (user) scope for RLS.** A table may declare `owner <column>` inside its block in `schema.qail` (beside `enable_rls`). `with_rls()` then injects `<column> = ctx.user_id` — filter on reads/updates/deletes, payload on inserts, owner-column mutation refused on updates — alongside any tenant scope (both predicates AND), on the primary relation, on nested CTE/subquery/set-op relations, and on JOINed relations (INNER/LEFT/LATERAL via ON, CROSS via WHERE; RIGHT/FULL refused with `RlsJoinKindUnsupported`). Owner columns are declared, never inferred from names like `user_id`. Runtime registry: `qail_core::rls::owner`. MERGE on an owner-scoped table returns `RlsOwnerMergeUnsupported` rather than running unscoped.
- **Scope registries are declared at the application boundary, and `with_rls()` refuses to run until they are.** `qail_core::rls::init_scope_registries(&schema)` populates the tenant AND owner runtime registries from the canonical migrate-parser schema; `declare_policy_only_isolation(reason)` is the explicit alternative for a process that relies on PostgreSQL policies alone (AST injection off, reason recorded). Until one of them — or `init_scope_registries_from_tables` / `declare_no_scoped_tables` — runs, `with_rls()` returns `RlsRegistryUninitialized`. The mode is **sealed one-way** (`rls::ScopeModeCoordinator`): the first declaration wins and the conflicting one returns `ScopeModeConflict`. **The initialization invariant is enforced at the boundary:** `Initialized` is published only after both registries are populated AND at least one table is registered — an empty result returns `ScopeInitError::NoScopedTables` (say it explicitly with `declare_no_scoped_tables(reason)` if intended), and a registry that could not be filled or counted (poisoned lock) returns `ScopeInitError::RegistryUnavailable` with the mode untouched — on every boundary path, including the programmatic `init_scope_registries_from_tables` and `declare_no_scoped_tables`; no security decision is derived from a poisoned registry read as zero. At runtime, `with_rls()` looks tables up through the fallible `try_lookup_tenant_column` / `try_lookup_owner_column` (`Result<Option<String>, _>`) on every relation it visits — primary, joined, CTE, merge source — and a poisoned registry is `QailBuildError::RlsRegistryUnavailable`, never "unregistered". The fallible `try_lookup_*` functions are the only public reads, both global registries are private, and registration happens only through the boundary APIs — there is no public path that leaves the process `Initialized` with no scoping metadata (see *Removed* above for the 1.x conveniences this deletes). The standalone gateway declares on startup; the **embedded** gateway constructor deliberately does not, because the host binary owns that decision. Library code never mutates the registries on your behalf.
- `qail pull` carries `owner <column>` declarations forward from the existing `schema.qail` (they have no DDL footprint, so introspection cannot recover them) and reports any it had to drop because the column no longer exists. Only a genuinely absent file is treated as "nothing to preserve"; any other read failure refuses the overwrite. The file is replaced via a uniquely-created (`create_new`) sibling temp file + rename, preserving the existing file's permissions, so concurrent pulls never blend.
- **`OnConflict.where_conditions`** — `ON CONFLICT DO UPDATE … WHERE`. `with_rls()` uses it to gate the update arm of an upsert by the same tenant/owner predicate as the insert payload, and refuses conflict assignments to the scope column. Previously a guessed conflict key could update another scope's row.
- **`qail_core::rls::channel`** — the gateway's scoped LISTEN/NOTIFY channel derivation (`scoped_channel`, `scoped_channel_for`, `live_query_channel`) now lives in core, and **`Qail::notify_scoped(&ctx, fragment, payload)`** is its producer-side half. Application code no longer re-implements the naming convention, which is now `t_{len}_{tenant}_{fragment}` / `u_{len}_{user}_{fragment}` so tenant-shaped and user-shaped scopes can never collide on an equal id.
- **Gateway `channel_policies`** in `policies.yaml`: authorization for manual WebSocket `subscribe` fragments, evaluated *before* LISTEN. Patterns expand `$user_id`, `$tenant_id`, `$role` and JWT claims and accept `*` wildcards. Absent → unchanged behaviour; once any entry exists, an unmatched fragment is denied.
- Gateway `subscribe` accepts a tenant-less authenticated user and scopes the channel on `user_id`, giving consumer-shaped deployments per-recipient channels.
- Build audit: **`.with_rls()` scopes NOTHING`** warning when a query on an `rls` table that declares neither `tenant_id` nor `owner` carries `.with_rls()` — the call injected no predicate at runtime, so the green build was false. `.with_rls_policy()` is the explicit, exempt opt-out for policy-delegated isolation, recognised in chain, late-bound (`cmd.with_rls_policy(ctx)` at the execution site) and helper-parameter forms alike.

### Changed
- **Source-breaking for struct-literal constructors:** new public fields `OnConflict.where_conditions`, `migrate::Table.owner_column`, `build::TableSchema.owner_column`, and `build::QailUsage.rls_policy_delegated`. Builder methods and `Default` are unaffected; external code that constructs these structs literally or destructures them exhaustively must add the field. Manual `subscribe` channel names changed from `{len}_{tenant}_{fragment}` to `t_{len}_{tenant}_{fragment}`. These warrant a major version.

### Fixed
- **`with_rls()` fails closed on a registered table whose scope the context lacks.** It previously returned the query untouched for any non-global context without a tenant — even on a tenant-registered table — so a dropped tenant claim turned every `.with_rls()` into a silent no-op. It now returns `RlsScopeMissing { table, scope, column }`. Unregistered tables keep the documented no-op.
- **Empty UUID GUCs always emit the nil UUID.** `context_to_sql*` substituted `00000000-…` for an absent `tenant_id` only on global contexts; a user-only context set `''`, which any `current_setting(...)::uuid` policy turns into a query-time cast error (PostgreSQL does not short-circuit `OR`). `app.current_tenant_id` and `app.current_user_id` are now nil when absent. (`app.current_agent_id` is not emitted at all — see the agent-plane removal above.)
- Manual `subscribe` refuses the reserved `qail_table_`/`qail_lq_` live_query namespaces, closing a path that LISTENed on the live_query wake-up channel without the live_query authorization chain.
- The gateway forwards a NOTIFY payload to a client only for channels that client manually subscribed to. Live-query wake-up payloads were previously forwarded verbatim to every live-query subscriber of the table.
- Channel-policy placeholder values are matched literally: a `user_id` or claim containing `*` no longer widens the pattern.
- The TypeScript, Swift, Kotlin, and Dart SDKs now send the gateway's canonical WebSocket messages (`type: "subscribe"` / `type: "unsubscribe"`) instead of the retired `action: "listen"` / `action: "unlisten"` shape.
- The migrate parser rejects anything after the table name in a `table … {` header instead of silently folding it into the name (which reached DDL as `CREATE TABLE listings owner=seller_id`).
- Scope-predicate de-duplication is qualifier-aware (tenant AND global contexts — `scope_to_global` shares the same path): injecting `a.tenant_id = …` no longer discards a `b.tenant_id = …` predicate from a second CROSS-joined registered relation. A qualifier names a different relation only when it is one of the query's join qualifiers; stray qualifiers still resolve to the primary relation so a user-supplied `orders.tenant_id` spoof is still replaced.
- Nested-relation traversal covers `OnConflict.where_conditions`, so a subquery inside `ON CONFLICT … WHERE` on a registered table is scoped.

  **Behavior change:** `with_rls()` on a tenant-registered table with a context lacking a tenant scope (e.g. `RlsContext::empty()` or `RlsContext::user(..)`) is now an error instead of an unscoped query.

- **Migration policy no longer depends on the invocation directory, and no longer fails open.** `load_migration_policy()` read a bare relative `"qail.toml"` against the process working directory and turned a missing file into the default `require-flag` — which `--allow-destructive` satisfies. A `destructive = "deny"` could therefore be bypassed by running from a directory the policy file did not cover, with nothing printed to say the policy had not loaded. The second, sharper case needed no wrong directory at all: a `qail.toml` that resolves the project but declares no `[migrations.policy]` hit the same silent fallback, so a `deny` living in a sibling config governed only the paths that happened to run beside it. Three changes close this:
  - The policy is resolved by walking from the current directory to the filesystem root, taking the nearest `qail.toml` that declares `[migrations.policy]`; a nearer file without one no longer masks an ancestor that has one. This matches the existing ancestor walks in the LSP and `schema_tools`, which `policy.rs` was the sole holdout from.
  - Destructive operations **fail closed** when no file declares a policy. The permissive default is fine for a project that never drops anything; it is not a safe silent answer to "may I drop this column?". Non-destructive migrations are unaffected — the guard fires only once a destructive operation is detected, and the error names the file it read and the table to add.
  - Every run prints the resolved policy and its source file, and warns when several `qail.toml` files on the walked path declare conflicting policies rather than silently picking a winner.

  **Behavior change:** a destructive migration that previously ran under `--allow-destructive` with no `[migrations.policy]` declared anywhere will now be refused until a policy is declared. The receipt already recorded `policy_destructive`, but only after apply — an audit record, not a preflight check.

- **`migrations_dir` is resolved against the file that declares it.** `resolve_deltas_dir()` read the same bare relative `"qail.toml"`, then resolved the declared `migrations_dir` against the *process working directory* rather than the config's own directory. A perfectly ordinary `migrations_dir = "../db/deltas"` in a subdirectory config therefore named a different directory depending on where `qail` ran, and `qail migrate apply` from anywhere that was not the project root failed with `No deltas/ directory found`. Three silent fallbacks are gone with it:
  - Read and parse failures were swallowed by `if let Ok(…)`, so a malformed `qail.toml` quietly resolved to the default `deltas/` — applying a different set of migrations than the config named, with no diagnostic.
  - A `migrations_dir` that was declared but did not exist also fell through to `deltas/`. It is now an error naming both the declared value and the path it resolved to.
  - The `deltas/` default is now located beside the project config rather than relative to the working directory.

  Resolution walks ancestors and prefers the nearest `qail.toml` that declares `migrations_dir`, so a nearer config that declares none no longer masks an ancestor that does — the same rule the policy lookup uses, via a shared `project::ancestor_configs` walk so the two cannot drift apart.

  **Behavior change:** commands that previously failed with `No deltas/ directory found` when run from a subdirectory now resolve the project's migrations, and a malformed or wrong `migrations_dir` is an error instead of a silent fallback.

## [1.4.0] - 2026-08-07

### Added
- **View privilege model (`security_invoker`):** Views can now declare `view <name> security_invoker $$ … $$`. A plain PostgreSQL view reads its base tables with the *view owner's* privileges, so a view over an RLS-protected table evaluates that table's policies as the owner and silently bypasses them. Views previously had no way to express otherwise — no field on `ViewDef`, no DSL syntax, nothing in the emitted SQL. The flag now parses, renders back out, compiles to `CREATE VIEW … WITH (security_invoker = true)`, and is read back from `pg_class.reloptions` on `qail pull`. That last part is load-bearing: `pg_views` carries no storage options, so without it a pull would drop the flag and the next apply would quietly re-open the bypass. Owner-rights remains the default, matching PostgreSQL — flipping it would change the meaning of every existing schema on its next apply, including views that are deliberately owner-rights because they serve public reads with no tenant context.
- **Grant introspection in `qail pull`:** `pull` previously introspected no privileges at all, so `schema.qail` was silent about who can read what. A relation created without a grant to the application role looked perfectly healthy in the schema and failed only at runtime as `[42501] permission denied`, with nothing to diff against. `relacl` is now parsed into `schema.grants` (non-owner entries only; the owner's is implied by ownership). Verified against a live 217-table database: **229 grants recovered where there were previously zero.** Privileges with no `schema.qail` spelling — `TRUNCATE`, `REFERENCES`, `TRIGGER`, `MAINTAIN`, `WITH GRANT OPTION` — are reported on stderr rather than dropped, since a silently narrowed grant is the same class of bug.
- **`rls::tenant::scoping_applies()`:** lets call sites and audits assert that tenant scoping was actually applied. Documents that `with_rls` **fails open** on unregistered relations — it returns the query unscoped while the call site reads as scoped.
- **Remote MCP server:** Added the public, stateless Streamable HTTP service at `https://dev.qail.io/mcp`, backed by the same QAIL parser compiled to WebAssembly plus source-derived documentation, resources, and prompts.
- **Dart SDK (`sdk/dart`):** pure-Dart client for Flutter and server-side Dart, mirroring the Swift/Kotlin surface — fluent builders, raw DSL (`/qail`, `/qail/fast`, `/qail/batch`), transactions, realtime WebSocket subscribe, raw HTTP verbs, and structured `QailError`. Typed rows use explicit `fromJson` decoders (Dart generics are not reified). WS auth mode resolves per platform: `header` on `dart:io`, `query` on web (browsers cannot set handshake headers).
- **TypeScript SDK:** `queryFast()` (`/qail/fast`), transactions (`beginTxn()` → query/commit/rollback/savepoint with `X-Transaction-Id`), and `ResponseMetadata`/`request_id` on responses and errors.

### Fixed
- **`aclitem` parser, quoted role names:** the parser now records the `=` separator during the scan rather than searching for it afterwards. A quoted role name may contain both a comma and an `=`, and splitting after quote-stripping cut such a name in half.
- **MCP release freshness:** Regenerated the public MCP knowledge corpus and Worker metadata from the v1.3.6 tree so the service no longer advertises or teaches v1.3.5 after the security release.
- **TypeScript SDK drift (breaking, `@qail/client` 0.2.0):** realigned response shapes with the gateway — `QueryResponse` is `{rows, count, metadata?}` (was `{data, rows_affected, columns}`), `MutationResponse` is `{data, count?, metadata?}` (was `rows_affected`), `batch()` sends the `{"queries": [...]}` envelope and returns `BatchResponse {results, total, success, metadata?}` (was a raw array body returning `BatchResult[]`), `QailError.detail` renamed to `details`.

### Changed
- **Versioning/docs:** Bumped the Rust workspace crates and current install/docs references to `1.4.0`.

## [1.3.6] - 2026-07-20

### Security
- **PostgreSQL SCRAM dependency correctness:** Updated `cmov` to `0.5.4`, fixing incorrect constant-time selection results on AArch64 when high register bits are set. The dependency reaches `qail-pg` authentication through `postgres-protocol`.
- **Gateway concurrency dependency safety:** Updated `crossbeam-epoch` to `0.9.20`, addressing the invalid pointer dereference reported as RUSTSEC-2026-0204 in the gateway's metrics and cache dependency paths.
- **VS Code packaging dependencies:** Updated `form-data` to `4.0.6` and `markdown-it` to `14.3.0` through `@vscode/vsce` `3.9.2`. These dependencies are confined to extension build tooling.

### Fixed
- **Rust 1.97 release compatibility:** Updated formatting and Clippy findings so formatting, panic safety, workspace Clippy, and the Linux `io_uring` Clippy gate can pass on the release toolchain.

### Changed
- **Versioning/docs:** Bumped the Rust workspace crates and current install/docs references to `1.3.6`.

## [1.3.5] - 2026-06-29

### Fixed
- **CI formatting compatibility:** Applied the Rust stable `1.96.0` rustfmt shape required by the GitHub Actions formatting job.

### Changed
- **Runtime audit hardening:** Continued the unsafe panic/clone audit across core, gateway, LSP, Qdrant, and transaction paths, including production clippy suppression cleanup, lower-copy REST/event handling, LSP schema/document cache clone reductions, and safer owned-value conversion paths.
- **Versioning/docs:** Bumped the Rust workspace crates and current install/docs references to `1.3.5`.

## [1.3.4] - 2026-06-22

### Security
- **PostgreSQL io_uring transport is now explicit opt-in:** Linux `io_uring` plain-TCP transport no longer auto-enables just because the kernel and `qail-pg/io_uring` feature support it. Tokio remains the default backend unless `[postgres].io_uring = true`, `?io_uring=true`, `PoolConfig::io_uring(true)`, `ConnectOptions::with_io_uring(true)`, or `QAIL_PG_IO_BACKEND=io_uring` explicitly opts in.

### Added
- **Workflow payment origin metadata:** Charge workflow steps can now carry an `order_origin` such as `whatsapp`, `mcp`, `web`, `ios_app`, `android_app`, or `api` so providers and downstream order records keep channels separated.

### Fixed
- **Workflow charge idempotency and display safety:** Charge side effects now default their provider idempotency key to the stable workflow side-effect operation id when the app does not provide one, and stored charge context uses redacted display-safe payment payloads instead of provider raw data.

### Changed
- **Versioning/docs:** Bumped the Rust workspace crates and current install/docs references to `1.3.4`.

## [1.3.3] - 2026-06-18

### Added
- **PostgreSQL workflow storage backend:** Added `qail-workflow-postgres` as the Flow Ledger storage layer for persisted workflow state, leases, operation idempotency, side-effect replay, and timeout due-row discovery.
- **Workflow production documentation:** Expanded public crate and mdBook docs with the platform map, native access-policy semantics, tenant-first RLS boundaries, and Flow Engine/Flow Ledger operational guidance.

### Fixed
- **Workflow ledger invariants:** Hardened Postgres-backed workflow storage around stale started ledgers, failed side effects, timeout claim clocks, scheduler-scoped timeout operations, lease owner fencing, and timeout fallback checkpoint scheduling.
- **Side-effect replay identity:** Scoped workflow side-effect operation IDs by state generation so workflows that revisit the same state/step path do not collide with completed work from an older generation.
- **Timeout fallback execution:** Timeout fallback replay now respects deadline budgeting instead of overrunning caller-provided timeout windows.

### Changed
- **Repository hygiene:** Removed stale tracked local artifacts from the repository root, including the placeholder `qail.toml`, misplaced Grafana `log` dump, and ignored `.cargo` linker override. Refreshed `PERFORMANCE.md` as a current benchmark entry point instead of stale `v0.14.x` numbers.
- **Versioning/docs:** Bumped the Rust workspace crates and current install/docs references to `1.3.3`.

## [1.3.2] - 2026-06-12

### Fixed
- **PostgreSQL protocol hardening:** Tightened fast-path backend control-frame validation, frontend send/flush handling, prepared statement lifecycle checks, and pooled raw connection cleanup expectations so malformed or stale protocol state fails closed instead of re-entering the pool.
- **Native AST and parser validation:** Hardened QAIL grammar, schema/query-file parsing, native MERGE processing, identifier handling, and expression encoding against malformed shapes, unsafe references, and drift-prone parser edge cases.
- **MERGE live behavior:** Added real PostgreSQL coverage for complex MERGE expressions, CTE/query sources, RLS-scoped update/insert/delete flows, and invalid builder ASTs that must fail before mutating PostgreSQL.
- **Panic-safety release gate:** Removed remaining runtime panics from legacy COPY/time helper paths, fixed redundant parser cloning flagged by the strict gate, and documented FFI output cleanup safety for the encoder crate.

### Changed
- **Release validation:** Re-verified the release with the full Rust workspace tests, Clippy, and live PostgreSQL 18 lab coverage for cursor cleanup, set operations, recursive CTEs, access-checked execution, MERGE, legacy integration, and seeded RLS behavior.

## [1.3.1] - 2026-06-12

### Note
- Superseded by 1.3.2 before a complete workspace publish. The partial crates.io run published `qail-core` only; use 1.3.2 for the coherent workspace release.

## [1.3.0] - 2026-06-04

Detailed changelog: [QAIL.rs v1.3.0: Native Vertical Policy and the Audit Pass Behind It](https://qail.rs/blog/qail-rs-v1-3-0-deep-audit-hardening)

### Added
- **Native vertical access policies:** Added `qail_core::access` as a first-class policy layer for operation and column access before an AST reaches PostgreSQL. `AccessPolicy`/`AccessContext` support deny-by-default table policies, role and scope requirements, per-operation allow/deny rules, read/write/returning `ColumnRule`s, wildcard table fallback, super-admin bypass via `SuperAdminToken`, and TOML/JSON policy loading.
- **Gateway native policy integration:** Added opt-in `[access]` configuration and `GatewayConfig::access_policy_path` support so the gateway can enforce native vertical policy across REST CRUD, nested/expanded reads, RPC probes, QAIL text/binary/batch endpoints, transaction queries, and WebSocket/live-query paths. This complements PostgreSQL RLS: RLS remains the horizontal row boundary, while QAIL native policy handles vertical table/operation/column boundaries.

### Fixed
- **PostgreSQL prepared statement correctness:** Hot statement promotion now happens only after successful parse, stale hot statements are evicted on preprepare failure, cached statements survive execute errors, stale prepared AST handles are reparsed, stale single-statement state is cleared, prepared statement identity is aligned, and NOTIFY flushes drain before returning.
- **Migration and schema verification:** Composite foreign-key options are preserved through schema parse/diff/apply paths, strict migrations support composite foreign-key options, state diff rejects composite foreign-key drift, table constraints are verified after apply, and seeded RLS/auth fixtures now match the tenant GUC contract.
- **Access-policy validation:** MERGE source subqueries and transaction subqueries are fully validated, policy numerics reject invalid values, and `ON CONFLICT`/MERGE value expressions require read access when they depend on existing row data.
- **Gateway numeric and tenant safety:** Qdrant JSON integer drift is rejected, oversized REST integers and precise numeric responses are preserved, branch replay integers compare exactly, transaction subqueries are guarded, and REST write tenant-guard exemptions are honored only where explicitly allowed.
- **Workflow runtime safety:** Transition guards are counted per run, charge amounts are validated before execution, and branch resume cursors reject drift instead of resuming against a mismatched workflow path.
- **Encoder and vector protocol safety:** Null bind batch parameters and zero-parameter binds are preserved, and Qdrant vector floats are encoded little-endian for stable cross-platform binary payloads.
- **SDK URL safety:** TypeScript, Kotlin, and Swift SDK builders now encode table and ID path segments so `/`, `?`, `#`, and similar characters cannot alter the generated REST route.

### Changed
- **Release validation:** The 1.3.0 line was verified with the full Rust workspace tests, Clippy, TypeScript/Kotlin/Swift SDK tests, and live PostgreSQL lab coverage for strict migrations, MERGE, access checks, seeded RLS, and gateway native vertical access policy behavior.

## [1.2.1] - 2026-05-28

### Fixed
- **Schema parser compatibility:** Accept pulled PostgreSQL schema details including table-level `enable_rls`/`force_rls` directives, multi-word column types such as `DOUBLE PRECISION` and `TIMESTAMP WITH TIME ZONE`, and comment text containing quoted examples.

## [1.2.0] - 2026-05-26

### Fixed
- **PostgreSQL protocol fail-closed behavior:** Hardened COPY, LISTEN/NOTIFY, replication streaming, pooled fetch, driver fetch, query, and pipeline paths so malformed backend ordering, bad stream frames, unexpected EOF, and corrupted protocol messages mark affected connections as desynchronized instead of returning them to normal reuse.
- **PostgreSQL SQL boundary safety:** Tightened NUL and UTF-8 handling across savepoints, legacy string SQL rendering, AST-native SQL buffers, gateway explain SQL, COPY text decoding, backend wire decoding, and URL percent-decoding so invalid input fails closed instead of being silently stripped, replaced, or converted to empty SQL.
- **PostgreSQL live regression coverage:** Re-ran real PostgreSQL 18 lab coverage for MERGE, set operations, recursive CTEs, cursor cleanup, COPY callback recovery, LISTEN/NOTIFY payloads, savepoint rejection, and NUL query rejection.

## [1.1.1] - 2026-05-24

### Fixed
- **PostgreSQL live migration introspection:** Hardened CLI schema pulls and shadow verification against generated columns, identity defaults, expression indexes, enum extensions, and composite foreign-key drift.
- **PostgreSQL migration replay safety:** Tightened migration risk and verification paths so live post-apply checks compare constraints, defaults, generated expressions, indexes, and extension dependencies against the real database state.
- **Branch overlay and merge coverage:** Restored live PostgreSQL audit paths for merge/set-operation/recursive-CTE behavior and verified bad overlay replays fail closed instead of silently applying invalid rows.

## [1.1.0] - 2026-05-23

### Added
- **Durable webhook outbox:** Gateway mutation triggers now persist webhook deliveries through an outbox path with bounded dispatch behavior.
- **Tenant and policy regression coverage:** Added focused red-team coverage for tenant-guarded query surfaces, policy-filter injection, mutation column policies, branch overlays, Qdrant upserts, idempotency, transactions, and workflow resume/checkpoint behavior.
- **Branch overlay sequencing:** Added monotonic branch row sequencing and live branch merge/read ordering coverage for deterministic copy-on-write behavior.

### Changed
- **Stable runtime surface:** Centered the supported execution surface on PostgreSQL and Qdrant while retaining SQLite, DynamoDB, and MongoDB transpiler compatibility symbols for 1.x consumers.
- **Gateway mutation/event semantics:** REST create/upsert/update/delete paths now use stricter tenant, policy, trigger, cache invalidation, and branch-overlay handling, including conflict-update event classification.
- **Query execution hardening:** Gateway text/binary/batch/transaction handlers now apply tenant guards, allow-list checks, cache behavior, branch context, and RLS policies more consistently across nested, CTE, source-query, and transaction paths.
- **Driver and encoder behavior:** PostgreSQL DML/CTE/set-op encoding, pooled connection release behavior, cached pipeline reconciliation, branch SQL, and live integration coverage were tightened.
- **LSP and analyzer behavior:** Completion and N+1 analysis paths now account for schema and semantic query context more accurately.

### Fixed
- **Workflow engine correctness:** Fixed nested `ForEach` context preservation, wait-event resume validation, timeout fallback execution, and transition checkpointing/idempotency risks.
- **Tenant boundary enforcement:** Hardened tenant guards for `INSERT ... SELECT`, joins, CTEs, set ops, source queries, REST responses, and branch overlays.
- **Policy enforcement gaps:** Enforced create/update requirements for upserts, write-side column policies, source-query create filters, branch overlay policy filters/projection, and Qdrant policy filters.
- **Qdrant multi-tenant safety:** Tenant-scoped Qdrant upserts now namespace point IDs, preserve original IDs in hidden payload metadata, and enforce tenant/policy boundaries before mutation.
- **Branch overlay correctness:** Branch list/get reads now apply overlay operations chronologically, enforce policy filters and post-policy projection, and branch merges now apply rows in global sequence order.
- **Idempotency and transactions:** Transaction endpoints bypass response replay caching, and transaction/session limits, DDL guards, and cache fingerprints were tightened.
- **Webhook consistency:** Mutation webhook payloads now better preserve old/new row state and avoid blind create semantics for conflict-update upserts.

### Removed
- **Obsolete PostgreSQL examples and live stress artifacts:** Pruned stale `qail-pg` examples and moved retained live coverage into focused ignored integration tests.

## [1.0.0] - 2026-05-20

### Added
- **gRPC Connection State Machine**: Introduced concurrent reconnection protection in the Qdrant vector engine using a connection generation counter (`ConnectionState`). Added robust concurrent reconnection tests.
- **Webhook Scaling**: Scale out webhook events with an increased semaphore limit from 64 to 512, paired with a timeout mechanism to prevent memory growth under load.

### Changed
- **Connection Pool Locking**: Replaced async-wait locking in the Qdrant connection pool with sync standard-library mutex `unwrap()` calls, improving reliability under load.
- **Policy Filter Injection**: Shifted policy filters to a cleaner structured approach, allowing unrestricted and safe policy conditions.
- **Gateway Overlays**: Shifted branch overlays to an index-based lookup, optimizing update and delete operation lookups.
- **Release Stability**: Promoted QAIL to 1.0.0 Stable, declaring API complete and production-grade.

### Fixed
- **Gateway Dead Code**: Addressed and cleaned up dead code warnings in the gateway event engine.
- **Event Engine Formatting**: Standardized and formatted code blocks inside the gateway event system.

## [0.28.0] - 2026-04-27

### Removed

- **RLS builder compatibility alias:** removed `try_with_rls()`; `with_rls(&ctx)` is the fallible RLS builder API.
- **Implicit relation join compatibility alias:** removed `try_join_on()`; `join_on(...)` now carries the fallible relation lookup contract directly.
- **Binary command encoder alias:** removed `try_encode_cmd_binary()`; `encode_cmd_binary()` is the fallible binary AST encoder.
- **Analyzer legacy mode:** removed unused `AnalysisMode::Regex`; non-Rust source scanning reports `TextSemantic`.
- **String-only build validation wrapper:** removed `validate_against_schema()`; use `validate_against_schema_diagnostics()` for structured diagnostics.
- **PostgreSQL cancel-key compatibility wrappers:** removed legacy `i32` cancel-key accessors and wrappers; use bytes-native cancel-key APIs.
- **Build-error string conversion:** removed the broad `From<QailBuildError> for String` compatibility conversion.

### Fixed

- **Panic-safety surfaces:** builder and encoder runtime paths now keep malformed payloads, ambiguous relation metadata, and size-limit failures on structured fallible paths instead of compatibility wrappers.
- **RLS positional insert handling:** positional insert payloads without explicit columns now return a build error when RLS cannot safely inject tenant scope.
- **CLI timestamp fallback:** timestamp helpers no longer rely solely on the system `date` command in restricted environments.

### Changed

- **Tenant-first runtime docs:** gateway and driver documentation now consistently describe `tenant_id`, `current_user_id`, `current_agent_id`, and `is_super_admin`; legacy `operator_id` JWT claims are not mapped into tenant scope.
- **PostgreSQL AST encoder naming:** count-query encoder helpers were renamed to match their actual behavior.
- **Versioning/docs:** bumped Rust workspace crates and current docs/install/readme references to `0.28.0`.

## [0.27.10] - 2026-04-23

### Fixed

- **LSP schema cache reload behavior:** schema resolution is now workspace-scoped and reload-aware, preventing stale schema diagnostics/completions when switching roots or editing `schema.qail`.
- **LSP completion context gating:** completion suggestions are now constrained to active Rust builder/QAIL query contexts instead of returning broad static+schema results in unrelated cursor locations.
- **LSP validation line parsing on Windows paths:** diagnostic line extraction now handles drive-letter and colon-rich message prefixes safely.
- **LSP diagnostic ordering:** document lifecycle handling now tracks text document versions, ignores out-of-order `didChange` updates, and publishes diagnostics with explicit versions during schema-triggered refresh.
- **LSP close lifecycle cleanup:** `didClose` removes in-memory document state and clears diagnostics for closed documents.
- **LSP hover/range positioning:** embedded query hit-testing and literal query span mapping now consistently use UTF-16-safe ranges for non-ASCII text.

### Changed

- **LSP regression coverage:** added end-to-end coverage for out-of-order `didChange` handling, watched schema refresh behavior, and multi-workspace schema cache isolation/reload.
- **Versioning/docs:** bumped Rust workspace crates and current docs/install/readme references to `0.27.10`.

## [0.27.9] - 2026-04-17

### Fixed

- **Scanner inline comment handling:** migration scanner now correctly parses `const` column arrays that include inline comments, preventing scanner failures and preserving column extraction behavior.
- **Explicit apply mixed command parsing:** `parse_qail_to_commands_strict` now accepts mixed command blocks (for example enum + `alter ... add` + partial index) in explicit apply mode instead of rejecting non-`alter` lines.

### Changed

- **Versioning/docs:** bumped Rust workspace crates and current docs/install/readme references to `0.27.9`.

## [0.27.8] - 2026-04-07

### Fixed

- **Shadow migration database quoting:** `qail migrate shadow` now correctly quotes hyphenated database names when creating/dropping shadow databases (for example `qail-engine-db_shadow`).

### Changed

- **Versioning/docs:** bumped Rust workspace crates and current docs/install/readme references to `0.27.8`.

## [0.27.7] - 2026-04-04

### Changed

- **Gateway auth contract:** platform scope now requires the explicit `platform_admin=true` claim; legacy aliases (`qail_platform_admin`, `is_platform_admin`) are rejected.
- **Migration delta scanner:** build scanner now understands migration deltas and keeps helper-scoped tenant filters in an explicit AND cage.
- **Driver docs positioning:** `qail-pg` docs and examples are now framed around the driver-first/native AST path.
- **Versioning/docs:** bumped Rust workspace crates and current docs/install/readme references to `0.27.7`.

## [0.27.6] - 2026-03-31

### Changed

- **Versioning/docs:** bumped Rust workspace crates and docs/install/readme references to `0.27.6`.
- **Release surface:** this patch release is non-breaking; no API contract changes versus `0.27.5`.

## [0.27.5] - 2026-03-30

### Changed

- **Docs/search guidance:** current root and crate READMEs now explicitly mark the old symbolic pre-1.0 syntax (`get::users•...`) and historical macro examples as legacy, and point users to the native `Qail` AST/DSL path.
- **Versioning/docs:** bumped Rust workspace crates and current docs references to `0.27.5`, including stale install snippets that still referenced `0.26.3`.

## [0.27.4] - 2026-03-30

### Changed

- **Native benchmark surface:** refreshed the canonical PostgreSQL benchmark harness around native `Qail` AST execution versus `pgx` SQL strings and updated the aggregate workload reporting to the corrected native-DSL path.
- **PostgreSQL hot path:** tightened query/pipeline I/O buffer reuse and added a dedicated four-column zero-copy aggregate fast path for the scalar grouped-result path.
- **Versioning/docs:** bumped Rust workspace crates and docs references to `0.27.4`.

### Fixed

- **Benchmark fairness:** aligned aggregate benchmark query shape and pooled prepare timing so the public Rust-vs-pgx report compares equivalent native workloads.
- **Aggregate receive path:** removed remaining unnecessary row-materialization work on the native aggregate hot path and reduced write-buffer churn on repeated query execution.

## [0.27.3] - 2026-03-28

### Changed

- **Versioning/docs:** bumped Rust workspace crates and installation/docs/readme references to `0.27.3`.

### Fixed

- **Filter-cage semantic parity:** reinforced qail.rs OR-filter cage behavior so chained `.or_filter(...)` intent is preserved as grouped `AND ( ... OR ... )` predicates across execution paths.
- **Regression safety:** expanded parser/transpiler/encoder parity coverage to guard against accidental OR-to-AND degradation in future changes.

## [0.27.2] - 2026-03-27

### Added

- **Branch validation contract:** added shared branch-name validation for branch management endpoints, including explicit rejection of reserved `main` and invalid branch identifiers.

### Changed

- **Idempotency fingerprint scope:** mutation replay fingerprints now include behavior-changing headers (`prefer`, `x-transaction-id`, `x-branch-id`, `x-qail-result-format`) to isolate txn/branch/request-mode semantics under the same idempotency key.
- **Branch overlay semantics:** branch CoW update overlays now apply as patches over matching primary-key rows, while preserving PK identity when materializing branch-only rows.
- **Branch lifecycle SQL guards:** branch overlay read/write/stats/merge SQL now targets `status='active'` branches only.
- **Branch management behavior:** branch create now fails closed when parent branch is missing/inactive, and branch delete returns not found when no active branch matches.
- **Versioning/docs:** bumped Rust workspace crates and installation/docs/readme references to `0.27.2`.

### Fixed

- **Replay isolation hardening:** prevented idempotency key collisions across transaction sessions, branch contexts, and mutation preference modes.
- **Anonymous idempotency safety:** unauthenticated requests now bypass idempotency caching to avoid cross-client key collisions when auth is disabled.
- **Branch read-path correctness:** REST get/list branch reads now enforce branch-admin authorization before database execution and correctly surface branch-only overlay rows.

## [0.27.1] - 2026-03-26

### Added

- **Gateway binary benchmark flow:** added explicit text-vs-binary gateway benchmark coverage to validate strict QWB2 ingress behavior under the same endpoint shape.

### Changed

- **QWB2 parse-free ingress path:** `/qail/binary` now runs on strict QWB2 AST binary decode and rejects legacy QWB1/raw-text payloads on the binary endpoint.
- **Release docs/version references:** updated crate/docs/readme version references to `0.27.1`.
- **Versioning:** bumped Rust crates to `0.27.1`.

### Fixed

- **QWB2 decode allocation safety:** bounded bincode decode with explicit payload limits on the binary AST wire path to prevent unbounded allocation on malformed input.

## [0.27.0] - 2026-03-25

### Breaking Changes ⚠️

- **Pipeline API naming consistency (qail-pg):** standardized public pipeline method names around `pipeline_execute_*`:
  - `PgDriver::pipeline_batch` -> `PgDriver::pipeline_execute_count`
  - `PgDriver::pipeline_fetch` -> `PgDriver::pipeline_execute_rows`
  - `PgDriver::pipeline_prepared_fast` -> `PgDriver::pipeline_execute_prepared_count`
  - `PooledConnection::pipeline_ast` -> `PooledConnection::pipeline_execute_rows_ast`
  - connection-level pipeline helpers were likewise renamed to consistent `pipeline_execute_*_{ast|wire}` forms.

### Added

- **Pipeline strategy model:** added `AstPipelineMode` (`Auto`, `OneShot`, `Cached`) for explicit AST pipeline execution control.
- **Auto planner APIs:** added `AutoCountPlan` and `AutoCountPath`, plus:
  - `PgDriver::execute_count_auto_with_plan(...)`
  - `PgDriver::execute_count_auto(...)`
  - `PgPool::plan_auto_count(...)`
  - `PgPool::execute_count_auto_with_plan(...)`
  - `PgPool::execute_count_auto(...)`
- **Prepared AST handle:** added `PreparedAstQuery` with:
  - `PgDriver::prepare_ast_query(...)`
  - `PgDriver::fetch_all_prepared_ast(...)`
  - `PgDriver::fetch_all_prepared_ast_with_format(...)`
- **AST encoder hot-path API:** added `AstEncoder::encode_cmd_sql_reuse(...)` for caller-buffer SQL/params reuse.
- **Benchmark harness expansion:** added ABBA/mode benchmark helpers and new runtime comparison examples (`auto_mode_*`, `prepared_ast_vs_cached`, PGX comparison scripts).

### Changed

- **Pipeline/cache hardening:** cached AST pipeline now uses hash-first statement cache lookups and rolls back newly registered statement state on encode/protocol failures.
- **AST select encoding fast path:** simple read shapes now take a specialized fast path; filter encoding avoids temporary allocation scans.
- **Gateway policy behavior:** policy engine now denies when policies exist but none match target table/operation, while preserving allow behavior for an empty policy set.
- **Docs and benchmark reporting:** refreshed benchmark docs/readme to emphasize pattern-cost under RTT with explicit reproducible run metadata.
- **Versioning:** bumped Rust crates to `0.27.0`.

### Fixed

- **Prepared/cached pipeline desync resilience:** strengthened protocol-state handling and regression tests for parse/bind completion mismatches and encode-failure rollback.

## [0.26.6] - 2026-03-24

### Fixed

- **Migration apply ordering:** strict AST compiler now schedules destructive/rename migration hints (`drop*`, `rename`) before declarative create paths so same-file replace patterns (for example `drop policy` + `policy ...`) execute in the intended order.
- **Post-apply policy verification:** `migrate apply` policy verification now evaluates final expected state per `(table, policy)` after all commands in a migration, preventing false failures when a policy is dropped and recreated in the same migration.

### Changed

- **Versioning:** bumped Rust crates to `0.26.6`.

## [0.26.5] - 2026-03-23

### Added

- **Linux io_uring backend smoke test:** added `qail-pg` startup-path smoke coverage for forced `QAIL_PG_IO_BACKEND=io_uring` backend selection.
- **Cross-target check helper:** added `scripts/check-io-uring-linux-cross.sh` to validate Linux `x86_64-unknown-linux-gnu` build checks with a local zig fallback toolchain.
- **Connection backend introspection:** added `PgConnection::transport_backend()` for runtime verification/telemetry assertions.

### Changed

- **Native io_uring feature wiring:** `qail-pg` now uses native Linux `io-uring` dependency wiring (removed stale `tokio-uring` feature coupling).
- **Feature aliasing:** added `native-io-uring` feature alias while keeping `io_uring` backward-compatible.
- **CI io_uring gate:** Linux io_uring workflow now executes smoke test coverage and updated metrics grep assertions to current source paths.
- **Versioning:** bumped Rust crates to `0.26.5`.

### Fixed

- **Linux-target compile hardening:** fixed Linux-only typing/import/dead-code regressions surfaced by cross-target checks.
- **Workspace hygiene guard:** ignore editor swap/backup artifacts (`*.swp`, `*.swo`, `*.swx`, `*.swn`, `*~`, `.#*`) to prevent accidental commits.

## [0.26.3] - 2026-03-21

### Changed

- **Versioning:** bumped Rust crates to `0.26.3`.
- **Docs/readmes:** refreshed installation snippets and version references to `0.26.3`.

## [0.26.2] - 2026-03-20

### Added

- **PG protocol 3.2 negotiation:** `qail-pg` now decodes backend `NegotiateProtocolVersion` (`'v'`) during startup and tracks negotiated protocol minor on `PgConnection`.
- **PG cancel key bytes APIs:** added bytes-native cancellation interfaces:
  - `PgConnection::get_cancel_key_bytes()`
  - `CancelToken::get_cancel_key_bytes()`
  - `PgConnection::cancel_query_bytes(...)`

### Changed

- **PG startup default:** StartupMessage now requests protocol `3.2` by default (`196610`) instead of `3.0` (`196608`).
- **PG compatibility fallback:** on explicit protocol-version rejection during startup, the driver performs one reconnect retry with protocol `3.0`; non-protocol startup failures do not trigger downgrade retry.
- **PG cancel model:** backend cancel secret key handling now supports variable-length keys (`4..=256` bytes) for protocol 3.2 compatibility.
- **Legacy cancel wrappers retained:** i32 cancel access/call APIs remain available for source compatibility, but are compatibility-only for 4-byte keys.
- **Versioning:** bumped Rust crates to `0.26.2`.
- **Docs/readmes:** refreshed installation snippets and version references to `0.26.2`.

## [0.26.1] - 2026-03-20

### Fixed

- **Release CI gate:** fixed publish workflow test breakage caused by removed `RlsContext::operator(...)` usage in examples/tests by migrating remaining call sites to `RlsContext::tenant(...)`.
- **Gateway binary examples:** updated gateway examples to use QAIL wire-binary (`QWB1`) encoding instead of legacy postcard serialization.

### Changed

- **Crate metadata/readme parity:** all release-track crates now declare explicit `readme` metadata and ship crate-local `README.md` files:
  - `qail-core`, `qail-pg`, `qail-qdrant`, `qail`, `qail-gateway`, `qail-encoder`, `qail-lsp`, `qail-workflow`
- **Versioning:** bumped Rust crates to `0.26.1`.
- **Docs/readmes:** refreshed installation snippets and version references to `0.26.1` across root/docs/crate README files.

## [0.26.0] - 2026-03-20

### Breaking Changes ⚠️

- **Tenant-only runtime semantics:** removed runtime compatibility aliases for `operator` scoping:
  - `RlsContext::operator(...)` removed in favor of `RlsContext::tenant(...)`.
  - `RlsContext::operator_and_agent(...)` removed in favor of `RlsContext::tenant_and_agent(...)`.
  - `RlsContext::operator_id` and `has_operator()` removed from runtime paths.
- **Gateway JWT tenant resolution:** tenant scope is now resolved from `tenant_id` only in runtime auth flows. Legacy `operator_id` JWT claim no longer maps to tenant scope.
- **Workflow query payload cutover:** runtime execution now requires `WorkflowStep::Query.cmd_json` to use QAIL wire text (`QAIL-CMD/1`). Legacy persisted payloads are rejected until migrated/purged.
- **Migration apply strictness:** folder-based `migrate apply` now enforces strict AST execution paths and rejects infrastructure resource declarations (`bucket/queue/topic`) in migration deltas.
- **Binary query wire contract:** `/qail/binary` requires QAIL wire-binary (`QWB1`) payloads; legacy postcard-like payloads are rejected.

### Added

- **Workflow cutover audit helper:** added legacy payload detection/reporting for workflow definitions:
  - `collect_legacy_query_payload_issues(...)`
  - nested step-path reporting and payload preview diagnostics
- **Strict migration hint support:** `migrate apply` strict compiler now supports and validates:
  - `rename <table>.<column> -> <table>.<column>` hints
  - expanded `drop` hint coverage (index/table/view/materialized view/function/trigger/policy/sequence/enum/extension/column)
  - canonicalization for `drop ... if exists ...` forms
- **Chunked backfill capability:** improved backfill runner support for semantic transforms and non-integer cursors:
  - transform pipelines (`lower|trim` and nested function parse)
  - `initcap` transform
  - uuid/text/varchar/char PK checkpoint cursor support (`last_pk_text`)
- **Migration correctness gates:** added post-apply transactional verification in `migrate apply` for key AST effects (table/index/column/rename/RLS/policy checks) before receipt commit.
- **CI safety gate:** added DB-backed UUID backfill runtime test into CI migration gate lane.

### Changed

- **Tenant terminology standardization:** `tenant_id` is now the canonical identity across gateway/runtime docs and APIs.
- **Analyzer hardening:** continued shift from syntax-only scanning toward QAIL semantic scanning for query diagnostics and N+1 analysis.
- **SDK scope:** direct SDK support is documented for TypeScript (`@qail/client`), Swift (`sdk/swift`), and Kotlin (`sdk/kotlin`); Node.js native binding/WASM remain deferred.
- **Migration docs/tooling:** mdBook and CLI guidance were updated for tenant-first terminology and strict migration apply behavior.
- **Versioning:** bumped Rust crates to `0.26.0` (`qail-core`, `qail-pg`, `qail-gateway`, `qail`, `qail-qdrant`, `qail-workflow`, `qail-encoder`, `qail-lsp`).

### Fixed

- **Gateway policy evaluation:** fixed policy handling so applicable allow policies are not prematurely denied during evaluation.
- **Gateway execution pipeline:** expanded `optimize_qail_for_execution(&mut cmd)` usage across handlers to avoid inconsistent execution planning.
- **SQL/query diagnostics:** reduced false positives by ignoring comment/string-literal noise in source scanning and improving text-literal classification.
- **Migration drop/index behavior:** fixed strict drop hint handling around `IF EXISTS` normalization and aligned drop-index SQL rendering with runtime encoder semantics.
- **Workflow execution diagnostics:** improved failure messaging for legacy/invalid workflow query payloads with explicit migration guidance.

## [0.25.1] - 2026-03-18

### Added

- **CLI migration controls:** added `migrate down --force` with explicit non-TTY unsafe guard and wait-for-lock mode support for migration commands.
- **CLI output and rollback UX:** added JSON output mode for `migrate analyze` and a version-driven migrate rollback command.
- **Migration receipt integrity:** added optional HMAC signing support for migration receipts.
- **Tests:** added DB-gated apply/rollback failpoint coverage, lock contention coverage, and timeout assertion hardening for migration flows.

### Changed

- **Migration locking:** moved advisory lock behavior from global scope to database-scoped locking, with lock timeout controls and scoped timeout diagnostics.
- **Migration policy enforcement:** strengthened apply/analyze pipeline checks with up/down pairing validation and receipt drift policy enforcement.
- **Versioning:** bumped Rust crates to `0.25.1` (`qail-core`, `qail-pg`, `qail-gateway`, `qail`, `qail-qdrant`, `qail-workflow`, `qail-encoder`, `qail-lsp`).
- **README snippets:** updated root version badge to `0.25.1`.

### Fixed

- **CLI migration safety:** fixed down-direction apply handling, corrected watch apply execution and rollback receipt recording, and tightened reset/down/status/apply safety checks.
- **Migration reliability:** fixed atomicity and checksum verification behavior for apply flows, and removed incorrect contract-guard blocking on already-applied migrations.
- **Receipt verification:** enforce migration receipt signature verification on apply/rollback paths.

## [0.25.0] - 2026-03-12

### Breaking Changes ⚠️

- **Raw SQL string APIs removed from runtime path (AST-only by default):**
  - `qail-core`: removed `Qail::raw_sql(...)`, `Qail::is_raw_sql()`, `Qail::raw_where(...)`, and raw helper `Qail::nextval(...)`.
  - `qail-pg`: removed `PgDriver::execute_raw(...)` and `PgDriver::fetch_raw(...)`.
  - `qail-pg` AST encoder no longer supports raw SQL pass-through via `Qail::is_raw_sql()`.
- **Migration guidance:**
  - Use AST-native builders (`Qail::get/add/set/del`, typed expressions, joins, filters) instead of string SQL.
  - Use session AST commands (`Qail::session_set`, `Qail::session_reset`, etc.) for connection/session settings.
  - Archived examples that still relied on removed raw APIs were removed from the active package surface.

### Added

- **Regression guards:** added repository tests to prevent reintroducing removed raw SQL APIs:
  - `core/tests/no_raw_apis.rs`
  - `pg/tests/raw_usage_guard.rs`
  - `cli/tests/raw_usage_allowlist.rs`

### Changed

- **Versioning:** bumped Rust crates to `0.25.0` (`qail-core`, `qail-pg`, `qail-gateway`, `qail`, `qail-qdrant`, `qail-workflow`, `qail-encoder`, `qail-lsp`).
- **README snippets:** updated installation examples and version badges to `0.25.0` across workspace READMEs.

## [0.24.6] - 2026-03-11

### Added

- **PG wire/auth:** Added PostgreSQL auth code `6` (`AuthenticationSCMCredential`) decode support and explicit startup error guidance when SCM credential auth is requested.
- **PG URL compatibility:** Added libpq-style GSS URL aliases in pool config parsing:
  - `krbsrvname` (alias of `gss_service`)
  - `gsshostname` (alias of `gss_target`)
  - `gsslib` (`gssapi` / `sspi` validation)
- **Tests:** Added regression coverage for SCM auth decode and new GSS URL alias parsing.

### Changed

- **Versioning:** Bumped Rust crates to `0.24.6` (`qail-core`, `qail-pg`, `qail-gateway`, `qail`, `qail-qdrant`, `qail-workflow`, `qail-encoder`, `qail-lsp`).
- **README snippets:** Updated installation version examples and root version badge to `0.24.6`.
- **Roadmap:** Added explicit deferred enterprise parity phases (SCM credential auth, native SSPI provider, RFC-accurate `tls-server-end-point` hash selection).

## [0.24.5] - 2026-03-09

### Changed

- **Versioning:** Bumped Rust crates to `0.24.5` (`qail-core`, `qail-pg`, `qail-gateway`, `qail`, `qail-qdrant`, `qail-workflow`, `qail-encoder`, `qail-lsp`).
- **Docs domain:** Updated crate and CLI doc links from `qail.rs`/`qail.io` to `dev.qail.io` for developer-facing docs.
- **README snippets:** Updated installation version examples to `0.24.5` across workspace READMEs.

## [0.24.4] - 2026-03-09

### Changed

- **Versioning:** Bumped Rust crates to `0.24.4` (`qail-core`, `qail-pg`, `qail-gateway`, `qail`, `qail-qdrant`, `qail-workflow`, `qail-encoder`, `qail-lsp`).
- **Docs:** Standardized "SQL string vs SQL bytes" wording across workspace READMEs and docs to clarify:
  - "No SQL strings" means no app-side SQL interpolation on the AST path.
  - PostgreSQL still performs normal server-side parse/plan/execute.
- **Web docs:** Updated qail-web copy to use simpler language for AST-path safety and protocol semantics.

## [0.24.2] - 2026-03-07

### Added

- **Core (AST):** `skip_locked` flag on `Qail` — `FOR UPDATE SKIP LOCKED` clause in SELECT transpiler for safe concurrent claim patterns.
- **Core (RLS):** `RlsContext::user(user_id)` constructor — user-scoped context that sets `app.current_user_id` for row-level isolation by authenticated end-user.
- **Core (RLS):** `has_user()` and `user_id()` query methods on `RlsContext`.
- **Core (tests):** 3 new tests — user context creation, display semantics, and no-user-in-other-constructors invariant.
- **PG (RLS):** `context_to_sql` and `context_to_sql_with_timeouts` now emit `set_config('app.current_user_id', ...)` for user-scoped DB policies.
- **PG (tests):** 3 new tests — user context SQL emission, empty user_id handling, and SQL injection sanitization for user_id.

### Changed

- **Core (RLS):** All existing `RlsContext` constructors (`tenant`, `operator`, `agent`, `super_admin`, `global`, `empty`, `operator_and_agent`) now initialize `user_id` to empty string for backwards compatibility.

## [0.24.1] - 2026-03-06

### Added

- **Core (build validation):** function-scoped SuperAdmin audit in semantic scanner with one-shot `// qail:allow(super_admin)` suppression bound to the next Qail call.
- **Core (tests):** expanded semantic-scanner and RLS audit regression coverage for drift gate, allow-comment semantics, and explicit tenant-scope checks.
- **CI:** new dependency review workflow for pull requests.

### Changed

- **Core (RLS audit):** explicit tenant scope matcher tightened to `tenant_id` only for super-admin safety diagnostics.
- **Core (diagnostics):** duplicate schema/RLS build diagnostics are now deduplicated before emission.
- **Docs:** refreshed README and auth/RLS documentation to align with current architecture and hardening behavior.
- **Gateway/PG:** hardening and configuration refinements across cache defaults, connection/session lifecycle, and RLS plumbing.

### Removed

- **CI:** removed deferred `publish-wasm` workflow while wasm publishing remains out of scope.

## [0.21.0] - 2026-01-24

### Breaking Changes ⚠️

- **Core:** Removed `SuperAdminToken::issue()` — all call sites must migrate to named constructors:
  - `SuperAdminToken::for_system_process(reason)` — cron jobs, startup, reference-data endpoints
  - `SuperAdminToken::for_webhook(source)` — inbound callbacks (WhatsApp, Xendit, Midtrans)
  - `SuperAdminToken::for_auth(operation)` — login, register, token refresh
  - **Compile-time enforcement:** any remaining `issue()` call is now a hard compiler error (`E0599`)

### Added

- **Core:** `Qail::is_raw_sql()` — detects raw SQL commands for gateway pass-through
- **Core:** Named `SuperAdminToken` constructors with mandatory reason/source parameters for audit trails
- **PG:** Raw SQL pass-through in AST encoder — `Qail::raw_sql()` queries bypass AST-to-SQL translation and execute verbatim while preserving RLS context
- **PG:** `PgPool::acquire_for_tenant(tenant_id)` — convenience method for tenant-scoped connections
- **PG:** 5 new tests for raw SQL encoding (simple SELECT, WITH/CTE, multi-line, mixed case, whitespace)
- **PG:** DDL session action encoders — `CALL`, `DO`, `SET`, `SHOW`, `RESET` (`pg/src/protocol/ast_encoder/ddl.rs`)

### Fixed

- **PG:** Raw SQL queries routed through gateway no longer produce `syntax error at or near "SELECT"` — encoder now writes raw SQL verbatim instead of attempting AST re-encoding
- **Core:** `rls_proof_demo` and `spark_safety_demo` examples updated to use named constructors
- **Core:** All RLS integration tests updated to use named constructors

## [0.20.6] - 2026-01-05

### Changed

- **Docs:** Comprehensive documentation coverage sweep — all 6 crates now grade A+ (0 missing items)
  - `qail-core`: 28 items fixed (typed builders, validator, schema registry, transpiler DDL, transformer, migrate schema, AST builders, parser)
  - `qail-pg`: 14 items fixed (temporal types, driver, pool, connection, encoder, batch, DML encoders, expressions)
  - `qail-gateway`: 8 items fixed (cache, policy, metrics, schema)
  - `qail-qdrant`: 32 items fixed (PointId, PayloadValue, Point, ScoredPoint, VectorData, FieldType, Distance, DimensionMismatch)
  - `qail-workflow`: 24 items fixed (PaymentKind, Currency, ChargeStatus, ChannelKind, StateChange, WorkflowError)
  - `qail-cli`: 3 items fixed (parse_pg_url, parse_url_parts, snapshot_download)
- **Docs:** Added `# Arguments` sections to 41 complex functions across all crates
- **Docs:** Expanded 12 short/placeholder doc comments with full descriptions

## [0.20.5] - 2025-12-15

### Changed

- **Deps:** `rand` 0.9.2 → 0.10.0 (`Rng` trait renamed to `RngExt`)
- **Deps:** `thiserror` 2.0.17 → 2.0.18
- **Deps:** `proptest` 1.9.0 → 1.10.0
- **Deps:** `metrics-exporter-prometheus` 0.16.2 → 0.18.1
- **Docs:** Fixed overclaims in README (version badge, architecture tree, connection features, Hasura comparison)
- **Docs:** Updated ROADMAP to v0.20.4 — LSP marked WIP, Redis marked removed (Moka + LRU), Infra Compiler deferred
- **Project:** Added Dependabot for weekly Cargo dependency updates
- **Project:** Closed `bincode` 3.0.0 PR — tombstone release (project abandoned)
- **Gateway:** Migrated binary endpoint from `bincode` to `postcard` — actively maintained, smaller payloads

## [0.20.4] - 2025-12-15

### Added

- **Gateway:** `qdrant` feature flag — `qail-qdrant` is now an optional dependency (default = on)
  - Build without Qdrant: `cargo build -p qail-gateway --no-default-features`
  - Vector operations return descriptive error when feature is disabled
- **Project:** `SECURITY.md` — vulnerability disclosure policy with GitHub Security Advisories

### Fixed

- **Gateway:** 14 integration tests (`bench_pg_vs_qdrant`, `hybrid_rag`, `e2e_qdrant`, `e2e_weird`) marked `#[ignore]` — no longer block `cargo test --workspace` without live infra
- **Git:** Scrubbed ~150 MB of build artifacts from history (`.so`, `.dylib`, `.a`, `.o`, `zig-cache/`, `docs/book/`, PHP build cache)
- **Git:** Removed `schema.qail` (production DB schema) from all historical commits

## [0.20.3] - 2025-12-15

### Added

- **Gateway:** Split monolithic `handler.rs` (1,049 lines) into modular `handler/` directory:
  - `handler/mod.rs` — shared types (`QueryResponse`, `BatchRequest`) and re-exports
  - `handler/query.rs` — query execution (text, binary, fast, batch)
  - `handler/admin.rs` — health checks and Swagger UI
  - `handler/convert.rs` — PgRow→JSON conversion with OID-directed type mapping
  - `handler/qdrant.rs` — Qdrant vector operations
- **Gateway:** 22 new unit tests for `handler/convert.rs` covering all OID branches, fallback guessing, and `pg_array_to_json` edge cases (gateway tests: 81 → 103)
- **Project:** Added `CONTRIBUTING.md` — build instructions, project structure, code style, PR process

### Fixed

- **Gateway:** Replaced 4 `eprintln!()` calls with `tracing` macros in `concurrency.rs` and `tenant_guard.rs`
- **Gateway:** Implemented `From<GatewayError> for ApiError` to bridge gateway and API error types
- **Gateway:** Fixed 6 rustdoc errors (private intra-doc links, unclosed HTML tag, bare URLs)
- **Docs:** Corrected license badge and footer in README.md from MIT to Apache-2.0

## [0.20.2] - 2025-12-09

### Added

- **CLI:** Fix primary key introspection for composite keys
- **SDK:** Generated build artifacts for Swift, TypeScript, and Kotlin SDKs
- **Gateway:** Fast query execution endpoint (`/qail/fast`) with shape-based caching

## [0.20.1] - 2025-11-11

### Added

- **PG:** Transaction-local RLS — tenant context now scoped to transaction lifetime
- **PG:** Prepared statement caching for repeated query patterns

## [0.20.0] - 2025-11-06

### Added

- **PG:** PostgreSQL `EXPLAIN` pre-check support — rejects expensive queries before execution
- **Core:** `SuperAdminToken` — cryptographic proof for RLS bypass authorization
- **PG:** Wire protocol security tests — SQL injection and binary smuggling hardening
- **Gateway:** Comprehensive cache correctness and TTL expiry tests

### Changed

- **Gateway:** License updated to BSL-1.1

### Removed

- **Core:** Redis module removed (replaced by PostgreSQL-native caching)

## [0.19.1] - 2025-10-24

### Changed

- **Core:** Replaced stringly-typed column schema with `ColumnType` AST — type-safe schema representation
- **Docs:** README update with improved examples

## [0.19.0] - 2025-10-24

### Added

- **Gateway:** Data virtualization branching with CLI commands
- **Gateway:** Column-level access control policies

### Fixed

- **Gateway:** P0 fixes — rate limiter correctness, REST response caching, compression middleware
- **Gateway:** Clippy cleanup across workspace

## [0.18.6] - 2025-10-14

### Added

- **Core:** Codegen emits `RequiresRls` / `DirectBuild` markers for compile-time tenant safety
- **Core:** `rls_proof_demo` and `spark_safety_demo` — comprehensive compile-time safety showcases
- **Core:** RLS Proof Witness — compile-time tenant enforcement patterns

## [0.18.5] - 2025-10-14


### Added

- **Core:** `policy_parser` module (`qail_core::migrate::policy_parser`) — reusable SQL→AST parser for RLS policy expressions
  - `parse_policy_expr()` — converts raw `pg_policies.qual`/`with_check` SQL into typed `Expr` AST
  - `strip_outer_parens()`, `find_top_level_op()` — paren-aware SQL utilities for downstream use
  - Handles `current_setting()::type` tenant checks, `OR`/`AND` combinators, session bool checks
  - Falls back to `Expr::Raw(String)` for non-standard patterns
  - 4 unit tests covering tenant check, OR combinator, raw fallback, paren stripping
- **CLI:** Fully AST-native introspection — **zero `fetch_raw` calls** in `introspection.rs`
  - Functions: `Qail::get("information_schema.routines")` + `Qail::get("information_schema.parameters")` + `Qail::get("pg_catalog.pg_proc")`
  - RLS Policies: `Qail::get("pg_policies")` with `qual`/`with_check` column extraction
  - Triggers: `Qail::get("information_schema.triggers")` (unchanged)

### Fixed

- **PG:** `battle_qail_row` example now requires `chrono` and `uuid` features — no longer breaks `cargo test` without feature flags
- **CLI:** Removed ~166 lines of duplicate policy parsing code from `introspection.rs` (moved to core)

## [0.15.9] - 2025-09-29

### Added

- **Core:** CREATE/DROP EXTENSION support — `extension "uuid-ossp" schema public version "1.1"`
- **Core:** COMMENT ON TABLE/COLUMN — `comment on users.email "Primary contact"`
- **Core:** CREATE/ALTER/DROP SEQUENCE — `sequence order_seq { start 1000 increment 1 cache 10 cycle }`
- **Core:** CREATE TYPE ... AS ENUM / ALTER TYPE ADD VALUE / DROP TYPE — `enum status { active, inactive }`
- **Core:** Expression indexes — `index idx on users ((lower(email)))`
- **Core:** Multi-column foreign keys — `foreign_key (a, b) references t(x, y)`
- **Core:** CREATE/DROP VIEW + MATERIALIZED VIEW — `view name $$ SELECT ... $$`
- **Core:** CREATE/DROP FUNCTION (PL/pgSQL with `$$` body)
- **Core:** CREATE/DROP TRIGGER — `trigger trg on users before update execute func`
- **Core:** GRANT/REVOKE — `grant select, insert on users to app_role`
- **Core:** `ViewDef`, `SchemaFunctionDef`, `SchemaTriggerDef`, `Grant`, `GrantAction`, `Privilege` schema model types
- **Core:** `to_qail_string` serializer for views, functions, triggers, and grants
- **CLI:** Subdirectory migration discovery — supports `deltas/YYYYMMDDHHMMSS_name/up.qail` layout
- **CLI:** `.sql` file rejection with warning — enforces type-safe `.qail` barrier
- **CLI:** Configurable `deltas/` directory — reads `migrations_dir` from `qail.toml`, defaults to `deltas/`, falls back to `migrations/`
- **CLI:** `resolve_deltas_dir()` — centralized directory resolution for all migration commands

### Fixed

- **CLI:** Missing `multi_column_fks` field in shadow introspection
- **CLI:** Missing `expressions` field in shadow index introspection

## [0.15.7] - 2025-09-23

### Added

- **Core:** `TypedQail<T>` — table-typed query wrapper for compile-time relationship safety
  - `Qail::typed(table)` creates a typed builder carrying the source table type
  - `join_related(target)` with `RelatedTo<T>` trait bound — compiler rejects invalid joins
  - `typed_column()`, `typed_columns()` for batch typed column selection
  - `typed_eq()`, `typed_filter()` for type-safe filtering
  - Delegation: `with_cap()`, `with_rls()`, `limit()`, `offset()`, `order_by()`
- **Roadmap:** Section 1 (First-Class Relations) — all 4 phases marked complete
- **PG:** `PgDriver::query_ast()` — like `execute()` but returns `QueryResult` with column names + row data (for SELECT/GET)
- **PG:** `QueryResult` struct — decoded column headers from `RowDescription` + text rows from `DataRow`
- **CLI:** `qail exec` now displays SELECT results as formatted tables with column headers, separators, NULL (`∅`), and row count
- **Core:** `table[filter]` shorthand — `get users[active = true]` desugars to `get users where active = true`
  - Handles nested brackets, quoted strings, and existing WHERE clauses
- **CLI:** `qail migrate status` now displays rich tabular output with version, name, applied_at, and checksum
- **CLI:** `qail migrate reset <schema> <url>` — one-command drop-all + clear history + re-apply target schema
- **CLI:** `qail exec --json` — pipe-friendly JSON output for SELECT queries, suppresses all decorative output
- **CLI:** `qail diff --live --url <db>` — schema drift detection, introspects live DB and compares against `.qail` file
- **Core:** `cnt` / `count` action — `cnt users[active = true]` → `SELECT COUNT(*) FROM users WHERE active = true`
- **CLI:** `qail init` now supports `--url` and `--deployment` flags for non-interactive/CI mode
- **CLI:** Comprehensive `--help` text added to all `exec` and `migrate` subcommands with examples

### Fixed

- **Core:** `RENAME COLUMN` panic — `Action::Mod` was unsupported in AST encoder, added `encode_rename_column`
- **Core:** Duplicate `AlterDrop` — drop hint + auto-detected column drop both emitted the same ALTER DROP
- **Core:** FK ordering on `DROP TABLE` — `diff_schemas` now sorts dropped tables in reverse FK order (children before parents)

## [0.15.6] - 2025-09-22

### Added

- **Core:** `RlsContext` in `qail_core::rls` — shared multi-tenant context for all drivers (pg, qdrant, redis)
  - `RlsContext::operator()`, `::agent()`, `::operator_and_agent()`, `::super_admin()` constructors
  - `has_operator()`, `has_agent()`, `bypasses_rls()` query methods
  - `Display` impl for logging/debugging
- **PG:** Driver-level RLS support for multi-tenant SaaS:
  - `PgDriver::set_rls_context(ctx)` — sets PostgreSQL session variables via `set_config()`
  - `PgDriver::clear_rls_context()` — resets to safe defaults
  - `PgDriver::rls_context()` — getter for current context
  - `PgPool::acquire_with_rls(ctx)` — acquire connection with pre-configured tenant isolation
- **PG:** `rls` module with PostgreSQL-specific SQL generation (`context_to_sql`, `reset_sql`)
- **PG:** Pool-level RLS auto-clear on Drop — `PooledConnection` now resets tenant context via `reset_sql()` before returning dirty connections to pool (prevents cross-tenant data leakage)
- **Core:** AST-native RLS Policy Definition API (`qail_core::migrate::policy`):
  - `RlsPolicy` builder with `for_all()`, `for_select()`, `restrictive()`, `to_role()`, `using(Expr)`, `with_check(Expr)`
  - `tenant_check()`, `session_bool_check()`, `or()`, `and()` — typed AST combinators (no raw SQL)
  - `PolicyTarget`, `PolicyPermissiveness` enums
- **Core:** `AlterOp::ForceRowLevelSecurity(bool)` + `AlterTable::force_rls()` / `no_force_rls()` builders
- **Core:** Policy transpiler (`qail_core::transpiler::policy`):
  - `create_policy_sql()` — `RlsPolicy` → `CREATE POLICY ... USING (...) WITH CHECK (...)`
  - `drop_policy_sql()` — `DROP POLICY IF EXISTS ... ON ...`
  - `alter_table_sql()` — full `AlterOp` → SQL transpiler (ENABLE/DISABLE/FORCE RLS, ADD/DROP COLUMN, etc.)
  - `rls_setup_sql()` — convenience: ENABLE + FORCE + CREATE POLICY in one call
  - `check_expr_to_sql()` — `CheckExpr` AST → SQL
- **Core:** AST-level Tenant Injection API (`qail_core::rls::tenant`):
  - `TenantRegistry` — tracks which tables require tenant-scope injection
  - `register_tenant_table()`, `register_tenant_tables()`, `lookup_tenant_column()`, `load_tenant_tables()`
  - Auto-detection via `from_build_schema()`: tables with `operator_id` column are auto-registered
- **Core:** `Qail::with_rls(ctx)` — one-call AST-level tenant isolation:
  - `GET/SET/DEL` → injects `WHERE operator_id = $value` filter
  - `ADD/Upsert` → auto-sets `operator_id` in INSERT payload
  - Super admins and unregistered tables bypass injection

## [0.14.21] - 2024-12-21

### Fixed

- **PG:** `parse_database_url()` now URL-decodes user and password:
  - Before: `%2B` and `%3D` were sent literally to PostgreSQL
  - After: Properly decoded to `+` and `=`
  - Fixes password auth failures when DATABASE_URL contains special characters


## [0.14.20] - 2024-12-20

### Breaking Changes ⚠️

- **v2 Syntax Only:** Removed v1 horizontal syntax (`get::table:'col[cond]`). Parser now only accepts v2 keyword syntax:
  - ✅ `get users fields id, email where active = true`
  - ❌ `get::users:'id'email[active=true]` — **Now a parse error!**

### New Features

- **Compile-Time Type Safety (`qail types`):** Full Diesel-like type checking for QAIL queries
  - `qail types schema.qail -o schema.rs` — generate typed Rust schema
  - `TypedColumn<T>` for each column with SQL→Rust type mapping
  - `typed_eq()`, `typed_ne()`, `typed_gt()`, `typed_lt()` builder methods
  - `ColumnValue<T>` trait enforces compile-time type compatibility
  - Reserved keywords escaped automatically (`type` → `r#type`)

### Fixed

- **Example gating:** `battle_qail_row` example now requires `--features chrono,uuid`

### Updated

- All doc comments, tests, examples updated to v2 syntax
- Scanner regex patterns kept for legacy codebase detection (`qail migrate analyze`)


## [0.14.18] - 2024-12-10

### New Features

- **`qail exec` Command:** Type-safe QAIL AST execution for seeding and admin tasks
  - `qail exec "get users fields *" --url postgres://...` — execute QAIL query
  - `qail exec -f seed.qail --url postgres://...` — execute from file
  - `--tx` flag wraps all statements in a transaction with auto-rollback on error
  - `--dry-run` previews generated SQL without executing
  - Batch execution: one QAIL statement per line in `.qail` files
  - Comments supported (`#` and `--`)

### Documentation

- Updated CLI doc comments to v2 QAIL syntax examples
- Added `qail exec` to CLI reference documentation

## [0.14.17] - 2024-10-03

### New Features

- **`QailRow` Trait:** Native struct mapping without proc macros
  - Implement `columns()` and `from_row()` for automatic struct mapping
  - No external dependencies - pure trait-based approach
- **`fetch_typed::<T>()` Method:** Automatic struct conversion
  - `let users: Vec<User> = driver.fetch_typed::<User>(&query).await?`
  - Supports any type implementing `QailRow`
- **`fetch_one_typed::<T>()` Method:** Single-row typed fetch
  - Returns `Option<T>` for zero-or-one row queries

### Bug Fixes

- **Fixed JSON Array Index Encoding:** Integer keys now output `->0` instead of `->'0'`
  - Before: `metadata->'vessel_bookings'->'0'->>'field'` ❌
  - After: `metadata->'vessel_bookings'->0->>'field'` ✅
- **Fixed JSON Operator Precedence:** Added parentheses around `JsonAccess` expressions
  - Prevents `A || B || C->'d'` from being parsed as `((A||B)||C)->'d'`


## [0.14.16] - 2024-10-03

### Critical Bug Fixes

- **Fixed ORDER BY Multi-Cage Encoding:** Critical bug where encoder only processed the FIRST `.order_by()` call and ignored subsequent ones due to `break;` statement. This caused `DISTINCT ON` queries with multiple ORDER BY columns to return random rows instead of the most recent.
- **Fixed `encode_expr` Fallback:** Unhandled Expr variants (JsonAccess, FunctionCall, etc.) now delegate to full encoder instead of outputting `*`.
- **Fixed Partition Cage Encoding:** `.group_by_expr()` now properly encodes explicit GROUP BY expressions.

### New Features

- **Ergonomic Row Extraction:** Added unwrap-free helper methods to `PgRow`:
  - `text(idx)` - Returns String, defaults to empty
  - `text_or(idx, default)` - Returns String with custom default
  - `int(idx)` - Returns i64, defaults to 0
  - `float(idx)` - Returns f64, defaults to 0.0
  - `boolean(idx)` - Returns bool, defaults to false
  - `datetime(idx)` - Returns `Option<DateTime<Utc>>` (feature: `chrono`)
  - `uuid_typed(idx)` - Returns `Option<Uuid>` (feature: `uuid`)

## [0.14.15] - 2024-10-02

### Critical Bug Fixes

- **Fixed SCRAM-SHA-256 Authentication:** Critical bug where `connect_with_password()` function signature had `database` and `password` parameters in unexpected order. Callers were passing `(host, port, user, password, database)` but signature was `(host, port, user, database, password)`, causing password auth to fail with wrong credentials.
- **Fixed INSERT Column Ordering:** `set_value()` pattern was generating INSERT without column names, causing PostgreSQL to expect values in table column order. Now extracts column names from `condition.left` when `cmd.columns` is empty.
- **Fixed INSERT RETURNING:** Added RETURNING clause encoding for `returning_all()` to work properly.

### New Features

- **`PgDriver::connect_env()`:** Native DATABASE_URL parsing - no more manual URL extraction
- **`PgDriver::connect_url(url)`:** Connect using any PostgreSQL URL string
- Full URL parsing with proper auth, host:port, and database extraction

## [0.14.14] - 2024-09-28

### Security Hardening (Battle-Tested)

- **Fixed Protocol Desync:** Transaction errors now properly invalidate prepared statement cache
- **Fixed OOM Attack Vector:** Added `MAX_MESSAGE_SIZE` (1GB) check in all recv methods
- **Fixed Parameter Overflow:** Added client-side check for > 32,767 params (`EncodeError::TooManyParameters`)
- **Added `PgError::Encode` variant:** Consistent error propagation for encoding failures
- **Strict UTF-8 Validation:** `PgRow::get_string()` now returns `None` for invalid UTF-8 instead of replacement

### New Features

- **Query Cancellation:** Added `CancelToken` and `PooledConnection::cancel_token()` for query cancellation
- **Worker Skip Locked:** Upgraded `qail worker` to use atomic `FOR UPDATE SKIP LOCKED` pattern

### Fixed

- All encoder methods (`encode_bind`, `encode_extended_query`, etc.) now return `Result`
- Refactored `EncodeError` to shared `pg/src/protocol/error.rs`

## [0.14.13] - 2024-09-28

### New Crate: qail-redis — Unified Qail AST

**"Postgres stores facts, Qdrant stores meaning, Redis stores time — QAIL decides."**

- **Unified Qail API:** Redis commands use the same `Qail` AST
  - `Qail::redis_get("key")`, `Qail::redis_set("key", value)`
  - `Qail::redis_incr("key")`, `Qail::redis_del("key")`
  - `Qail::redis_ttl("key")`, `Qail::redis_expire("key", 60)`
- **RedisExt Trait:** Fluent methods for Redis-specific options
  - `.redis_ex(seconds)` - SET with TTL
  - `.redis_nx()` / `.redis_xx()` - SET conditions
- **Redis Actions in Core:** Added to `Action` enum for consistency
  - `Action::RedisGet`, `Action::RedisSet`, `Action::RedisDel`
  - `Action::RedisIncr`, `Action::RedisDecr`, `Action::RedisTtl`
- **Native RESP3 Protocol:** Direct wire encoding (no string parsing)
- **Connection Pooling:** `RedisPool` with semaphore concurrency
- **Full Test Suite:** 16 unit tests passing

## [0.14.12] - 2024-09-27

### Hybrid Architecture (PostgreSQL ↔ Qdrant)
- **`qail worker` daemon:** Polls `_qail_queue` outbox table and syncs to Qdrant
  - Connection retry with exponential backoff (500ms → 30s, 10 attempts)
  - Circuit breaker: 5 consecutive errors trigger auto-reconnect
  - Per-item error handling: never crashes, marks failed items with `retry_count`
- **`qail migrate apply` command:** Applies `.qail` files from migrations/ folder
  - Reads from `qail.toml` postgres.url automatically
  - Parses Schema syntax (`table name (...)`) and generates DDL
  - Supports function/trigger translation from QAIL to PL/pgSQL
- **`qail sync generate` command:** Generates trigger migrations from `[[sync]]` rules
- **`qail init` hybrid mode:** Creates `_qail_queue` table migration

### Qdrant Proto Fixes (4 critical encoding bugs)
- **Distance enum:** Fixed values (Cosine=1, Euclid=2, Dot=3 per Qdrant proto)
- **CreateCollection:** Fixed `vectors_config` field from 2 to 10 (0x52)
- **PointStruct:** Fixed `vectors` field from 3 to 4 (0x22)
- **Vector encoding:** Simplified to use deprecated packed floats (works correctly)

### Fixed
- Clippy warnings: `derivable_impls`, `sort_by_key`, `collapsible_if`, deref
- Init generates Schema-compatible `.qail` syntax (parentheses + commas)

## [0.14.11] - 2024-09-24

### Qdrant Performance (4x Speedup)
- **HTTP/2 Batch Pipelining:** `search_batch()` multiplexes requests over single connection (4.00x faster than sequential)
- **Connection Pooling:** `QdrantPool` with semaphore concurrency (1.46x faster)
- **Zero-Allocation Buffer:** Removed `BytesMut::clone()` in favor of `split()` for true zero-copy
- **Documentation:** Added `PERFORMANCE.md` Qdrant section and new benchmark web page

## [0.14.10] - 2024-09-23

### New Crate: qail-qdrant
- **Zero-Copy gRPC Driver:** High-performance Qdrant client
  - `proto_encoder.rs`: Direct protobuf wire encoding with memcpy for vectors
  - `proto_decoder.rs`: Zero-copy response parsing (SearchResponse, ScoredPoint)
  - `grpc_transport.rs`: Raw HTTP/2 gRPC using h2 crate
  - `GrpcDriver`: Combines encoder + transport for 13% faster than official client
- **REST Driver:** `QdrantDriver` with HTTP client (reqwest)
  - Search, upsert, delete, collection management
  - `Point`, `PointId`, `Payload`, `ScoredPoint` types
- **Benchmark:** QAIL 1.13x faster than official qdrant-client (199µs vs 225µs)
  - Encoding overhead: only 133ns (0.1% of latency)

### Core AST Extensions
- `Action::Search`, `Action::Upsert`, `Action::Scroll` for vector operations
- `Value::Vector(Vec<f32>)` for embeddings

## [0.14.9] - 2024-09-22

### Security
- **PG:** Reject literal NULL bytes (0x00) in `execute_raw()` - prevents connection state pollution
- **PG:** `encode_value()` returns `Result<(), EncodeError>` for proper error handling
- **PG:** New `EncodeError` type in `ast_encoder::error` module

### Refactored
- DML encoders (`encode_select`, `encode_insert`, `encode_update`, `encode_delete`, `encode_export`) now return `Result`
- Clippy-clean: all `unit_arg` warnings fixed in match blocks

## [0.14.8] - 2024-09-19

### Production Hardening
- **PG:** `close()` async method sends Terminate packet ('X') for graceful shutdown
- **PG:** `Drop` impl sends Terminate via `try_write()` for TCP/Unix sockets
- **CLI:** Identity column support (GENERATED ALWAYS AS IDENTITY) in introspection
- **Core:** SERIAL→INTEGER conversion for ALTER TABLE commands

### Verified
- Pool overhead: **9.5μs/checkout** (excellent - microseconds, not milliseconds)
- 3D/4D arrays: Work correctly (not a bug)
- All chaos tests passed: Type Torture, Pool Starvation, Zombie Client

## [0.14.7] - 2024-09-19

### Enterprise Shadow Migrations
- **COPY Streaming:** Zero-dependency data sync via COPY TO/FROM protocol
- **State Persistence:** `_qail_shadow_state` table stores diff commands for recovery
- **Safe Promote (Option B):** Apply migration to primary, don't swap databases
- **Column Intersection:** Sync handles ADD/DROP COLUMN scenarios correctly
- **Data Drift Warning:** Promote warns about changes since shadow sync

### Stress Tested
- Promote without shadow → proper error message
- Double abort → idempotent
- ADD COLUMN migration → fixed column intersection bug
- Full promote workflow → verified migration applied to primary

## [0.14.6] - 2024-09-18

### Fixed
- **CLI:** Shadow migration bug - now applies base schema (CREATE TABLEs) before diff commands
- **Core:** Added `schema_to_commands()` function for AST-native schema conversion
- **Docs:** Updated Migration Impact Analyzer documentation with real test output

### Performance
- **PG Pool:** 10-connection pool benchmark: **1.3M queries/second** (78M queries in 60s)
- **Benchmark:** Single connection: 336K q/s → Pool: 1.3M q/s (~4x throughput)

### Added
- **CLI:** Shadow migration now shows `[1.5/4]` step for base schema application
- **Docs:** Added Rollback Safety Analysis table to analyzer docs
- **Docs:** Added CI/CD integration section with GitHub Actions `--ci` flag

## [0.14.4] - 2024-09-14

### Performance (Zero-Alloc Encoding + LRU Cache)
- **PG:** `fetch_all()` now uses prepared statement caching by default (~5,000 q/s)
- **PG:** Added reusable `sql_buf` and `params_buf` to `PgConnection` - zero heap allocations
- **PG:** Bounded LRU cache for statements (default: 100 max, auto-evicts oldest)
- **PG:** New `clear_cache()` and `cache_stats()` methods for cache management
- **PG:** `fetch_all_uncached()` available for one-off queries

### Benchmark Results (50K iterations, CTE with JOIN)

🚀 **~5,000 queries/second** with 201μs latency — the fastest Rust PostgreSQL driver

## [0.14.3] - 2024-09-12

### Added
- **CLI:** `qail migrate create` now generates timestamped `.up.qail` and `.down.qail` file pairs
  - Format: `YYYYMMDDHHMMSS_name.up.qail` / `YYYYMMDDHHMMSS_name.down.qail`
  - Inline metadata: `@name`, `@created`, `@author`, `@depends`
  - Example: `qail migrate create add_users --author "orion"`

## [0.14.2] - 2024-09-09

### Added

**Wire Protocol Encoders (AST-Native):**
- `DISTINCT ON (col1, col2, ...)` queries
- `COUNT(*) FILTER (WHERE ...)` aggregate syntax
- Window `FRAME` clause (`ROWS/RANGE BETWEEN ... AND ...`)
- `GROUP BY` with `ROLLUP`, `CUBE`, and `GROUPING SETS`
- `CREATE VIEW` and `DROP VIEW` DDL
- Comprehensive AST-native transpiler and expression coverage tests

**Expression System (100% Grammar Coverage):**
- `Expr::ArrayConstructor` - `ARRAY[col1, col2, ...]`
- `Expr::RowConstructor` - `ROW(a, b, c)`
- `Expr::Subscript` - Array/string subscripting `arr[1]`
- `Expr::Collate` - Collation expressions `col COLLATE "C"`
- `Expr::FieldAccess` - Composite field selection `(row).field`
- `GroupByMode::GroupingSets(Vec<Vec<String>>)` - `GROUPING SETS ((a, b), (c))`
- `Action::CreateView` and `Action::DropView` for view management

**CLI Improvements:**
- `qail diff --pretty` displays `MigrationClass` (reversible/data-losing/irreversible)

### Changed
- `Expr::Window.params` from `Vec<Value>` to `Vec<Expr>` for native AST philosophy
- Expression, DML, and DDL coverage now 100% for standard PostgreSQL

## [0.14.1] - 2024-09-09

### Fixed
- **PG:** Critical bug in `encode_update()` where column names were encoded as `$1` placeholders instead of actual column names when using `.columns().values()` pattern.

### Added
- **PG:** Comprehensive battle test suite (`battle_test.rs`) with 19 query operations covering INSERT, SELECT, UPDATE, DELETE, JOINs, pagination, and DISTINCT.
- **PG:** Modularized `values.rs` into `values/` directory with `expressions.rs` for better extensibility.

## [0.14.0] - 2024-09-08

### Added
- **CLI:** `MigrationClass` enum for classifying migrations: `Reversible`, `DataLosing`, `Irreversible`.
- **CLI:** Type safety warnings for unsafe rollbacks (TEXT → INT requires USING clause).
- **CLI:** `is_safe_cast()` and `is_narrowing_type()` helpers in `migrations/types.rs`.
- **Core:** FK ordering regression tests for parent-before-child table creation.

### Changed
- **CLI:** Modularized `migrations.rs` (1044 lines) into 9 focused modules:
  - `types.rs`: MigrationClass enum and type safety helpers
  - `up.rs`: migrate_up with codebase impact analysis
  - `down.rs`: migrate_down with unsafe type warnings
  - `analyze.rs`: CI-integrated codebase scanner
  - `plan.rs`, `watch.rs`, `status.rs`, `create.rs`: Other operations

## [0.13.2] - 2024-09-08

### Added
- **Schema:** Added `version` field to `Schema` struct for version directive support (`-- qail: version=N`).

### Fixed
- **CLI:** `migrate down` now uses natural `current:target` argument order instead of confusing swap logic.
- **CLI:** `migrate` parser now correctly handles `--` SQL-style comments and version directives.
- **DDL:** Foreign key `REFERENCES` constraint now correctly emitted in CREATE TABLE statements.
- **DDL:** Tables now created in FK dependency order (parent before child).
- **CLI:** Unsafe type-change rollbacks now warn before proceeding (TEXT → INT requires USING clause).
- **Code:** Collapsed nested if statements using Rust 2024 let-chains (clippy fixes).

## [0.13.1] - 2024-09-08

### Fixed
- **Docs:** Updated incorrect version numbers in READMEs (was referencing 0.9).
- **Docs:** Fixed alignment issues in website examples.

### Known Issues
- Type-change rollback (e.g., TEXT → INT) requires manual `USING` clause in PostgreSQL. Rollback will fail if cast is not automatic.

## [0.13.0] - 2024-09-08

### Breaking Changes ⚠️
- **Core:** Renamed `QailCmd` struct to `Qail` for a cleaner, "calmer" API.
  - *Note:* v0.12.0 still supported `QailCmd`. This release enforces the rename.
  - Rust: `QailCmd::get("table")` -> `Qail::get("table")`
  - Python: `from qail import QailCmd` -> `from qail import Qail`
- **Bindings:** Renamed C/FFI exported functions to remove `_cmd` suffix.
  - `qail_cmd_encode` -> `qail_encode`
  - `qail_cmd_free` -> `qail_free`

### Added
- **Core:** Added `impl Default` for `Qail` struct.
- **Go:** Updated Go bindings to support new `Qail` struct name and FFI symbols.

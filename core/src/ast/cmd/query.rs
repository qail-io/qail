//! Query builder methods for Qail.
//!
//! Common fluent methods: columns, filter, join, order_by, limit, etc.

use crate::ast::{
    Cage, CageKind, Condition, Expr, Join, JoinKind, LogicalOp, Operator, Qail, SortOrder, Value,
};

impl Qail {
    /// Set LIMIT.
    pub fn limit(mut self, n: i64) -> Self {
        self.cages.push(Cage {
            kind: CageKind::Limit(usize::try_from(n).unwrap_or(0)),
            conditions: vec![],
            logical_op: LogicalOp::And,
        });
        self
    }

    /// SELECT * (all columns).
    pub fn select_all(mut self) -> Self {
        self.columns.push(Expr::Star);
        self
    }

    /// Add columns by name.
    pub fn columns<I, S>(mut self, cols: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.columns.extend(
            cols.into_iter()
                .map(|c| Expr::Named(c.as_ref().to_string())),
        );
        self
    }

    /// Add a single column by name.
    pub fn column(mut self, col: impl AsRef<str>) -> Self {
        self.columns.push(Expr::Named(col.as_ref().to_string()));
        self
    }

    /// Add a computed expression as a SELECT column.
    ///
    /// Use this for subqueries, aggregates, CASE WHEN, COALESCE, etc.
    ///
    /// # Example
    /// ```ignore
    /// use qail_core::ast::builders::{subquery, coalesce, col, text};
    /// use qail_core::ast::builders::ExprExt;
    ///
    /// Qail::get("orders")
    ///     .columns(&["id", "status"])
    ///     .select_expr(
    ///         subquery(Qail::get("order_items")
    ///             .column("sum(amount)")
    ///             .eq("order_id", col("orders.id")))
    ///         .with_alias("total_amount")
    ///     )
    ///     .select_expr(
    ///         coalesce([col("nickname"), col("first_name"), text("Guest")])
    ///             .alias("display_name")
    ///     )
    /// ```
    pub fn select_expr(mut self, expr: impl Into<Expr>) -> Self {
        self.columns.push(expr.into());
        self
    }

    /// Add multiple computed expressions as SELECT columns.
    ///
    /// # Example
    /// ```ignore
    /// .select_exprs([
    ///     count().alias("total"),
    ///     sum("amount").alias("grand_total"),
    /// ])
    /// ```
    pub fn select_exprs<I, E>(mut self, exprs: I) -> Self
    where
        I: IntoIterator<Item = E>,
        E: Into<Expr>,
    {
        self.columns.extend(exprs.into_iter().map(|e| e.into()));
        self
    }

    /// Add a WHERE filter with an operator and value.
    pub fn filter(
        mut self,
        column: impl AsRef<str>,
        op: Operator,
        value: impl Into<Value>,
    ) -> Self {
        self.push_filter_condition(Condition {
            left: Expr::Named(column.as_ref().to_string()),
            op,
            value: value.into(),
            is_array_unnest: false,
        });
        self
    }

    /// Add `condition` to the AND filter cage, wherever it sits among the
    /// cages; a command without one gets it. `filter`, `filter_cond` and the
    /// typed filters all add through here.
    pub(crate) fn push_filter_condition(&mut self, condition: Condition) {
        let filter_cage = self
            .cages
            .iter_mut()
            .find(|c| matches!(c.kind, CageKind::Filter) && c.logical_op == LogicalOp::And);

        if let Some(cage) = filter_cage {
            cage.conditions.push(condition);
        } else {
            self.cages.push(Cage {
                kind: CageKind::Filter,
                conditions: vec![condition],
                logical_op: LogicalOp::And,
            });
        }
    }

    /// Add an OR filter condition.
    pub fn or_filter(
        mut self,
        column: impl AsRef<str>,
        op: Operator,
        value: impl Into<Value>,
    ) -> Self {
        let condition = Condition {
            left: Expr::Named(column.as_ref().to_string()),
            op,
            value: value.into(),
            is_array_unnest: false,
        };

        let or_filter_cage = self
            .cages
            .iter_mut()
            .find(|c| matches!(c.kind, CageKind::Filter) && c.logical_op == LogicalOp::Or);

        if let Some(cage) = or_filter_cage {
            cage.conditions.push(condition);
        } else {
            self.cages.push(Cage {
                kind: CageKind::Filter,
                conditions: vec![condition],
                logical_op: LogicalOp::Or,
            });
        }
        self
    }

    /// Filter: column = value.
    pub fn where_eq(self, column: impl AsRef<str>, value: impl Into<Value>) -> Self {
        self.filter(column, Operator::Eq, value)
    }

    /// Filter: column = value (alias for `where_eq`).
    pub fn eq(self, column: impl AsRef<str>, value: impl Into<Value>) -> Self {
        self.filter(column, Operator::Eq, value)
    }

    /// Filter: column != value.
    pub fn ne(self, column: impl AsRef<str>, value: impl Into<Value>) -> Self {
        self.filter(column, Operator::Ne, value)
    }

    /// Filter: column > value.
    pub fn gt(self, column: impl AsRef<str>, value: impl Into<Value>) -> Self {
        self.filter(column, Operator::Gt, value)
    }
    /// Filter: column >= value.
    pub fn gte(self, column: impl AsRef<str>, value: impl Into<Value>) -> Self {
        self.filter(column, Operator::Gte, value)
    }

    /// Filter: column < value
    pub fn lt(self, column: impl AsRef<str>, value: impl Into<Value>) -> Self {
        self.filter(column, Operator::Lt, value)
    }

    /// Filter: column <= value.
    pub fn lte(self, column: impl AsRef<str>, value: impl Into<Value>) -> Self {
        self.filter(column, Operator::Lte, value)
    }

    /// Filter: column IS NULL.
    pub fn is_null(self, column: impl AsRef<str>) -> Self {
        self.filter(column, Operator::IsNull, Value::Null)
    }

    /// Filter: column IS NOT NULL.
    pub fn is_not_null(self, column: impl AsRef<str>) -> Self {
        self.filter(column, Operator::IsNotNull, Value::Null)
    }

    /// Filter: column LIKE pattern.
    pub fn like(self, column: impl AsRef<str>, pattern: impl Into<Value>) -> Self {
        self.filter(column, Operator::Like, pattern)
    }

    /// Filter: column ILIKE pattern.
    pub fn ilike(self, column: impl AsRef<str>, pattern: impl Into<Value>) -> Self {
        self.filter(column, Operator::ILike, pattern)
    }

    /// Filter: does `text` contain any element from `array_column`?
    ///
    /// Generates an `EXISTS (SELECT 1 FROM unnest(array_column) _el WHERE ...)`
    /// predicate with case-insensitive matching.
    pub fn array_elem_contained_in_text(
        self,
        array_column: impl AsRef<str>,
        text: impl Into<Value>,
    ) -> Self {
        self.filter_cond(Condition {
            left: Expr::Named(array_column.as_ref().to_string()),
            op: Operator::ArrayElemContainedInText,
            value: text.into(),
            is_array_unnest: true,
        })
    }

    /// Filter: column IN (values).
    ///
    /// # Arguments
    ///
    /// * `column` — Column name to filter on.
    /// * `values` — Iterable of values for the IN list.
    pub fn in_vals<I, V>(self, column: impl AsRef<str>, values: I) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<Value>,
    {
        let arr: Vec<Value> = values.into_iter().map(|v| v.into()).collect();
        self.filter(column, Operator::In, Value::Array(arr))
    }

    /// Add ORDER BY clause.
    pub fn order_by(mut self, column: impl AsRef<str>, order: SortOrder) -> Self {
        self.cages.push(Cage {
            kind: CageKind::Sort(order),
            conditions: vec![Condition {
                left: Expr::Named(column.as_ref().to_string()),
                op: Operator::Eq,
                value: Value::Null,
                is_array_unnest: false,
            }],
            logical_op: LogicalOp::And,
        });
        self
    }

    /// ORDER BY column DESC.
    pub fn order_desc(self, column: impl AsRef<str>) -> Self {
        self.order_by(column, SortOrder::Desc)
    }

    /// ORDER BY column ASC.
    pub fn order_asc(self, column: impl AsRef<str>) -> Self {
        self.order_by(column, SortOrder::Asc)
    }

    /// Set OFFSET.
    pub fn offset(mut self, n: i64) -> Self {
        self.cages.push(Cage {
            kind: CageKind::Offset(usize::try_from(n).unwrap_or(0)),
            conditions: vec![],
            logical_op: LogicalOp::And,
        });
        self
    }

    /// GROUP BY columns.
    pub fn group_by<I, S>(mut self, cols: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let conditions: Vec<Condition> = cols
            .into_iter()
            .map(|c| Condition {
                left: Expr::Named(c.as_ref().to_string()),
                op: Operator::Eq,
                value: Value::Null,
                is_array_unnest: false,
            })
            .collect();

        self.cages.push(Cage {
            kind: CageKind::Partition,
            conditions,
            logical_op: LogicalOp::And,
        });
        self
    }

    /// SELECT DISTINCT (all columns).
    pub fn distinct_on_all(mut self) -> Self {
        self.distinct = true;
        self
    }

    /// Add a JOIN clause.
    pub fn join(
        mut self,
        kind: JoinKind,
        table: impl AsRef<str>,
        left_col: impl AsRef<str>,
        right_col: impl AsRef<str>,
    ) -> Self {
        self.joins.push(Join {
            kind,
            table: table.as_ref().to_string(),
            on: Some(vec![Condition {
                left: Expr::Named(left_col.as_ref().to_string()),
                op: Operator::Eq,
                value: Value::Column(right_col.as_ref().to_string()),
                is_array_unnest: false,
            }]),
            on_true: false,
        });
        self
    }

    /// LEFT JOIN.
    pub fn left_join(
        self,
        table: impl AsRef<str>,
        left_col: impl AsRef<str>,
        right_col: impl AsRef<str>,
    ) -> Self {
        self.join(JoinKind::Left, table, left_col, right_col)
    }

    /// INNER JOIN.
    pub fn inner_join(
        self,
        table: impl AsRef<str>,
        left_col: impl AsRef<str>,
        right_col: impl AsRef<str>,
    ) -> Self {
        self.join(JoinKind::Inner, table, left_col, right_col)
    }

    /// Join a related table using schema-defined foreign key relationship.
    ///
    /// This is the "First-Class Relations" API - it automatically infers
    /// the join condition from the schema's `ref:` definitions.
    ///
    /// # Example
    /// ```ignore
    /// // Schema: posts.user_id UUID ref:users.id
    ///
    /// // Instead of:
    /// Qail::get("users").left_join("posts", "users.id", "posts.user_id")
    ///
    /// // Simply:
    /// Qail::get("users").join_on("posts")?
    /// ```
    ///
    /// Returns an error when no relation is found or relation metadata is
    /// ambiguous. Use [`Qail::join_on_optional`] for a no-op fallback.
    pub fn join_on(self, related_table: impl AsRef<str>) -> crate::error::QailBuildResult<Self> {
        let related = related_table.as_ref();

        // Try: current table -> related (forward relation)
        if let Some((from_col, to_col)) =
            crate::schema::lookup_relation_state(&self.table, related)?
        {
            return Ok(self.left_join(related, &from_col, &to_col));
        }

        // Try: related -> current table (reverse relation)
        if let Some((from_col, to_col)) =
            crate::schema::lookup_relation_state(related, &self.table)?
        {
            return Ok(self.left_join(related, &to_col, &from_col));
        }

        Err(crate::error::QailBuildError::RelationNotFound {
            from_table: self.table,
            to_table: related.to_string(),
        })
    }

    /// Join a related table if relation exists, otherwise no-op.
    ///
    /// This is the panic-free variant of `join_on()`.
    /// On ambiguous relation metadata it logs and returns `self` unchanged.
    pub fn join_on_optional(self, related_table: impl AsRef<str>) -> Self {
        let related = related_table.as_ref();

        // Try forward relation
        match crate::schema::lookup_relation_state(&self.table, related) {
            Ok(Some((from_col, to_col))) => return self.left_join(related, &from_col, &to_col),
            Ok(None) => {}
            Err(msg) => {
                eprintln!("QAIL: join_on_optional skipped — {}", msg);
                return self;
            }
        }

        // Try reverse relation
        match crate::schema::lookup_relation_state(related, &self.table) {
            Ok(Some((from_col, to_col))) => return self.left_join(related, &to_col, &from_col),
            Ok(None) => {}
            Err(msg) => {
                eprintln!("QAIL: join_on_optional skipped — {}", msg);
                return self;
            }
        }

        // No relation found, return self unchanged
        self
    }

    /// Add RETURNING clause with column names.
    pub fn returning<I, S>(mut self, cols: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.returning = Some(
            cols.into_iter()
                .map(|c| Expr::Named(c.as_ref().to_string()))
                .collect(),
        );
        self
    }

    /// RETURNING * (all columns).
    pub fn returning_all(mut self) -> Self {
        self.returning = Some(vec![Expr::Star]);
        self
    }

    /// Read from a typed FROM item instead of a table; `table` becomes the
    /// source alias, which scoping, policies and qualifiers key on.
    pub fn from_source(mut self, source: crate::ast::FromSource) -> Self {
        self.table = source.alias().to_string();
        self.from_source = Some(source);
        self
    }

    /// `RETURNING WITH (OLD AS before, NEW AS after)` (PostgreSQL 18).
    ///
    /// Renames the row aliases that RETURNING expressions qualify columns
    /// with, e.g. `.returning(["o.status", "n.status"])` after
    /// `.returning_aliases(Some("o"), Some("n"))`. Both `None` clears it.
    pub fn returning_aliases(mut self, before: Option<&str>, after: Option<&str>) -> Self {
        let aliases = crate::ast::ReturningAliases {
            before: before.map(str::to_string),
            after: after.map(str::to_string),
        };
        self.returning_aliases = aliases.sql_parts().is_some().then_some(aliases);
        self
    }

    /// Add payload values (INSERT positional).
    pub fn values<I, V>(mut self, vals: I) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<Value>,
    {
        self.cages.push(Cage {
            kind: CageKind::Payload,
            conditions: vals
                .into_iter()
                .enumerate()
                .map(|(i, v)| Condition {
                    left: Expr::Named(format!("${}", i + 1)),
                    op: Operator::Eq,
                    value: v.into(),
                    is_array_unnest: false,
                })
                .collect(),
            logical_op: LogicalOp::And,
        });
        self
    }

    /// Set a column = value pair for UPDATE or INSERT.
    pub fn set_value(mut self, column: impl AsRef<str>, value: impl Into<Value>) -> Self {
        let payload_cage = self
            .cages
            .iter_mut()
            .find(|c| matches!(c.kind, CageKind::Payload));

        let condition = Condition {
            left: Expr::Named(column.as_ref().to_string()),
            op: Operator::Eq,
            value: value.into(),
            is_array_unnest: false,
        };

        if let Some(cage) = payload_cage {
            // Collapse only IDEMPOTENT duplicates: the exact same column,
            // operator, value, and array flag. `.with_rls(ctx)` called
            // before the payload is built auto-sets the tenant column; an
            // explicit `.set_value("tenant_id", <same ctx tenant>)` after
            // it must not fail the INSERT with "assigns column more than
            // once" (production usage metering, 2026-08-24). A CONFLICTING
            // duplicate is preserved on purpose so the existing encoder
            // error still fires — a later set_value must never be able to
            // silently override an injected RLS scope value.
            let idempotent = cage.conditions.iter().any(|cond| {
                matches!((&cond.left, &condition.left),
                    (Expr::Named(a), Expr::Named(b)) if a == b)
                    && cond.op == condition.op
                    && cond.value == condition.value
                    && cond.is_array_unnest == condition.is_array_unnest
            });
            if !idempotent {
                cage.conditions.push(condition);
            }
        } else {
            self.cages.push(Cage {
                kind: CageKind::Payload,
                conditions: vec![condition],
                logical_op: LogicalOp::And,
            });
        }
        self
    }

    /// Set value only if Some, skip entirely if None
    /// This is ergonomic for optional fields - the column is not included in the INSERT at all if None
    pub fn set_opt<T>(self, column: impl AsRef<str>, value: Option<T>) -> Self
    where
        T: Into<Value>,
    {
        match value {
            Some(v) => self.set_value(column, v),
            None => self, // Skip entirely, don't add column
        }
    }

    /// Set column to COALESCE(new_value, existing_column) for partial updates.
    ///
    /// This is useful for UPDATE operations where you want to keep the existing
    /// value if the new value is NULL.
    ///
    /// # Example
    /// ```ignore
    /// Qail::set("users")
    ///     .set_coalesce("name", "Alice")  // name = COALESCE('Alice', name)
    ///     .eq("id", 1)
    /// ```
    pub fn set_coalesce(mut self, column: impl AsRef<str>, value: impl Into<Value>) -> Self {
        use crate::ast::builders::coalesce;

        let col_name = column.as_ref().to_string();
        let coalesce_expr =
            coalesce([Expr::Literal(value.into()), Expr::Named(col_name.clone())]).build();

        let payload_cage = self
            .cages
            .iter_mut()
            .find(|c| matches!(c.kind, CageKind::Payload));

        let condition = Condition {
            left: Expr::Named(col_name),
            op: Operator::Eq,
            value: Value::Expr(Box::new(coalesce_expr)),
            is_array_unnest: false,
        };

        if let Some(cage) = payload_cage {
            // Collapse only IDEMPOTENT duplicates: the exact same column,
            // operator, value, and array flag. `.with_rls(ctx)` called
            // before the payload is built auto-sets the tenant column; an
            // explicit `.set_value("tenant_id", <same ctx tenant>)` after
            // it must not fail the INSERT with "assigns column more than
            // once" (production usage metering, 2026-08-24). A CONFLICTING
            // duplicate is preserved on purpose so the existing encoder
            // error still fires — a later set_value must never be able to
            // silently override an injected RLS scope value.
            let idempotent = cage.conditions.iter().any(|cond| {
                matches!((&cond.left, &condition.left),
                    (Expr::Named(a), Expr::Named(b)) if a == b)
                    && cond.op == condition.op
                    && cond.value == condition.value
                    && cond.is_array_unnest == condition.is_array_unnest
            });
            if !idempotent {
                cage.conditions.push(condition);
            }
        } else {
            self.cages.push(Cage {
                kind: CageKind::Payload,
                conditions: vec![condition],
                logical_op: LogicalOp::And,
            });
        }
        self
    }

    /// Set column to COALESCE(new_value, existing_column) only if value is Some.
    ///
    /// Combines set_coalesce() with optional handling - if None, still adds
    /// the COALESCE with NULL as the first argument (so existing value is kept).
    pub fn set_coalesce_opt<T>(self, column: impl AsRef<str>, value: Option<T>) -> Self
    where
        T: Into<Value>,
    {
        match value {
            Some(v) => self.set_coalesce(column, v),
            None => self, // Skip - existing value will be kept
        }
    }

    /// UPDATE assignment to a structured target: an array element or a
    /// composite field of a column.
    ///
    /// The target is an [`Expr::Subscript`] / [`Expr::FieldAccess`] chain over
    /// an unqualified [`Expr::Named`] column; subscripts take an integer
    /// literal or a column. Use [`Qail::set_value`] for a whole column.
    ///
    /// # Example
    /// ```ignore
    /// // UPDATE people SET names[1] = 'Ada' WHERE id = 7
    /// Qail::set("people")
    ///     .set_target(
    ///         Expr::Subscript {
    ///             expr: Box::new(Expr::Named("names".into())),
    ///             index: Box::new(Expr::Literal(Value::Int(1))),
    ///             alias: None,
    ///         },
    ///         "Ada",
    ///     )
    ///     .eq("id", 7)
    /// ```
    pub fn set_target(mut self, target: Expr, value: impl Into<Value>) -> Self {
        let condition = Condition {
            left: target,
            op: Operator::Eq,
            value: value.into(),
            is_array_unnest: false,
        };
        if let Some(cage) = self
            .cages
            .iter_mut()
            .find(|c| matches!(c.kind, CageKind::Payload))
        {
            cage.conditions.push(condition);
        } else {
            self.cages.push(Cage {
                kind: CageKind::Payload,
                conditions: vec![condition],
                logical_op: LogicalOp::And,
            });
        }
        self
    }

    /// Add ON CONFLICT DO UPDATE clause for UPSERT operations.
    /// Retains existing update predicates and scope applied by `with_rls()`.
    ///
    /// # Example
    /// ```ignore
    /// Qail::add("users")
    ///     .set_value("id", 1)
    ///     .set_value("name", "Alice")
    ///     .on_conflict_update(&["id"], &[("name", Expr::Named("EXCLUDED.name".into()))])
    /// ```
    pub fn on_conflict_update<S>(mut self, conflict_cols: &[S], updates: &[(S, Expr)]) -> Self
    where
        S: AsRef<str>,
    {
        use super::{ConflictAction, OnConflict};

        let where_conditions = self
            .on_conflict
            .take()
            .map_or_else(Vec::new, |conflict| conflict.where_conditions);
        self.on_conflict = Some(OnConflict {
            columns: conflict_cols
                .iter()
                .map(|c| c.as_ref().to_string())
                .collect(),
            constraint: None,
            action: ConflictAction::DoUpdate {
                assignments: updates
                    .iter()
                    .map(|(col, expr)| (col.as_ref().to_string(), expr.clone()))
                    .collect(),
            },
            where_conditions,
        });
        self.restore_conflict_update_scope();
        self
    }

    /// Add ON CONFLICT DO NOTHING clause (ignore duplicates).
    /// Retains update predicates for a subsequent `on_conflict_update()` call;
    /// they are not emitted while the action is DO NOTHING.
    ///
    /// # Example
    /// ```ignore
    /// Qail::add("users")
    ///     .set_value("id", 1)
    ///     .on_conflict_nothing(&["id"])
    /// ```
    pub fn on_conflict_nothing<S>(mut self, conflict_cols: &[S]) -> Self
    where
        S: AsRef<str>,
    {
        use super::{ConflictAction, OnConflict};

        let where_conditions = self
            .on_conflict
            .take()
            .map_or_else(Vec::new, |conflict| conflict.where_conditions);
        self.on_conflict = Some(OnConflict {
            columns: conflict_cols
                .iter()
                .map(|c| c.as_ref().to_string())
                .collect(),
            constraint: None,
            action: ConflictAction::DoNothing,
            where_conditions,
        });
        self
    }

    /// Add `ON CONFLICT ON CONSTRAINT <name> DO UPDATE SET ...`.
    ///
    /// Targets a named unique or exclusion constraint instead of inferring a
    /// unique index from columns. Retains existing update predicates and the
    /// scope applied by `with_rls()`, as `on_conflict_update()` does.
    pub fn on_conflict_constraint_update<S>(
        mut self,
        constraint: impl Into<String>,
        updates: &[(S, Expr)],
    ) -> Self
    where
        S: AsRef<str>,
    {
        use super::{ConflictAction, OnConflict};

        let where_conditions = self
            .on_conflict
            .take()
            .map_or_else(Vec::new, |conflict| conflict.where_conditions);
        self.on_conflict = Some(OnConflict {
            columns: Vec::new(),
            constraint: Some(constraint.into()),
            action: ConflictAction::DoUpdate {
                assignments: updates
                    .iter()
                    .map(|(col, expr)| (col.as_ref().to_string(), expr.clone()))
                    .collect(),
            },
            where_conditions,
        });
        self.restore_conflict_update_scope();
        self
    }

    /// Add `ON CONFLICT ON CONSTRAINT <name> DO NOTHING`.
    /// Retains update predicates for a subsequent conflict update call.
    pub fn on_conflict_constraint_nothing(mut self, constraint: impl Into<String>) -> Self {
        use super::{ConflictAction, OnConflict};

        let where_conditions = self
            .on_conflict
            .take()
            .map_or_else(Vec::new, |conflict| conflict.where_conditions);
        self.on_conflict = Some(OnConflict {
            columns: Vec::new(),
            constraint: Some(constraint.into()),
            action: ConflictAction::DoNothing,
            where_conditions,
        });
        self
    }
}

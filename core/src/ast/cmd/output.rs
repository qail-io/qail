//! Row positions of a query's output columns, looked up by name.
//!
//! Rows decode by position. A select list built from a shared constant plus
//! appended columns (`.columns(BOOKING_COLUMNS).column("tenant_id")`) moves
//! every appended position when the constant grows, and a hand-counted index
//! then reads the wrong column without any error. These lookups take the
//! position from the query itself.

use std::fmt;

use crate::ast::{Action, Expr, Qail};

/// Why [`Qail::output_index`] has no position for a name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputIndexError {
    /// No output column has this name.
    Missing(String),
    /// More than one output column has this name, at these positions.
    Ambiguous(String, Vec<usize>),
    /// The output list contains `*`, so positions are not known from the AST.
    Star(String),
    /// The command returns no rows by name: not a `get` and no RETURNING list.
    NoOutputs(String),
}

impl fmt::Display for OutputIndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing(name) => write!(f, "no output column named '{name}'"),
            Self::Ambiguous(name, at) => {
                write!(f, "output column '{name}' is ambiguous: positions {at:?}")
            }
            Self::Star(name) => write!(
                f,
                "output column '{name}': the output list has *, positions are unknown"
            ),
            Self::NoOutputs(name) => write!(
                f,
                "output column '{name}': the command has no select or RETURNING list"
            ),
        }
    }
}

impl std::error::Error for OutputIndexError {}

/// The name PostgreSQL reports for an output column, when the AST fixes it:
/// the alias, else the last segment of a plain column reference
/// (`transfer_bookings.tenant_id` → `tenant_id`). Compared as written, so
/// write names lowercase, as PostgreSQL folds unquoted identifiers.
fn output_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Named(name) => {
            let plain = name.split('.').all(|part| {
                part.chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                    && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            });
            if plain { name.rsplit('.').next() } else { None }
        }
        // An unnamed window renders without an alias (transpiler `output_alias`).
        Expr::Window { name, .. } if name.is_empty() => None,
        other => other.alias_name(),
    }
}

fn is_star(expr: &Expr) -> bool {
    match expr {
        Expr::Star => true,
        Expr::Named(name) => name == "*" || name.ends_with(".*"),
        _ => false,
    }
}

impl Qail {
    /// The expressions whose values a row of this command carries, in order.
    fn output_exprs(&self) -> Option<&[Expr]> {
        match (&self.action, &self.returning) {
            (Action::Get, _) => Some(&self.columns),
            (_, Some(returning)) => Some(returning),
            _ => None,
        }
    }

    /// Zero-based position, in each row this command returns, of the output
    /// column called `name`: the select list of a `get`, else RETURNING.
    ///
    /// Call it on the finished query and read rows at the position it gives,
    /// instead of a hand-counted index that an appended column can shift.
    ///
    /// # Errors
    /// No output with that name, more than one, a `*` anywhere in the list
    /// (an empty `get` list is `*`), or a command without outputs.
    ///
    /// ```
    /// use qail_core::Qail;
    ///
    /// const BOOKING: [&str; 2] = ["id", "status"];
    /// let q = Qail::get("bookings").columns(BOOKING).column("bookings.tenant_id");
    /// assert_eq!(q.output_index("tenant_id").unwrap(), 2);
    /// assert!(q.output_index("missing").is_err());
    /// ```
    pub fn output_index(&self, name: &str) -> Result<usize, OutputIndexError> {
        let outputs = self
            .output_exprs()
            .ok_or_else(|| OutputIndexError::NoOutputs(name.to_string()))?;
        if outputs.is_empty() || outputs.iter().any(is_star) {
            return Err(OutputIndexError::Star(name.to_string()));
        }
        let at: Vec<usize> = outputs
            .iter()
            .enumerate()
            .filter(|(_, expr)| output_name(expr) == Some(name))
            .map(|(k, _)| k)
            .collect();
        match at.as_slice() {
            [k] => Ok(*k),
            [] => Err(OutputIndexError::Missing(name.to_string())),
            _ => Err(OutputIndexError::Ambiguous(name.to_string(), at)),
        }
    }

    /// [`Qail::output_index`] for several names, in the order given.
    ///
    /// ```
    /// use qail_core::Qail;
    ///
    /// let q = Qail::get("t").columns(["a", "b"]).column("c");
    /// let [c, a] = q.output_indexes(["c", "a"]).unwrap();
    /// assert_eq!((c, a), (2, 0));
    /// ```
    pub fn output_indexes<const N: usize>(
        &self,
        names: [&str; N],
    ) -> Result<[usize; N], OutputIndexError> {
        let mut out = [0usize; N];
        for (slot, name) in out.iter_mut().zip(names) {
            *slot = self.output_index(name)?;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::builders::{ExprExt, col};

    const BOOKING: [&str; 3] = ["id", "status", "request_payload"];

    #[test]
    fn an_appended_column_is_found_after_the_constant_whatever_its_length() {
        let q = Qail::get("ledger").columns(BOOKING).column("tenant_id");
        assert_eq!(q.output_index("tenant_id"), Ok(3));

        let grown: Vec<&str> = BOOKING.iter().copied().chain(["fare"]).collect();
        let q = Qail::get("ledger").columns(grown).column("tenant_id");
        assert_eq!(q.output_index("tenant_id"), Ok(4));
    }

    #[test]
    fn qualified_columns_answer_to_their_last_segment_and_aliases_to_the_alias() {
        let q = Qail::get("transfer_bookings")
            .columns(["transfer_bookings.id", "transfer_bookings.driver_id"])
            .column_expr(col("veh.make_model").with_alias("vehicle_make_model"))
            .column_expr(col("transfer_bookings.duration_minutes").with_alias("duration_minutes"));
        assert_eq!(
            q.output_indexes(["id", "driver_id", "vehicle_make_model", "duration_minutes"]),
            Ok([0, 1, 2, 3])
        );
        assert_eq!(
            q.output_index("make_model"),
            Err(OutputIndexError::Missing("make_model".to_string()))
        );
    }

    #[test]
    fn a_name_two_outputs_share_is_refused() {
        let q = Qail::get("orders")
            .columns(["orders.status", "legs.status"])
            .left_join("legs", "orders.id", "legs.order_id");
        assert_eq!(
            q.output_index("status"),
            Err(OutputIndexError::Ambiguous(
                "status".to_string(),
                vec![0, 1]
            ))
        );
    }

    #[test]
    fn a_star_or_an_empty_select_list_has_no_positions() {
        assert!(matches!(
            Qail::get("t").output_index("id"),
            Err(OutputIndexError::Star(_))
        ));
        let q = Qail::get("t").select_all().column("id");
        assert!(matches!(
            q.output_index("id"),
            Err(OutputIndexError::Star(_))
        ));
        let q = Qail::get("t").columns(["t.*", "x"]);
        assert!(matches!(
            q.output_index("x"),
            Err(OutputIndexError::Star(_))
        ));
    }

    #[test]
    fn a_write_answers_from_its_returning_list() {
        let q = Qail::set("t")
            .set_value("status", "paid")
            .returning(["id", "status"]);
        assert_eq!(q.output_index("status"), Ok(1));
        let q = Qail::set("t").set_value("status", "paid");
        assert!(matches!(
            q.output_index("status"),
            Err(OutputIndexError::NoOutputs(_))
        ));
    }
}

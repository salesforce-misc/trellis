//! A 1-1 definition's fields rendered to SQL over a source row
//! (ADR-0002 "Apply" and "Re-derive"): Postgres evaluates them in the
//! statement that writes the target row, and Rust computes no values.
//!
//! The row is a text-valued jsonb object, a column's value its output
//! function's text (`crate::pool::value_text_sql`): a staged image (`staging::append`), or the live row the
//! Re-derive read renders under the entry lock (`one_to_one_ledger::read_rows`).
//! [`OneToOneRender::row_sql`] casts each column the fields read back to the
//! source column's own type, with its own collation, so an expression over the
//! row means what it means over the source table. The cast reads back what
//! Postgres itself wrote, under the same pinned output settings
//! (`crate::pool::DETERMINISTIC_TEXT_OUTPUT_GUCS`), so the value is the
//! source's value by construction.
//!
//! A field reads another by alias through its substituted expression
//! (`defs::backfill::substitute_all_fields`), as the Re-derive build's
//! chunks render it (`build::one_to_one`). A paused field, and every field
//! reading one by alias, is left out (ADR-0003).
//!
//! A data exception in a field (SQLSTATE class 22: an overflow, an invalid
//! regex, an out-of-range cast) fails the whole statement. The drain's
//! isolation bisects the page down to the record that fails alone
//! (`quarantine::isolate_and_evict`), and [`failing_fields`] names its
//! columns for the column fuse.

use std::collections::{BTreeSet, HashSet};

use tokio_postgres::GenericClient;

use crate::defs::ast::{Expr, TransformDef};
use crate::defs::ddl;
use crate::pool::{quote_ident, quote_literal};

use super::apply::ApplyError;

/// One source column as a row reads it back: its name, its type as a copy
/// casts to it (`defs::copy_type::type_sql`: qualified, no modifier, so a
/// value never rounds or truncates on the cast, ADR-0020), and its
/// collation unless it is the database default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ImageColumn {
    pub name: String,
    pub type_sql: String,
    pub collation: Option<String>,
}

/// Every column of `table`, in column order, as [`ImageColumn`]s.
pub(crate) async fn image_columns(
    client: &impl GenericClient,
    table: &str,
) -> Result<Vec<ImageColumn>, tokio_postgres::Error> {
    let sql = format!(
        "select a.attname::text, {}, {} \
         from pg_catalog.pg_attribute a \
         where a.attrelid = pg_catalog.to_regclass($1) \
           and a.attnum > 0 and not a.attisdropped \
         order by a.attnum",
        crate::defs::copy_type::type_sql("a.atttypid"),
        crate::defs::copy_type::collation_sql("a.attcollation"),
    );
    let rows = client.query(&sql, &[&ddl::regclass_arg(table)]).await?;
    Ok(rows
        .into_iter()
        .map(|row| ImageColumn {
            name: row.get(0),
            type_sql: row.get(1),
            collation: row.get(2),
        })
        .collect())
}

/// A 1-1 definition's written fields as SQL over the source row `s`, and
/// the source columns they read.
#[derive(Debug, Clone)]
pub(crate) struct OneToOneRender {
    /// Each written field's name and its SQL over `s`, in definition order.
    pub fields: Vec<(String, String)>,
    /// The source columns the fields and the `WHERE` read, in column order.
    columns: Vec<ImageColumn>,
    /// The definition's `WHERE` over the source row `s`, as the two-valued
    /// `((<p>) is true)`: whether the row is a member. `None` for `TRUE`.
    predicate: Option<String>,
}

impl OneToOneRender {
    /// A render of no fields over `columns`, for the rows of a hidden ledger
    /// ([`Self::row_sql`] casts each from a text-valued jsonb image).
    pub(crate) fn of_columns(columns: Vec<ImageColumn>) -> Self {
        Self {
            fields: Vec::new(),
            columns,
            predicate: None,
        }
    }

    /// `def`'s fields but the `paused` ones (already closed over their alias
    /// readers, `quarantine::paused_columns_for`), over the source whose
    /// columns are `source_columns` ([`image_columns`]).
    pub(crate) fn new(
        def: &TransformDef,
        source_columns: &[ImageColumn],
        paused: &HashSet<String>,
    ) -> Result<Self, ApplyError> {
        let substituted = crate::defs::backfill::substitute_all_fields(def)?;
        let predicate = def.predicate.filter().map(|p| {
            // Planted bug: a `NULL` predicate makes the row a member. See
            // `crate::plant`.
            #[cfg(any(test, feature = "test-util"))]
            if crate::plant::fires(crate::plant::Plant::O2oWhereNullAsTrue, true) {
                return format!(
                    "(({}) is not false)",
                    crate::defs::oracle::render_qualified_expr_sql(p, "s")
                );
            }
            membership_sql(p, "s")
        });
        let mut read: BTreeSet<String> = BTreeSet::new();
        let mut fields = Vec::with_capacity(def.fields.len());
        for (field, expr) in def.fields.iter().zip(&substituted) {
            if paused.contains(&field.name) {
                continue;
            }
            collect_columns(expr, &mut read);
            let sql = crate::defs::oracle::render_qualified_expr_sql(expr, "s");
            fields.push((field.name.clone(), guard_field(predicate.as_deref(), sql)));
        }
        // The `WHERE`'s columns, read whichever fields are paused: they
        // decide whether the row is a member.
        read.extend(crate::defs::oracle::predicate_columns(def));
        let columns = source_columns
            .iter()
            .filter(|c| read.contains(&c.name))
            .cloned()
            .collect();
        Ok(Self {
            fields,
            columns,
            predicate,
        })
    }

    /// Whether the definition has a `WHERE` other than `TRUE`.
    pub(crate) fn filtered(&self) -> bool {
        self.predicate.is_some()
    }

    /// Which of `images` (text-valued jsonb rows) are member rows, one flag
    /// per image, in order: a page treats a row that is no member as a row
    /// gone from the source (ADR-0002, Apply and Re-derive). One statement
    /// over bound parameters, whose only qual is the predicate: it reads no
    /// table and takes no lock. With no `WHERE` every row is a member and
    /// nothing runs. A row without a column the predicate reads fails the
    /// statement with `22P02` ([`Self::row_sql`]), so its key is held rather
    /// than the row read as no member (#1991 rule 11).
    pub(crate) async fn members(
        &self,
        client: &impl GenericClient,
        images: &[&str],
    ) -> Result<Vec<bool>, ApplyError> {
        let Some(predicate) = &self.predicate else {
            return Ok(vec![true; images.len()]);
        };
        if images.is_empty() {
            return Ok(Vec::new());
        }
        let sql = format!(
            "select v.__ord::integer \
             from unnest($1::text[]::jsonb[]) with ordinality as v(__img, __ord) \
             cross join {row} where {predicate}",
            row = self.row_sql("v.__img"),
        );
        let mut members = vec![false; images.len()];
        for row in client.query(&sql, &[&images]).await? {
            let ord: i32 = row.get(0);
            let at = usize::try_from(ord - 1).expect("an ordinal counts from 1");
            members[at] = true;
        }
        Ok(members)
    }

    /// A lateral subquery `s` with the columns the fields read, cast from
    /// `image`, SQL for a jsonb row of text values in scope (`v.__img`).
    ///
    /// A column the row lacks fails the statement with a data exception
    /// (`22P02`, naming the column), so the record is isolated and its
    /// fields charged like any other value a field can't be computed from.
    /// Reading it as `NULL` would write a wrong value silently. The capture
    /// gate (`crate::capture::install`) keeps a row imaged before a widen
    /// away from a reader of the new column; this is the defense behind it.
    /// The failing arm reads the row, so the planner can't fold it into an
    /// error for every row.
    pub(crate) fn row_sql(&self, image: &str) -> String {
        if self.columns.is_empty() {
            return "(select 1 as __none) s".to_string();
        }
        // Planted bug: a column the image lacks reads as `NULL`. See
        // `crate::plant`. Whether an image lacks one shows only when the
        // statement runs, so `quarantine::classify` counts the reach.
        #[cfg(any(test, feature = "test-util"))]
        let unimaged_as_null = self.predicate.is_some()
            && crate::plant::armed() == Some(crate::plant::Plant::O2oWhereColumnNotImaged)
            && crate::plant::fires(crate::plant::Plant::O2oWhereColumnNotImaged, true);
        #[cfg(not(any(test, feature = "test-util")))]
        let unimaged_as_null = false;
        let casts: Vec<String> = self
            .columns
            .iter()
            .map(|c| {
                let collate = c
                    .collation
                    .as_ref()
                    .map(|name| format!(" collate {name}"))
                    .unwrap_or_default();
                let name = quote_literal(&c.name);
                let missing = if unimaged_as_null {
                    "null".to_string()
                } else {
                    format!(
                        "({} || pg_catalog.left({image}::text, 0))::integer::text",
                        quote_literal(&format!("{UNIMAGED_COLUMN} {}", c.name))
                    )
                };
                format!(
                    "(case when {image} operator(pg_catalog.?) {name} then {image} ->> {name} \
                     else {missing} end)\
                     ::{}{collate} as {}",
                    c.type_sql,
                    quote_ident(&c.name)
                )
            })
            .collect();
        format!("lateral (select {}) s", casts.join(", "))
    }
}

/// A definition's `WHERE` as the two-valued membership test
/// `((<p>) is true)` over the source row `source_sql` (#1991 rule 3).
pub(crate) fn membership_sql(predicate: &Expr, source_sql: &str) -> String {
    format!(
        "(({}) is true)",
        crate::defs::oracle::render_qualified_expr_sql(predicate, source_sql)
    )
}

/// A field's SQL as a filtered definition writes it:
/// `case when <membership> then <field> end`, so it is never evaluated on a
/// row that is no member, whatever order the planner evaluates the
/// statement's quals in (#1991 rule 9: `WHERE qty <> 0 SELECT amount / qty`
/// never divides by zero). Unchanged with no `WHERE`.
pub(crate) fn guard_field(membership: Option<&str>, sql: String) -> String {
    match membership {
        Some(member) => format!("(case when {member} then {sql} end)"),
        None => sql,
    }
}

/// Every source column a substituted expression reads.
fn collect_columns(expr: &Expr, out: &mut BTreeSet<String>) {
    expr.walk(&mut |e| {
        if let Expr::Column(name) | Expr::SourceColumn { column: name, .. } = e {
            out.insert(name.clone());
        }
    });
}

/// The `on conflict` clause of a 1-1 target upsert: the one place that
/// states "a 1-1 write compares by text" (ADR-0020). A 1-1 copy holds the
/// source's exact rendering, so `1.25` to `1.2500`, a case change under a
/// nondeterministic collation or an `interval` respelling must write
/// although the type's `=` calls the two equal. The comparison is of a
/// record's text, not a bare `col::text`: a text column cast to text keeps
/// its collation, and the comparison with it.
///
/// `pk_cols` and `field_cols` are the quoted column idents; `target` is how
/// the statement refers to the target row (`t` under an `insert ... as t`,
/// or the qualified table ident).
///
/// With no `field_cols` (every calculated column paused, ADR-0003) the
/// clause is `do nothing`: `do update set` with an empty set list is invalid
/// SQL, and so is an empty-tuple `is distinct from`. An existing row with
/// every column frozen has no change to make, and a new key still gets its
/// bare row from the statement's `insert` half.
pub(crate) fn on_conflict_by_text(
    target: &str,
    pk_cols: &[String],
    field_cols: &[String],
) -> String {
    let pk_cols = pk_cols.join(", ");
    if field_cols.is_empty() {
        return format!("on conflict ({pk_cols}) do nothing");
    }
    let set_list: Vec<String> = field_cols
        .iter()
        .map(|f| format!("{f} = excluded.{f}"))
        .collect();
    let target_cols: Vec<String> = field_cols.iter().map(|f| format!("{target}.{f}")).collect();
    let excluded: Vec<String> = field_cols.iter().map(|f| format!("excluded.{f}")).collect();
    format!(
        "on conflict ({pk_cols}) do update set {} \
         where row({}){cast} is distinct from row({}){cast}",
        set_list.join(", "),
        target_cols.join(", "),
        excluded.join(", "),
        cast = by_text(),
    )
}

/// The cast that makes a 1-1 row comparison one of text ([`on_conflict_by_text`],
/// the build's merge).
pub(crate) fn by_text() -> &'static str {
    // Planted bug: compare by value (ADR-0020). See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    if crate::plant::fires(crate::plant::Plant::OneToOneByValue, true) {
        return "";
    }
    "::text"
}

/// The start of the data exception a page's statement raises for an image
/// that lacks a column it reads, followed by the column's name
/// ([`OneToOneRender::row_sql`], `group_basis`'s `contributes`).
pub(crate) const UNIMAGED_COLUMN: &str = "the row has no column";

/// Whether `err` is a data exception, SQLSTATE class 22: a value a field
/// can't be computed from (an overflow, an invalid regex, an out-of-range
/// cast), as opposed to a lock timeout, a serialization failure or a lost
/// connection.
pub(crate) fn is_data_exception(err: &(dyn std::error::Error + 'static)) -> bool {
    super::quarantine::sqlstate_of(err).is_some_and(|code| code.starts_with("22"))
}

/// The per-field probe: evaluates each of `render`'s fields alone over
/// `image` (a text-valued jsonb row), cast to its target column's type in
/// `target_columns` as the upsert's assignment casts it (a no-op while
/// define types a field as Postgres does), and returns the ones that fail
/// with a data exception, each with its error, in definition order. Each
/// probe is its own statement on `client` outside any transaction, and takes
/// no lock. Any other failure propagates. The row comes from a
/// set-returning function, as the upsert's does, so the planner can't fold
/// the fields over a constant row: a fallback arm that a non-`NULL` column
/// hides must fail here as it does there.
pub(crate) async fn failing_fields(
    client: &impl GenericClient,
    render: &OneToOneRender,
    target_columns: &[ImageColumn],
    image: &str,
) -> Result<Vec<(String, String)>, ApplyError> {
    let row = render.row_sql("v.__img");
    let mut failing = Vec::new();
    for (name, sql) in &render.fields {
        let cast = target_columns
            .iter()
            .find(|c| &c.name == name)
            .map_or_else(String::new, |c| format!("::{}", c.type_sql));
        let probe = format!(
            "select (({sql}){cast})::text from unnest(array[$1::text]::text[]::jsonb[]) as v(__img) cross join {row}"
        );
        match client.query(&probe, &[&image]).await {
            Ok(_) => {}
            Err(err) if is_data_exception(&err) => {
                let message = err
                    .as_db_error()
                    .map_or_else(|| err.to_string(), |db| db.message().to_string());
                failing.push((name.clone(), message));
            }
            Err(err) => return Err(err.into()),
        }
    }
    Ok(failing)
}

#[cfg(test)]
mod tests {
    use super::on_conflict_by_text;

    fn idents(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| format!("\"{n}\"")).collect()
    }

    #[test]
    fn on_conflict_compares_by_text() {
        assert_eq!(
            on_conflict_by_text(
                "\"public\".\"tgt\"",
                &idents(&["a", "b"]),
                &idents(&["x", "y"])
            ),
            "on conflict (\"a\", \"b\") do update set \"x\" = excluded.\"x\", \"y\" = excluded.\"y\" \
             where row(\"public\".\"tgt\".\"x\", \"public\".\"tgt\".\"y\")::text \
             is distinct from row(excluded.\"x\", excluded.\"y\")::text"
        );
        assert_eq!(
            on_conflict_by_text("t", &idents(&["a"]), &idents(&["x"])),
            "on conflict (\"a\") do update set \"x\" = excluded.\"x\" \
             where row(t.\"x\")::text is distinct from row(excluded.\"x\")::text"
        );
    }

    #[test]
    fn on_conflict_with_every_field_paused_does_nothing() {
        assert_eq!(
            on_conflict_by_text("t", &idents(&["a", "b"]), &[]),
            "on conflict (\"a\", \"b\") do nothing"
        );
    }
}

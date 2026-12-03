//! Aggregate targets on the group basis: each group's partials, basis and
//! stamp in a hidden table, kept exact from signed deltas (ADR-0002,
//! `docs/decisions/0002-async-data-flow.md#aggregates-a-basis-per-group-kept-by-deltas`;
//! mechanism in `docs/staging-and-claiming/group-basis.md`). [`route`] takes
//! every aggregate define accepts. A `JOIN`'s `P`, `M` and `T` are groups of
//! this kind, written by the same statements ([`Writer`], `super::join`).
//!
//! # Entry points
//!
//! - **Shape and tables:** [`route`] gives a definition's [`GroupShape`];
//!   [`hidden_table_ddl`] and [`target_table_ddl`] create its tables
//!   (`docs/staging-and-claiming/group-basis.md#where-a-groups-state-lives`).
//! - **A page:** [`apply_group_target`] runs [`lock_groups`] (which stages
//!   first, [`stage_sides`]), [`apply_locked_groups`], [`probe_locked_groups`]
//!   and [`recompute_locked_groups`]
//!   (`docs/staging-and-claiming/group-basis.md#a-page`). A `JOIN` calls the
//!   steps itself, with its `J` locks between them. The SQL of each step is
//!   on [`GroupTargetPlan`]'s methods.
//! - **Absolute writes:** [`rebuild`] (a build or rebuild, and [`write_once`]
//!   for a fresh build or resume), [`release`] (a held key),
//!   [`recompute_routed`] (a partition correction)
//!   (`docs/staging-and-claiming/group-basis.md#absolute-writes`,
//!   `docs/staging-and-claiming/builds.md#an-aggregates-or-a-joins-build`).
//! - **Truncate:** [`truncate_groups`].
//!
//! # Where each rule lives
//!
//! - **Numeric sums:** [`SumPart`], [`NUMERIC_PARTS`], [`sum_value`]; the
//!   reference scale is [`Arg::scale`], stored by [`scale_comment`]
//!   (`docs/staging-and-claiming/group-basis.md#numeric-sums`). Float and
//!   `interval` sums are in [`exact_sums`].
//! - **Extremes** (`MIN`/`MAX`, Rx1 to Rx8): [`Extreme`], and the apply's and
//!   the probe's statements
//!   (`docs/decisions/0002-async-data-flow.md#min-and-max-recompute-on-retract`).
//! - **Zero groups** (R4, Rx7): [`collect_zero_groups_sql`]
//!   (`docs/staging-and-claiming/group-basis.md#zero-groups-r4-rx7`).
//! - **A `WHERE`:** [`Membership`]
//!   (`docs/staging-and-claiming/group-basis.md#a-where`).
//!
//! # A source that is another definition's target
//!
//! Its changes arrive on the seam's image feed as CDC-shaped ring rows, which
//! a page consumes as captured ones
//! (`docs/decisions/0002-async-data-flow.md#multi-hop-a-targets-writes-reach-its-readers-through-the-mutation-seam`).
//! An upstream build or rebuild that writes the target outside the seam parks
//! a catch-up, and a group-basis reader is rebuilt instead
//! (`crate::intake::catch_up::park_target_catchup_if_read`): an image-less
//! catch-up names keys, not the deltas a group needs. A group-basis fresh
//! build or resume parks it too, though it writes through the seam: a resume
//! empties the partials and keeps the target, so the prior images it stages
//! match no row its readers hold.

use std::collections::HashMap;
use std::time::SystemTime;

use tokio_postgres::Transaction;
use tokio_postgres::types::PgLsn;

use crate::defs::ast::{Expr, KeySpace, TransformDef, ValueType, group_by_contains};
use crate::defs::ddl::{self, PrimaryKeyColumn};
use crate::defs::oracle::{render_expr_sql, render_qualified_expr_sql};
use crate::defs::registry::is_aggregate_name;
#[cfg(test)]
use crate::integer::IntWidth;
use crate::pool::{jsonb_build_object_sql, quote_ident, quote_literal};

use self::exact_sums::SumKind;
use super::ImageColumns;
use super::apply::ApplyError;
use super::fold::{FoldedChange, earliest_origin};
use super::target_mutations::TargetMutations;

/// Planted bug `gb_fold_sides_per_key` (`crate::plant`): a key's ring rows
/// (`FoldedChange::group_sides`) folded into one, as the per-key fold folds
/// them: the first row's old image and the last row's new image, under the
/// last row's transaction and `lsn`. `None` when there is nothing to fold
/// (one row), or a row is a `Recompute` or carries transition images.
#[cfg(any(test, feature = "test-util"))]
fn planted_fold(sides: &[String]) -> Option<String> {
    if sides.len() < 2 {
        return None;
    }
    let rows: Vec<serde_json::Value> = sides
        .iter()
        .map(|side| serde_json::from_str(side).ok())
        .collect::<Option<_>>()?;
    if rows.iter().any(|row| {
        !matches!(row["op"].as_str(), Some("insert" | "update" | "delete")) || row["x"].is_object()
    }) {
        return None;
    }
    let (first, last) = (&rows[0], &rows[rows.len() - 1]);
    Some(
        serde_json::json!({
            "t": last["t"],
            "l": last["l"],
            "op": "update",
            "o": first["o"],
            "n": last["n"],
            "x": null,
        })
        .to_string(),
    )
}

/// One aggregate call of a definition's fields, over the group's partials.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Agg {
    /// `COUNT(*)`: `__n`.
    CountStar,
    /// `COUNT(x)`: argument `x`'s non-null count.
    Count(usize),
    /// `SUM(x)`: its sum, `NULL` while its count is 0, cast to `cast`
    /// (`bigint` over `int2`/`int4`, `numeric` otherwise, as Postgres's
    /// `sum()` returns).
    Sum(usize, &'static str),
    /// `AVG(x)`: its sum over its count, as `numeric` (`numeric_div`, which
    /// is what Postgres's `avg()` over an exact argument computes).
    Avg(usize),
    /// `MIN(x)` (`max` false) or `MAX(x)` (`max` true) over the plain
    /// source column argument `arg`, whose type is `pg_type`: the group's
    /// hidden extreme ([`Extreme`]).
    Extreme {
        max: bool,
        arg: usize,
        pg_type: String,
    },
}

/// One hidden extreme of a group (see "Extremes" in the module doc): `MIN`
/// or `MAX` of the plain source column argument `arg` (0-based in
/// [`GroupShape::args`]), at the argument's type.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Extreme {
    pub(super) max: bool,
    pub(super) arg: usize,
    pub(super) pg_type: String,
}

impl Extreme {
    fn stem(&self) -> &'static str {
        if self.max { "max" } else { "min" }
    }

    /// The hidden table's column: `__min_<i>` or `__max_<i>`.
    pub(super) fn column(&self) -> String {
        format!("__{}_{}", self.stem(), self.arg + 1)
    }

    /// A working column named `<prefix><stem><i>` (`__ominN`, `__nmaxN`, …).
    fn named(&self, prefix: &str) -> String {
        format!("{prefix}{}{}", self.stem(), self.arg + 1)
    }

    /// The staged extreme of the page's insertion sides (`+`) of one
    /// (group, transaction, statement).
    fn plus(&self) -> String {
        self.named("__p")
    }

    /// The staged extreme of its retraction sides (`-`).
    fn minus(&self) -> String {
        self.named("__m")
    }

    /// The aggregate that combines values toward the extreme.
    fn aggregate(&self) -> &'static str {
        self.stem()
    }

    /// The function that moves the extreme by an insertion (Rx3).
    fn combine(&self) -> &'static str {
        if self.max { "greatest" } else { "least" }
    }

    /// `value` reaches `extreme`: at or below a minimum, at or above a
    /// maximum (Rx4).
    fn reaches(&self, value: &str, extreme: &str) -> String {
        let op = if self.max { ">=" } else { "<=" };
        format!("{value} {op} {extreme}")
    }

    /// The order a probe reads the argument in, the extreme first.
    fn order(&self) -> &'static str {
        if self.max { " desc" } else { "" }
    }
}

/// One distinct aggregate argument.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Arg {
    /// The argument over the image read as the source row `s`.
    pub(super) sql: String,
    /// The argument, for the audit to render on its own
    /// (`super::self_check_groups`).
    pub(super) expr: Expr,
    /// Whether a `SUM` or `AVG` reads it, so it has a `__sum_<i>`.
    pub(super) summed: bool,
    /// Whether it is a `numeric` argument a `SUM` or `AVG` reads, so it
    /// keeps [`NUMERIC_PARTS`] (see "Numeric sums" in the module doc).
    pub(super) numeric: bool,
    /// A `numeric` sum's reference scale (see "Numeric sums" in the module
    /// doc): the scale its column declared (`numeric(p,s)`, a negative `s`
    /// as 0) when the hidden table was created, whose finite values its map
    /// of exceptions doesn't count. A plan reads it from the hidden table
    /// ([`stored_scales`]), define from the column ([`source_scales`]).
    /// `None` for any other argument, and for an unconstrained `numeric`
    /// one, whose map counts every value.
    pub(super) scale: Option<i32>,
    /// How its values enter its partials ([`SumKind`]): exactly, or a
    /// float or `interval` converted to one exact `numeric` each
    /// ([`exact_sums`]).
    pub(super) kind: SumKind,
    /// Whether [`Self::scale`] was set ([`GroupShape::set_scales`]): a plan
    /// over a `numeric` sum whose reference scale nobody read would misread
    /// its maps, so building one is a bug ([`GroupShape::check_scales_read`]).
    pub(super) scale_read: bool,
}

/// What a group-basis definition's target looks like ([`route`]).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct GroupShape {
    /// The `GROUP BY` columns: the source's, the target's and the hidden
    /// table's column of that name.
    pub(super) group_cols: Vec<String>,
    /// Each `GROUP BY` column's type in the target and hidden table. Unread
    /// by a `JOIN`'s writers, whose working tables copy the hidden table's
    /// columns ([`Writer`]).
    pub(super) group_types: Vec<String>,
    /// The type a field reads each `GROUP BY` column as, where it isn't
    /// [`Self::group_types`]', aligned with them: a `char(n)` or
    /// `name` key is kept as `text`, its value family, and read as its
    /// source type, as Postgres's own `GROUP BY` reads it, so a field's
    /// `ch = 'ab  '` ignores trailing blanks. Read from the type
    /// `definition_key_types` records for the key ([`Self::read_key_types`]);
    /// `None` until read. A `JOIN`'s fields read no key.
    pub(super) key_reads: Option<Vec<Option<&'static str>>>,
    pub(super) args: Vec<Arg>,
    pub(super) aggs: Vec<Agg>,
    /// Each value field: its name, its type in the target, and its
    /// expression with each aggregate call replaced by its placeholder
    /// column ([`placeholder`]).
    pub(super) fields: Vec<(String, String, Expr)>,
    /// The definition's `WHERE` ([`Membership`]): which images contribute
    /// and which rows an absolute read counts. `None` for `TRUE`, and for a
    /// `JOIN`'s `T`; a `JOIN` side's is its own conjuncts of the `WHERE`
    /// (ADR-0019). Group naming never reads it (ADR-0002: "group
    /// naming is unfiltered"): naming runs on images that may hold only the
    /// group columns, and a group whose rows all fail just counts zero.
    pub(super) predicate: Option<Membership>,
    /// The source columns the definition reads, which capture images
    /// (`crate::capture::columns`): an image is read as these and the
    /// source key only ([`ImageColumns`]). Empty for a
    /// `JOIN`'s `T`, which reads no image.
    pub(super) reads: Vec<String>,
}

/// A plain aggregate's `WHERE`, or a `JOIN` side's conjuncts of it,
/// rendered over the source row `s`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Membership {
    /// `((<p>) is true)`: whether `s` is a member row.
    pub(super) sql: String,
    /// The source columns the predicate reads: an image without one holds
    /// its key rather than reading the column as `NULL`
    /// ([`GroupShape::contributes`]).
    pub(super) columns: Vec<String>,
}

impl GroupShape {
    /// ` and <membership>`, or nothing: the condition on an image `s`,
    /// read from the jsonb `image`, under which it contributes to its
    /// group. A column the predicate reads that the image lacks fails the
    /// statement with a data exception (`22P02`, naming the column), so the
    /// record is isolated and its key held, as the 1-1 path's image read
    /// does (`one_to_one_render::OneToOneRender::row_sql`): read as `NULL`,
    /// it would drop a member row silently. Each column's test wraps the
    /// next in a `CASE`, which fixes the order: the image is checked before
    /// the predicate reads it. The failing arm reads the image, so the
    /// planner can't fold it into an error for every row.
    fn contributes(&self, image: &str) -> String {
        let Some(member) = &self.predicate else {
            return String::new();
        };
        let mut sql = member.sql.clone();
        // Planted bug: a predicate column the image lacks reads as `NULL`.
        // See `crate::plant`. Whether an image lacks one shows only when the
        // statement runs, so `quarantine::classify` counts the reach.
        #[cfg(any(test, feature = "test-util"))]
        if crate::plant::armed() == Some(crate::plant::Plant::GbWhereColumnNotImaged)
            && crate::plant::fires(crate::plant::Plant::GbWhereColumnNotImaged, true)
        {
            return format!(" and {sql}");
        }
        for column in member.columns.iter().rev() {
            let name = quote_literal(column);
            let missing = quote_literal(&format!(
                "{} {column}",
                super::one_to_one_render::UNIMAGED_COLUMN
            ));
            sql = format!(
                "(case when {image} operator(pg_catalog.?) {name} then {sql} \
                 else ({missing} || pg_catalog.left({image}::text, 0))::integer > 0 end)"
            );
        }
        format!(" and {sql}")
    }

    /// ` where <membership>`, or nothing: an absolute read's filter over
    /// the source row `s`.
    fn where_member(&self) -> String {
        match &self.predicate {
            Some(member) => format!(" where {}", member.sql),
            None => String::new(),
        }
    }

    /// The `GROUP BY` columns: the source's, the target's and the hidden
    /// table's column of that name.
    pub(crate) fn group_columns(&self) -> &[String] {
        &self.group_cols
    }

    /// The distinct aggregate arguments, each with its partials.
    pub(crate) fn arguments(&self) -> &[Arg] {
        &self.args
    }

    /// Each `GROUP BY` column's type in the target and hidden table, in
    /// [`Self::group_columns`]' order.
    pub(crate) fn group_types(&self) -> &[String] {
        &self.group_types
    }

    /// Its partials, in the order every statement and table lists them.
    pub(crate) fn partials(&self) -> Vec<Partial> {
        partials_of(self.args.iter().map(Arg::parts))
    }

    /// The partials a write's returned rows carry after the group's state
    /// ([`written_groups`]), each read as `f`: every one but the maps, a
    /// sum as text.
    fn returned(&self, f: impl Fn(Partial) -> String) -> Vec<String> {
        let partials = self.partials().into_iter();
        partials
            .filter_map(|p| match p {
                Partial::Sum(SumPart::Scales, _) => None,
                Partial::Sum(..) => Some(format!("{}::text", f(p))),
                Partial::Rows | Partial::Count(_) => Some(f(p)),
            })
            .collect()
    }

    /// `f` of each of its partials ([`Self::partials`]).
    pub(crate) fn each_partial(&self, f: impl Fn(Partial) -> String) -> Vec<String> {
        self.partials().into_iter().map(f).collect()
    }

    /// The hidden extremes, one per distinct `MIN`/`MAX` call, in
    /// [`Self::aggs`]' order. Empty for a definition with no `MIN` or `MAX`.
    pub(super) fn extremes(&self) -> Vec<Extreme> {
        self.aggs
            .iter()
            .filter_map(|agg| match agg {
                Agg::Extreme { max, arg, pg_type } => Some(Extreme {
                    max: *max,
                    arg: *arg,
                    pg_type: pg_type.clone(),
                }),
                _ => None,
            })
            .collect()
    }

    /// The source column each `MIN`/`MAX` reads, once each, in
    /// [`Self::extremes`]' order: an extreme's probe reads one endpoint of a
    /// source index on the `GROUP BY` columns then this column, and scans
    /// the group without one. Empty for a definition with no `MIN` or `MAX`.
    pub(crate) fn extreme_arguments(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for x in self.extremes() {
            if let Some(column) = extreme_column(&self.args[x.arg].expr)
                && !out.iter().any(|c| c == column)
            {
                out.push(column.to_string());
            }
        }
        out
    }
}

/// The type a field reads a `GROUP BY` column whose source type is
/// `type_oid` as, where it isn't the `text` the key is kept as
/// ([`GroupShape::key_reads`]): a `char(n)`'s `=` ignores trailing blanks,
/// and a string Postgres types `name` is truncated to 63 bytes. `text` and
/// `varchar` read alike, and every other key is kept as its own type.
fn key_read(type_oid: Option<u32>) -> Option<&'static str> {
    use crate::defs::pg_type::oid;
    match type_oid? {
        oid::BPCHAR => Some("pg_catalog.bpchar"),
        oid::NAME => Some("pg_catalog.name"),
        _ => None,
    }
}

/// The plain source column `MIN`/`MAX` reads, if `arg` is one.
fn extreme_column(arg: &Expr) -> Option<&str> {
    match arg {
        Expr::Column(column) | Expr::SourceColumn { column, .. } => Some(column),
        _ => None,
    }
}

/// The column an aggregate call is read from inside a field's expression.
pub(super) fn placeholder(k: usize) -> String {
    format!("__trellis_a{k}")
}

/// Whether the group basis takes `def` (see the module doc), and its shape
/// if so.
pub(crate) fn route(
    def: &TransformDef,
    source_columns: &HashMap<String, ValueType>,
) -> Option<GroupShape> {
    let KeySpace::Aggregate { group_by } = &def.key_space else {
        return None;
    };
    let mut group_cols = Vec::with_capacity(group_by.len());
    let mut group_types = Vec::with_capacity(group_by.len());
    for key in group_by {
        let value_type = source_columns.get(key.as_str())?;
        group_cols.push(key.clone());
        group_types.push(ddl::pg_type_name(*value_type).into_owned());
    }
    let substituted = crate::defs::backfill::substituted_field_exprs(def).ok()?;
    let field_types = crate::defs::validate::infer_field_types(def, source_columns).ok()?;
    let distinct = distinct_arguments(&def.fields, group_by, &substituted);
    let predicate = def.predicate.filter().map(|p| {
        // Planted bug: a `NULL` predicate counts the row. See `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        let test = if crate::plant::fires(crate::plant::Plant::GbWhereNullAsTrue, true) {
            "is not false"
        } else {
            "is true"
        };
        #[cfg(not(any(test, feature = "test-util")))]
        let test = "is true";
        Membership {
            sql: format!("(({}) {test})", render_qualified_expr_sql(p, "s")),
            columns: crate::defs::oracle::predicate_columns(def)
                .into_iter()
                .collect(),
        }
    });
    // An argument is never evaluated on a row that is no member:
    // each statement filters by the predicate already, and the guard keeps
    // a raising argument (`amount / qty` under `WHERE qty <> 0`) safe from
    // whatever order the planner evaluates its quals in.
    let guarded = |sql: String| match &predicate {
        Some(member) => format!("(case when {} then {sql} end)", member.sql),
        None => sql,
    };
    let mut shape = GroupShape {
        group_cols,
        group_types,
        key_reads: None,
        args: distinct
            .iter()
            .map(|arg| Arg {
                sql: guarded(render_qualified_expr_sql(arg, "s")),
                expr: arg.clone(),
                summed: false,
                numeric: false,
                scale: None,
                kind: SumKind::Exact,
                scale_read: false,
            })
            .collect(),
        aggs: Vec::new(),
        fields: Vec::new(),
        predicate,
        reads: crate::capture::columns::columns_read(def, None)
            .into_iter()
            .collect(),
    };
    let arg_of = |arg: &Expr| distinct.iter().position(|d| d == arg);
    for field in &def.fields {
        if group_by_contains(group_by, &field.name) {
            continue;
        }
        let type_of = |arg: &Expr| crate::defs::validate::infer_expr_type(arg, source_columns).ok();
        let expr = rewrite_with(
            &substituted[&field.name],
            &type_of,
            &arg_of,
            &mut shape,
            true,
        )?;
        let pg_type = ddl::pg_type_name(*field_types.get(&field.name)?).into_owned();
        shape.fields.push((field.name.clone(), pg_type, expr));
    }
    Some(shape)
}

/// `expr` with each aggregate call replaced by its placeholder column, the
/// call added to `shape.aggs`; `None` when some call isn't admitted.
/// `type_of` types an aggregate's argument, and `arg_of` finds its index in
/// `shape.args`.
pub(super) fn rewrite(
    expr: &Expr,
    type_of: &dyn Fn(&Expr) -> Option<ValueType>,
    arg_of: &dyn Fn(&Expr) -> Option<usize>,
    shape: &mut GroupShape,
) -> Option<Expr> {
    rewrite_with(expr, type_of, arg_of, shape, false)
}

/// [`rewrite`], admitting `MIN`/`MAX` over a plain source column when
/// `extremes` is set: a plain aggregate's ([`route`]). A `JOIN`'s `T` keeps
/// none.
fn rewrite_with(
    expr: &Expr,
    type_of: &dyn Fn(&Expr) -> Option<ValueType>,
    arg_of: &dyn Fn(&Expr) -> Option<usize>,
    shape: &mut GroupShape,
    extremes: bool,
) -> Option<Expr> {
    let rewrite =
        |e: &Expr, shape: &mut GroupShape| rewrite_with(e, type_of, arg_of, shape, extremes);
    match expr {
        Expr::FunctionCall { name, args } if is_aggregate_name(name) => {
            let agg = match (name.to_ascii_uppercase().as_str(), args.as_slice()) {
                (function @ ("MIN" | "MAX"), [arg]) if extremes => {
                    extreme_column(arg)?;
                    let value_type = type_of(arg)?;
                    if !crate::defs::registry::extreme_type_admitted(value_type) {
                        return None;
                    }
                    Agg::Extreme {
                        max: function == "MAX",
                        arg: arg_of(arg)?,
                        pg_type: ddl::pg_type_name(value_type).into_owned(),
                    }
                }
                ("COUNT", []) => Agg::CountStar,
                ("COUNT", [arg]) => Agg::Count(arg_of(arg)?),
                (function @ ("SUM" | "AVG"), [arg]) => {
                    let i = arg_of(arg)?;
                    let value_type = type_of(arg)?;
                    let (kind, cast) = SumKind::of(value_type)?;
                    shape.args[i].summed = true;
                    shape.args[i].numeric |= kind.keeps_map(value_type);
                    shape.args[i].kind = kind;
                    if function == "SUM" {
                        Agg::Sum(i, cast)
                    } else {
                        Agg::Avg(i)
                    }
                }
                _ => return None,
            };
            let k = match shape.aggs.iter().position(|a| *a == agg) {
                Some(k) => k,
                None => {
                    shape.aggs.push(agg);
                    shape.aggs.len() - 1
                }
            };
            Some(Expr::Column(placeholder(k)))
        }
        _ => expr
            .try_map_children(|child| rewrite(child, &mut *shape).ok_or(()))
            .ok(),
    }
}

/// The distinct arguments of the aggregate calls in the non-`GROUP BY`
/// fields, in field declaration order, then left to right within a field:
/// one per distinct argument, so `SUM(x)` and `AVG(x)` share one. `COUNT(*)`
/// has none. `substituted` is every field's cross-field-alias-resolved
/// expression ([`crate::defs::backfill::substituted_field_exprs`]), so an
/// aliased aggregate (`t2 = t` where `t = SUM(x)`) resolves to its source's
/// argument.
fn distinct_arguments(
    fields: &[crate::defs::ast::FieldDef],
    group_by: &[String],
    substituted: &HashMap<String, Expr>,
) -> Vec<Expr> {
    fn walk(expr: &Expr, out: &mut Vec<Expr>) {
        match expr {
            Expr::FunctionCall { name, args } if args.len() == 1 && is_aggregate_name(name) => {
                if !out.contains(&args[0]) {
                    out.push(args[0].clone());
                }
            }
            _ => expr
                .children()
                .into_iter()
                .for_each(|child| walk(child, out)),
        }
    }
    let mut out = Vec::new();
    for field in fields {
        if !group_by_contains(group_by, &field.name) {
            walk(&substituted[&field.name], &mut out);
        }
    }
    out
}

/// The hidden table's bare name in the catalog schema, for definition `id`:
/// `agg_<id>`, beside a `JOIN`'s `join_<id>_*` tables.
pub(crate) fn hidden_table_name(id: i64) -> String {
    format!("agg_{id}")
}

/// [`hidden_table_name`] as SQL, over the definition id expression `id`:
/// for a statement that asks which definitions are on the group basis by
/// whether their hidden table exists (`super::target_mutations`' image
/// feed).
pub(crate) fn hidden_table_name_sql(id: &str) -> String {
    format!("('agg_' || {id})")
}

/// The hidden table of definition `id` in the catalog schema `schema`,
/// qualified and unquoted, as a catalog lookup takes it
/// (`ddl::regclass_arg`).
pub(crate) fn hidden_table_qualified(schema: &str, id: i64) -> String {
    format!("{schema}.{}", hidden_table_name(id))
}

pub(crate) fn hidden_table_ident(schema: &str, id: i64) -> String {
    format!(
        "{}.{}",
        quote_ident(schema),
        quote_ident(&hidden_table_name(id))
    )
}

/// One partial a summed argument keeps beside its non-null count (see
/// "Numeric sums" in the module doc). An integer argument keeps its sum
/// alone ([`INTEGER_PARTS`]); a `numeric` one keeps both
/// ([`NUMERIC_PARTS`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum SumPart {
    /// The sum of the finite values, as `numeric`.
    Sum,
    /// The map of exceptions: a `jsonb` object counting every non-null
    /// value that isn't finite at the argument's reference scale, keyed by
    /// its display scale's text or by `NaN`, `Infinity` or `-Infinity`, with
    /// no zero entry, and `NULL` when it counts none: `{"5": 1, "NaN": 2}`.
    /// Maps are merged in plain SQL, so the catalog needs no function of
    /// Trellis's own.
    Scales,
}

/// The partials of a summed integer argument: its sum.
pub(crate) const INTEGER_PARTS: &[SumPart] = &[SumPart::Sum];

/// The partials of a summed `numeric` argument, in the order every
/// statement and table lists them.
pub(crate) const NUMERIC_PARTS: &[SumPart] = &[SumPart::Sum, SumPart::Scales];

/// The empty map of exceptions.
pub(super) const NO_SCALES: &str = "null::jsonb";

/// The keys of a map of exceptions that count special values, not a scale.
const SPECIAL_KEYS: &str = "('NaN', 'Infinity', '-Infinity')";

impl SumPart {
    /// The stem of its working columns: `<prefix><stem><i>`, so `__ds1`,
    /// `__dk1`.
    fn stem(self) -> &'static str {
        match self {
            SumPart::Sum => "s",
            SumPart::Scales => "k",
        }
    }

    /// Its working column for argument `i` (1-based) under `prefix`.
    pub(crate) fn name(self, prefix: &str, i: usize) -> String {
        format!("{prefix}{}{i}", self.stem())
    }

    /// Its hidden-table column for argument `i` (1-based).
    pub(crate) fn hidden(self, i: usize) -> String {
        match self {
            SumPart::Sum => format!("__sum_{i}"),
            SumPart::Scales => format!("__scales_{i}"),
        }
    }

    /// Its SQL type.
    pub(crate) fn sql_type(self) -> &'static str {
        match self {
            SumPart::Sum => "numeric",
            SumPart::Scales => "jsonb",
        }
    }

    /// Its zero, typed.
    pub(crate) fn zero(self) -> &'static str {
        match self {
            SumPart::Sum => "0::numeric",
            SumPart::Scales => NO_SCALES,
        }
    }

    /// Its hidden-table column definition for argument `i`. The map is
    /// `NULL` while it counts nothing, which costs a row no bytes.
    pub(crate) fn ddl(self, i: usize) -> String {
        match self {
            SumPart::Sum => format!("{} numeric not null default 0", self.hidden(i)),
            SumPart::Scales => format!("{} jsonb", self.hidden(i)),
        }
    }

    /// Whether `value` is this partial's zero.
    pub(crate) fn is_zero(self, value: &str) -> String {
        match self {
            SumPart::Scales => format!("{value} is null"),
            SumPart::Sum => format!("{value} = 0"),
        }
    }

    /// Whether `value` is not this partial's zero.
    pub(crate) fn nonzero(self, value: &str) -> String {
        match self {
            SumPart::Scales => format!("{value} is not null"),
            SumPart::Sum => format!("{value} <> 0"),
        }
    }

    /// The total of this partial over the rows of an aggregate, each row's
    /// argument value `x` (`numeric` when `numeric`) weighted by `w` (`1`
    /// for an absolute write's rows, a side's sign on a page): its zero over
    /// no rows. `scale` is the argument's reference scale ([`Arg::scale`]),
    /// whose finite values the map doesn't count: over rows that hold only
    /// those, the map's aggregate collects nothing and is `NULL`.
    pub(crate) fn of_rows(self, x: &str, numeric: bool, w: &str, scale: Option<i32>) -> String {
        let wx = if w == "1" {
            String::new()
        } else {
            format!("{w} * ")
        };
        match self {
            SumPart::Scales => {
                let counted = exception_filter(x, scale);
                scales_of(
                    &format!("array_agg({}) filter (where {counted})", exception_key(x)),
                    (w != "1")
                        .then(|| format!("array_agg({w}) filter (where {counted})"))
                        .as_deref(),
                )
            }
            SumPart::Sum if numeric => {
                format!("coalesce(sum({wx}({x})) filter (where scale(({x})) is not null), 0)")
            }
            SumPart::Sum => format!("coalesce(sum({wx}({x})::numeric), 0)"),
        }
    }

    /// The total of this partial's values `value` over the rows of an
    /// aggregate (those meeting `condition`, if any): its zero over no rows.
    /// A map folds only the maps that aren't `NULL`, so one change's map is
    /// taken as it is, and no map at all is `NULL`.
    pub(crate) fn total(self, value: &str, condition: Option<&str>) -> String {
        match self {
            SumPart::Scales => {
                let only = match condition {
                    Some(c) => format!("{value} is not null and ({c})"),
                    None => format!("{value} is not null"),
                };
                scales_sum(&format!("array_agg({value}) filter (where {only})"))
            }
            SumPart::Sum => {
                let filter = condition
                    .map(|c| format!(" filter (where {c})"))
                    .unwrap_or_default();
                format!("coalesce(sum({value}){filter}, 0)")
            }
        }
    }

    /// `a + b`. A map plus `NULL` is itself, with no map read.
    pub(crate) fn add(self, a: &str, b: &str) -> String {
        match self {
            SumPart::Scales => format!(
                "(case when {b} is null then {a} else {} end)",
                scales_add(a, b, "1")
            ),
            SumPart::Sum => format!("({a} + {b})"),
        }
    }

    /// `a - b`. A map less `NULL` is itself, with no map read.
    pub(crate) fn sub(self, a: &str, b: &str) -> String {
        match self {
            SumPart::Scales => format!(
                "(case when {b} is null then {a} else {} end)",
                scales_add(a, b, "-1")
            ),
            SumPart::Sum => format!("({a} - {b})"),
        }
    }

    /// `a × n`, for the integer `n`. A `NULL` map times anything is `NULL`.
    pub(crate) fn times(self, a: &str, n: &str) -> String {
        match self {
            SumPart::Scales => format!(
                "(case when {a} is null then {NO_SCALES} else {} end)",
                scales_times(a, n)
            ),
            SumPart::Sum => format!("({a} * {n})"),
        }
    }
}

/// One partial of a group's hidden row, in the order every statement and
/// table lists them ([`GroupShape::partials`]): the row count, then per
/// argument `i` (1-based) its non-null count and its sum's partials. Each is
/// named `<prefix><stem>` in a working table (`__n`, `__c1`, `__s1`; `__dn`
/// for a change, `__nn` for a new value, …) and [`Self::hidden`] in the
/// hidden table. An extreme is not one: it is combined, not summed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Partial {
    /// The group's row count.
    Rows,
    /// Argument `i`'s non-null count.
    Count(usize),
    /// One of argument `i`'s sum's partials.
    Sum(SumPart, usize),
}

impl Partial {
    /// Its working column under `prefix`.
    pub(crate) fn name(self, prefix: &str) -> String {
        match self {
            Partial::Rows => format!("{prefix}n"),
            Partial::Count(i) => format!("{prefix}c{i}"),
            Partial::Sum(part, i) => part.name(prefix, i),
        }
    }

    /// Its hidden-table column.
    pub(crate) fn hidden(self) -> String {
        match self {
            Partial::Rows => "__n".to_string(),
            Partial::Count(i) => format!("__count_{i}"),
            Partial::Sum(part, i) => part.hidden(i),
        }
    }

    /// Its zero: a sum's typed ([`SumPart::zero`]), a count's `0`.
    pub(crate) fn zero(self) -> &'static str {
        match self {
            Partial::Sum(part, _) => part.zero(),
            Partial::Rows | Partial::Count(_) => "0",
        }
    }

    /// Its SQL type.
    pub(crate) fn sql_type(self) -> &'static str {
        match self {
            Partial::Sum(part, _) => part.sql_type(),
            Partial::Rows | Partial::Count(_) => "bigint",
        }
    }

    /// Its hidden-table column definition.
    pub(crate) fn ddl(self) -> String {
        match self {
            Partial::Sum(part, i) => part.ddl(i),
            Partial::Rows | Partial::Count(_) => {
                format!("{} bigint not null default 0", self.hidden())
            }
        }
    }

    /// Whether its hidden-table column is its zero.
    pub(crate) fn is_zero(self) -> String {
        match self {
            Partial::Sum(part, i) => part.is_zero(&part.hidden(i)),
            Partial::Rows | Partial::Count(_) => format!("{} = 0", self.hidden()),
        }
    }

    /// Its working column under `prefix` read through `alias`, its zero
    /// where that is `NULL`: `coalesce(<alias>.<name>, <zero>) as <name>`.
    pub(crate) fn or_zero(self, alias: &str, prefix: &str) -> String {
        let n = self.name(prefix);
        format!("coalesce({alias}.{n}, {}) as {n}", self.zero())
    }

    /// Whether `value` is not its zero.
    pub(crate) fn nonzero(self, value: &str) -> String {
        match self {
            Partial::Sum(part, _) => part.nonzero(value),
            Partial::Rows | Partial::Count(_) => format!("{value} <> 0"),
        }
    }

    /// The total of its values `value` over an aggregate's rows (those
    /// meeting `condition`, if any), as [`SumPart::total`].
    pub(crate) fn total(self, value: &str, condition: Option<&str>) -> String {
        match (self, condition) {
            (Partial::Sum(part, _), _) => part.total(value, condition),
            (Partial::Rows | Partial::Count(_), None) => format!("sum({value})::bigint"),
            (Partial::Rows | Partial::Count(_), Some(c)) => {
                format!("coalesce(sum({value}) filter (where {c}), 0)::bigint")
            }
        }
    }

    /// Whether the plain sum of its values `value` over an aggregate's rows
    /// is not its zero.
    pub(crate) fn sum_nonzero(self, value: &str) -> String {
        match self {
            Partial::Sum(part, _) => part.nonzero(&part.total(value, None)),
            Partial::Rows | Partial::Count(_) => format!("sum({value}) <> 0"),
        }
    }

    /// Its argument's 1-based index; `None` for the row count.
    pub(crate) fn arg(self) -> Option<usize> {
        match self {
            Partial::Rows => None,
            Partial::Count(i) | Partial::Sum(_, i) => Some(i),
        }
    }

    /// `a + b`.
    pub(crate) fn add(self, a: &str, b: &str) -> String {
        match self {
            Partial::Sum(part, _) => part.add(a, b),
            Partial::Rows | Partial::Count(_) => format!("{a} + {b}"),
        }
    }

    /// `a × n`, for the integer `n`.
    pub(crate) fn times(self, a: &str, n: &str) -> String {
        match self {
            Partial::Sum(part, _) => part.times(a, n),
            Partial::Rows | Partial::Count(_) => format!("{a} * {n}"),
        }
    }

    /// `a - b`.
    pub(crate) fn sub(self, a: &str, b: &str) -> String {
        match self {
            Partial::Sum(part, _) => part.sub(a, b),
            Partial::Rows | Partial::Count(_) => format!("{a} - {b}"),
        }
    }
}

/// Whether the value `x` is one a map of exceptions counts, under the
/// reference scale `scale` ([`Arg::scale`]): non-null, and not finite at
/// that scale.
fn exception_filter(x: &str, scale: Option<i32>) -> String {
    match scale {
        Some(s) => format!("({x}) is not null and scale(({x})) is distinct from {s}"),
        None => format!("({x}) is not null"),
    }
}

/// The key a map of exceptions counts the non-null value `x` under: its
/// display scale's text, or for a special value its own text (`NaN`,
/// `Infinity`, `-Infinity`).
fn exception_key(x: &str) -> String {
    format!("coalesce(scale(({x}))::text, ({x})::text)")
}

/// The key a staged row of a page groups the value `x` under, so the row's
/// map of exceptions is one key's count ([`GroupTargetPlan::stage_sql`]):
/// [`exception_key`] for a value the map counts ([`exception_filter`]),
/// `NULL` for any other (`NULL`, or finite at the reference `scale`).
fn staged_key(x: &str, scale: Option<i32>) -> String {
    match scale {
        Some(s) => format!(
            "(case when scale(({x})) = {s} then null else {} end)",
            exception_key(x)
        ),
        None => exception_key(x),
    }
}

/// The text of the error a strict build raises on a group holding a value
/// its map of exceptions counts ([`strict_build_scales`]): the caller rolls
/// the statement back and runs it the general way ([`is_off_scale`]).
pub(super) const OFF_SCALE: &str = "trellis: a value off its reference scale";

/// Whether `error` is a strict statement's refusal of a value off its
/// reference scale ([`strict_build_scales`]).
pub(super) fn is_off_scale(error: &tokio_postgres::Error) -> bool {
    error
        .as_db_error()
        .is_some_and(|e| e.message().contains(OFF_SCALE))
}

/// Runs `strict`, a strict statement ([`strict_build_scales`]), under a
/// savepoint, and on its refusal of a value off its reference scale rolls it
/// back and runs `general` instead. Returns whether the strict statement
/// held.
pub(super) async fn strictly_or_generally(
    txn: &Transaction<'_>,
    strict: &str,
    general: &str,
) -> Result<bool, ApplyError> {
    txn.batch_execute("savepoint trellis_strict").await?;
    match txn.batch_execute(strict).await {
        Ok(()) => {
            txn.batch_execute("release savepoint trellis_strict")
                .await?;
            Ok(true)
        }
        Err(e) if is_off_scale(&e) => {
            txn.batch_execute(
                "rollback to savepoint trellis_strict; release savepoint trellis_strict",
            )
            .await?;
            txn.batch_execute(general).await?;
            Ok(false)
        }
        Err(e) => Err(e.into()),
    }
}

/// A strict build's map of exceptions of the rows' values `x` (an aggregate
/// over them, [`GroupTargetPlan::fresh_select`]) under the reference scale
/// `s`: `NULL`, with no array aggregate (which would keep Postgres from
/// hashing the groups), failing with [`OFF_SCALE`] when a value isn't
/// `NULL` or finite at `s`.
fn strict_build_scales(x: &str, s: i32) -> String {
    format!(
        "(case when bool_and(coalesce(scale(({x})) = {s}, ({x}) is null)) then {NO_SCALES} \
               else to_jsonb(('{OFF_SCALE} ' || count(*)::text)::bigint) end)"
    )
}

/// The partials of a group over arguments with sum partials `parts`, in
/// the order every statement and table lists them: the row count, then per
/// argument its count and its sum's partials.
pub(crate) fn partials_of(parts: impl Iterator<Item = &'static [SumPart]>) -> Vec<Partial> {
    let mut out = vec![Partial::Rows];
    for (i, parts) in parts.enumerate() {
        out.push(Partial::Count(i + 1));
        out.extend(parts.iter().map(|&part| Partial::Sum(part, i + 1)));
    }
    out
}

/// The partials of an argument: none unsummed, [`NUMERIC_PARTS`] for a
/// `numeric` sum, [`INTEGER_PARTS`] otherwise.
pub(crate) fn sum_parts(summed: bool, numeric: bool) -> &'static [SumPart] {
    match (summed, numeric) {
        (false, _) => &[],
        (true, true) => NUMERIC_PARTS,
        (true, false) => INTEGER_PARTS,
    }
}

impl Arg {
    /// Its reference scale ([`Self::scale`]).
    pub(crate) fn reference_scale(&self) -> Option<i32> {
        self.scale
    }

    /// Its partials beside its count ([`sum_parts`]).
    pub(crate) fn parts(&self) -> &'static [SumPart] {
        sum_parts(self.summed, self.numeric)
    }
}

/// The map of exceptions of the keys `keys` (a `text[]`), each weighted by
/// its element of `weights` (a same-length integer array), or by 1 with
/// none: each key's weights summed, zeros dropped, `NULL` for none. Both are
/// aggregates of the enclosing query (`array_agg(…)`), read once in the
/// select list: an aggregate can't be a function's argument in `FROM`, and
/// one over no column of that query would be the subquery's own. `NULL`
/// keys, when there are none, cost no subquery.
pub(crate) fn scales_of(keys: &str, weights: Option<&str>) -> String {
    let (weights, weight) = match weights {
        Some(weights) => (weights.to_string(), "__u.__sw"),
        None => ("null::bigint[]".to_string(), "1"),
    };
    format!(
        "(select case when __v.__ka is null then {NO_SCALES} else ( \
             select jsonb_object_agg(__z.__sk, __z.__sc) from ( \
                 select __u.__sk::text as __sk, sum({weight})::bigint as __sc \
                 from unnest(__v.__ka, __v.__wa) as __u(__sk, __sw) \
                 where __u.__sk is not null group by __u.__sk having sum({weight}) <> 0) as __z) end \
          from (select {keys} as __ka, {weights} as __wa) as __v)"
    )
}

/// The sum of the maps of exceptions `maps` (a `jsonb[]` of non-null
/// maps), zeros dropped, `NULL` for none. A single map is itself.
pub(crate) fn scales_sum(maps: &str) -> String {
    format!(
        "(select case when __m is null then {NO_SCALES} \
                      when cardinality(__m) = 1 then __m[1] else ( \
             select jsonb_object_agg(__sk, __sc) from ( \
                 select __e.key as __sk, sum(__e.value::bigint)::bigint as __sc \
                 from unnest(__m) as __u(__j) cross join lateral jsonb_each_text(__u.__j) as __e \
                 group by __e.key having sum(__e.value::bigint) <> 0) as __z) end \
          from (select {maps} as __m) as __v)"
    )
}

/// The map of exceptions `a + sign × b`, zeros dropped, `NULL` for none.
fn scales_add(a: &str, b: &str, sign: &str) -> String {
    format!(
        "(select case when __b is null then __a \
                      when __a is null and {sign} = 1 then __b else ( \
             select jsonb_object_agg(__sk, __sc) from ( \
                 select __sk, sum(__sc)::bigint as __sc from ( \
                     select key as __sk, value::bigint as __sc from jsonb_each_text(__a) \
                     union all \
                     select key, {sign} * value::bigint from jsonb_each_text(__b)) as __e \
                 group by __sk having sum(__sc) <> 0) as __z) end \
          from (select ({a})::jsonb as __a, ({b})::jsonb as __b) as __v)"
    )
}

/// The map of exceptions `a × n`, for the integer `n`: `NULL` when `n` is
/// 0.
fn scales_times(a: &str, n: &str) -> String {
    format!(
        "(select case when __n = 0 or __a is null then {NO_SCALES} \
                      when __n = 1 then __a else ( \
             select jsonb_object_agg(key, value::bigint * __n) from jsonb_each_text(__a)) end \
          from (select ({a})::jsonb as __a, ({n})::bigint as __n) as __v)"
    )
}

/// The largest scale with a count above 0 in the map of exceptions `map`,
/// `NULL` for none.
fn max_scale(map: &str) -> String {
    format!(
        "(select max(key::int) from jsonb_each_text({map}) \
          where key not in {SPECIAL_KEYS} and value::bigint > 0)"
    )
}

/// The total of the counts of the map of exceptions `map`, 0 for `NULL`.
fn mapped_count(map: &str) -> String {
    format!("(select coalesce(sum(value::bigint), 0) from jsonb_each_text({map}))")
}

/// The count of the special value `key` (`NaN`, `Infinity`, `-Infinity`) in
/// the map of exceptions `map`, 0 for none.
fn special_count(map: &str, key: &str) -> String {
    format!("coalesce((({map}) ->> '{key}')::bigint, 0)")
}

/// The value of a summed argument's `SUM` from its partials, `part` naming
/// each ([`SumPart`]), and its non-null count `count`; `NULL` handling (a
/// count of 0) is the caller's. An integer argument's is its sum. A
/// `numeric` one's is Postgres's `sum(numeric)`: `NaN` while it counts a
/// `NaN` or both infinities, the infinity while it counts one, else the
/// finite sum at the largest scale it counts a value of.
///
/// With no exceptions (a `NULL` map), the common case of an argument with a
/// reference scale `scale` ([`Arg::scale`]), every value is finite at that
/// scale: the map isn't read. Otherwise the reference scale counts when the
/// map counts fewer values than `count`.
pub(crate) fn sum_value(
    numeric: bool,
    scale: Option<i32>,
    count: &str,
    part: &dyn Fn(SumPart) -> String,
) -> String {
    let sum = part(SumPart::Sum);
    if !numeric {
        return sum;
    }
    let map = part(SumPart::Scales);
    let (nan, pinf, ninf) = (
        special_count(&map, "NaN"),
        special_count(&map, "Infinity"),
        special_count(&map, "-Infinity"),
    );
    let display = match scale {
        Some(s) => format!(
            "coalesce(greatest(case when ({count}) > {mapped} then {s} end, {max}), {s})",
            mapped = mapped_count(&map),
            max = max_scale(&map),
        ),
        None => format!("coalesce({}, 0)", max_scale(&map)),
    };
    format!(
        "(case when {map} is null then round({sum}, {reference}) \
               when {nan} > 0 or ({pinf} > 0 and {ninf} > 0) then 'NaN'::numeric \
               when {pinf} > 0 then 'Infinity'::numeric \
               when {ninf} > 0 then '-Infinity'::numeric \
               else round({sum}, {display}) end)",
        reference = scale.unwrap_or(0),
    )
}

/// The comment the hidden table's map column of an argument with the
/// reference scale `scale` carries ([`stored_scales`]): its text, `none` for
/// an unconstrained `numeric` argument.
pub(crate) fn scale_comment(scale: Option<i32>) -> String {
    match scale {
        Some(s) => s.to_string(),
        None => "none".to_string(),
    }
}

/// The statement recording each `numeric` sum's reference scale on the map
/// column of the hidden table `table` (quoted, qualified), `scales` holding
/// each argument's (1-based index, reference scale) ([`scale_comment`]).
pub(crate) fn scale_comments_sql(table: &str, scales: &[(usize, Option<i32>)]) -> String {
    scales
        .iter()
        .map(|(i, scale)| {
            format!(
                "comment on column {table}.{} is '{}';\n",
                SumPart::Scales.hidden(*i),
                scale_comment(*scale)
            )
        })
        .collect()
}

/// The columns of the hidden table `shape` gives a definition, in order:
/// the `GROUP BY` columns, the row count, a non-null count per aggregate
/// argument and a sum for each a `SUM` or `AVG` reads, an extreme per
/// distinct `MIN`/`MAX`, then the basis and stamp, the extremes' basis and
/// stamp when there are extremes, and the zero-group flag. A definition with
/// no `MIN`/`MAX` has no extreme column and no extremes' basis.
/// [`hidden_table_ddl`] creates exactly these (and the
/// group identity), and [`hidden_table_width`] counts them, so a limit on the
/// table's width is the width of the table.
fn hidden_table_columns(shape: &GroupShape) -> Vec<String> {
    let mut columns: Vec<String> = shape
        .group_cols
        .iter()
        .zip(&shape.group_types)
        .map(|(c, t)| format!("{} {t}", quote_ident(c)))
        .collect();
    columns.extend(shape.each_partial(Partial::ddl));
    let zero = shape.each_partial(Partial::is_zero);
    let extremes = shape.extremes();
    for extreme in &extremes {
        columns.push(format!("{} {}", extreme.column(), extreme.pg_type));
    }
    columns.push("__basis pg_snapshot".to_string());
    columns.push("__stamp bigint".to_string());
    if !extremes.is_empty() {
        columns.push("__xbasis pg_snapshot".to_string());
        columns.push("__xstamp bigint".to_string());
    }
    columns.push(format!(
        "__zero boolean not null generated always as ({}) stored",
        zero.join(" and ")
    ));
    columns
}

/// The zero flag's column definition of the hidden table of `shape`, over
/// every partial. A page changes `__zero` only when a group empties or
/// refills, so an update that keeps a group non-zero changes no indexed
/// column and stays HOT.
pub(crate) fn hidden_zero_column(shape: &GroupShape) -> String {
    hidden_table_columns(shape)
        .pop()
        .expect("the zero flag is the last column")
}

/// How many columns the hidden table of `shape` has.
pub(crate) fn hidden_table_width(shape: &GroupShape) -> usize {
    hidden_table_columns(shape).len()
}

/// How many columns the visible target of `shape` has.
pub(crate) fn target_table_width(shape: &GroupShape) -> usize {
    target_table_columns(shape).len()
}

/// The statements creating definition `id`'s hidden table in the catalog
/// schema `schema` and its zero-group index, the partial `where __zero` one
/// [`collect_zero_groups_sql`] claims through. Created empty with the
/// definition's row, and dropped with it ([`drop_hidden_table_sql`]).
pub(crate) fn hidden_table_ddl(schema: &str, id: i64, shape: &GroupShape) -> String {
    let mut columns = hidden_table_columns(shape);
    let group_cols = quoted(&shape.group_cols).join(", ");
    columns.push(format!("unique nulls not distinct ({group_cols})"));
    let table = hidden_table_ident(schema, id);
    format!(
        "create table {table} ({}); create index on {table} ({group_cols}) where __zero;\n{}",
        columns.join(", "),
        scale_comments_sql(&table, &shape.numeric_scales())
    )
}

impl GroupShape {
    /// Each `numeric` sum's (1-based argument, reference scale), whose map
    /// column records it ([`scale_comments_sql`]).
    pub(crate) fn numeric_scales(&self) -> Vec<(usize, Option<i32>)> {
        self.args
            .iter()
            .enumerate()
            .filter(|(_, arg)| arg.parts() == NUMERIC_PARTS)
            .map(|(i, arg)| (i + 1, arg.scale))
            .collect()
    }
}

/// One zero-group GC batch's statement on the hidden table `hidden`
/// (schema-qualified and quoted), whose zero-group index keys on
/// `group_cols` (quoted, joined): deletes up to `$1` zero groups, claimed
/// `for update skip locked` in key order. With `basis` (the table has a
/// basis column), only those that have no basis or whose stamp is at or
/// below `$2`, the contiguous drained prefix; without (a `JOIN`'s `T`),
/// every zero group. With `xbasis` too (the table keeps extremes), only
/// those whose extremes' basis is missing or whose `__xstamp` is at or below
/// `$2` as well (Rx7). A basis with no stamp keeps its group.
/// `super::retire::collect_tombstones` runs it
/// (`docs/staging-and-claiming/group-basis.md#zero-groups-r4-rx7`).
///
/// `skip locked` keeps it from waiting on a page, which holds its groups'
/// locks from its lock statement to its commit. On a `JOIN`'s `P` and `M`
/// it takes no `J` lock: a zero cell adds nothing to the product, so a page
/// reading the key's cells under `J` gets the same `T` delta with or without
/// it.
///
/// `T` has no basis (it changes only by the product's deltas, which no basis
/// filters), so a zero `T` group protects nothing. Every writer of `T`
/// creates and locks its groups in one sorted `insert … on conflict` before
/// it adds to them, so a group collected here is inserted afresh and no
/// delta lands on an unlocked group. Nothing reads `T` to compute a delta,
/// and `self_check` counts a group `T` lacks as zeros.
pub(crate) fn collect_zero_groups_sql(
    hidden: &str,
    group_cols: &str,
    basis: bool,
    xbasis: bool,
) -> String {
    // Planted bug: the GC ignores the extremes' stamp. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let xbasis =
        xbasis && !crate::plant::fires(crate::plant::Plant::GbxGcIgnoresXstamp, basis && xbasis);
    let rule = match (basis, xbasis) {
        (true, true) => {
            " and (__basis is null or __stamp <= $2) and (__xbasis is null or __xstamp <= $2)"
        }
        (true, false) => " and (__basis is null or __stamp <= $2)",
        (false, _) => "",
    };
    format!(
        "delete from {hidden} where ctid = any(array( \
             select ctid from {hidden} \
             where __zero{rule} \
             order by {group_cols} limit $1 for update skip locked))"
    )
}

/// The statement dropping definition `id`'s hidden table from the catalog
/// schema `schema`, if it has one.
pub(crate) fn drop_hidden_table_sql(schema: &str, id: i64) -> String {
    format!("drop table if exists {}", hidden_table_ident(schema, id))
}

/// The columns of the visible target of `shape`: the `GROUP BY` columns and
/// each value field.
fn target_table_columns(shape: &GroupShape) -> Vec<String> {
    let mut columns: Vec<String> = shape
        .group_cols
        .iter()
        .zip(&shape.group_types)
        .map(|(c, t)| format!("{} {t}", quote_ident(c)))
        .collect();
    for (name, pg_type, _) in &shape.fields {
        columns.push(format!("{} {pg_type}", quote_ident(name)));
    }
    columns
}

/// The visible target's `create table` statement for `shape`: the `GROUP BY`
/// columns, each value field, and the group identity, nothing else. `target`
/// is the target, quoted and qualified.
pub(crate) fn target_table_ddl(target: &str, shape: &GroupShape) -> String {
    let mut columns = target_table_columns(shape);
    columns.push(format!(
        "unique nulls not distinct ({})",
        quoted(&shape.group_cols).join(", ")
    ));
    format!("create table {target} ({})", columns.join(", "))
}

fn quoted(columns: &[String]) -> Vec<String> {
    columns.iter().map(|c| quote_ident(c)).collect()
}

/// What a [`GroupTargetPlan`]'s statements write.
#[derive(Debug, Clone)]
pub(super) enum Writer {
    /// A plain aggregate's target: the hidden table `agg_<id>` and the
    /// visible target.
    Aggregate,
    /// One side's partials of a `JOIN` (`P` or `M`, `super::join`): the
    /// hidden table only, with no visible row. The apply adds the change it
    /// applied to each cell to `deltas`, a session temporary table, for the
    /// `JOIN`'s product step.
    JoinPartials {
        /// Quoted, `pg_temp.`-qualified.
        deltas: String,
    },
    /// A `JOIN`'s target groups (`T`, `super::join`): its hidden partials
    /// and the visible target. Its staged rows are the page's product
    /// deltas, already exact, so no basis or truncate floor filters them.
    JoinTarget,
}

/// Where the values of a group's columns live. A `JOIN`'s group and key
/// columns exist in three populations, each with the collation its column had
/// when the table was created: the source table's (live: a column can be
/// re-collated at any time), the hidden table's and its session tables', and
/// the visible target's. A change between deterministic collations pauses
/// nothing, so after one the populations disagree, and a statement that
/// compares, deduplicates or unions two of them would find no collation
/// Postgres can choose. See [`GroupCollations`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Population {
    Source,
    Hidden,
    Target,
}

/// A table's collatable columns' collations, by column: each a quoted,
/// qualified name ready to interpolate after `collate`
/// (`"pg_catalog"."POSIX"`). A column with no collation has no entry.
pub(crate) type ColumnCollations = HashMap<String, String>;

/// The collation of every collatable column of `table` (a name `to_regclass`
/// resolves), at the time of the call.
pub(crate) async fn column_collations(
    client: &impl tokio_postgres::GenericClient,
    table: &str,
) -> Result<ColumnCollations, tokio_postgres::Error> {
    Ok(client
        .query(
            "select a.attname::text, \
                    pg_catalog.format('%I.%I', n.nspname, co.collname) \
             from pg_catalog.pg_attribute a \
             join pg_catalog.pg_collation co on co.oid = a.attcollation \
             join pg_catalog.pg_namespace n on n.oid = co.collnamespace \
             where a.attrelid = pg_catalog.to_regclass($1) \
               and a.attnum > 0 and not a.attisdropped",
            &[&ddl::regclass_arg(table)],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect())
}

/// The scale each of `args` declares as a column of `table` (a name
/// `to_regclass` resolves), at the time of the call, which becomes its
/// reference scale ([`Arg::scale`]) in a hidden table created now: for a
/// `numeric` sum over a plain column typed `numeric(p,s)`, `s` (0 for a
/// negative `s`, whose values have scale 0), and `None` for every other
/// argument.
pub(crate) async fn source_scales(
    client: &impl tokio_postgres::GenericClient,
    table: &str,
    args: &[Arg],
) -> Result<Vec<Option<i32>>, tokio_postgres::Error> {
    fn column(arg: &Arg) -> Option<&str> {
        extreme_column(&arg.expr).filter(|_| arg.summed && arg.numeric)
    }
    let columns: Vec<&str> = args.iter().filter_map(column).collect();
    if columns.is_empty() {
        return Ok(args.iter().map(|arg| arg.kind.reference_scale()).collect());
    }
    let typmods: HashMap<String, i32> = client
        .query(
            "select a.attname::text, a.atttypmod from pg_catalog.pg_attribute a \
             where a.attrelid = pg_catalog.to_regclass($1) and a.attname = any($2) \
               and a.attnum > 0 and not a.attisdropped \
               and a.atttypid = 'pg_catalog.numeric'::pg_catalog.regtype \
               and a.atttypmod >= 4",
            &[&ddl::regclass_arg(table), &columns],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    Ok(args
        .iter()
        .map(|arg| {
            let typmod = typmods.get(column(arg)?)?;
            Some(numeric_scale(*typmod).max(0))
        })
        .zip(args)
        .map(|(scale, arg)| arg.kind.reference_scale().or(scale))
        .collect())
}

/// The reference scale of each of the `count` arguments whose partials the
/// hidden table `table` (qualified and unquoted, `ddl::regclass_arg`) keeps,
/// as its map columns' comments record it ([`scale_comment`]): by 1-based
/// argument, `None` for an argument with no map or no reference scale.
pub(crate) async fn stored_scales(
    client: &impl tokio_postgres::GenericClient,
    table: &str,
    count: usize,
) -> Result<Vec<Option<i32>>, tokio_postgres::Error> {
    let rows = client
        .query(
            "select a.attname::text, pg_catalog.col_description(a.attrelid, a.attnum) \
             from pg_catalog.pg_attribute a \
             where a.attrelid = pg_catalog.to_regclass($1) \
               and a.attnum > 0 and not a.attisdropped",
            &[&ddl::regclass_arg(table)],
        )
        .await?;
    // A table the name doesn't find (one quoted twice) would read as one
    // with no `numeric` sum.
    debug_assert!(!rows.is_empty(), "no hidden table {table}");
    let mut scales = vec![None; count];
    for row in rows {
        let name: String = row.get(0);
        let comment: Option<String> = row.get(1);
        if let Some(Ok(i)) = name.strip_prefix("__scales_").map(str::parse::<usize>)
            && (1..=count).contains(&i)
        {
            scales[i - 1] = comment.and_then(|c| c.parse::<i32>().ok());
        }
    }
    Ok(scales)
}

/// The scale a `numeric` type modifier declares (Postgres's
/// `NUMERIC_TYPMOD_SCALE`: 11 bits, signed).
pub(crate) fn numeric_scale(typmod: i32) -> i32 {
    (((typmod - 4) & 0x7ff) ^ 1024) - 1024
}

impl GroupShape {
    /// Sets each argument's reference scale to the one its column of
    /// `table` declares now ([`source_scales`]), for a hidden table created
    /// from this shape.
    pub(crate) async fn declare_scales(
        &mut self,
        client: &impl tokio_postgres::GenericClient,
        table: &str,
    ) -> Result<(), tokio_postgres::Error> {
        let scales = source_scales(client, table, &self.args).await?;
        self.set_scales(&scales);
        Ok(())
    }

    /// Sets each argument's reference scale to the one the hidden table
    /// `table` records ([`stored_scales`]).
    pub(crate) async fn read_scales(
        &mut self,
        client: &impl tokio_postgres::GenericClient,
        table: &str,
    ) -> Result<(), tokio_postgres::Error> {
        let scales = stored_scales(client, table, self.args.len()).await?;
        self.set_scales(&scales);
        Ok(())
    }

    /// Sets each argument's reference scale to its element of `scales`.
    pub(super) fn set_scales(&mut self, scales: &[Option<i32>]) {
        for (arg, scale) in self.args.iter_mut().zip(scales) {
            arg.scale = *scale;
            arg.scale_read = true;
        }
    }

    /// Sets the type each field reads each `GROUP BY` column as
    /// ([`Self::key_reads`]), from the type definition `id` records for it
    /// on its source `source` (`definition_key_types`, ADR-0020).
    pub(crate) async fn read_key_types(
        &mut self,
        client: &impl tokio_postgres::GenericClient,
        id: i64,
        source: &str,
    ) -> Result<(), tokio_postgres::Error> {
        let oids: HashMap<String, u32> = client
            .query(
                "select column_name, type_oid from definition_key_types \
                 where transform_id = $1 and table_name = $2 and column_name = any($3)",
                &[&id, &source, &self.group_cols],
            )
            .await?
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        self.key_reads = Some(
            self.group_cols
                .iter()
                .map(|column| key_read(oids.get(column).copied()))
                .collect(),
        );
        Ok(())
    }

    /// Whether a field reads a `GROUP BY` column.
    fn a_field_reads_a_key(&self) -> bool {
        fn reads(expr: &Expr, keys: &[String]) -> bool {
            match expr {
                Expr::Column(column) | Expr::SourceColumn { column, .. } => keys.contains(column),
                _ => expr.children().into_iter().any(|e| reads(e, keys)),
            }
        }
        self.fields
            .iter()
            .any(|(_, _, expr)| reads(expr, &self.group_cols))
    }

    /// Asserts, in a debug build, that the types a field reads the keys as
    /// were read ([`Self::key_reads`]) when a field reads one.
    pub(super) fn check_key_types_read(&self) {
        debug_assert!(
            self.key_reads.is_some() || !self.a_field_reads_a_key(),
            "a group-basis plan with a field over a key whose type was never read"
        );
    }

    /// Asserts, in a debug build, that every `numeric` sum's reference
    /// scale was read ([`Arg::scale_read`]).
    pub(super) fn check_scales_read(&self) {
        debug_assert!(
            self.args
                .iter()
                .all(|arg| arg.parts() != NUMERIC_PARTS || arg.scale_read),
            "a group-basis plan over a numeric sum whose reference scale was never read"
        );
    }
}

/// The collations of a `JOIN` structure's group columns, in each population
/// ([`Population`]), aligned with its [`GroupShape::group_cols`]. A column
/// with no collation (an integer), and a plan with none recorded (every
/// plain aggregate's: its hidden table, target and session tables are the
/// database's default collation, which any other collation overrides), has
/// `None`.
///
/// Equality under any deterministic collation is byte equality, so which
/// collation a comparison runs under changes no result; it decides only
/// whether Postgres can choose one, and which index a probe can use. The
/// hidden table's collation is the working one: every session table is
/// created from it, so values read from the source or the target are moved
/// to it ([`Self::coerce`]) where they enter, and a probe of the source's or
/// the target's index moves the working value to the indexed table's. Moved
/// only where the collations differ, so a definition no column of which was
/// re-collated runs the statements it always has.
#[derive(Debug, Clone, Default)]
pub(crate) struct GroupCollations {
    source: Vec<Option<String>>,
    hidden: Vec<Option<String>>,
    target: Vec<Option<String>>,
}

impl GroupCollations {
    /// The collations of `columns`, from each population's table (`source`
    /// and `target` are absent for a structure with none).
    pub(crate) fn of(
        columns: &[String],
        source: Option<&ColumnCollations>,
        hidden: &ColumnCollations,
        target: Option<&ColumnCollations>,
    ) -> Self {
        let pick = |from: Option<&ColumnCollations>| -> Vec<Option<String>> {
            columns
                .iter()
                .map(|c| from.and_then(|m| m.get(c)).cloned())
                .collect()
        };
        Self {
            source: pick(source),
            hidden: pick(Some(hidden)),
            target: pick(target),
        }
    }

    fn of_population(&self, population: Population, column: usize) -> Option<&str> {
        let collations = match population {
            Population::Source => &self.source,
            Population::Hidden => &self.hidden,
            Population::Target => &self.target,
        };
        collations.get(column)?.as_deref()
    }

    /// `expr`, the value of group column `column` in population `from`, as
    /// a value of population `to`'s collation: `expr collate <to's>` when
    /// the two differ, `expr` as is when they are the same or either is
    /// unknown.
    fn coerce(&self, expr: &str, column: usize, from: Population, to: Population) -> String {
        match (
            self.of_population(from, column),
            self.of_population(to, column),
        ) {
            (Some(from), Some(to)) if from != to => format!("{expr} collate {to}"),
            _ => expr.to_string(),
        }
    }
}

/// One page's work on one group-basis target ([`apply_group_target`]), or
/// on one of a `JOIN`'s structures ([`Writer`]).
#[derive(Debug, Clone)]
pub(crate) struct GroupTargetPlan {
    /// The target, qualified and unquoted (`transform_definitions.target_table`).
    pub(crate) target: String,
    target_ident: String,
    hidden_ident: String,
    /// The session's temporary table the page's sides are summed into
    /// before any group is locked ([`stage_sides`]), quoted.
    staged: String,
    /// The session's temporary table of the groups a page or a release
    /// recomputes ([`recompute_locked_groups`]), quoted.
    recomputed: String,
    /// The session's temporary table of the groups whose extremes a page
    /// probes ([`probe_locked_groups`]), quoted; empty for a `JOIN`'s
    /// structures, which keep no extremes.
    probed: String,
    /// The source, quoted and qualified.
    source_row: String,
    /// The source as the ring names it (`src_table`), unquoted.
    source: String,
    /// The ring's segment tables, quoted and qualified, whose images a
    /// rebuild's enumeration reads ([`rebuild`]).
    ring: Vec<String>,
    /// The source's row identity, which an image-less change's key names.
    source_pk: Vec<PrimaryKeyColumn>,
    /// The target's identity, its `GROUP BY` columns.
    identity: Vec<PrimaryKeyColumn>,
    pub(super) shape: GroupShape,
    /// Every ring row of every change the page has for this target.
    pub(super) sides: Vec<String>,
    /// The keys of the page's image-less changes, whose current rows'
    /// groups the page recomputes.
    recompute_keys: Vec<String>,
    pub(super) hop_gen: i32,
    pub(super) src_changed: Option<SystemTime>,
    pub(super) origin_lsn: Option<PgLsn>,
    pushed: bool,
    writer: Writer,
    /// The `ledger_truncate_floor` row the staged sides' `lsn` must be
    /// above, or `None` for none ([`Writer::JoinTarget`]).
    floor_key: Option<String>,
    /// More conditions, over the image read as `s`, a side must meet to
    /// be staged: ` and …` (with its leading space), or empty.
    stage_filter: String,
    /// The collations of the group columns in each population; empty for a
    /// plain aggregate ([`GroupCollations`]).
    collations: GroupCollations,
    /// What the page's staged sides hold of each numeric sum's partials, as
    /// [`stage_sides`] found it ([`StagedParts`]).
    staged_parts: StagedSummary,
}

/// What a page's staged sides hold of each `numeric` sum's partials, read
/// as it stages them ([`stage_sides`]), so its apply sums only what it
/// staged ([`GroupTargetPlan::staged_totals`]).
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct StagedParts {
    /// The (1-based) arguments whose every staged map of exceptions is
    /// `NULL`: every value the page staged is finite at the reference scale,
    /// so the apply reads, sums and writes no map.
    free: std::collections::HashSet<usize>,
}

impl StagedParts {
    /// The parts of `flags`, one per argument of `args` (1-based), each
    /// whether every staged map of that argument is `NULL`.
    pub(super) fn from_flags(args: Vec<usize>, flags: Vec<bool>) -> Self {
        let free = args
            .into_iter()
            .zip(flags)
            .filter_map(|(i, free)| free.then_some(i))
            .collect();
        Self { free }
    }
}

/// A plan's [`StagedParts`], `None` until its writer reads them: a
/// [`stage_sides`], or a `JOIN`'s product into `T`. `None` sums the staged
/// maps in full.
#[derive(Debug, Default)]
struct StagedSummary(std::sync::Mutex<Option<StagedParts>>);

impl Clone for StagedSummary {
    fn clone(&self) -> Self {
        Self(std::sync::Mutex::new(self.get()))
    }
}

impl StagedSummary {
    fn get(&self) -> Option<StagedParts> {
        self.0.lock().expect("the staged parts").clone()
    }

    fn set(&self, parts: Option<StagedParts>) {
        *self.0.lock().expect("the staged parts") = parts;
    }
}

/// The columns of a plan's staging table, as DDL.
fn staged_columns(shape: &GroupShape) -> Vec<String> {
    let mut columns: Vec<String> = shape
        .group_cols
        .iter()
        .zip(&shape.group_types)
        .map(|(c, t)| format!("{} {t}", quote_ident(c)))
        .collect();
    columns.push("__txid xid8".to_string());
    columns.push("__lsn pg_lsn".to_string());
    columns.extend(shape.each_partial(|p| format!("{} {}", p.name("__"), p.sql_type())));
    // Per extreme, the extreme of the insertion sides and of the
    // retraction sides, kept apart (Rx4: a sum can't say which side reached
    // the extreme).
    for extreme in shape.extremes() {
        columns.push(format!("{} {}", extreme.plus(), extreme.pg_type));
        columns.push(format!("{} {}", extreme.minus(), extreme.pg_type));
    }
    columns
}

/// The columns of the recompute's session table: the group columns, typed
/// as the hidden table types them.
fn recompute_columns(shape: &GroupShape) -> Vec<String> {
    shape
        .group_cols
        .iter()
        .zip(&shape.group_types)
        .map(|(c, t)| format!("{} {t}", quote_ident(c)))
        .collect()
}

/// A short stable hash of a session temp table's columns. The tables are
/// session temp tables, and the pool keeps its connections, so a connection
/// keeps the table it first created under a name. Putting the shape in the
/// name means a definition whose group column was re-typed (a resume re-reads
/// the types under the same id) gets a new table; the old one is never
/// touched again and goes with its session. 64 bits keep two shapes of one
/// definition from sharing a name, and the name within Postgres's 63 bytes
/// for any `i64` id. A `JOIN`'s working tables use it too (`super::join`).
/// FNV-1a: fixed by definition, unlike `DefaultHasher`.
pub(super) fn shape_hash(columns: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in columns.bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

impl GroupTargetPlan {
    pub(crate) fn new(
        catalog_schema: &str,
        definition_id: i64,
        target: &str,
        source: &str,
        source_pk: Vec<PrimaryKeyColumn>,
        identity: Vec<PrimaryKeyColumn>,
        shape: GroupShape,
    ) -> Self {
        shape.check_scales_read();
        shape.check_key_types_read();
        Self {
            target: target.to_string(),
            target_ident: ddl::qualified_target_table_ident(target),
            hidden_ident: hidden_table_ident(catalog_schema, definition_id),
            staged: format!(
                "pg_temp.{}",
                quote_ident(&format!(
                    "trellis_group_sides_{definition_id}_{:016x}",
                    shape_hash(&staged_columns(&shape).join(","))
                ))
            ),
            recomputed: format!(
                "pg_temp.{}",
                quote_ident(&format!(
                    "trellis_group_recompute_{definition_id}_{:016x}",
                    shape_hash(&recompute_columns(&shape).join(","))
                ))
            ),
            probed: format!(
                "pg_temp.{}",
                quote_ident(&format!(
                    "trellis_group_probe_{definition_id}_{:016x}",
                    shape_hash(&recompute_columns(&shape).join(","))
                ))
            ),
            source_row: ddl::qualified_source_table(source),
            source: source.to_string(),
            ring: (0..super::append::RING_SIZE)
                .map(|slot| format!("{}.seg_{slot}", quote_ident(catalog_schema)))
                .collect(),
            source_pk,
            identity,
            shape,
            sides: Vec::new(),
            recompute_keys: Vec::new(),
            hop_gen: 0,
            src_changed: None,
            origin_lsn: None,
            pushed: false,
            writer: Writer::Aggregate,
            floor_key: Some(target.to_string()),
            stage_filter: String::new(),
            collations: GroupCollations::default(),
            staged_parts: StagedSummary::default(),
        }
    }

    /// The plan of `definition`'s group-basis target over `shape` (its
    /// [`route`]), with what it reads from the catalog in `client`: each
    /// `numeric` sum's reference scale, the source's row identity and the
    /// target's group identity. The drain builds its plans with
    /// [`Self::new`] instead: it reads each source's identity once per page
    /// and shares it among that source's definitions.
    pub(crate) async fn read(
        client: &impl tokio_postgres::GenericClient,
        catalog_schema: &str,
        definition: &crate::defs::model::Definition,
        mut shape: GroupShape,
    ) -> Result<Self, ApplyError> {
        shape
            .read_scales(
                client,
                &hidden_table_qualified(catalog_schema, definition.id),
            )
            .await?;
        shape
            .read_key_types(client, definition.id, &definition.source_table)
            .await?;
        let source_pk = ddl::source_primary_key_in_txn(client, &definition.source_table).await?;
        let identity = ddl::identity_key_columns(client, &definition.target_table).await?;
        Ok(Self::new(
            catalog_schema,
            definition.id,
            &definition.target_table,
            &definition.source_table,
            source_pk,
            identity,
            shape,
        ))
    }

    /// The plan of one `JOIN` structure (`super::join`): `hidden` is its
    /// hidden table (quoted, qualified), `staged` its session staging table
    /// (a bare name, made `pg_temp.`), and `target` the `JOIN`'s target,
    /// which errors and the seam name. `source` is the side's table, for a
    /// [`Writer::JoinPartials`]; a [`Writer::JoinTarget`] stages nothing
    /// from images. `floor_key` names the side's truncate floor.
    /// `recomputed` is a [`Writer::JoinPartials`]' table of the cells it
    /// recomputes (a bare name, made `pg_temp.`), and `source_pk` its
    /// table's row identity, which an image-less change's key names; a
    /// [`Writer::JoinTarget`] recomputes nothing and has neither.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn for_join(
        target: &str,
        hidden: String,
        staged: &str,
        source: Option<(&str, &str, Vec<PrimaryKeyColumn>)>,
        identity: Vec<PrimaryKeyColumn>,
        shape: GroupShape,
        writer: Writer,
        floor_key: Option<String>,
        stage_filter: String,
    ) -> Self {
        let (source_name, source_row, recomputed, source_pk) = match source {
            Some((source, recomputed, pk)) => (
                source,
                ddl::qualified_source_table(source),
                format!("pg_temp.{}", quote_ident(recomputed)),
                pk,
            ),
            None => ("", String::new(), String::new(), Vec::new()),
        };
        Self {
            target: target.to_string(),
            target_ident: ddl::qualified_target_table_ident(target),
            hidden_ident: hidden,
            staged: format!("pg_temp.{}", quote_ident(staged)),
            recomputed,
            probed: String::new(),
            source_row,
            source: source_name.to_string(),
            ring: Vec::new(),
            source_pk,
            identity,
            shape,
            sides: Vec::new(),
            recompute_keys: Vec::new(),
            hop_gen: 0,
            src_changed: None,
            origin_lsn: None,
            pushed: false,
            writer,
            floor_key,
            stage_filter,
            collations: GroupCollations::default(),
            staged_parts: StagedSummary::default(),
        }
    }

    /// Sets what its staging table holds ([`StagedParts`]), for a writer
    /// other than [`stage_sides`]: `None` for maps of any scales.
    pub(super) fn set_staged_parts(&self, parts: Option<StagedParts>) {
        self.staged_parts.set(parts);
    }

    /// This plan with the collations of its group columns
    /// ([`GroupCollations`]).
    pub(super) fn with_collations(mut self, collations: GroupCollations) -> Self {
        self.collations = collations;
        self
    }

    /// This plan with the ring's segment tables, whose images a build's
    /// enumeration reads ([`enumerate_cells`]).
    pub(super) fn with_ring(mut self, catalog_schema: &str) -> Self {
        self.ring = (0..super::append::RING_SIZE)
            .map(|slot| format!("{}.seg_{slot}", quote_ident(catalog_schema)))
            .collect();
        self
    }

    /// Adds one folded change's ring rows. An image-less change (a
    /// `Recompute`) has no sides: the page recomputes the groups it names
    /// instead ([`recompute_locked_groups`]); a `JOIN` side recomputes the
    /// cells it names (`super::join`).
    ///
    /// The rows are kept apart, never folded per key (R2): the fold's first
    /// old and last new image are wrong when a group's basis falls between
    /// two of a key's changes.
    pub(crate) fn push(&mut self, change: &FoldedChange) -> Result<(), ApplyError> {
        if change.has_recompute {
            if matches!(self.writer, Writer::JoinTarget) {
                return Err(self.unsupported("an image-less change pushed to a JOIN's T"));
            }
            self.recompute_keys.push(change.key.clone());
        }
        if change.group_sides.is_empty() {
            return Err(
                self.unsupported("a page folded without the unfolded ring rows its change needs")
            );
        }
        // Planted bug: fold the key's ring rows into one side. See
        // `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        if let Some(folded) = planted_fold(&change.group_sides)
            && crate::plant::fires(crate::plant::Plant::GbFoldSidesPerKey, true)
        {
            self.sides.push(folded);
            self.note(change);
            return Ok(());
        }
        self.sides.extend(change.group_sides.iter().cloned());
        self.note(change);
        Ok(())
    }

    /// Merges `change`'s provenance into what the seam records for this
    /// plan's rows.
    pub(super) fn note(&mut self, change: &FoldedChange) {
        if self.pushed {
            self.hop_gen = self.hop_gen.max(change.hop_gen);
            self.src_changed =
                super::apply::earliest_src_changed(self.src_changed, change.src_changed);
            self.origin_lsn = earliest_origin(self.origin_lsn, change.origin_lsn);
        } else {
            self.hop_gen = change.hop_gen;
            self.src_changed = change.src_changed;
            self.origin_lsn = change.origin_lsn;
            self.pushed = true;
        }
    }

    pub(super) fn unsupported(&self, what: &'static str) -> ApplyError {
        ApplyError::GroupBasisUnsupported {
            target: self.target.clone(),
            what,
        }
    }

    /// The CTEs every statement starts with: `raw`, one parsed ring row per
    /// element of `$1`, and `sides`, its old and new sides with their
    /// transaction, `lsn` and sign. A `Recompute` has no sides: its `o` is
    /// a prior-image hint, not a change's old image.
    fn sides_sql() -> &'static str {
        "raw as (select x::jsonb as r from unnest($1::text[]) as u(x)), \
         sides as ( \
             select (r ->> 't')::xid8 as __txid, (r ->> 'l')::pg_lsn as __lsn, -1 as __sgn, \
                    case when jsonb_typeof(r -> 'x') = 'object' then r -> 'x' -> 'old' \
                         else r -> 'o' end as __i \
             from raw where r ->> 'op' <> 'recompute' \
             union all \
             select (r ->> 't')::xid8, (r ->> 'l')::pg_lsn, 1, \
                    case when jsonb_typeof(r -> 'x') = 'object' then r -> 'x' -> 'new' \
                         else r -> 'n' end \
             from raw where r ->> 'op' <> 'recompute' \
         )"
    }

    /// `s.<group col>::<type> as <group col>`, for each `GROUP BY` column.
    /// A `JOIN` side's key columns are the image's own columns, at the
    /// hidden table's types, so they need no cast; at the hidden table's
    /// collation too ([`GroupCollations`]), so a source column re-collated
    /// after define still unions, deduplicates and matches with the cells
    /// the hidden table holds.
    fn group_values(&self) -> Vec<String> {
        self.shape
            .group_cols
            .iter()
            .zip(&self.shape.group_types)
            .enumerate()
            .map(|(i, (c, t))| {
                let c = quote_ident(c);
                match self.writer {
                    Writer::Aggregate => format!("s.{c}::{t} as {c}"),
                    Writer::JoinPartials { .. } | Writer::JoinTarget => format!(
                        "{} as {c}",
                        self.collations.coerce(
                            &format!("s.{c}"),
                            i,
                            Population::Source,
                            Population::Hidden
                        )
                    ),
                }
            })
            .collect()
    }

    /// The working columns a staged row or an applied delta carries after
    /// the group's: `<prefix>n`, then per argument `<prefix>c<i>` and each
    /// of its partials' ([`SumPart::name`]), each `null::<type> as <name>`.
    fn working_columns(&self, prefix: &str) -> Vec<String> {
        (self.shape).each_partial(|p| format!("null::{} as {}", p.sql_type(), p.name(prefix)))
    }

    /// The visible target's group columns, `<col> as <col>` each, at the
    /// hidden table's collation ([`GroupCollations`]), for a select that
    /// unions them with the hidden table's own.
    fn target_group_values(&self) -> String {
        quoted(&self.shape.group_cols)
            .iter()
            .enumerate()
            .map(|(i, c)| {
                format!(
                    "{} as {c}",
                    self.collations
                        .coerce(c, i, Population::Target, Population::Hidden)
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// The `create` of a `JOIN` working table `table` (quoted,
    /// `pg_temp.`-qualified): the hidden table's group columns, at their
    /// exact types and collations, then `extra`. Once a session; its rows go
    /// with each page's transaction.
    fn join_working_ddl(&self, table: &str, extra: &[String]) -> String {
        let mut columns = quoted(&self.shape.group_cols);
        columns.extend(extra.iter().cloned());
        format!(
            "create temp table if not exists {} on commit delete rows as \
             select {} from {} with no data",
            table.trim_start_matches("pg_temp."),
            columns.join(", "),
            self.hidden_ident
        )
    }

    /// The `create` of [`Writer::JoinPartials`]' delta table.
    pub(super) fn deltas_ddl(&self) -> Option<String> {
        match &self.writer {
            Writer::JoinPartials { deltas } => {
                Some(self.join_working_ddl(deltas, &self.working_columns("__d")))
            }
            _ => None,
        }
    }

    /// The plan's source table, quoted and qualified: what a `FROM` or a
    /// whole-table `GROUP BY` of it names.
    pub(super) fn source_row(&self) -> &str {
        &self.source_row
    }

    /// The names of the columns this plan reads of an image: its reads and
    /// the source key.
    fn image_names(&self) -> impl Iterator<Item = &str> {
        self.shape
            .reads
            .iter()
            .chain(self.source_pk.iter().map(|c| &c.name))
            .map(String::as_str)
    }

    /// The columns this plan reads of an image, at the source's current
    /// types ([`ImageColumns`]). Read once per statement that reads images.
    pub(super) async fn image_columns(
        &self,
        txn: &Transaction<'_>,
    ) -> Result<ImageColumns, ApplyError> {
        Ok(ImageColumns::read(txn, &self.source_row, self.image_names()).await?)
    }

    /// [`Self::image_columns`] for a plan with no database: `integer` for
    /// each column.
    #[cfg(test)]
    pub(super) fn test_image_columns(&self) -> ImageColumns {
        ImageColumns::integers(self.image_names())
    }

    /// The hidden table, quoted and qualified.
    pub(super) fn hidden(&self) -> &str {
        &self.hidden_ident
    }

    /// The staging table, quoted and `pg_temp.`-qualified.
    pub(super) fn staged(&self) -> &str {
        &self.staged
    }

    /// The table of the groups (cells) this plan recomputes, quoted and
    /// `pg_temp.`-qualified ([`recompute_locked_groups`]).
    pub(super) fn recomputed(&self) -> &str {
        &self.recomputed
    }

    /// The keys of the page's image-less changes, whose current rows'
    /// groups (cells) it recomputes.
    pub(super) fn recompute_keys(&self) -> &[String] {
        &self.recompute_keys
    }

    /// The join condition matching the group of `left`'s row to `right`'s,
    /// `NULL` matching `NULL`: per column, `array[left.c] = array[right.c]`.
    /// Array equality compares elements by the column type's default
    /// equality under the column's collation and counts two `NULL` elements
    /// equal, so it matches exactly the groups `GROUP BY` forms, and,
    /// unlike `is not distinct from`, it can be hashed or merged: a join of
    /// two group sets on it is a hash or merge join, not a nested loop
    /// rescanning one set per row of the other. Both sides must hold
    /// each column at the same type (the hidden table's, as
    /// [`Self::group_values`] reads a source): unlike `is not distinct
    /// from`, array equality coerces no element type.
    pub(super) fn group_match(&self, left: &str, right: &str) -> String {
        quoted(&self.shape.group_cols)
            .iter()
            .map(|c| format!("array[{left}.{c}] = array[{right}.{c}]"))
            .collect::<Vec<_>>()
            .join(" and ")
    }

    /// The lookup of the row of `table` (quoted) whose group is `alias`'s,
    /// `NULL` matching `NULL`, returning `columns` (over `x`), as one index
    /// probe on the group identity's index: plain equality, and, for each
    /// pattern of `NULL` columns, the same equality with `x.<col> is null`
    /// for those columns, behind a one-time test that `alias`'s group has
    /// exactly those `NULL`s. `is not distinct from` would match too, but no
    /// index serves it: each page naming a group with a `NULL` would scan
    /// the whole table. Past [`MAX_NULL_PATTERN_COLUMNS`] group columns the
    /// patterns get too many, and a group with a `NULL` takes that scan.
    fn group_lookup(
        &self,
        table: &str,
        population: Population,
        alias: &str,
        columns: &str,
    ) -> String {
        let cols = quoted(&self.shape.group_cols);
        // `alias`' group is the working collation's; the probe runs under
        // `table`'s, the collation its index is on.
        let probe = |i: usize, c: &str| {
            self.collations
                .coerce(&format!("{alias}.{c}"), i, Population::Hidden, population)
        };
        let equal: Vec<String> = cols
            .iter()
            .enumerate()
            .map(|(i, c)| format!("x.{c} = {}", probe(i, c)))
            .collect();
        let mut branches = vec![format!(
            "select {columns} from {table} x where {}",
            equal.join(" and ")
        )];
        if cols.len() <= MAX_NULL_PATTERN_COLUMNS {
            for pattern in 1..(1_u32 << cols.len()) {
                let is_null = |i: usize| pattern & (1 << i) != 0;
                let guard: Vec<String> = cols
                    .iter()
                    .enumerate()
                    .map(|(i, c)| {
                        let not = if is_null(i) { "" } else { "not " };
                        format!("{alias}.{c} is {not}null")
                    })
                    .collect();
                let matches: Vec<String> = cols
                    .iter()
                    .enumerate()
                    .map(|(i, c)| {
                        if is_null(i) {
                            format!("x.{c} is null")
                        } else {
                            format!("x.{c} = {}", probe(i, c))
                        }
                    })
                    .collect();
                branches.push(format!(
                    "select {columns} from {table} x where ({}) and {}",
                    guard.join(" and "),
                    matches.join(" and ")
                ));
            }
        } else {
            let has_null: Vec<String> = cols
                .iter()
                .map(|c| format!("{alias}.{c} is null"))
                .collect();
            let same: Vec<String> = cols
                .iter()
                .enumerate()
                .map(|(i, c)| format!("x.{c} is not distinct from {}", probe(i, c)))
                .collect();
            branches.push(format!(
                "select {columns} from {table} x where ({}) and {}",
                has_null.join(" or "),
                same.join(" and ")
            ));
        }
        format!("({} limit 1)", branches.join(" union all "))
    }

    /// The `create` of [`Self::staged`], one row per (group, transaction,
    /// statement) of the page with each partial's signed sum. Created once a
    /// session; its rows go with each page's transaction.
    pub(super) fn staged_ddl(&self) -> String {
        if !matches!(self.writer, Writer::Aggregate) {
            let mut extra = vec![
                "null::xid8 as __txid".to_string(),
                "null::pg_lsn as __lsn".to_string(),
            ];
            extra.extend(self.working_columns("__"));
            return self.join_working_ddl(&self.staged, &extra);
        }
        format!(
            "create temp table if not exists {} ({}) on commit delete rows",
            self.staged.trim_start_matches("pg_temp."),
            staged_columns(&self.shape).join(", ")
        )
    }

    /// The `create` of [`Self::recomputed`], one row per group to recompute
    /// (repeats allowed). Created once a session; its rows go with each
    /// transaction. A `JOIN` side's copies its hidden table's cell columns.
    fn recomputed_ddl(&self) -> String {
        if !matches!(self.writer, Writer::Aggregate) {
            return self.join_working_ddl(&self.recomputed, &[]);
        }
        format!(
            "create temp table if not exists {} ({}) on commit delete rows",
            self.recomputed.trim_start_matches("pg_temp."),
            recompute_columns(&self.shape).join(", ")
        )
    }

    /// The `create`s of every session table this plan's page stages into:
    /// [`Self::staged`], and but for a `JOIN`'s `T` [`Self::recomputed`].
    pub(super) fn working_ddl(&self) -> String {
        match self.writer {
            Writer::Aggregate if !self.shape.extremes().is_empty() => format!(
                "{}; {}; {}",
                self.staged_ddl(),
                self.recomputed_ddl(),
                self.probed_ddl()
            ),
            Writer::Aggregate | Writer::JoinPartials { .. } => {
                format!("{}; {}", self.staged_ddl(), self.recomputed_ddl())
            }
            Writer::JoinTarget => self.staged_ddl(),
        }
    }

    /// The `create` of [`Self::probed`]'s table, one row per group whose
    /// extremes the page probes. Created once a session; its rows go with
    /// each page's transaction.
    fn probed_ddl(&self) -> String {
        format!(
            "create temp table if not exists {} ({}) on commit delete rows",
            self.probed.trim_start_matches("pg_temp."),
            recompute_columns(&self.shape).join(", ")
        )
    }

    /// The statement adding groups to [`Self::recomputed`] ([`name_groups`]):
    /// the group of each image of `$1` (a `text[]` of source-row images, read
    /// as `record`'s columns, so an image holding only the group columns
    /// names its group), and the group of the current source
    /// row of each key, read by its typed key parts: `$2..`, one `text[]`
    /// per source key column. Each key reads its row by its own index
    /// probe. A nullable key column (another aggregate's grouping column,
    /// when the source is its target) also matches a `NULL` part.
    fn name_groups_sql(&self, record: &ImageColumns) -> String {
        let cols = quoted(&self.shape.group_cols).join(", ");
        let mut on = Vec::with_capacity(self.source_pk.len());
        let mut arrays = Vec::with_capacity(self.source_pk.len());
        let mut parts = Vec::with_capacity(self.source_pk.len());
        for (i, column) in self.source_pk.iter().enumerate() {
            let p = format!("__p{i}");
            let c = quote_ident(&column.name);
            on.push(if column.nullable {
                format!("(s.{c} = u.{p} or (s.{c} is null and u.{p} is null))")
            } else {
                format!("s.{c} = u.{p}")
            });
            arrays.push(format!("${}::text[]::{}[]", i + 2, column.data_type));
            parts.push(p);
        }
        format!(
            "insert into {rc} ({cols}) \
             select {values} from ( \
                 select {columns} from unnest($1::text[]::jsonb[]) as i(x) \
                 cross join lateral {image} \
                 union all \
                 select {columns} from unnest({arrays}) as u({parts}) \
                 cross join lateral (select * from {src} s where {on}) as s \
             ) as s where true{filter}{planted}",
            rc = self.recomputed,
            values = self.group_values().join(", "),
            src = self.source_row,
            image = record.sql("x", "s"),
            columns = record.select("s"),
            arrays = arrays.join(", "),
            parts = parts.join(", "),
            on = on.join(" and "),
            filter = self.stage_filter,
            planted = self.planted_filtered_naming(),
        )
    }

    /// Planted bug: the build's `GROUP BY` of the source reads every row,
    /// its `WHERE` ignored. See `crate::plant`.
    fn planted_unfiltered_build(&self, fresh: String) -> String {
        #[cfg(any(test, feature = "test-util"))]
        if let Some(member) = &self.shape.predicate
            && crate::plant::fires(crate::plant::Plant::GbWhereBuildUnfiltered, true)
        {
            return fresh.replace(&member.sql, "true");
        }
        fresh
    }

    /// Planted bug: group naming filtered by the `WHERE`. See `crate::plant`.
    fn planted_filtered_naming(&self) -> String {
        #[cfg(any(test, feature = "test-util"))]
        if let Some(member) = &self.shape.predicate
            && crate::plant::fires(crate::plant::Plant::GbWhereFilteredNaming, true)
        {
            return format!(" and {}", member.sql);
        }
        String::new()
    }

    /// Step 0's statement ([`stage_sides`]): parses `$1`'s ring rows, splits
    /// them into sides, evaluates the group and each argument on each, and
    /// sums them per (group, transaction, statement) into [`Self::staged`].
    /// A `Recompute`'s prior-image hint names a group to recompute
    /// ([`Self::recomputed`]). Returns the number of ring rows it can't
    /// apply as deltas; when there are any it stages nothing.
    /// Its last column is, per `numeric` sum ([`Self::staged_flags`]),
    /// whether every staged map of exceptions is `NULL`
    /// ([`StagedParts::free`]).
    fn stage_sql(&self, record: &ImageColumns) -> String {
        let cols = quoted(&self.shape.group_cols).join(", ");
        let mut values = self.group_values();
        values.push("sd.__txid".to_string());
        values.push("sd.__lsn".to_string());
        values.push("sd.__sgn".to_string());
        let mut sums = vec!["sum(__sgn)::bigint".to_string()];
        // A `numeric` sum's exception key ([`staged_key`]) is a grouping key
        // too, so each staged row holds one key, and its map is that key's
        // signed count: no per-row map to fold, and no array aggregate,
        // which would keep Postgres from hashing the groups. A value finite
        // at the reference scale has no key, so the common page's staged
        // rows are its groups and their maps are `NULL`.
        let mut scale_keys = String::new();
        for (i, arg) in self.shape.args.iter().enumerate() {
            let i = i + 1;
            values.push(format!("{} as __a{i}", arg.sql));
            // A float or `interval` sum's exact summand, beside the value an
            // extreme of the same argument reads.
            let x = if arg.kind == SumKind::Exact {
                format!("__a{i}")
            } else {
                values.push(format!("{} as __x{i}", arg.kind.summand(&arg.sql)));
                format!("__x{i}")
            };
            let count = format!("sum(__sgn * (__a{i} is not null)::int)::bigint");
            sums.push(count.clone());
            for part in arg.parts() {
                sums.push(match part {
                    SumPart::Scales => {
                        let key = staged_key(&x, arg.scale);
                        scale_keys.push_str(&format!(", {key}"));
                        format!(
                            "(case when {key} is null or {count} = 0 then {NO_SCALES} \
                                   else jsonb_build_object({key}, {count}) end)"
                        )
                    }
                    // Each staged row's values have one key, so its finite
                    // sum is the plain sum unless the key is a special value.
                    SumPart::Sum if arg.numeric => format!(
                        "(case when {key} in {SPECIAL_KEYS} then 0::numeric \
                               else coalesce(sum(__sgn * {x}), 0) end)",
                        key = staged_key(&x, arg.scale),
                    ),
                    _ => part.of_rows(&x, arg.numeric, "__sgn", arg.scale),
                });
            }
        }
        for extreme in self.shape.extremes() {
            let a = format!("__a{}", extreme.arg + 1);
            let agg = extreme.aggregate();
            sums.push(format!("{agg}({a}) filter (where __sgn = 1)"));
            sums.push(format!("{agg}({a}) filter (where __sgn = -1)"));
        }
        // Whether every staged map of each numeric sum is `NULL`
        // ([`Self::staged_flags`]).
        let mut returned = vec!["__n".to_string()];
        let mut flags = Vec::new();
        for i in self.staged_flags() {
            let column = SumPart::Scales.name("__", i);
            returned.push(column.clone());
            flags.push(format!("coalesce(bool_and({column} is null), true)"));
        }
        let returned = returned.join(", ");
        // A `JOIN`'s `T` has no `Recompute` rows ([`Self::push`]) and no
        // recompute table. Where the image read as the source row `s` is in
        // scope a column is read through its relation's alias (`raw.r`): the
        // row's columns are the source's own, and a source column named `r`
        // would make a bare `r` ambiguous.
        let hinted = if !matches!(self.writer, Writer::JoinTarget) {
            format!(
                "hinted as ( \
                     insert into {recomputed} ({cols}) \
                     select {group_values} from raw \
                     cross join lateral {image} \
                     where raw.r ->> 'op' = 'recompute' and jsonb_typeof(raw.r -> 'o') = 'object' \
                       and (select __bad from bad) = 0{filter} \
                 ),",
                filter = self.stage_filter,
                recomputed = self.recomputed,
                group_values = self.group_values().join(", "),
                image = record.sql("raw.r -> 'o'", "s"),
            )
        } else {
            String::new()
        };
        let sql = format!(
            "with {sides}, \
             bad as ( \
                 select count(*) as __bad from raw \
                 where r ->> 'op' <> 'recompute' \
                   and jsonb_typeof(r -> 'x') is distinct from 'object' \
                   and ((r ->> 'op' in ('update', 'delete') \
                         and jsonb_typeof(r -> 'o') is distinct from 'object') \
                     or (r ->> 'op' in ('insert', 'update') \
                         and jsonb_typeof(r -> 'n') is distinct from 'object')) \
             ), \
             {hinted} \
             ev as ( \
                 select {values} \
                 from sides sd cross join lateral {image} \
                 where jsonb_typeof(sd.__i) = 'object'{filter}{contributes} \
             ), \
             staged as ( \
                 insert into {staged} \
                 select {cols}, __txid, __lsn, {sums} from ev \
                 where (select __bad from bad) = 0 \
                 group by {cols}, __txid, __lsn{scale_keys} \
                 returning {returned} \
             ) \
             select __bad, {flags} from bad",
            sides = Self::sides_sql(),
            values = values.join(", "),
            image = record.sql("sd.__i", "s"),
            staged = self.staged,
            sums = sums.join(", "),
            hinted = hinted,
            filter = self.stage_filter,
            contributes = self.shape.contributes("sd.__i"),
            returned = returned,
            flags = if flags.is_empty() {
                "null::boolean[]".to_string()
            } else {
                format!(
                    "(select array[{}]::boolean[] from staged)",
                    flags.join(", ")
                )
            },
        );
        // Planted bug: an old image counts whatever its `WHERE` gives. See
        // `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        if let Some(member) = &self.shape.predicate
            && crate::plant::fires(crate::plant::Plant::GbWhereOldImage, true)
        {
            return sql.replace(&member.sql, &format!("(sd.__sgn = -1 or {})", member.sql));
        }
        sql
    }

    /// The (1-based) arguments [`Self::stage_sql`]'s flags are of
    /// ([`StagedParts`]), in its order: each `numeric` sum.
    pub(super) fn staged_flags(&self) -> Vec<usize> {
        (1..=self.shape.args.len())
            .filter(|&i| self.shape.args[i - 1].parts() == NUMERIC_PARTS)
            .collect()
    }

    /// Step 1's statement ([`lock_groups`]): inserts every group the staged
    /// sides or [`Self::recomputed`] name that has no hidden row, and locks
    /// the rest, sorted, in one statement (R1, R7): `on conflict … do update
    /// … where false` locks without writing. A `JOIN`'s `T` has only its
    /// staged rows.
    pub(super) fn lock_sql(&self) -> String {
        self.lock_sql_where("")
    }

    /// [`Self::lock_sql`] over only the groups that meet `filter` (` where …`
    /// over the group columns, with its leading space, or empty for all).
    pub(super) fn lock_sql_where(&self, filter: &str) -> String {
        let cols = quoted(&self.shape.group_cols).join(", ");
        let recomputed = if !matches!(self.writer, Writer::JoinTarget) {
            format!(" union all select {cols} from {}", self.recomputed)
        } else {
            String::new()
        };
        format!(
            "insert into {hidden} ({cols}) \
             select distinct {cols} from ( \
                 select {cols} from {staged}{recomputed} \
             ) as g{filter} \
             order by {cols} \
             on conflict ({cols}) do update set __n = excluded.__n where false",
            hidden = self.hidden_ident,
            staged = self.staged,
        )
    }

    /// Planted bugs `gb_skip_group_lock` and `join_t_skip_lock`
    /// (`crate::plant`): [`Self::lock_sql`]'s groups that have no hidden row
    /// yet, inserted, and the rest left unlocked.
    #[cfg(any(test, feature = "test-util"))]
    pub(super) fn planted_insert_missing_sql(&self) -> String {
        let cols = quoted(&self.shape.group_cols).join(", ");
        let recomputed = if !matches!(self.writer, Writer::JoinTarget) {
            format!(" union all select {cols} from {}", self.recomputed)
        } else {
            String::new()
        };
        format!(
            "insert into {hidden} ({cols}) \
             select distinct {cols} from ( \
                 select {cols} from {staged}{recomputed} \
             ) as g \
             where not exists (select 1 from {hidden} x where {matched}) \
             order by {cols} \
             on conflict do nothing",
            hidden = self.hidden_ident,
            staged = self.staged,
            matched = self.group_match("x", "g"),
        )
    }

    /// The SQL of aggregate `agg` over partials named by `partial` and
    /// extremes named by `extreme`. `args` are the shape's arguments.
    fn agg_sql(
        agg: &Agg,
        args: &[Arg],
        partial: &dyn Fn(Partial) -> String,
        extreme: &dyn Fn(&Extreme) -> String,
    ) -> String {
        let count = |i| partial(Partial::Count(i));
        let value = |i: usize| {
            sum_value(args[i].numeric, args[i].scale, &count(i + 1), &|part| {
                partial(Partial::Sum(part, i + 1))
            })
        };
        match agg {
            Agg::Extreme { max, arg, pg_type } => extreme(&Extreme {
                max: *max,
                arg: *arg,
                pg_type: pg_type.clone(),
            }),
            Agg::CountStar => partial(Partial::Rows),
            Agg::Count(i) => count(i + 1),
            Agg::Sum(i, cast) => format!(
                "case when {c} = 0 then null else {s} end",
                c = count(i + 1),
                s = args[*i].kind.sum(&value(*i), cast)
            ),
            Agg::Avg(i) => format!(
                "case when {c} = 0 then null else {s} end",
                c = count(i + 1),
                s = args[*i].kind.avg(&value(*i), &count(i + 1))
            ),
        }
    }

    /// A lateral subquery computing every field over partials named by
    /// `partial` and extremes by `extreme`, as columns `<prefix>0`,
    /// `<prefix>1`, ….
    fn fields_lateral(
        &self,
        prefix: &str,
        partial: &dyn Fn(Partial) -> String,
        extreme: &dyn Fn(&Extreme) -> String,
    ) -> String {
        let aggs: Vec<String> = self
            .shape
            .aggs
            .iter()
            .enumerate()
            .map(|(k, agg)| {
                format!(
                    "{} as {}",
                    Self::agg_sql(agg, &self.shape.args, partial, extreme),
                    quote_ident(&placeholder(k))
                )
            })
            .collect();
        // Each key a field reads as another type, under its own name, so
        // the field reads it from here.
        let mut aggs = aggs;
        let reads = self.shape.key_reads.as_deref().unwrap_or_default();
        for (column, read) in self.shape.group_cols.iter().zip(reads) {
            if let Some(read) = read {
                let column = quote_ident(column);
                aggs.push(format!("({column})::{read} as {column}"));
            }
        }
        let fields: Vec<String> = self
            .shape
            .fields
            .iter()
            .enumerate()
            .map(|(j, (_, pg_type, expr))| {
                format!("({})::{pg_type} as {prefix}{j}", render_expr_sql(expr))
            })
            .collect();
        let aggs = if aggs.is_empty() {
            "select".to_string()
        } else {
            format!("select {}", aggs.join(", "))
        };
        format!(
            "lateral (select {} from ({aggs}) as a) as {prefix}",
            fields.join(", ")
        )
    }

    /// Step 3's statement ([`apply_locked_groups`]), over [`Self::staged`].
    /// `$1` is the target (for its truncate floor). `image_columns` are the
    /// target's columns when a reader needs prior images.
    fn apply_sql(&self, image_columns: Option<&[String]>) -> String {
        let tail = match &self.writer {
            Writer::JoinPartials { deltas } => self.deltas_tail_sql(deltas),
            Writer::Aggregate => self.visible_tail_sql(image_columns),
            // A `T` write that staged a group with no hidden row (see
            // `Self::lost_cte_sql`) ends in one more row, which is NULL in
            // its `changed` column, with the count in its `__dn` column.
            Writer::JoinTarget => {
                let mut sentinel = vec![
                    "null::text".to_string(),
                    "null::boolean".to_string(),
                    "null::boolean".to_string(),
                    "null::boolean".to_string(),
                    "null::text".to_string(),
                ];
                sentinel.extend(self.shape.returned(|p| match p {
                    Partial::Rows => "lost.n".to_string(),
                    Partial::Count(_) => "null::bigint".to_string(),
                    Partial::Sum(..) => "null".to_string(),
                }));
                format!(
                    "{} union all select {} from lost where lost.n > 0",
                    self.visible_tail_sql(image_columns),
                    sentinel.join(", ")
                )
            }
        };
        self.apply_sql_with(&tail)
    }

    /// `T`'s lock and write in a JOIN build ([`upsert_join_build_groups`]),
    /// one statement: each staged group's sums, inserted in
    /// [`Self::lock_sql`]'s order (R7), as a new hidden row (zeros
    /// included, so every staged group has one) or, on the conflict
    /// [`Self::lock_sql`]'s insert arbitrates, added to the row there, under
    /// its row lock. A row whose sums are all zero is locked, not rewritten.
    /// The rows it locks are the rows it writes, so a build has no lock gap
    /// to check; a page keeps [`Self::lock_sql`] and its check.
    fn upsert_hidden_build_sql(&self) -> String {
        let cols = quoted(&self.shape.group_cols).join(", ");
        let staged_parts = self.staged_parts.get();
        let totals = self.staged_totals(&staged_parts, None);
        let parts = self.shape.each_partial(Partial::hidden);
        let (sets, nonzero) =
            self.added_from(&staged_parts, |p| format!("excluded.{}", p.hidden()));
        format!(
            "insert into {hidden} as u ({cols}, {parts}) \
             select {cols}, {totals} from {staged} group by {cols} \
             order by {cols} \
             on conflict ({cols}) do update set {sets} where {nonzero}",
            hidden = self.hidden_ident,
            parts = parts.join(", "),
            totals = totals.join(", "),
            staged = self.staged,
            sets = sets.join(", "),
            nonzero = nonzero.join(" or "),
        )
    }

    /// The error for `groups` staged groups with no hidden row.
    fn lock_gap(&self, groups: i64) -> ApplyError {
        ApplyError::GroupLockGap {
            target: self.target.clone(),
            groups,
        }
    }

    /// ADR-0019's strict `T` write, as [`Self::apply_sql_with`]'s `lost` CTE:
    /// how many staged groups [`Self::basis_ctes_sql`]'s lookup found no
    /// hidden row for. Every page of `T` runs [`Self::lock_sql`] first,
    /// which inserts a row for each staged group, so a group missing here is
    /// a gap in the lock set, and the statement would drop its delta (a
    /// build locks and writes in one statement instead,
    /// [`Self::upsert_hidden_build_sql`]). Empty off a `JOIN`'s `T`.
    fn lost_cte_sql(&self) -> &'static str {
        if matches!(self.writer, Writer::JoinTarget) {
            ", lost as (select (select count(*) from pg) - (select count(*) from b) as n)"
        } else {
            ""
        }
    }

    /// Each partial's total over the staged sides (those meeting
    /// `condition`, if any), `… as <name>` as the staging table names it.
    /// The map of an argument whose staged maps are all `NULL`
    /// ([`StagedParts::free`]) is `NULL`: no map is read.
    fn staged_totals(
        &self,
        staged_parts: &Option<StagedParts>,
        condition: Option<&str>,
    ) -> Vec<String> {
        self.shape.each_partial(|p| {
            let total = match self.map_free(staged_parts, p) {
                true => NO_SCALES.to_string(),
                false => p.total(&p.name("__"), condition),
            };
            format!("{total} as {}", p.name("__"))
        })
    }

    /// The update of a hidden row `u` by the staged totals `t`
    /// ([`Self::staged_totals`]): its `set` list, each partial plus its
    /// total, and the tests that some total is not zero. A map every staged
    /// side left `NULL` ([`Self::map_free`]) is kept as it is.
    fn added(&self, staged_parts: &Option<StagedParts>) -> (Vec<String>, Vec<String>) {
        self.added_from(staged_parts, |p| format!("t.{}", p.name("__")))
    }

    /// [`Self::added`] with each partial's total read as `total(p)`.
    fn added_from(
        &self,
        staged_parts: &Option<StagedParts>,
        total: impl Fn(Partial) -> String,
    ) -> (Vec<String>, Vec<String>) {
        let mut written = self.shape.partials();
        written.retain(|&p| !self.map_free(staged_parts, p));
        let set = |p: &Partial| {
            let added = p.add(&format!("u.{}", p.hidden()), &total(*p));
            format!("{} = {added}", p.hidden())
        };
        let nonzero = |p: &Partial| p.nonzero(&total(*p));
        (
            written.iter().map(set).collect(),
            written.iter().map(nonzero).collect(),
        )
    }

    /// Whether `p` is a map every staged side of its argument left `NULL`
    /// ([`StagedParts::free`]): its apply reads, sums and writes no map.
    fn map_free(&self, staged_parts: &Option<StagedParts>, p: Partial) -> bool {
        let free = |i| staged_parts.as_ref().is_some_and(|s| s.free.contains(&i));
        matches!(p, Partial::Sum(SumPart::Scales, i) if free(i))
    }

    /// Whether every map its staging table holds of argument `i` (1-based)
    /// is `NULL`, as its writer last found it ([`StagedParts::free`]).
    pub(super) fn staged_map_free(&self, i: usize) -> bool {
        self.map_free(&self.staged_parts.get(), Partial::Sum(SumPart::Scales, i))
    }

    fn apply_sql_with(&self, tail: &str) -> String {
        let cols = quoted(&self.shape.group_cols);
        let staged_parts = self.staged_parts.get();
        // The per-(group, transaction) sums of each partial.
        let sums = self.staged_totals(&staged_parts, None);
        let (sets, nonzero) = self.added(&staged_parts);
        // Each partial's change and new value. Every staged map `NULL`: the
        // row keeps its map.
        let returning = self.shape.each_partial(|p| {
            let change = match self.map_free(&staged_parts, p) {
                true => NO_SCALES.to_string(),
                false => format!("t.{}", p.name("__")),
            };
            let (d, n) = (p.name("__d"), p.name("__n"));
            format!("{change} as {d}, u.{} as {n}", p.hidden())
        });
        let up_groups: Vec<String> = cols.iter().map(|c| format!("u.{c}")).collect();
        let matched = self.group_match("sg", "b");
        #[cfg_attr(not(any(test, feature = "test-util")), allow(unused_mut))]
        let mut unseen = "not pg_visible_in_snapshot(sg.__txid, b.__basis)";
        // Planted bug: order the change against the basis instead of
        // asking whether the basis saw it. See `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        if crate::plant::armed() == Some(crate::plant::Plant::GbLsnNotVisibility) {
            unseen = "sg.__txid >= pg_snapshot_xmax(b.__basis)";
        }
        let extremes = self.shape.extremes();
        if !extremes.is_empty() {
            return self.apply_extremes_sql(
                tail, &extremes, &sums, &sets, &nonzero, &up_groups, &returning, unseen,
            );
        }
        format!(
            "{basis_ctes}{lost}, \
             f as ( \
                 select sg.*, b.__hc from sg join b on {matched} \
                 where b.__basis is null or {unseen} \
             ), \
             t as (select __hc, {sums} from f group by __hc), \
             up as ( \
                 update {hidden} u set {sets} from t \
                 where u.ctid = any(array(select t.__hc from t where {nonzero})) \
                   and u.ctid = t.__hc \
                 returning {up_groups}, {returning} \
             ), \
             {tail}",
            basis_ctes = self.basis_ctes_sql(&sums),
            lost = self.lost_cte_sql(),
            sums = sums.join(", "),
            hidden = self.hidden_ident,
            sets = sets.join(", "),
            nonzero = nonzero.join(" or "),
            up_groups = up_groups.join(", "),
            returning = returning.join(", "),
        )
    }

    /// [`Self::apply_sql_with`] for a definition with extremes. Each
    /// (group, transaction) sum is checked against both bases: the
    /// partials' (`__ok`, R2) and the extremes' (`__xok`, Rx2). The partials add what `__ok` keeps, as
    /// without extremes; each extreme moves by `least`/`greatest` to the
    /// extreme of the insertion sides `__xok` keeps (Rx3), and the group is
    /// marked to probe (`__probe`) when a retraction `__xok` keeps reaches
    /// the extreme so moved, or the extreme is `NULL` (Rx4). The groups to
    /// probe go to [`Self::probed`]. `up` returns each extreme's prior value
    /// (`__o…`, read with the basis) and its new one (`__n…`).
    #[allow(clippy::too_many_arguments)]
    fn apply_extremes_sql(
        &self,
        tail: &str,
        extremes: &[Extreme],
        sums: &[String],
        sets: &[String],
        nonzero: &[String],
        up_groups: &[String],
        returning: &[String],
        unseen: &str,
    ) -> String {
        let mut sums = sums.to_vec();
        let mut totals = self.staged_totals(&self.staged_parts.get(), Some("__ok"));
        let mut sets = sets.to_vec();
        let mut touched = nonzero.to_vec();
        let mut returning = returning.to_vec();
        let mut probe = Vec::with_capacity(extremes.len());
        let mut prior = Vec::with_capacity(extremes.len());
        let xok = "(b.__xbasis is null or not pg_visible_in_snapshot(sg.__txid, b.__xbasis))";
        // Planted bug: the extremes are filtered by the partials' basis. See
        // `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        let xok = if crate::plant::armed() == Some(crate::plant::Plant::GbxSharedBasis) {
            "(b.__basis is null or not pg_visible_in_snapshot(sg.__txid, b.__basis))"
        } else {
            xok
        };
        let null_probes = true;
        // Planted bug: a `NULL` extreme is never probed. See `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        let null_probes =
            null_probes && !crate::plant::fires(crate::plant::Plant::GbxNullExtremeNoProbe, true);
        for x in extremes {
            let (agg, plus, minus, old) = (x.aggregate(), x.plus(), x.minus(), x.named("__o"));
            let column = x.column();
            sums.push(format!("{agg}({plus}) as {plus}"));
            sums.push(format!("{agg}({minus}) as {minus}"));
            totals.push(format!("{agg}({plus}) filter (where __xok) as {plus}"));
            totals.push(format!("{agg}({minus}) filter (where __xok) as {minus}"));
            totals.push(format!("{agg}({old}) as {old}"));
            prior.push(format!("b.{old}"));
            sets.push(format!("{column} = {}(u.{column}, t.{plus})", x.combine()));
            touched.push(format!("t.{plus} is not null or t.{minus} is not null"));
            returning.push(format!(
                "t.{old} as {old}, u.{column} as {}",
                x.named("__n")
            ));
            let reached = x.reaches(&format!("t.{minus}"), &format!("u.{column}"));
            probe.push(if null_probes {
                format!("(t.{minus} is not null and (u.{column} is null or {reached}))")
            } else {
                format!("(t.{minus} is not null and coalesce({reached}, false))")
            });
        }
        let cols = quoted(&self.shape.group_cols).join(", ");
        format!(
            "{basis_ctes}, \
             f as ( \
                 select sg.*, b.__hc, {prior}, \
                        (b.__basis is null or {unseen}) as __ok, \
                        {xok} as __xok \
                 from sg join b on {matched} \
             ), \
             t as ( \
                 select __hc, {totals} from f where __ok or __xok group by __hc \
             ), \
             up as ( \
                 update {hidden} u set {sets} from t \
                 where u.ctid = any(array(select t.__hc from t where {touched})) \
                   and u.ctid = t.__hc \
                 returning {up_groups}, {returning}, {probe} as __probe \
             ), \
             probed as (insert into {probed} ({cols}) select {cols} from up where __probe), \
             {tail}",
            basis_ctes = self.basis_ctes_sql(&sums),
            prior = prior.join(", "),
            matched = self.group_match("sg", "b"),
            totals = totals.join(", "),
            hidden = self.hidden_ident,
            sets = sets.join(", "),
            touched = touched.join(" or "),
            up_groups = up_groups.join(", "),
            returning = returning.join(", "),
            probe = probe.join(" or "),
            probed = self.probed,
        )
    }

    /// [`Self::apply_sql_with`]'s first CTEs: `sg`, the staged sides above
    /// the truncate floor (`$1`'s) summed per (group, transaction) into
    /// `sums`; `pg`, their groups; and `b`, each group's hidden row and basis
    /// (and, with extremes, the extremes' basis `__xbasis` and each
    /// extreme's value `__o…`).
    fn basis_ctes_sql(&self, sums: &[String]) -> String {
        let col_list = quoted(&self.shape.group_cols).join(", ");
        let extremes = self.shape.extremes();
        let (mut held, mut names) = (
            if matches!(self.writer, Writer::JoinTarget) {
                vec!["x.ctid".to_string(), "null::pg_snapshot".to_string()]
            } else {
                vec!["x.ctid".to_string(), "x.__basis".to_string()]
            },
            vec!["__hc".to_string(), "__basis".to_string()],
        );
        if !extremes.is_empty() {
            held.push("x.__xbasis".to_string());
            names.push("__xbasis".to_string());
            for x in &extremes {
                held.push(format!("x.{}", x.column()));
                names.push(x.named("__o"));
            }
        }
        let b_columns: Vec<String> = names.iter().map(|n| format!("h.{n}")).collect();
        format!(
            "with sg as ( \
                 select {col_list}, __txid, {sums} from {staged} \
                 {floor} \
                 group by {col_list}, __txid \
             ), \
             pg as (select distinct {col_list} from sg), \
             b as ( \
                 select pg.*, {b_columns} from pg \
                 cross join lateral {lookup_hidden} as h({names}) \
             )",
            staged = self.staged,
            sums = sums.join(", "),
            b_columns = b_columns.join(", "),
            names = names.join(", "),
            floor = if self.floor_key.is_some() {
                "where __lsn > coalesce( \
                     (select floor from ledger_truncate_floor where target_table = $1), \
                     '0/0'::pg_lsn)"
            } else {
                ""
            },
            lookup_hidden = self.group_lookup(
                &self.hidden_ident,
                Population::Hidden,
                "pg",
                &held.join(", ")
            ),
        )
    }

    /// Planted bug `gb_lsn_not_visibility` (`crate::plant`): how many of
    /// the staged (group, transaction) sums the plant refuses that the
    /// visibility test would apply: those whose transaction was in flight
    /// when the group's basis was taken.
    #[cfg(any(test, feature = "test-util"))]
    fn planted_in_flight_sql(&self) -> String {
        format!(
            "{}, \
             x as (select 1 from sg join b on {} \
                   where b.__basis is not null \
                     and not pg_visible_in_snapshot(sg.__txid, b.__basis) \
                     and sg.__txid < pg_snapshot_xmax(b.__basis)) \
             select count(*) from x",
            self.basis_ctes_sql(&["sum(__n)::bigint as __n".to_string()]),
            self.group_match("sg", "b"),
        )
    }

    /// The end of [`Self::apply_sql`] for [`Writer::JoinPartials`], after its
    /// `up` CTE: adds each written cell's change to `deltas` and returns how
    /// many cells it wrote.
    fn deltas_tail_sql(&self, deltas: &str) -> String {
        let mut columns = quoted(&self.shape.group_cols);
        columns.extend(self.shape.each_partial(|p| p.name("__d")));
        let columns = columns.join(", ");
        format!(
            "d as (insert into {deltas} ({columns}) select {columns} from up) \
             select count(*) from up"
        )
    }

    /// The source rows of the group `rg` (a lateral reference), read through
    /// the root: an index probe of the leaf its key routes to. A group with a
    /// `NULL` part matches each column by `=`, or by `is null` on both sides,
    /// which prunes to the leaves that can hold it and can use an index;
    /// `is not distinct from` does neither, and would scan every leaf of the
    /// source once per such group.
    fn probe_rows_sql(&self) -> String {
        let cols = quoted(&self.shape.group_cols);
        // `rg`'s group is the working collation's; the probe runs under the
        // source column's, the collation its index is on.
        let rg = |i: usize, c: &str| {
            self.collations.coerce(
                &format!("rg.{c}"),
                i,
                Population::Hidden,
                Population::Source,
            )
        };
        let equal: Vec<String> = cols
            .iter()
            .enumerate()
            .map(|(i, c)| format!("s.{c} = {}", rg(i, c)))
            .collect();
        let has_null: Vec<String> = cols.iter().map(|c| format!("rg.{c} is null")).collect();
        let same: Vec<String> = cols
            .iter()
            .enumerate()
            .map(|(i, c)| {
                format!(
                    "(s.{c} = {} or (rg.{c} is null and s.{c} is null))",
                    rg(i, c)
                )
            })
            .collect();
        format!(
            "select s.* from {src} s where {equal} \
             union all \
             select s.* from {src} s where ({has_null}) and {same}",
            src = self.source_row,
            equal = equal.join(" and "),
            has_null = has_null.join(" or "),
            same = same.join(" and "),
        )
    }

    /// The extreme `x` of the source rows of the group `rg` (a lateral
    /// reference), as one index probe: the first non-`NULL` argument in the
    /// extreme's order, read through the root. A group with a `NULL` part
    /// matches each such column by `is null`, one branch per pattern of
    /// `NULL` columns behind a one-time test of `rg`'s, as
    /// [`Self::group_lookup`] does: `is not distinct from` would make each
    /// probe of such a group scan the source (past
    /// [`MAX_NULL_PATTERN_COLUMNS`] group columns it does, for those
    /// groups). An index on the `GROUP BY` columns then the argument serves
    /// every branch with one endpoint read, `NULL` groups' included; without
    /// one the probe scans the group.
    fn extreme_probe_sql(&self, x: &Extreme) -> String {
        let cols = quoted(&self.shape.group_cols);
        let arg = quote_ident(
            extreme_column(&self.shape.args[x.arg].expr).expect("an extreme reads a plain column"),
        );
        // `rg`'s group is the working collation's; the probe runs under the
        // source column's, the collation its index is on.
        let rg = |i: usize, c: &str| {
            self.collations.coerce(
                &format!("rg.{c}"),
                i,
                Population::Hidden,
                Population::Source,
            )
        };
        // Each branch orders by the `GROUP BY` columns too, then the
        // argument, all one way: the index's own order. The planner drops
        // a column an `=` fixes from the order, but not one `is null`
        // fixes, so ordered by the argument alone a `NULL` group's branch
        // sorts every row of the group instead of reading one endpoint.
        let order: Vec<String> = cols
            .iter()
            .chain(std::iter::once(&arg))
            .map(|c| format!("s.{c}{}", x.order()))
            .collect();
        let branch = |condition: String| {
            format!(
                "(select s.{arg} as __v from {src} s where {condition} and s.{arg} is not null \
                  order by {order} limit 1)",
                src = self.source_row,
                order = order.join(", "),
            )
        };
        let equal: Vec<String> = cols
            .iter()
            .enumerate()
            .map(|(i, c)| format!("s.{c} = {}", rg(i, c)))
            .collect();
        let mut branches = vec![branch(equal.join(" and "))];
        if cols.len() <= MAX_NULL_PATTERN_COLUMNS {
            for pattern in 1..(1_u32 << cols.len()) {
                let is_null = |i: usize| pattern & (1 << i) != 0;
                let condition: Vec<String> = cols
                    .iter()
                    .enumerate()
                    .map(|(i, c)| {
                        if is_null(i) {
                            format!("rg.{c} is null and s.{c} is null")
                        } else {
                            format!("rg.{c} is not null and s.{c} = {}", rg(i, c))
                        }
                    })
                    .collect();
                branches.push(branch(condition.join(" and ")));
            }
        } else {
            let has_null: Vec<String> = cols.iter().map(|c| format!("rg.{c} is null")).collect();
            let same: Vec<String> = cols
                .iter()
                .enumerate()
                .map(|(i, c)| format!("s.{c} is not distinct from {}", rg(i, c)))
                .collect();
            branches.push(branch(format!(
                "({}) and {}",
                has_null.join(" or "),
                same.join(" and ")
            )));
        }
        // Planted bug: a `NULL` group key is matched by `=` alone. See
        // `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        if crate::plant::fires(crate::plant::Plant::GbxNullKeyByEquality, true) {
            branches.truncate(1);
        }
        format!(
            "(select {agg}(__v) from ({branches}) as __p)",
            agg = x.aggregate(),
            branches = branches.join(" union all "),
        )
    }

    /// The probe's statement ([`probe_locked_groups`], Rx5): over the groups
    /// of [`Self::probed`], locked by the page's lock statement, takes the
    /// snapshot and reads the newest segment's `seg_seq` in this one
    /// statement, re-reads every extreme of each group from the source
    /// ([`Self::extreme_probe_sql`]), and writes them with the snapshot as
    /// the extremes' basis and the segment as their stamp. It reads and
    /// writes no partial: the partials keep their own basis. `up` returns
    /// each partial's value with a change of zero, and each extreme's prior
    /// and new value, for [`Self::visible_tail_sql`].
    fn probe_sql(&self, image_columns: Option<&[String]>) -> String {
        let extremes = self.shape.extremes();
        let mut held = vec!["x.ctid".to_string()];
        let mut held_names = vec!["__hc".to_string()];
        let mut probes = Vec::with_capacity(extremes.len());
        let mut sets = Vec::with_capacity(extremes.len());
        let mut returning = self.shape.each_partial(|p| {
            let (d, n) = (p.name("__d"), p.name("__n"));
            let zero = match p {
                Partial::Sum(..) => p.zero(),
                Partial::Rows | Partial::Count(_) => "0::bigint",
            };
            format!("{zero} as {d}, u.{} as {n}", p.hidden())
        });
        for x in &extremes {
            let column = x.column();
            held.push(format!("x.{column}"));
            held_names.push(x.named("__o"));
            probes.push(format!(
                "{} as {}",
                self.extreme_probe_sql(x),
                x.named("__r")
            ));
            sets.push(format!("{column} = r.{}", x.named("__r")));
            returning.push(format!(
                "r.{} as {}, u.{column} as {}",
                x.named("__o"),
                x.named("__o"),
                x.named("__n")
            ));
        }
        returning.push("false as __probe".to_string());
        let stamp = "__xbasis = snap.__snap, __xstamp = snap.__seg";
        // Planted bugs: the probe writes no extremes' basis, or stamps the
        // partials' basis instead. See `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        let stamp = if crate::plant::fires(crate::plant::Plant::GbxProbeNoXbasis, true) {
            "__xstamp = snap.__seg"
        } else if crate::plant::fires(crate::plant::Plant::GbxSharedBasis, true) {
            "__basis = snap.__snap, __stamp = snap.__seg"
        } else {
            stamp
        };
        let probes = format!("cross join lateral (select {}) as p", probes.join(", "));
        self.absolute_write_sql(
            SNAPSHOT_AND_STAMP,
            &self.probed,
            &self.hidden_read_sql(
                "h.*, p.*",
                &held.join(", "),
                &held_names.join(", "),
                &probes,
            ),
            &format!("{}, {stamp}", sets.join(", ")),
            BY_CTID_ARRAY,
            &returning.join(", "),
            &self.visible_tail_sql(image_columns),
        )
    }

    /// The recompute's statement ([`recompute_locked_groups`], R1, R5): over
    /// the groups of [`Self::recomputed`], already locked, takes the
    /// snapshot and reads the newest segment's `seg_seq` in this one
    /// statement, `GROUP BY`s each group's source rows into its partials,
    /// and writes them with the snapshot as the group's basis and the
    /// segment as its stamp. A group with no source row keeps its hidden
    /// row at zero with the basis (R4). `image_columns` as
    /// [`Self::apply_sql`]'s.
    ///
    /// `node` (quoted and qualified) reads the groups' rows from one
    /// partition of the source instead of through the root, in one
    /// `GROUP BY` of the whole node rather than an index probe per group: a
    /// partition correction's ([`recompute_routed`]), whose caller has
    /// established that the node holds every row of every group in the set
    /// and no row of a group outside it.
    fn recompute_sql(&self, image_columns: Option<&[String]>, node: Option<&str>) -> String {
        let mut old = self.shape.each_partial(|p| format!("x.{}", p.hidden()));
        let mut old_names = self.shape.each_partial(|p| p.name("__o"));
        // The scan form's partials, `NULL` for a group the node has no row of.
        let mut zeroed = self.shape.each_partial(|p| p.or_zero("n", "__r"));
        let mut returning = self.shape.each_partial(|p| {
            let (h, d, n) = (p.hidden(), p.name("__d"), p.name("__n"));
            format!(
                "{} as {d}, u.{h} as {n}",
                p.sub(&format!("u.{h}"), &format!("r.{}", p.name("__o")))
            )
        });
        // Rx6: the extremes from the same snapshot, which becomes their
        // basis too.
        let extremes = self.shape.extremes();
        for x in &extremes {
            let (column, fresh_name) = (x.column(), x.named("__r"));
            old.push(format!("x.{column}"));
            old_names.push(x.named("__o"));
            zeroed.push(format!("n.{fresh_name} as {fresh_name}"));
            returning.push(format!(
                "r.{o} as {o}, u.{column} as {}",
                x.named("__n"),
                o = x.named("__o")
            ));
        }
        if !extremes.is_empty() {
            returning.push("false as __probe".to_string());
        }
        let (held, names) = (
            format!("x.ctid, {}", old.join(", ")),
            format!("__hc, {}", old_names.join(", ")),
        );
        let r = match node {
            None => self.hidden_read_sql("h.*, a.*", &held, &names, &self.probe_join_sql()),
            Some(node) => {
                // The node's group columns at the hidden table's types, as
                // `rg`'s: array equality needs both sides' element types
                // the same (a `varchar` source column against a `text`
                // group column has no `=`).
                let matched = format!("left join n on {}", self.group_match("n", "rg"));
                format!(
                    "n as materialized ({fresh}), {r}",
                    fresh = self.fresh_select(&self.group_values(), node, false),
                    r = self.hidden_read_sql(
                        &format!("h.*, {}", zeroed.join(", ")),
                        &held,
                        &names,
                        &matched
                    ),
                )
            }
        };
        self.absolute_write_sql(
            // Spaced as written before the constant, so the text is unchanged.
            &format!(" {SNAPSHOT_AND_STAMP} "),
            &self.recomputed,
            &r,
            &self.absolute_sets(),
            BY_CTID_ARRAY,
            &returning.join(", "),
            &match &self.writer {
                Writer::JoinPartials { deltas } => self.deltas_tail_sql(deltas),
                Writer::Aggregate | Writer::JoinTarget => self.visible_tail_sql(image_columns),
            },
        )
    }

    /// An absolute write (R1, R5): over the groups of `groups`, already
    /// locked, takes the snapshot and reads the newest segment's `seg_seq`
    /// (`snap`, [`SNAPSHOT_AND_STAMP`]) in this one statement; reads each
    /// group's hidden row and new values into `r` (a CTE over `rg`, the
    /// groups); writes `sets` to each hidden row `by` finds (`r`'s `__hc`);
    /// and hands `tail` the group columns, then `returning`, as `up`.
    #[allow(clippy::too_many_arguments)]
    fn absolute_write_sql(
        &self,
        snap: &str,
        groups: &str,
        r: &str,
        sets: &str,
        by: &str,
        returning: &str,
        tail: &str,
    ) -> String {
        let cols = quoted(&self.shape.group_cols);
        let up_groups: Vec<String> = cols.iter().map(|c| format!("u.{c}")).collect();
        format!(
            "with snap as materialized ({snap}), \
             rg as (select distinct {cols} from {groups}), \
             {r}, \
             up as ( \
                 update {hidden} u set {sets} \
                 from r, snap where {by} \
                 returning {up_groups}, {returning} \
             ), \
             {tail}",
            cols = cols.join(", "),
            hidden = self.hidden_ident,
            up_groups = up_groups.join(", "),
        )
    }

    /// An absolute write's `r`: per group of `rg`, `select` over its hidden
    /// row's `held` columns (its `ctid` first), read as `h(<names>)`, and
    /// `join`.
    fn hidden_read_sql(&self, select: &str, held: &str, names: &str, join: &str) -> String {
        format!(
            "r as ( select {select} from rg cross join lateral {lookup} as h({names}) {join} )",
            lookup = self.group_lookup(&self.hidden_ident, Population::Hidden, "rg", held),
        )
    }

    /// The new values of `rg`'s group as `a`, by one index probe of the
    /// source's root ([`Self::probe_rows_sql`]).
    fn probe_join_sql(&self) -> String {
        format!(
            "cross join lateral ({}) as a",
            self.fresh_select(&[], &format!("({})", self.probe_rows_sql()), false)
        )
    }

    /// The `set` list of a write of every partial and extreme (Rx6): each
    /// from `r`'s new value (`__r…`), with the snapshot as their basis and
    /// the segment as their stamp.
    fn absolute_sets(&self) -> String {
        let extremes = self.shape.extremes();
        let keep = false;
        // Planted bug: the absolute write leaves the extremes, their basis
        // and their stamp as they were. See `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        let keep = keep
            || crate::plant::fires(
                crate::plant::Plant::GbxAbsoluteWriteKeepsExtremes,
                !extremes.is_empty(),
            );
        let mut sets = self
            .shape
            .each_partial(|p| format!("{} = r.{}", p.hidden(), p.name("__r")));
        if !keep {
            sets.extend(
                (extremes.iter()).map(|x| format!("{} = r.{}", x.column(), x.named("__r"))),
            );
        }
        sets.push("__basis = snap.__snap, __stamp = snap.__seg".to_string());
        if !keep && !extremes.is_empty() {
            sets.push("__xbasis = snap.__snap, __xstamp = snap.__seg".to_string());
        }
        sets.join(", ")
    }

    /// A `JOIN` build's snapshot statement for one side ([`write_join_build_cells`]):
    /// after every lock statement of the build, one `GROUP
    /// BY` of `node` (the side's table or leaf, quoted and qualified) into
    /// `grouped` (a session temp table, quoted and `pg_temp.`-qualified,
    /// dropped at commit), with one more row (`__meta`) holding the
    /// statement's snapshot and the newest segment's `seg_seq`. A `create …
    /// as select` reads in parallel where Postgres can; the data-modifying
    /// write that follows can't.
    fn join_group_sql(&self, node: &str, grouped: &str, strict: bool) -> String {
        let cols = quoted(&self.shape.group_cols);
        let mut nulls = vec!["null".to_string(); cols.len()];
        nulls.extend(self.shape.each_partial(|p| match p {
            Partial::Sum(part, _) => format!("null::{}", part.sql_type()),
            Partial::Rows | Partial::Count(_) => "null".to_string(),
        }));
        format!(
            "create temp table {table} on commit drop as \
             select false as __meta, null::pg_snapshot as __snap, null::bigint as __seg, f.* \
             from ({fresh}) as f \
             union all \
             select true, pg_catalog.pg_current_snapshot(), \
                    coalesce((select max(seg_seq) from segments), 0), {nulls}",
            table = grouped.trim_start_matches("pg_temp."),
            fresh = self.fresh_select(&self.group_values(), node, strict),
            nulls = nulls.join(", "),
        )
    }

    /// A `JOIN` build's write of one side's cells ([`write_join_build_cells`]),
    /// after [`Self::join_group_sql`] filled
    /// `grouped`: over the cells of [`Self::recomputed`], whose keys the
    /// build holds under `J` and whose `NULL`-key cells it has locked, writes
    /// each cell's partials once from `grouped`: an update of a cell the
    /// hidden table holds, an insert of one it doesn't (zero for a cell the
    /// `GROUP BY` doesn't have, R4), with `grouped`'s snapshot as its basis
    /// and its segment as its stamp. Each cell's change (new partials less the
    /// held ones, which the locks keep as they were at the snapshot) goes to
    /// `deltas`. A cell the snapshot sees in the table but the enumeration
    /// didn't name is left to its pages.
    ///
    /// Two statements: the first fills `cells` (a temp table, quoted and
    /// `pg_temp.`-qualified) with each cell, the `ctid` of its hidden row
    /// (`NULL` if none), its held partials and its new ones, stored in
    /// `ctid` order; the caller analyzes it; the second writes from it,
    /// updating the held cells in that order (ADR-0028, W2) under
    /// [`CELL_WRITE_SETTINGS`]. The cells are matched to the
    /// hidden rows and to the `GROUP BY` by hash joins on
    /// [`Self::group_match`], not by a lookup per cell: a build's cells are
    /// every cell of the side. Postgres has no statistics for that match's
    /// arrays, so it guesses its rows at orders of magnitude too many; the
    /// write is planned from `cells`' own statistics instead. Planned from
    /// the guess, its anti-join's hash table split into as many batches as
    /// the guessed rows called for, and a build over a hidden table that
    /// already holds its cells (a rebuild, a resume) ran for minutes, or
    /// hours at 100M rows, on the batches alone.
    ///
    /// A keyed cell is held by `J`, not by a row lock, so the zero-cell
    /// collection (`super::retire`), which takes no `J` lock, may delete one
    /// the first statement read: the update then finds no row, and the cell
    /// is inserted instead. The caller holds a snapshot from before the
    /// first statement until the second is done, so that `ctid` still holds
    /// the dead row, never another key's cell in a freed line pointer.
    /// Its held partials were zero, as the collection
    /// deletes only zero cells, so its change is the same either way. The
    /// cells to insert are those with no hidden row (a `NULL` `__hc`) and
    /// those the update didn't write, an anti-join of the held cells
    /// against the update's rows. The two are a `union all`: an `or` keeps
    /// the `not exists` a subplan, which rescans the update's rows once per
    /// cell. The anti-join takes only the held cells because, with hash
    /// joins off, it may be a nested loop over the update's rows, planned
    /// from `cells`' statistics: a rebuild over a hidden table holding too
    /// few of the cells for `analyze`'s sample to see estimates the update
    /// at one row. They are inserted in group
    /// order, so the hidden table's group index fills in order: in hash
    /// order, each insert dirties a random index page, written again as a
    /// full-page image after every checkpoint.
    pub(super) fn join_build_sql(&self, grouped: &str, cells: &str, deltas: &str) -> [String; 2] {
        let cols = quoted(&self.shape.group_cols);
        let col_list = cols.join(", ");
        let held = self
            .shape
            .each_partial(|p| format!("x.{} as {}", p.hidden(), p.name("__o")));
        let cell: Vec<String> = (self.shape.partials().into_iter())
            .flat_map(|p| [p.or_zero("h", "__o"), p.or_zero("n", "__r")])
            .collect();
        let r_cols: Vec<String> = cols.iter().map(|c| format!("r.{c}")).collect();
        let mut insert_cols = cols.clone();
        insert_cols.extend(self.shape.each_partial(|p| p.hidden()));
        let mut insert_values = r_cols.clone();
        insert_values.extend(self.shape.each_partial(|p| format!("r.{}", p.name("__r"))));
        let mut delta_cols = cols.clone();
        delta_cols.extend(self.shape.each_partial(|p| p.name("__d")));
        let mut delta_values = r_cols;
        delta_values.extend(self.shape.each_partial(|p| {
            p.sub(
                &format!("r.{}", p.name("__r")),
                &format!("r.{}", p.name("__o")),
            )
        }));
        insert_cols.extend(["__basis", "__stamp"].map(String::from));
        insert_values.extend(["snap.__snap", "snap.__seg"].map(String::from));
        let rg_cols: Vec<String> = cols.iter().map(|c| format!("rg.{c}")).collect();
        let x_cols: Vec<String> = cols.iter().map(|c| format!("x.{c}")).collect();
        let fill = format!(
            "create temp table {table} on commit drop as \
             select {rg_cols}, h.__hc, {cell} \
             from (select distinct {col_list} from {recomputed}) rg \
             left join (select x.ctid as __hc, {x_cols}, {held} from {hidden} x) h \
                 on {h_match} \
             left join (select * from {grouped} where not __meta) n on {n_match} \
             order by h.__hc",
            table = cells.trim_start_matches("pg_temp."),
            recomputed = self.recomputed,
            hidden = self.hidden_ident,
            x_cols = x_cols.join(", "),
            held = held.join(", "),
            rg_cols = rg_cols.join(", "),
            cell = cell.join(", "),
            h_match = self.group_match("h", "rg"),
            n_match = self.group_match("n", "rg"),
        );
        let write = format!(
            "with snap as materialized (select __snap, __seg from {grouped} where __meta), \
             up as ( \
                 update {hidden} u set {sets}, __basis = snap.__snap, __stamp = snap.__seg \
                 from {cells} r, snap where {BY_CTID} \
                 returning r.__hc \
             ), \
             ins as ( \
                 insert into {hidden} ({insert_cols}) \
                 select {insert_values} from ( \
                     select * from {cells} r where r.__hc is null \
                     union all \
                     select * from {cells} r where r.__hc is not null \
                         and not exists (select from up where up.__hc = r.__hc) \
                 ) r, snap \
                 order by {r_cols} \
             ), \
             d as (insert into {deltas} ({delta_cols}) select {delta_values} from {cells} r) \
             select count(*) from {cells}",
            hidden = self.hidden_ident,
            sets = (self.shape)
                .each_partial(|p| format!("{} = r.{}", p.hidden(), p.name("__r")))
                .join(", "),
            r_cols = insert_values[..cols.len()].join(", "),
            insert_cols = insert_cols.join(", "),
            insert_values = insert_values.join(", "),
            delta_cols = delta_cols.join(", "),
            delta_values = delta_values.join(", "),
        );
        [fill, write]
    }

    /// A rebuild's enumeration ([`rebuild`], R8): adds to
    /// [`Self::recomputed`] every group of the target's own (its hidden
    /// rows, zero groups included, and its visible rows), every group of the
    /// source, and the group of every image in the ring for the source
    /// (`$1`): an old or new image, or a statement's transition `old` or
    /// `new` row. The ring read covers every undrained change, and may name
    /// the groups of drained changes whose segment is not yet retired, which
    /// costs only their recompute.
    ///
    /// A new image's group is usually the source's too, or an old image's
    /// of a later change. Not after a same-type `USING` rewrite, which moves
    /// rows between groups with no trigger (#2219): an insert staged before
    /// it names a group the source no longer has. Left out, that group has
    /// no basis, so its page would apply the insert, which the snapshot
    /// already counted under the row's new group.
    ///
    /// With a `scope` (one structure of a partitioned source's rebuild) it
    /// adds only the groups the scope's predicates route to the structure,
    /// and, for a leaf, the groups of the leaf's own rows instead of the
    /// source's.
    fn rebuild_groups_sql(&self, scope: Option<&RebuildScope>, record: &ImageColumns) -> String {
        format!(
            "insert into {} ({}) {}",
            self.recomputed,
            quoted(&self.shape.group_cols).join(", "),
            self.rebuild_groups_select(scope, "$1", true, record)
        )
    }

    /// The `select` of [`Self::rebuild_groups_sql`]: `source` is the SQL of
    /// the ring's name for the source (`src_table`). Without `own`, it leaves
    /// out the groups of the source's (or leaf's) own rows, which a write
    /// that reads them by its `GROUP BY` has already.
    fn rebuild_groups_select(
        &self,
        scope: Option<&RebuildScope>,
        source: &str,
        own: bool,
        record: &ImageColumns,
    ) -> String {
        let cols = quoted(&self.shape.group_cols).join(", ");
        let (hidden_filter, target_filter, image_filter) = match scope {
            Some(scope) => (
                format!(" where {}", scope.hidden),
                format!(" where {}", scope.target),
                format!(" where {}", scope.images),
            ),
            None => Default::default(),
        };
        // Planted bugs: a write-once build's enumeration (`!own`) without
        // one branch. See `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        let (hidden_filter, target_filter, image_filter) = {
            use crate::plant::{Plant, fires};
            let without = |plant, filter: String| {
                if !own && fires(plant, true) {
                    " where false".to_string()
                } else {
                    filter
                }
            };
            (
                without(Plant::GbBuildNoHiddenBranch, hidden_filter),
                without(Plant::GbBuildNoTargetBranch, target_filter),
                without(Plant::GbBuildNoRingBranch, image_filter),
            )
        };
        let images: Vec<String> = self
            .ring
            .iter()
            .map(|seg| {
                // Only a change's images are rows of the source: a marker's
                // object (a schema change's `{missing, key_missing}`, a node
                // truncate's `{node, oid}`) is not.
                format!(
                    "select i.img as __i from {seg} r \
                     cross join lateral (values (r.old_image), (r.new_image), \
                         (r.transition_images -> 'old'), (r.transition_images -> 'new')) as i(img) \
                     where r.src_table = {source} \
                       and r.op in ('insert', 'update', 'delete', 'recompute') \
                       and jsonb_typeof(i.img) = 'object'"
                )
            })
            .collect();
        // The stage filter (` and …`, a `JOIN`'s joined side's: a row with a
        // `NULL` key part is no `M` cell, as on a page) added to `filter` (a
        // ` where …` or nothing). Empty for every other writer, so the
        // statement is unchanged for them.
        let staged = |filter: &str| -> String {
            match (filter.is_empty(), self.stage_filter.is_empty()) {
                (_, true) => filter.to_string(),
                (true, false) => format!(" where true{}", self.stage_filter),
                (false, false) => format!("{filter}{}", self.stage_filter),
            }
        };
        // A leaf's own rows; the whole source for an unpartitioned rebuild;
        // none for the remainder, whose groups have no row of their own.
        let own = match scope {
            _ if !own => String::new(),
            None => format!(
                " union all select distinct {values} from {src} s{filter}",
                values = self.group_values().join(", "),
                src = self.source_row,
                filter = staged(""),
            ),
            Some(RebuildScope {
                node: Some(node), ..
            }) => format!(
                " union all select distinct {values} from {node} s{filter}",
                values = self.group_values().join(", "),
                filter = staged(""),
            ),
            Some(_) => String::new(),
        };
        let image_filter = staged(&image_filter);
        // A `JOIN` side's cells have no visible target of their own.
        let target_branch = match self.writer {
            Writer::JoinPartials { .. } => String::new(),
            _ => format!(
                " union all select {} from {} t{target_filter}",
                self.target_group_values(),
                self.target_ident
            ),
        };
        format!(
            "select {cols} from {hidden} h{hidden_filter}{target_branch}{own} \
             union all select {values} from ({images}) as r \
                 cross join lateral {image}{image_filter}",
            hidden = self.hidden_ident,
            values = self.group_values().join(", "),
            image = record.sql("r.__i", "s"),
            images = images.join(" union all "),
        )
    }

    /// A rebuild's write ([`rebuild`], R1, R5): over the groups of
    /// [`Self::recomputed`], already locked, takes the snapshot and reads
    /// the newest segment's `seg_seq` in this one statement, runs the
    /// `GROUP BY` of the whole source, and replaces each group's partials
    /// with its own (zero for a group the `GROUP BY` doesn't have, R4), with
    /// the snapshot as its basis and the segment as its stamp. A group the
    /// snapshot sees in the source but that wasn't locked (one whose first
    /// change committed after the enumeration) is left to its pages.
    ///
    /// The visible row is replaced too: compared with the row the target
    /// holds, not with what the old partials say, so a rebuild repairs a
    /// visible row that disagrees with them. It is upserted where its new
    /// values differ, deleted where the group's count is 0, and each prior
    /// image is the row the target held. Returns rows in
    /// [`Self::visible_tail_sql`]'s layout, with each partial's new value in
    /// place of its change.
    fn rebuild_sql(&self, image_columns: Option<&[String]>, read: &RebuildRead) -> String {
        let mut kept = self.shape.each_partial(|p| p.or_zero("a", "__r"));
        let mut returning = self
            .shape
            .each_partial(|p| format!("u.{} as {}", p.hidden(), p.name("__n")));
        // Rx6: the extremes from the same `GROUP BY` and snapshot, which
        // becomes their basis too.
        for x in &self.shape.extremes() {
            let fresh_name = x.named("__r");
            kept.push(format!("a.{fresh_name} as {fresh_name}"));
            returning.push(format!("u.{} as {}", x.column(), x.named("__n")));
        }
        let kept = format!("h.__hc, {}", kept.join(", "));
        let a = match read {
            #[cfg(any(test, feature = "test-util"))]
            RebuildRead::Early(early) => {
                Some(format!("select * from {early} where __rn is not null"))
            }
            // One `GROUP BY` of the source or of a leaf, matched to the
            // locked groups.
            RebuildRead::Source => {
                Some(self.fresh_select(&self.group_values(), &self.source_row, false))
            }
            RebuildRead::Node(node) => Some(self.fresh_select(&self.group_values(), node, false)),
            // One index probe of the root per group, for a set that is not
            // a leaf's (the remainder's) or a leaf of a tree that is not as
            // recorded.
            RebuildRead::Probe => None,
        };
        // `r` in the order the hidden rows are stored, so the update reaches
        // them in that order (ADR-0028 W2); [`REBUILD_PLAN_SETTINGS`] rule
        // out the hash join on `ctid` that would scatter them.
        let r = match a {
            Some(a) => format!(
                "a as ({a}), {}",
                self.hidden_read_sql(
                    &kept,
                    "x.ctid",
                    "__hc",
                    &format!(
                        "left join a on {} order by h.__hc",
                        self.group_match("a", "rg")
                    )
                )
            ),
            None => self.hidden_read_sql(
                &kept,
                "x.ctid",
                "__hc",
                &format!("{} order by h.__hc", self.probe_join_sql()),
            ),
        };
        #[cfg_attr(not(any(test, feature = "test-util")), allow(unused_mut))]
        let mut snap = SNAPSHOT_AND_STAMP.to_string();
        #[cfg(any(test, feature = "test-util"))]
        if let RebuildRead::Early(early) = read {
            snap = format!("select __snap, __seg from {early} limit 1");
        }
        self.absolute_write_sql(
            &snap,
            &self.recomputed,
            &r,
            &self.absolute_sets(),
            BY_CTID,
            &returning.join(", "),
            &self.held_tail_sql(image_columns, false),
        )
    }

    /// The first statement of a fresh build's write-once form ([`rebuild`]):
    /// takes the snapshot and the stamp, runs the source's `GROUP BY` and
    /// enumerates the groups the hidden table, the target and the ring's old
    /// images name (R8; the source's own are the `GROUP BY`'s), all in that
    /// snapshot. In key order, one `insert … on conflict do update … where
    /// false` then inserts each group that has no hidden row with its
    /// partials and extremes (zero for a group with no source row, R4), the
    /// snapshot as its basis and the stamp (R5, Rx6), and locks each group
    /// that has one without writing it (I5). The visible rows of the inserted
    /// groups are written as [`Self::rebuild_sql`]'s are; each group locked
    /// and not written goes into [`Self::recomputed`] for the rebuild's
    /// statement. `$1` is the ring's name for the source; `pause` is a test's
    /// pause inside the statement (`super::interleave::pause_in_statement`).
    ///
    /// With `leaf` (a leaf of a tree as recorded, [`RebuildScope::read_node`])
    /// the `GROUP BY` reads the leaf, and the enumeration names only the
    /// groups the leaf's route predicates route to it; the caller runs it
    /// under [`set_leaf_settings`].
    fn write_once_sql(
        &self,
        image_columns: Option<&[String]>,
        leaf: Option<&RebuildScope>,
        pause: Option<&str>,
        record: &ImageColumns,
    ) -> String {
        let from = leaf
            .and_then(|leaf| leaf.node.as_deref())
            .unwrap_or(&self.source_row);
        // Planted bug: a leaf's enumeration not routed to the leaf. See
        // `crate::plant`.
        #[cfg_attr(not(any(test, feature = "test-util")), allow(unused_mut))]
        let mut routed = leaf;
        #[cfg(any(test, feature = "test-util"))]
        if crate::plant::fires(crate::plant::Plant::GbBuildLeafUnrouted, leaf.is_some()) {
            routed = None;
        }
        let cols = quoted(&self.shape.group_cols);
        let extremes = self.shape.extremes();
        // Planted bug: the write leaves the extremes and their basis as they
        // were, here `NULL`. See `crate::plant`.
        let keep = false;
        #[cfg(any(test, feature = "test-util"))]
        let keep = keep
            || crate::plant::fires(
                crate::plant::Plant::GbxAbsoluteWriteKeepsExtremes,
                !extremes.is_empty(),
            );
        // `c`: each group of the `GROUP BY` or the enumeration, `NULL`
        // matching `NULL`, with its new partials and extremes.
        // At the hidden table's collation, so the insert reaches the groups
        // in its index's order (R7) whatever the source column's is.
        let mut c_cols: Vec<String> = cols
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let value = self.collations.coerce(
                    &format!("case when a.__rn is null then e.{c} else a.{c} end"),
                    i,
                    Population::Source,
                    Population::Hidden,
                );
                format!("{value} as {c}")
            })
            .collect();
        c_cols.extend(self.shape.each_partial(|p| p.or_zero("a", "__r")));
        let mut insert_cols = cols.clone();
        insert_cols.extend(self.shape.each_partial(|p| p.hidden()));
        let mut values: Vec<String> = cols.iter().map(|c| format!("c.{c}")).collect();
        values.extend(self.shape.each_partial(|p| format!("c.{}", p.name("__r"))));
        let mut returning: Vec<String> = cols.iter().map(|c| format!("u.{c}")).collect();
        returning.extend(
            self.shape
                .each_partial(|p| format!("u.{} as {}", p.hidden(), p.name("__n"))),
        );
        for x in &extremes {
            let fresh = x.named("__r");
            c_cols.push(format!("a.{fresh} as {fresh}"));
            if !keep {
                insert_cols.push(x.column());
                values.push(format!("c.{fresh}"));
            }
            returning.push(format!("u.{} as {}", x.column(), x.named("__n")));
        }
        insert_cols.extend(["__basis", "__stamp"].map(String::from));
        values.extend(["snap.__snap", "snap.__seg"].map(String::from));
        if !keep && !extremes.is_empty() {
            insert_cols.extend(["__xbasis", "__xstamp"].map(String::from));
            values.extend(["snap.__snap", "snap.__seg"].map(String::from));
        }
        let keyed: Vec<String> = cols.iter().map(|c| format!("c.{c}")).collect();
        let snap = match pause {
            Some(pause) => format!("{SNAPSHOT_AND_STAMP} from {pause}"),
            None => SNAPSHOT_AND_STAMP.to_string(),
        };
        #[cfg_attr(not(any(test, feature = "test-util")), allow(unused_mut))]
        let (mut ae, mut conflict) = (
            self.group_match("a", "e"),
            "do update set __n = excluded.__n where false",
        );
        // Planted bugs: the source's groups matched to the enumeration by
        // `=`; the groups that have a row skipped, not locked. See
        // `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        {
            use crate::plant::{Plant, fires};
            if fires(Plant::GbBuildNullKeyByEquality, true) {
                ae = cols
                    .iter()
                    .map(|c| format!("a.{c} = e.{c}"))
                    .collect::<Vec<_>>()
                    .join(" and ");
            }
            if fires(Plant::GbBuildStragglerUnlocked, true) {
                conflict = "do nothing";
            }
        }
        format!(
            "with snap as materialized ({snap}), \
             a as ({fresh}), \
             e as (select distinct {col_list} from ({enumeration}) as e0), \
             c as (select {c_cols} from a full join e on {ae}), \
             up as ( \
                 insert into {hidden} as u ({insert_cols}) \
                 select {values} from c, snap order by {keyed} \
                 on conflict ({col_list}) {conflict} \
                 returning {returning} \
             ), \
             held as ( \
                 insert into {recomputed} ({col_list}) \
                 select {keyed} from c where not exists (select from up where {uc}) \
             ), \
             {tail}",
            fresh =
                self.planted_unfiltered_build(self.fresh_select(&self.group_values(), from, false)),
            col_list = cols.join(", "),
            enumeration = self.rebuild_groups_select(routed, "$1", false, record),
            c_cols = c_cols.join(", "),
            hidden = self.hidden_ident,
            insert_cols = insert_cols.join(", "),
            values = values.join(", "),
            keyed = keyed.join(", "),
            returning = returning.join(", "),
            recomputed = self.recomputed,
            uc = self.group_match("up", "c"),
            tail = self.held_tail_sql(image_columns, false),
        )
    }

    /// Planted bug `gb_build_snapshot_before_locks` (`crate::plant`):
    /// creates `early`, a temporary table holding [`Self::rebuild_sql`]'s
    /// `GROUP BY` of `from` (the source, or a leaf) and its snapshot and
    /// stamp, all from this one statement's snapshot (one row of `NULL`s
    /// past the snapshot when it is empty).
    #[cfg(any(test, feature = "test-util"))]
    fn planted_early_read_sql(&self, early: &str, from: &str) -> String {
        format!(
            "create temporary table {early} on commit drop as \
             with snap as materialized ({SNAPSHOT_AND_STAMP}) \
             select snap.*, a.* from snap left join ({fresh}) as a on true",
            fresh = self.fresh_select(&self.group_values(), from, false),
        )
    }

    /// An absolute write's read of the rows of `from` (a `FROM` item, read
    /// as `s`): `select <values>, <partials>`, one row per group of
    /// `values` (each `… as <group column>`), or one row over every row when
    /// `values` is empty. The partials are named `__rn`, then per argument
    /// `__rc<i>` and its sum's partials (`__r<stem><i>`), then per extreme
    /// its `__r<stem><i>`.
    ///
    /// With a `numeric` sum and no reference scale, the rows are first
    /// grouped by the groups and each such argument's exception key
    /// ([`exception_key`]) as well, then by the groups alone: each key's
    /// count comes from a group of its own, so the second step folds one row
    /// per key into the map, never one per source row.
    ///
    /// `strict` reads a `numeric` sum with a reference scale
    /// ([`Arg::scale`]) as if every value were finite at it, a `NULL` map
    /// with no array aggregate (which would keep Postgres from hashing the
    /// groups), and fails with [`OFF_SCALE`] on a group with any other
    /// value: its caller runs the statement again without it
    /// ([`strictly_or_generally`]).
    fn fresh_select(&self, values: &[String], from: &str, strict: bool) -> String {
        let args = &self.shape.args;
        let scaled: Vec<usize> = (0..args.len())
            .filter(|&i| args[i].scale.is_none() && args[i].parts().contains(&SumPart::Scales))
            .collect();
        // Each partial: its name, its aggregate over the rows, and, when the
        // rows are grouped by scale first, how the second step folds it.
        let mut partials: Vec<(String, String, String)> = vec![(
            "__rn".to_string(),
            "count(*)::bigint".to_string(),
            "coalesce(sum(__rn), 0)::bigint".to_string(),
        )];
        for (i, arg) in args.iter().enumerate() {
            let i = i + 1;
            let count = format!("__rc{i}");
            partials.push((
                count.clone(),
                format!(
                    "(count(*) filter (where ({}) is not null))::bigint",
                    arg.sql
                ),
                format!("coalesce(sum({count}), 0)::bigint"),
            ));
            let x = arg.kind.summand(&arg.sql);
            for part in arg.parts() {
                let name = part.name("__r", i);
                let fold = match part {
                    SumPart::Scales if arg.scale.is_none() => scales_of(
                        &format!("array_agg(__g{i})"),
                        Some(&format!("array_agg({count})")),
                    ),
                    _ => part.total(&name, None),
                };
                let agg = match (part, arg.scale) {
                    (SumPart::Scales, Some(s)) if strict => strict_build_scales(&x, s),
                    _ => part.of_rows(&x, arg.numeric, "1", arg.scale),
                };
                partials.push((name, agg, fold));
            }
        }
        for x in self.shape.extremes() {
            let name = x.named("__r");
            let fold = format!("{}({name})", x.aggregate());
            partials.push((
                name,
                format!("{}({})", x.aggregate(), args[x.arg].sql),
                fold,
            ));
        }
        let positions = |n: usize| -> String {
            if n == 0 {
                String::new()
            } else {
                let p: Vec<String> = (1..=n).map(|p| p.to_string()).collect();
                format!(" group by {}", p.join(", "))
            }
        };
        let lead =
            |columns: &[String]| -> String { columns.iter().map(|c| format!("{c}, ")).collect() };
        if scaled.is_empty() {
            let list: Vec<String> = partials
                .iter()
                .map(|(name, agg, _)| format!("{agg} as {name}"))
                .collect();
            return format!(
                "select {}{} from {from} s{}{}",
                lead(values),
                list.join(", "),
                self.shape.where_member(),
                positions(values.len())
            );
        }
        let mut inner: Vec<String> = values.to_vec();
        for &i in &scaled {
            let x = args[i].kind.summand(&args[i].sql);
            inner.push(format!("{} as __g{}", exception_key(&x), i + 1));
        }
        let keys = inner.len();
        // The maps the exception keys fold are computed by the outer step
        // alone.
        let keyed: Vec<String> = scaled
            .iter()
            .map(|&i| SumPart::Scales.name("__r", i + 1))
            .collect();
        for (name, agg, _) in &partials {
            if !keyed.contains(name) {
                inner.push(format!("{agg} as {name}"));
            }
        }
        let groups = quoted(&self.shape.group_cols);
        let groups: &[String] = if values.is_empty() { &[] } else { &groups };
        let outer: Vec<String> = partials
            .iter()
            .map(|(name, _, fold)| format!("{fold} as {name}"))
            .collect();
        format!(
            "select {}{} from (select {} from {from} s{}{}) as s{}",
            lead(groups),
            outer.join(", "),
            inner.join(", "),
            self.shape.where_member(),
            positions(keys),
            if groups.is_empty() {
                String::new()
            } else {
                format!(" group by {}", groups.join(", "))
            }
        )
    }

    /// What a visible row's change test compares of its fields, `values`
    /// (one per field, in order): each value, and beside a `numeric` field's
    /// its display scale, since `=` holds between `1.5` and `1.500` but
    /// Postgres's `sum()` shows the scale.
    /// A field that reads a `MIN` or `MAX` is one of the equal values, as
    /// Postgres's own is, so its scale is not compared.
    fn shown(&self, values: &[String]) -> Vec<String> {
        let extremes: Vec<String> = self
            .shape
            .aggs
            .iter()
            .enumerate()
            .filter(|(_, agg)| matches!(agg, Agg::Extreme { .. }))
            .map(|(k, _)| quote_ident(&placeholder(k)))
            .collect();
        let mut shown = Vec::with_capacity(values.len());
        for (value, (_, pg_type, expr)) in values.iter().zip(&self.shape.fields) {
            shown.push(value.clone());
            if pg_type == "numeric" && !extremes.is_empty() {
                let sql = render_expr_sql(expr);
                if extremes.iter().any(|x| sql.contains(x.as_str())) {
                    continue;
                }
            }
            if pg_type == "numeric" {
                shown.push(format!("scale({value})"));
            }
        }
        shown
    }

    /// The end of [`Self::rebuild_sql`] and [`Self::compare_held_sql`], after
    /// their `up` CTE, which returns each group's columns and its partials'
    /// values (`__nn`, `__nc<i>`, `__ns<i>`): the visible row each group's
    /// partials give is compared with the row the target **holds**, upserted
    /// where its values differ, deleted where the count is 0, and each prior
    /// image is the held row. Returns rows in [`Self::visible_tail_sql`]'s
    /// layout, with each partial's value in place of its change. `bulk`
    /// reads the held rows by a hash join on [`Self::group_match`], not a
    /// lookup per group: for a set that is the whole target.
    fn held_tail_sql(&self, image_columns: Option<&[String]>, bulk: bool) -> String {
        let cols = quoted(&self.shape.group_cols);
        let col_list = cols.join(", ");
        let mut applied = self.shape.returned(|p| format!("cur.{}", p.name("__n")));
        // An absolute write leaves no extreme to probe.
        if !self.shape.extremes().is_empty() {
            applied.push("false".to_string());
        }
        let field_count = self.shape.fields.len();
        let field_names: Vec<String> = self
            .shape
            .fields
            .iter()
            .map(|(name, _, _)| quote_ident(name))
            .collect();
        let new_fields = self.fields_lateral("__nf", &|p| p.name("up.__n"), &|x| x.named("up.__n"));
        let nf: Vec<String> = (0..field_count).map(|j| format!("nv.__nf{j}")).collect();
        let held: Vec<String> = (0..field_count).map(|j| format!("t.__vf{j}")).collect();
        let held_names: Vec<String> = (0..field_count).map(|j| format!("__vf{j}")).collect();
        let mut lookup_columns = vec!["x.ctid".to_string()];
        lookup_columns.extend(field_names.iter().map(|f| format!("x.{f}")));
        let mut lookup_names = vec!["__tc".to_string()];
        lookup_names.extend(held_names.iter().cloned());
        let same_values = if field_count == 0 {
            "true".to_string()
        } else {
            format!(
                "({}) is not distinct from ({})",
                self.shown(&nf).join(", "),
                self.shown(&held).join(", ")
            )
        };
        let field_updates: Vec<String> = field_names
            .iter()
            .map(|f| format!("{f} = excluded.{f}"))
            .collect();
        let upsert_action = if field_updates.is_empty() {
            "do nothing".to_string()
        } else {
            format!("do update set {}", field_updates.join(", "))
        };
        let prior_image = match image_columns {
            Some(columns) => {
                let pairs: Vec<String> = columns
                    .iter()
                    .map(|column| {
                        let value = if self.shape.group_cols.contains(column) {
                            format!("cur.{}", quote_ident(column))
                        } else if let Some(j) =
                            self.shape.fields.iter().position(|(n, _, _)| n == column)
                        {
                            format!("cur.__vf{j}")
                        } else {
                            "null".to_string()
                        };
                        format!("{}, ({value})::text", quote_literal(column))
                    })
                    .collect();
                format!(
                    "case when cur.__tc is not null then ({})::text end",
                    jsonb_build_object_sql(&pairs)
                )
            }
            None => "null::text".to_string(),
        };
        let held_rows = if bulk {
            let read: Vec<String> = (lookup_columns.iter().zip(&lookup_names))
                .map(|(c, n)| format!("{c} as {n}"))
                .collect();
            format!(
                "left join (select {}, {} from {} x) t on {}",
                read.join(", "),
                self.target_group_values(),
                self.target_ident,
                self.group_match("t", "nv")
            )
        } else {
            format!(
                "left join lateral {} as t({}) on true",
                self.group_lookup(
                    &self.target_ident,
                    Population::Target,
                    "nv",
                    &lookup_columns.join(", ")
                ),
                lookup_names.join(", ")
            )
        };
        let t_names: Vec<String> = lookup_names.iter().map(|n| format!("t.{n}")).collect();
        format!(
            "nv as (select up.*, {nf_all} from up cross join {new_fields}), \
             cur as ( \
                 select nv.*, {t_names}, \
                        (nv.__nn > 0) is distinct from (t.__tc is not null) \
                            or (nv.__nn > 0 and not ({same_values})) as __changed \
                 from nv {held_rows} \
             ), \
             written as ( \
                 insert into {target} ({col_list}{field_list}) \
                 select {col_list}{nf_list} from cur where __changed and __nn > 0 \
                 order by {col_list} \
                 on conflict ({col_list}) {upsert_action} \
             ), \
             deleted as ( \
                 delete from {target} where ctid = any(array( \
                     select __tc from cur where __changed and __nn <= 0 and __tc is not null)) \
             ) \
             select {key}, cur.__changed, cur.__nn > 0, cur.__tc is not null, {prior_image}, \
                    {applied} \
             from cur",
            nf_all = if field_count == 0 {
                "true as __trellis_none".to_string()
            } else {
                (0..field_count)
                    .map(|j| format!("__nf.__nf{j}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            },
            t_names = t_names.join(", "),
            target = self.target_ident,
            field_list = field_names
                .iter()
                .map(|f| format!(", {f}"))
                .collect::<String>(),
            nf_list = (0..field_count)
                .map(|j| format!(", __nf{j}"))
                .collect::<String>(),
            key = ddl::pk_key_sql_expr(&self.identity, Some("cur")),
            applied = applied.join(", "),
        )
    }

    /// A JOIN build's visible compare for `T` ([`compare_join_build_groups`]),
    /// over every group of the staging table (the product's groups and
    /// [`Self::target_groups_sql`]'s zero rows), already locked and with the
    /// staged deltas added to the hidden partials
    /// ([`Self::upsert_hidden_build_sql`]): each group's visible
    /// row, computed from the partials it now holds, is compared with the row
    /// the target holds ([`Self::held_tail_sql`]). That repairs a visible row
    /// that disagrees with the partials, and removes one whose group has no
    /// partial left, which a delta alone never reaches. A build reads every
    /// group, so it reads `T` by a hash join on [`Self::group_match`], and
    /// the target too where `bulk_target` (see
    /// [`target_holds_hidden_group_types`]).
    pub(super) fn compare_held_sql(
        &self,
        image_columns: Option<&[String]>,
        bulk_target: bool,
    ) -> String {
        let cols = quoted(&self.shape.group_cols);
        let col_list = cols.join(", ");
        let up_groups: Vec<String> = cols.iter().map(|c| format!("rg.{c}")).collect();
        let up_values =
            (self.shape).each_partial(|p| format!("x.{} as {}", p.hidden(), p.name("__n")));
        format!(
            "with rg as (select distinct {col_list} from {staged}), \
             up as ( \
                 select {up_groups}, {up_values} from rg \
                 join {hidden} x on {matched} \
             ), \
             {tail}",
            staged = self.staged,
            up_groups = up_groups.join(", "),
            up_values = up_values.join(", "),
            hidden = self.hidden_ident,
            matched = self.group_match("x", "rg"),
            tail = self.held_tail_sql(image_columns, bulk_target),
        )
    }

    /// A JOIN build's enumeration of `T`'s groups (ADR-0002's R8, one level
    /// up): a zero row in `T`'s staging table for every group the visible
    /// target holds and every group `T`'s hidden table holds, so the upsert
    /// of [`Self::upsert_hidden_build_sql`] locks them with the product's
    /// groups, and the
    /// compare reaches a visible row whose group has no source row left. A
    /// zero row changes no partial.
    fn target_groups_sql(&self) -> String {
        let cols = quoted(&self.shape.group_cols).join(", ");
        let mut insert = vec!["__txid".to_string(), "__lsn".to_string()];
        insert.extend(self.shape.each_partial(|p| p.name("__")));
        let mut zeros = vec![
            "pg_current_xact_id()".to_string(),
            "'0/0'::pg_lsn".to_string(),
        ];
        zeros.extend(self.shape.each_partial(|p| p.zero().to_string()));
        format!(
            "insert into {staged} ({cols}, {insert}) \
             select {cols}, {zeros} from ( \
                 select {cols} from {hidden} union select {target_cols} from {target} \
             ) as g",
            staged = self.staged,
            insert = insert.join(", "),
            zeros = zeros.join(", "),
            hidden = self.hidden_ident,
            target_cols = self.target_group_values(),
            target = self.target_ident,
        )
    }

    /// The end of [`Self::apply_sql`] and [`Self::recompute_sql`], after
    /// their `up` CTE, which returns each written group's columns, and per
    /// partial its change (`__dn`, `__dc<i>`, `__ds<i>`) and its new value
    /// (`__nn`, `__nc<i>`, `__ns<i>`): writes the visible row when a visible
    /// value changed (an upsert while `__n > 0`, a delete when it falls to
    /// 0), and returns per group its key, whether its visible row changed,
    /// whether it is visible now and was before, its prior visible image,
    /// and its change per partial.
    fn visible_tail_sql(&self, image_columns: Option<&[String]>) -> String {
        let cols = quoted(&self.shape.group_cols);
        let col_list = cols.join(", ");
        // An extreme has no change to subtract: `up` carries its prior
        // value (`__o…`) beside its new one (`__n…`).
        let new_fields = self.fields_lateral("__nf", &|p| p.name("up.__n"), &|x| x.named("up.__n"));
        // The prior image's partials are the new ones less the change. A
        // map no staged side changed ([`StagedParts::free`]) is the new one.
        let staged_parts = self.staged_parts.get();
        let prior = |p: Partial| match p {
            _ if self.map_free(&staged_parts, p) => p.name("up.__n"),
            Partial::Sum(..) => p.sub(&p.name("up.__n"), &p.name("up.__d")),
            Partial::Rows | Partial::Count(_) => {
                format!("({})", p.sub(&p.name("up.__n"), &p.name("up.__d")))
            }
        };
        let prior_fields = self.fields_lateral("__pf", &prior, &|x| x.named("up.__o"));
        let field_count = self.shape.fields.len();
        let nf: Vec<String> = (0..field_count).map(|j| format!("__nf.__nf{j}")).collect();
        let pf: Vec<String> = (0..field_count).map(|j| format!("__pf.__pf{j}")).collect();
        let field_names: Vec<String> = self
            .shape
            .fields
            .iter()
            .map(|(name, _, _)| quote_ident(name))
            .collect();
        let vis_new: Vec<String> = (0..field_count).map(|j| format!("__nf{j}")).collect();
        let field_updates: Vec<String> = field_names
            .iter()
            .map(|f| format!("{f} = excluded.{f}"))
            .collect();
        let upsert_action = if field_updates.is_empty() {
            "do nothing".to_string()
        } else {
            format!("do update set {}", field_updates.join(", "))
        };
        // The prior visible row's image, for the seam, from the partials
        // before this statement's change.
        let prior_image = match image_columns {
            Some(columns) => {
                let pairs: Vec<String> = columns
                    .iter()
                    .map(|column| {
                        let value = if self.shape.group_cols.contains(column) {
                            format!("vis.{}", quote_ident(column))
                        } else if let Some(j) =
                            self.shape.fields.iter().position(|(n, _, _)| n == column)
                        {
                            format!("vis.__pf{j}")
                        } else {
                            "null".to_string()
                        };
                        format!("{}, ({value})::text", quote_literal(column))
                    })
                    .collect();
                format!(
                    "case when vis.__nn - vis.__dn > 0 then ({})::text end",
                    jsonb_build_object_sql(&pairs)
                )
            }
            None => "null::text".to_string(),
        };
        let mut applied = self.shape.returned(|p| format!("vis.{}", p.name("__d")));
        // Whether the group's extremes are to be probed (Rx4).
        if !self.shape.extremes().is_empty() {
            applied.push("vis.__probe".to_string());
        }
        format!(
            "vis as ( \
                 select up.*, {nf_pf}, \
                        (up.__nn > 0, {nf_cols}) is distinct from \
                            (up.__nn - up.__dn > 0, {pf_cols}) as __changed \
                 from up cross join {new_fields} cross join {prior_fields} \
             ), \
             written as ( \
                 insert into {target} ({col_list}{field_list}) \
                 select {col_list}{vis_new} from vis where __changed and __nn > 0 \
                 order by {col_list} \
                 on conflict ({col_list}) {upsert_action} \
             ), \
             deleted as ( \
                 delete from {target} where ctid = any(array( \
                     select h.__c from vis cross join lateral {lookup_target} as h(__c) \
                     where vis.__changed and vis.__nn <= 0 and vis.__nn - vis.__dn > 0)) \
             ) \
             select {key}, vis.__changed, vis.__nn > 0, vis.__nn - vis.__dn > 0, {prior_image}, \
                    {applied} \
             from vis",
            nf_pf = if field_count == 0 {
                "true as __trellis_none".to_string()
            } else {
                nf.iter().chain(&pf).cloned().collect::<Vec<_>>().join(", ")
            },
            nf_cols = if nf.is_empty() {
                "true".to_string()
            } else {
                self.shown(&nf).join(", ")
            },
            pf_cols = if pf.is_empty() {
                "true".to_string()
            } else {
                self.shown(&pf).join(", ")
            },
            target = self.target_ident,
            field_list = field_names
                .iter()
                .map(|f| format!(", {f}"))
                .collect::<String>(),
            vis_new = vis_new.iter().map(|f| format!(", {f}")).collect::<String>(),
            lookup_target =
                self.group_lookup(&self.target_ident, Population::Target, "vis", "x.ctid"),
            key = ddl::pk_key_sql_expr(&self.identity, Some("vis")),
            applied = applied.join(", "),
        )
    }
}

/// The settings [`apply_locked_groups`]'s statement runs under, and their
/// reset for the rest of the page's transaction. An error leaves them on,
/// but it also aborts the transaction, where a `set local` ends.
const PLAN_SETTINGS: &str = "set local enable_nestloop = off; set local enable_seqscan = off";
const PLAN_RESET: &str =
    "set local enable_nestloop to default; set local enable_seqscan to default";

/// A `JOIN` build's settings for its statements over every cell
/// ([`write_join_build_cells`], `super::join`'s product, the compare of
/// [`compare_join_build_groups`]): they join cell sets
/// on [`GroupTargetPlan::group_match`]'s arrays, which a merge join must sort,
/// and sorting arrays costs several times hashing them.
pub(super) const BULK_PLAN_SETTINGS: &str = "set local enable_mergejoin = off";
pub(super) const BULK_PLAN_RESET: &str = "set local enable_mergejoin to default";

/// [`rebuild`]'s settings for its replace ([`GroupTargetPlan::rebuild_sql`]):
/// past `work_mem`, a hash join of the hidden rows to `r` spills into batches
/// and hands the update its rows batch by batch, scattered over the table.
const REBUILD_PLAN_SETTINGS: &str = "set local enable_hashjoin = off";
const REBUILD_PLAN_RESET: &str = "set local enable_hashjoin to default";

/// The most `GROUP BY` columns a group lookup writes one index probe per
/// pattern of `NULL`s for (`GroupTargetPlan::group_lookup`): 15 probes at 4.
const MAX_NULL_PATTERN_COLUMNS: usize = 4;

/// What one page applied to one group ([`apply_locked_groups`]): the
/// group's identity key text (`ddl::pk_key_sql_expr`), and the deltas it
/// added to `__n`, to each argument's count and, for a summed argument, to
/// its sum (as text), in argument order; and whether its extremes are to
/// be probed (Rx4; always false for a definition with no `MIN`/`MAX`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AppliedGroup {
    pub key: String,
    pub n: i64,
    pub counts: Vec<i64>,
    pub sums: Vec<Option<String>>,
    pub probe: bool,
}

/// Step 1 of a page on a group-basis target ([`apply_group_target`]):
/// locks, in one sorted statement, every group a side of the page names and
/// every group its image-less changes name, creating the hidden rows of
/// those that have none.
pub(crate) async fn lock_groups(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
) -> Result<(), ApplyError> {
    stage_sides(txn, plan).await?;
    name_groups(txn, plan, &[], &plan.recompute_keys).await?;
    // Planted bug: the page probes every group it stages before its lock
    // statement, and not after its apply. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    if planted_probe_before_lock(plan) {
        let cols = quoted(&plan.shape.group_cols).join(", ");
        txn.execute(
            &format!(
                "insert into {} ({cols}) select distinct {cols} from {}",
                plan.probed, plan.staged
            ),
            &[],
        )
        .await?;
        probe_locked_groups(txn, plan, &mut TargetMutations::new()).await?;
    }
    // Test-only pause point: the page's sides are staged, and none of its
    // groups is locked. See `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    if matches!(plan.writer, Writer::Aggregate) {
        super::interleave::pause_at(
            txn,
            super::interleave::PausePoint::BeforeGroupLock,
            &plan.target,
        )
        .await?;
    }
    // Planted bug: lock none of the groups that exist. See
    // `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    if crate::plant::fires(
        crate::plant::Plant::GbSkipGroupLock,
        matches!(plan.writer, Writer::Aggregate),
    ) {
        txn.execute(&plan.planted_insert_missing_sql(), &[]).await?;
        return Ok(());
    }
    txn.execute(&plan.lock_sql(), &[]).await?;
    Ok(())
}

/// Whether planted bug `gbx_probe_before_lock` (`crate::plant`) fires on
/// `plan`'s page: an aggregate's with extremes.
#[cfg(any(test, feature = "test-util"))]
fn planted_probe_before_lock(plan: &GroupTargetPlan) -> bool {
    crate::plant::fires(
        crate::plant::Plant::GbxProbeBeforeLock,
        matches!(plan.writer, Writer::Aggregate) && !plan.shape.extremes().is_empty(),
    )
}

/// Step 0 of a page on a group-basis target: sums the page's sides per
/// (group, transaction, statement) into the session's staging table, before
/// any group is locked. Parsing and evaluating the images is most of a
/// page's work, and none of it reads a basis, so it stays out of the time
/// the page holds its groups.
pub(super) async fn stage_sides(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
) -> Result<(), ApplyError> {
    txn.batch_execute(&plan.working_ddl()).await?;
    let record = plan.image_columns(txn).await?;
    let row = txn
        .query_one(&plan.stage_sql(&record), &[&plan.sides])
        .await?;
    let bad: i64 = row.get(0);
    let flags: Vec<bool> = row.get::<_, Option<Vec<bool>>>(1).unwrap_or_default();
    plan.staged_parts
        .set(Some(StagedParts::from_flags(plan.staged_flags(), flags)));
    if bad > 0 {
        return Err(plan.unsupported(
            "a ring row without the images its change needs (an image-less delete or \
             update); the group basis applies captured images only",
        ));
    }
    Ok(())
}

/// Adds to the groups `plan` recomputes ([`GroupTargetPlan::recomputed`])
/// the group of each of `images` (source-row images, or objects of the
/// group columns alone) and the group of the current source row of each of
/// `keys`. Reads the source before any group is locked: which groups to
/// recompute is decided here, and each is counted only by the recompute's
/// own statement, after its lock.
pub(super) async fn name_groups(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
    images: &[String],
    keys: &[String],
) -> Result<(), ApplyError> {
    if images.is_empty() && keys.is_empty() {
        return Ok(());
    }
    let mut parts: Vec<Vec<Option<String>>> =
        vec![Vec::with_capacity(keys.len()); plan.source_pk.len()];
    for key in keys {
        let split = ddl::split_pk_key(&plan.source_pk, &plan.source_row, key)?;
        for (column, part) in parts.iter_mut().zip(split) {
            column.push(part.map(|p| p.into_owned()));
        }
    }
    let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![&images];
    for column in &parts {
        params.push(column);
    }
    let record = plan.image_columns(txn).await?;
    txn.execute(&plan.name_groups_sql(&record), &params).await?;
    Ok(())
}

/// Step 3 of a page on a group-basis target ([`apply_group_target`]):
/// applies the page's sides to the groups [`lock_groups`] locked, in a
/// later statement, and writes their visible rows. Each changed visible row is
/// recorded into `mutations`. Returns what it applied per group, and how
/// many visible rows it wrote and deleted.
pub(crate) async fn apply_locked_groups(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
    mutations: &mut TargetMutations,
) -> Result<(Vec<AppliedGroup>, usize, usize), ApplyError> {
    // Planted bug: count the pages whose basis test the plant
    // changes. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    if crate::plant::visit(crate::plant::Plant::GbLsnNotVisibility) {
        let sql = plan.planted_in_flight_sql();
        let row = match &plan.floor_key {
            Some(key) => txn.query_one(&sql, &[key]).await?,
            None => txn.query_one(&sql, &[]).await?,
        };
        crate::plant::fires(
            crate::plant::Plant::GbLsnNotVisibility,
            row.get::<_, i64>(0) > 0,
        );
    }
    if let Writer::JoinPartials { .. } = plan.writer {
        let sql = plan.apply_sql(None);
        txn.batch_execute(PLAN_SETTINGS).await?;
        match &plan.floor_key {
            Some(key) => txn.query_one(&sql, &[key]).await?,
            None => txn.query_one(&sql, &[]).await?,
        };
        txn.batch_execute(PLAN_RESET).await?;
        return Ok((Vec::new(), 0, 0));
    }
    let image_columns = mutations.image_columns(txn, &plan.target).await?;
    let sql = plan.apply_sql(image_columns.as_deref());
    // One index lookup per group (`b`), not per (group, transaction): a
    // page of 500 transactions over 4,000 groups has up to 100k of those.
    // Every other join is between the page's own CTEs, whose sizes the
    // planner can't see (`unnest` of a parameter): as a nested loop it is
    // quadratic in the page, so it's planned without one. A lateral lookup
    // is a nested loop whatever the setting. Without one, the hidden rows'
    // update can't probe each row by its `ctid` from the join, so it fetches
    // them by a TID scan over the array of the page's `ctid`s instead: as a
    // join on `ctid` alone it hashed a sequential scan of the whole hidden
    // table, every group the definition has, while the page held its groups'
    // locks (twice the statement's time at 1M groups and 4,000 a page).
    // Sequential scans are off too: the statement reads the hidden table and
    // the target only by `ctid` or by their group identity index, and a
    // table whose statistics say it is small (a new definition's, before
    // `analyze` reaches it) would otherwise be scanned whole as it grows.
    // The staging table has no index, so its scans stay sequential.
    txn.batch_execute(PLAN_SETTINGS).await?;
    let rows = match &plan.floor_key {
        Some(key) => txn.query(&sql, &[key]).await?,
        None => txn.query(&sql, &[]).await?,
    };
    txn.batch_execute(PLAN_RESET).await?;
    if let Some(sentinel) = rows
        .iter()
        .find(|row| row.get::<_, Option<bool>>(1).is_none())
    {
        return Err(plan.lock_gap(sentinel.get(5)));
    }
    Ok(written_groups(plan, rows, mutations))
}

/// Pins the settings a recorded constraint text's meaning depends on
/// (`crate::capture::partitions::pinned_settings`) for the rest of the
/// transaction, or until [`restore_settings`], and returns what to restore.
/// Only a routed enumeration runs under them, and it waits for a lock as the
/// session does: under its `lock_timeout` cap, which a `set local ... to
/// default` would drop.
pub(super) async fn pin_settings(txn: &Transaction<'_>) -> Result<[String; 4], ApplyError> {
    let row = txn
        .query_one(
            "select current_setting('search_path'), current_setting('lock_timeout'), \
                    current_setting('datestyle'), current_setting('timezone')",
            &[],
        )
        .await?;
    let saved: [String; 4] = [row.get(0), row.get(1), row.get(2), row.get(3)];
    txn.batch_execute(&crate::capture::partitions::pinned_settings())
        .await?;
    txn.execute("select set_config('lock_timeout', $1, true)", &[&saved[1]])
        .await?;
    Ok(saved)
}

/// Undoes [`pin_settings`].
pub(super) async fn restore_settings(
    txn: &Transaction<'_>,
    saved: &[String; 4],
) -> Result<(), ApplyError> {
    txn.execute(
        "select set_config('search_path', $1, true), set_config('lock_timeout', $2, true), \
                set_config('datestyle', $3, true), set_config('timezone', $4, true)",
        &[&saved[0], &saved[1], &saved[2], &saved[3]],
    )
    .await?;
    Ok(())
}

/// Whether a leaf's write-once first statement may run under
/// [`set_leaf_settings`]: the session's `DateStyle` and `TimeZone` are the
/// pinned values, its `search_path` is `catalog_schema` alone (as
/// `crate::pool` sets it), and none of the objects that argument excludes
/// exists: an operator in `catalog_schema`, a function there named like one
/// in `pg_catalog`, or a relation or type in this session's temporary
/// schema named like one in `pg_catalog`. Otherwise the leaf takes the
/// rebuild's three statements.
async fn leaf_settings_agree(
    txn: &Transaction<'_>,
    catalog_schema: &str,
) -> Result<bool, ApplyError> {
    use crate::capture::partitions::{PINNED_DATESTYLE, PINNED_TIMEZONE};
    Ok(txn
        .query_one(
            "select current_setting('datestyle') = $1 \
                and current_setting('timezone') = $2 \
                and current_setting('search_path') = pg_catalog.quote_ident($3) \
                and not exists (select from pg_catalog.pg_operator o \
                                join pg_catalog.pg_namespace n on n.oid = o.oprnamespace \
                                where n.nspname = $3) \
                and not exists (select from pg_catalog.pg_proc p \
                                join pg_catalog.pg_namespace n on n.oid = p.pronamespace \
                                where n.nspname = $3 \
                                  and exists (select from pg_catalog.pg_proc c \
                                              where c.proname = p.proname \
                                                and c.pronamespace = \
                                                    'pg_catalog'::pg_catalog.regnamespace)) \
                and not exists (select from pg_catalog.pg_class t \
                                where t.relnamespace = pg_catalog.pg_my_temp_schema() \
                                  and exists (select from pg_catalog.pg_class c \
                                              where c.relname = t.relname \
                                                and c.relnamespace = \
                                                    'pg_catalog'::pg_catalog.regnamespace)) \
                and not exists (select from pg_catalog.pg_type t \
                                where t.typnamespace = pg_catalog.pg_my_temp_schema() \
                                  and exists (select from pg_catalog.pg_type c \
                                              where c.typname = t.typname \
                                                and c.typnamespace = \
                                                    'pg_catalog'::pg_catalog.regnamespace))",
            &[&PINNED_DATESTYLE, &PINNED_TIMEZONE, &catalog_schema],
        )
        .await?
        .get(0))
}

/// Sets a leaf's write-once first statement's settings ([`pin_settings`],
/// then `search_path` =
/// [`crate::capture::partitions::pinned_then_session_path`] of the
/// session's path) and returns what [`restore_settings`] restores. The
/// caller has checked [`leaf_settings_agree`].
///
/// The statement routes (the leaf's route predicates, over a text recorded
/// under the pinned settings) and reads (the leaf's `GROUP BY`, Trellis's
/// tables, the writes) under one set of settings. Under these, every name
/// in the routing resolves as under the pinned settings, and every name in
/// the reading as under the session's:
///
/// - **Settings.** `DateStyle` and `TimeZone` are equal in all three. Every
///   other setting is the session's in all three (the pinned `lock_timeout`
///   is put back).
/// - **Paths.** Pinned `P = pg_catalog, pg_temp`, session `S = "<schema>"`,
///   these `C = pg_catalog, pg_temp, "<schema>"`. Postgres searches an
///   unlisted `pg_catalog` first, an unlisted `pg_temp` first for relations
///   and types, and `pg_temp` never for other objects. So relations and
///   types search `P: catalog, temp`, `S: temp, catalog, schema`,
///   `C: catalog, temp, schema`; functions, operators, collations and the
///   rest `P: catalog`, and `S` and `C: catalog, schema`.
/// - **Relations, types, collations** resolve to the first match. `P` is a
///   prefix of `C`, so whatever `P` resolves, `C` resolves alike. `C` and
///   `S` differ only in the order of `pg_temp` and `pg_catalog`, which
///   matters only for a name both hold, and none does (checked).
/// - **Functions and operators** resolve by overload resolution over every
///   listed schema's candidates, where a later schema's better match wins.
///   `C` and `S` list the same schemas. `C` adds `"<schema>"`'s candidates
///   to `P`'s, and `"<schema>"` has no operator and no function named like
///   one in `pg_catalog`, where `P` finds all of its (checked).
/// - **Casts, column defaults, partition bounds and domain checks** are
///   stored by oid and resolve no name.
/// - **The recorded text** is deparsed under `P`
///   (`crate::capture::partitions`), which qualifies each object `P` would
///   not find, and a qualified name doesn't use the path.
///
/// One difference remains: a name `P` doesn't resolve can resolve under `C`
/// to an object of `"<schema>"`. The text names none. Only user code that
/// the routing runs and that resolves names at run time with no path of its
/// own (a SQL function in a user operator class or domain check) could, by
/// naming Trellis's catalog by bare name, and under `P` that raises. That
/// is user code reading Trellis's internals, which `P` already lets reach
/// Trellis's temporary tables the same way.
///
/// The values are `set_config(…, true)`, as `SET LOCAL`: put back after the
/// statement, or dropped with the transaction if the statement fails, since
/// the leaf's transaction takes no savepoint around it.
async fn set_leaf_settings(txn: &Transaction<'_>) -> Result<[String; 4], ApplyError> {
    let saved = pin_settings(txn).await?;
    txn.execute(
        "select pg_catalog.set_config('search_path', $1, true)",
        &[&crate::capture::partitions::pinned_then_session_path(
            &saved[0],
        )],
    )
    .await?;
    Ok(saved)
}

/// A JOIN build's enumeration of one side's cells (`super::join::build`,
/// ADR-0002's R8): every cell the side's hidden table holds, every cell of
/// its table's rows, and the cell of every image of the ring's changes
/// to the table ([`GroupTargetPlan::rebuild_groups_select`]), into `cells`
/// (a session temp table, quoted and `pg_temp.`-qualified, dropped at
/// commit), which becomes the plan's [`GroupTargetPlan::recomputed`]. A
/// `create … as select`, so the read of the table runs in parallel where
/// Postgres can. With a `scope` (one leaf of a partitioned side, or its
/// remainder) only the cells the scope routes to the structure.
/// Reads without a lock.
pub(super) async fn enumerate_cells(
    txn: &Transaction<'_>,
    plan: &mut GroupTargetPlan,
    scope: Option<&RebuildScope>,
    cells: &str,
) -> Result<(), ApplyError> {
    let record = plan.image_columns(txn).await?;
    let saved = match scope {
        Some(_) => Some(pin_settings(txn).await?),
        None => None,
    };
    txn.batch_execute(&format!(
        "create temp table {} on commit drop as {}",
        cells.trim_start_matches("pg_temp."),
        plan.rebuild_groups_select(
            scope,
            &crate::pool::quote_literal(&plan.source),
            true,
            &record
        )
    ))
    .await?;
    if let Some(saved) = saved {
        restore_settings(txn, &saved).await?;
    }
    plan.recomputed = cells.to_string();
    analyze(txn, &[cells]).await
}

/// A JOIN build's enumeration of `T`'s groups: one zero row per group of the
/// visible target and of `T`'s hidden table, into `T`'s staging table
/// ([`GroupTargetPlan::target_groups_sql`]).
pub(super) async fn enumerate_target_groups(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
) -> Result<(), ApplyError> {
    txn.execute(&plan.target_groups_sql(), &[]).await?;
    Ok(())
}

/// `T`'s lock and write in a JOIN build: one sorted upsert of every staged
/// group's sums into the hidden partials
/// ([`GroupTargetPlan::upsert_hidden_build_sql`]), which locks the rows it
/// writes. A page locks first and writes after, and checks the two agree
/// ([`GroupTargetPlan::lock_sql`], [`apply_locked_groups`]).
pub(super) async fn upsert_join_build_groups(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
) -> Result<(), ApplyError> {
    // A `JOIN` admits no `MIN`/`MAX` (`DeferredAggregate`), so `T` holds no
    // extremes or basis to weigh a staged change against: every one adds.
    debug_assert!(plan.shape.extremes().is_empty() && plan.floor_key.is_none());
    txn.execute(&plan.upsert_hidden_build_sql(), &[]).await?;
    Ok(())
}

/// Whether the target holds each group column at `T`'s type, which a hash
/// join of the two on [`GroupTargetPlan::group_match`] needs: array equality
/// coerces no element type. A resume creates `T` again at the source's live
/// types, and re-types no target column whose source moved within the string
/// family (`varchar` to `text`, `defs::copies`), so the two can differ. The
/// compare then reads the target by a lookup per group, which coerces.
async fn target_holds_hidden_group_types(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
) -> Result<bool, tokio_postgres::Error> {
    let row = txn
        .query_one(
            "select not exists ( \
                 select from pg_catalog.pg_attribute h \
                 join pg_catalog.pg_attribute t on t.attname = h.attname \
                 where h.attrelid = pg_catalog.to_regclass($1) \
                   and t.attrelid = pg_catalog.to_regclass($2) \
                   and h.attname::text = any($3) and h.atttypid <> t.atttypid)",
            &[
                &plan.hidden_ident,
                &plan.target_ident,
                &plan.shape.group_cols,
            ],
        )
        .await?;
    Ok(row.get(0))
}

/// A JOIN build's visible write of `T`, after [`upsert_join_build_groups`]:
/// replaces every group's visible row by comparing what its partials give
/// with the row the target holds ([`GroupTargetPlan::compare_held_sql`]).
/// Each changed visible row is recorded into `mutations`, with the held row
/// as its prior image. Returns the rows it wrote and deleted.
pub(super) async fn compare_join_build_groups(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
    mutations: &mut TargetMutations,
) -> Result<(usize, usize), ApplyError> {
    let image_columns = mutations.image_columns(txn, &plan.target).await?;
    let bulk_target = target_holds_hidden_group_types(txn, plan).await?;
    txn.batch_execute(BULK_PLAN_SETTINGS).await?;
    let rows = txn
        .query(
            &plan.compare_held_sql(image_columns.as_deref(), bulk_target),
            &[],
        )
        .await?;
    txn.batch_execute(BULK_PLAN_RESET).await?;
    let (_, written, deleted) = written_groups(plan, rows, mutations);
    Ok((written, deleted))
}

/// The recompute of the groups in [`GroupTargetPlan::recomputed`], which
/// the caller has locked (R1: [`lock_groups`] for a page, [`recompute_groups`]
/// for a release): an absolute write of each group's partials from a
/// `GROUP BY` of its source rows, with the statement's snapshot as its
/// basis (see [`GroupTargetPlan::recompute_sql`]). Each changed visible row
/// is recorded into `mutations`. Returns how many visible rows it wrote and
/// deleted. A page's own sides, applied before it in the same transaction,
/// are counted again here and overwritten: their transactions are committed,
/// so the recompute's snapshot sees them, and its basis refuses them from
/// then on.
///
/// A group-basis definition has no build chunks (its build is one
/// absolute write), so the recompute counts every source row of its groups.
pub(crate) async fn recompute_locked_groups(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
    mutations: &mut TargetMutations,
) -> Result<(usize, usize), ApplyError> {
    recompute_locked_groups_from(txn, plan, None, mutations).await
}

/// [`recompute_locked_groups`], reading the groups' rows from `node` when
/// it is given ([`GroupTargetPlan::recompute_sql`]).
pub(super) async fn recompute_locked_groups_from(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
    node: Option<&str>,
    mutations: &mut TargetMutations,
) -> Result<(usize, usize), ApplyError> {
    // A `JOIN` side writes no visible row: it adds each cell's change to
    // its deltas table, as its apply does.
    if let Writer::JoinPartials { .. } = plan.writer {
        txn.query_one(&plan.recompute_sql(None, node), &[]).await?;
        return Ok((0, 0));
    }
    let image_columns = mutations.image_columns(txn, &plan.target).await?;
    let rows = txn
        .query(&plan.recompute_sql(image_columns.as_deref(), node), &[])
        .await?;
    let (_, written, deleted) = written_groups(plan, rows, mutations);
    Ok((written, deleted))
}

/// The probe of the extremes of the groups in [`GroupTargetPlan::probed`]
/// (Rx5), which the page's lock statement locked and its apply named: one
/// statement takes the snapshot, re-reads each group's extremes from the
/// source with an index probe, and writes them with the snapshot as the
/// extremes' basis ([`GroupTargetPlan::probe_sql`]). A probe read before
/// the lock could miss a change another page applied in between. It reads
/// the source, so it takes the source's `ACCESS SHARE` lock, under the
/// session's `lock_timeout` (I7): a timeout rolls the page back, and the drain retries
/// it. Each changed visible row is recorded into `mutations`. Returns how
/// many visible rows it wrote and deleted.
pub(crate) async fn probe_locked_groups(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
    mutations: &mut TargetMutations,
) -> Result<(usize, usize), ApplyError> {
    let image_columns = mutations.image_columns(txn, &plan.target).await?;
    let rows = txn
        .query(&plan.probe_sql(image_columns.as_deref()), &[])
        .await?;
    let (_, written, deleted) = written_groups(plan, rows, mutations);
    Ok((written, deleted))
}

/// A `JOIN` build's write of one side's cells, `plan` a
/// [`Writer::JoinPartials`] (`super::join::build`): the snapshot statement,
/// one `GROUP BY` of `node` into `grouped` ([`GroupTargetPlan::join_group_sql`]),
/// then every cell of [`GroupTargetPlan::recomputed`] matched to its hidden
/// row and to `grouped` into `cells`, and written once from there
/// ([`GroupTargetPlan::join_build_sql`]). The caller holds `J` on every key
/// the cells name and has locked the cells with a `NULL` key part, so the
/// snapshot follows every lock statement.
pub(super) async fn write_join_build_cells(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
    node: &str,
    grouped: &str,
    cells: &str,
) -> Result<(), ApplyError> {
    let Writer::JoinPartials { deltas } = &plan.writer else {
        return Err(plan.unsupported("a JOIN build's cell write on a structure with no cells"));
    };
    // Strictly where a sum declares its scale, then, should a group hold a
    // value at another, the general way ([`GroupTargetPlan::fresh_select`]).
    let general = plan.join_group_sql(node, grouped, false);
    if plan
        .shape
        .args
        .iter()
        .any(|a| a.scale.is_some() && a.parts() == NUMERIC_PARTS)
    {
        strictly_or_generally(txn, &plan.join_group_sql(node, grouped, true), &general).await?;
    } else {
        txn.batch_execute(&general).await?;
    }
    analyze(txn, &[grouped]).await?;
    let [fill, write] = plan.join_build_sql(grouped, cells, deltas);
    txn.batch_execute(BULK_PLAN_SETTINGS).await?;
    // The write updates each held cell by the `ctid` the match read. A
    // cell the zero-cell collection deletes in between leaves a dead row
    // there, and once no snapshot needs that row a vacuum or a prune may
    // free its line pointer for another key's cell, which the update would
    // then overwrite. The cursor's snapshot, taken before the match and
    // kept until the write is done, keeps every row the match saw from
    // being removed, as one statement's snapshot did.
    txn.batch_execute(&format!(
        "declare {MATCH_HOLD} no scroll cursor for select; {fill}"
    ))
    .await?;
    analyze(txn, &[cells]).await?;
    // Test-only pause point between the match and the write, holding no
    // snapshot of its own, as production holds none but the cursor's
    // between the two statements. See `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_between_transactions(
        txn,
        super::interleave::PausePoint::AfterJoinCellMatch,
        &plan.target,
    )
    .await?;
    txn.batch_execute(CELL_WRITE_SETTINGS).await?;
    txn.query_one(&write, &[]).await?;
    txn.batch_execute(&format!(
        "close {MATCH_HOLD}; {CELL_WRITE_RESET}; {BULK_PLAN_RESET}"
    ))
    .await?;
    Ok(())
}

/// The settings [`write_join_build_cells`]'s write runs under. Its joins
/// are all on `ctid`, none on [`BULK_PLAN_SETTINGS`]'s arrays, so a merge
/// join is allowed again; a hash join is not. With none, the update is a
/// nested loop over `cells`, which its fill stored in `ctid` order, with a
/// TID scan of the hidden table inside, or a merge join on `ctid`: either
/// way it rewrites the held cells in the order they are stored (ADR-0028,
/// W2). A hash join hands them over in `cells`' order, or batch by batch
/// past `work_mem`, scattered over the table. The insert's anti-join
/// against the update's rows is then a merge join, sorting `ctid`s.
pub(super) const CELL_WRITE_SETTINGS: &str =
    "set local enable_hashjoin = off; set local enable_mergejoin to default";
pub(super) const CELL_WRITE_RESET: &str = "set local enable_hashjoin to default";

/// The cursor [`write_join_build_cells`] holds open from before its match
/// statement until its write is done, for its snapshot alone.
const MATCH_HOLD: &str = "trellis_join_match_hold";

/// Refreshes the planner's statistics of `tables` (session temp tables,
/// quoted and qualified) after a bulk statement filled them. Postgres never
/// analyzes a temp table on its own, so without this a build's statements
/// are planned for a few hundred rows where there are millions: nested
/// loops and sorts where a hash join is right.
pub(super) async fn analyze(txn: &Transaction<'_>, tables: &[&str]) -> Result<(), ApplyError> {
    if tables.is_empty() {
        return Ok(());
    }
    txn.batch_execute(&format!("analyze {}", tables.join(", ")))
        .await?;
    Ok(())
}

/// A release's recompute on a group-basis target: every
/// group the held key could owe (R8), each named by an object of its group
/// columns in `groups` (the held row's `agg_groups`: the groups of the old
/// and new images of every change skipped while the key was held, the
/// evicting change's among them), plus the group of the key's current row.
/// Locks them in one sorted statement (R1, R6), then recomputes them in
/// the next. The caller holds the version fence of the key's source, so no
/// page of it runs meanwhile. Returns how many visible rows it wrote and
/// deleted.
pub(crate) async fn recompute_groups(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
    groups: &[String],
    key: &str,
    mutations: &mut TargetMutations,
) -> Result<(usize, usize), ApplyError> {
    txn.batch_execute(&plan.working_ddl()).await?;
    name_groups(txn, plan, groups, &[key.to_string()]).await?;
    txn.execute(&plan.lock_sql(), &[]).await?;
    recompute_locked_groups(txn, plan, mutations).await
}

/// [`recompute_groups`] over `groups` alone, reading their rows from `node`
/// when it is given.
async fn recompute_named_groups(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
    groups: &[String],
    node: Option<&str>,
    mutations: &mut TargetMutations,
) -> Result<(usize, usize), ApplyError> {
    txn.batch_execute(&format!("{}; {}", plan.staged_ddl(), plan.recomputed_ddl()))
        .await?;
    name_groups(txn, plan, groups, &[]).await?;
    txn.execute(&plan.lock_sql(), &[]).await?;
    recompute_locked_groups_from(txn, plan, node, mutations).await
}

/// The plan of `definition`'s group-basis target, read in `txn`, if the
/// group basis takes it.
async fn plan_of(
    txn: &Transaction<'_>,
    catalog_schema: &str,
    definition: &crate::defs::model::Definition,
) -> Result<Option<GroupTargetPlan>, ApplyError> {
    let Some(shape) = route(&definition.def, &definition.source_columns) else {
        return Ok(None);
    };
    Ok(Some(
        GroupTargetPlan::read(txn, catalog_schema, definition, shape).await?,
    ))
}

/// A partition correction's recompute on a group-basis target
/// (`super::partition_correction`): every group of `groups` (objects of the
/// group columns: the groups that route to the node, `super::partition_correction`
/// enumerates them) locked in one sorted statement and recomputed in the
/// next from a `GROUP BY` of its source rows, with the statement's snapshot
/// as its basis, then the seam's rows for every visible row that changed. A
/// change the node's operation removed that is still in the ring has a
/// transaction the basis sees, so it is refused when its page applies.
/// The rows are read through the root, one index probe per group, or, when
/// `node` (quoted and qualified) is given, by one `GROUP BY` of that
/// partition ([`GroupTargetPlan::recompute_sql`]'s condition is the
/// caller's). Returns whether the definition is on the group basis and,
/// when it is, the visible rows written and deleted.
pub(crate) async fn recompute_routed(
    txn: &Transaction<'_>,
    catalog_schema: &str,
    definition: &crate::defs::model::Definition,
    groups: &[String],
    node: Option<&str>,
) -> Result<Option<(usize, usize)>, ApplyError> {
    let Some(plan) = plan_of(txn, catalog_schema, definition).await? else {
        return Ok(None);
    };
    let mut mutations = TargetMutations::new();
    let counts = recompute_named_groups(txn, &plan, groups, node, &mut mutations).await?;
    mutations.flush(txn).await?;
    Ok(Some(counts))
}

/// A release's work on `definition` ([`super::quarantine::release_key`]),
/// when the group basis takes it: [`recompute_groups`] over the held row's
/// `agg_groups` and `key`'s current row, then the seam's rows for every
/// visible row that changed. Returns whether the definition is on the group
/// basis; when it isn't, does nothing.
pub(crate) async fn release(
    txn: &Transaction<'_>,
    catalog_schema: &str,
    definition: &crate::defs::model::Definition,
    groups: &[String],
    key: &str,
) -> Result<bool, ApplyError> {
    let Some(plan) = plan_of(txn, catalog_schema, definition).await? else {
        return Ok(false);
    };
    let mut mutations = TargetMutations::new();
    recompute_groups(txn, &plan, groups, key, &mut mutations).await?;
    mutations.flush(txn).await?;
    Ok(true)
}

/// One structure of a partitioned source's rebuild: a leaf of the
/// recorded tree, or the remainder, the groups that route to no leaf. Every
/// group key holds every partition-key column (ADR-0017), so a group routes
/// to exactly one leaf and the structures cover disjoint sets of groups. The
/// predicates are SQL booleans over a row aliased `h` (a hidden row), `t` (a
/// visible row) or `s` (a source-row image), each true for the groups the
/// structure covers; they must run under the pinned settings
/// (`crate::capture::partitions::pinned_settings`).
#[derive(Debug, Clone)]
pub(crate) struct RebuildScope {
    pub hidden: String,
    pub target: String,
    pub images: String,
    /// The leaf (quoted and qualified), if the structure is one, whose own
    /// rows' groups the enumeration adds. The caller holds it `ACCESS SHARE`.
    pub node: Option<String>,
    /// Whether the replace reads the leaf by one `GROUP BY`: the caller has
    /// established that the tree is as recorded, so the leaf holds every row
    /// of every group the scope covers and no row of any other. When it
    /// isn't, the replace reads each group's rows through the root.
    pub read_node: bool,
}

/// An absolute write's snapshot, its basis, and the newest segment there is,
/// its stamp (R5), read in one statement.
const SNAPSHOT_AND_STAMP: &str = "select pg_catalog.pg_current_snapshot() as __snap, \
     coalesce((select max(seg_seq) from segments), 0) as __seg";

/// How an absolute write's `up` finds each group's hidden row: by `r`'s
/// `__hc`, which the recompute and the probe also give as an array of
/// `ctid`s. Each statement keeps the form it was measured with.
const BY_CTID: &str = "u.ctid = r.__hc";
const BY_CTID_ARRAY: &str = "u.ctid = any(array(select r.__hc from r)) and u.ctid = r.__hc";

/// Where a rebuild's replace reads the groups' rows from.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RebuildRead {
    /// One `GROUP BY` of the whole source.
    Source,
    /// One `GROUP BY` of a partition (quoted and qualified).
    Node(String),
    /// One index probe of the source per group.
    Probe,
    /// Planted bug `gb_build_snapshot_before_locks` (`crate::plant`): the
    /// `GROUP BY` of the whole source and its snapshot, read into this
    /// temporary table before the groups were locked
    /// ([`GroupTargetPlan::planted_early_read_sql`]).
    #[cfg(any(test, feature = "test-util"))]
    Early(String),
}

/// A build or rebuild of a group-basis target (ADR-0002, "An aggregate's
/// build is one absolute write per structure"), in the
/// caller's `READ COMMITTED` transaction, which
/// commits it: one absolute write of every group, in three statements. A
/// `fresh` build or resume of a plain aggregate takes [`write_once`]
/// instead over an unpartitioned source, and over a leaf of a tree as
/// recorded when [`leaf_settings_agree`] holds.
///
/// 1. **Enumerate** ([`GroupTargetPlan::rebuild_groups_sql`], R8): the
///    target's own groups, the source's, and those named by the images of
///    the ring's changes to the source.
/// 2. **Lock** them in key order, in a statement of their own (R6), creating
///    the hidden rows of those that have none.
/// 3. **Replace** ([`GroupTargetPlan::rebuild_sql`]): one statement takes the
///    snapshot, runs the source's `GROUP BY`, and replaces each locked
///    group's partials and visible row, with the snapshot as its basis and
///    the newest segment as its stamp (R5). A group with no source row goes
///    to zero, and its visible row is removed (R4).
///
/// Pages keep applying. One that touches a locked group waits for the
/// commit, then reads the new basis, which refuses each change the snapshot
/// saw and lets a later one apply as a delta. A group the enumeration
/// didn't see (its first change committed after it) isn't locked, so the
/// replace leaves it to its pages, which apply each of its changes once.
/// Readers see each group's old values until the commit, then the new ones.
///
/// With a `scope`, the write covers one structure of a partitioned source's
/// rebuild (a leaf, or the groups that route to no leaf): the enumeration
/// names only the groups that route to it, and the replace reads the leaf's
/// rows by one `GROUP BY` of it, or each group's through the root.
///
/// Each changed visible row is recorded into `mutations`. Returns how many
/// visible rows it wrote and deleted.
pub(crate) async fn rebuild(
    txn: &Transaction<'_>,
    catalog_schema: &str,
    plan: &GroupTargetPlan,
    scope: Option<&RebuildScope>,
    fresh: bool,
    mutations: &mut TargetMutations,
) -> Result<(usize, usize), ApplyError> {
    txn.batch_execute(&format!("{}; {}", plan.staged_ddl(), plan.recomputed_ddl()))
        .await?;
    if fresh && matches!(plan.writer, Writer::Aggregate) {
        match scope {
            None => return write_once(txn, plan, None, mutations).await,
            Some(
                leaf @ RebuildScope {
                    node: Some(_),
                    read_node: true,
                    ..
                },
            ) if leaf_settings_agree(txn, catalog_schema).await? => {
                return write_once(txn, plan, Some(leaf), mutations).await;
            }
            Some(_) => {}
        }
    }
    let session = if scope.is_some() {
        Some(pin_settings(txn).await?)
    } else {
        None
    };
    // Planted bug: read the source and take the basis before the
    // groups are locked. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let early = if crate::plant::fires(
        crate::plant::Plant::GbBuildSnapshotBeforeLocks,
        scope.is_none() && matches!(plan.writer, Writer::Aggregate),
    ) {
        let early = "pg_temp.trellis_planted_early_read".to_string();
        txn.batch_execute(&format!(
            "drop table if exists {early}; {}",
            plan.planted_early_read_sql(&early, &plan.source_row)
        ))
        .await?;
        Some(early)
    } else {
        None
    };
    let record = plan.image_columns(txn).await?;
    txn.execute(&plan.rebuild_groups_sql(scope, &record), &[&plan.source])
        .await?;
    if let Some(saved) = session {
        restore_settings(txn, &saved).await?;
    }
    // Test-only pause point: the groups are enumerated, and none is locked.
    // See `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        txn,
        super::interleave::PausePoint::AfterRebuildEnumerate,
        &plan.target,
    )
    .await?;
    txn.execute(&plan.lock_sql(), &[]).await?;
    // Test-only pause point: the groups are locked, and the replace's
    // snapshot is not yet taken. See `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        txn,
        super::interleave::PausePoint::AfterRebuildLock,
        &plan.target,
    )
    .await?;
    let image_columns = mutations.image_columns(txn, &plan.target).await?;
    let read = match scope {
        None => RebuildRead::Source,
        Some(RebuildScope {
            node: Some(node),
            read_node: true,
            ..
        }) => RebuildRead::Node(node.clone()),
        Some(_) => RebuildRead::Probe,
    };
    #[cfg(any(test, feature = "test-util"))]
    let read = early.map_or(read, RebuildRead::Early);
    txn.batch_execute(REBUILD_PLAN_SETTINGS).await?;
    let rows = txn
        .query(&plan.rebuild_sql(image_columns.as_deref(), &read), &[])
        .await?;
    txn.batch_execute(REBUILD_PLAN_RESET).await?;
    let (_, written, deleted) = written_groups(plan, rows, mutations);
    Ok((written, deleted))
}

/// The share of a write-once build's groups at or below which its second
/// statement reads the stragglers by one index probe of the source each,
/// rather than by one `GROUP BY` of the source ([`write_once`]). Over 1M
/// source rows with the source cached, the two reads broke even at about
/// 40% of the groups, at one and at ten rows per group, and the probes took
/// a fifth to a third of the `GROUP BY`'s time at 10%. The margin is for
/// probes that read the source from disk.
const STRAGGLER_PROBE_SHARE: f64 = 0.1;

/// [`rebuild`]'s write-once form: a fresh build or a resume of a plain
/// aggregate over an unpartitioned source, or over one `leaf` of a
/// partitioned source's tree as recorded, which writes each group once
/// (ADR-0002, ADR-0028 W1). The zero-group GC collects nothing of the
/// definition from the build's start to its commit
/// (`super::retire::collect_zero_groups`), so a group with no hidden row at
/// the insert's uniqueness check is one no page has applied to.
///
/// 1. One statement ([`GroupTargetPlan::write_once_sql`]) takes the
///    snapshot, reads the source's (the leaf's) groups and the enumeration
///    (routed to the leaf), inserts each group that has no hidden row with
///    its final values, and locks each that has one: a group a page made or
///    applied to since the build started, a **straggler**. A leaf's runs
///    under [`set_leaf_settings`].
/// 2. If there are stragglers, the rebuild's replace
///    ([`GroupTargetPlan::rebuild_sql`]) rewrites them from a snapshot of its
///    own, never the first: a page may have applied to one after it. It
///    runs under the session's settings, and reads them by an index probe
///    of the source (the root) each when they are at most
///    [`STRAGGLER_PROBE_SHARE`] of the groups and the source has an index on
///    the group columns (`crate::defs::source_index::has_index`), else by one
///    `GROUP BY` of the source (the leaf).
///
/// A leaf's transaction touches only the groups its scope routes to it.
async fn write_once(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
    leaf: Option<&RebuildScope>,
    mutations: &mut TargetMutations,
) -> Result<(usize, usize), ApplyError> {
    let node = leaf.and_then(|leaf| leaf.node.as_deref());
    // Planted bug: rewrite the stragglers from a snapshot taken before the
    // groups were locked. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let early = if crate::plant::armed() == Some(crate::plant::Plant::GbBuildSnapshotBeforeLocks) {
        let early = "pg_temp.trellis_planted_early_read".to_string();
        txn.batch_execute(&format!(
            "drop table if exists {early}; {}",
            plan.planted_early_read_sql(&early, node.unwrap_or(&plan.source_row))
        ))
        .await?;
        Some(early)
    } else {
        None
    };
    // Test-only pause point: before the first statement, which enumerates
    // and locks. See `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        txn,
        super::interleave::PausePoint::AfterRebuildEnumerate,
        &plan.target,
    )
    .await?;
    let image_columns = mutations.image_columns(txn, &plan.target).await?;
    let record = plan.image_columns(txn).await?;
    // Test-only pause point inside the first statement. See
    // `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    let pause = super::interleave::pause_in_statement(
        txn,
        super::interleave::PausePoint::InsideBuildWrite,
        &plan.target,
    )
    .await?;
    #[cfg(any(test, feature = "test-util"))]
    let pause_sql = pause.as_ref().map(|pause| pause.sql.as_str());
    #[cfg(not(any(test, feature = "test-util")))]
    let pause_sql = None;
    // A plain aggregate's hidden table is at the database's default
    // collation ([`GroupCollations`]); the source's group columns may not be.
    let source = column_collations(txn, &plan.source).await?;
    let hidden: ColumnCollations = source
        .keys()
        .map(|c| (c.clone(), "pg_catalog.\"default\"".to_string()))
        .collect();
    let collated = plan.clone().with_collations(GroupCollations::of(
        &plan.shape.group_cols,
        Some(&source),
        &hidden,
        None,
    ));
    let session = match leaf {
        Some(_) => Some(set_leaf_settings(txn).await?),
        None => None,
    };
    let rows = txn
        .query(
            &collated.write_once_sql(image_columns.as_deref(), leaf, pause_sql, &record),
            &[&plan.source],
        )
        .await?;
    if let Some(session) = session {
        restore_settings(txn, &session).await?;
    }
    #[cfg(any(test, feature = "test-util"))]
    if let Some(pause) = pause {
        pause.end(txn).await?;
    }
    let inserted = rows.len();
    let (_, mut written, mut deleted) = written_groups(plan, rows, mutations);
    // Test-only pause point: every group is written or locked, and the
    // second statement's snapshot is not yet taken. See `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        txn,
        super::interleave::PausePoint::AfterRebuildLock,
        &plan.target,
    )
    .await?;
    let stragglers: i64 = txn
        .query_one(&format!("select count(*) from {}", plan.recomputed), &[])
        .await?
        .get(0);
    if stragglers == 0 {
        return Ok((written, deleted));
    }
    let few = stragglers as f64 <= STRAGGLER_PROBE_SHARE * (inserted as f64 + stragglers as f64);
    let read = if few
        && crate::defs::source_index::has_index(txn, &plan.source, &plan.shape.group_cols).await?
    {
        RebuildRead::Probe
    } else {
        node.map_or(RebuildRead::Source, |node| {
            RebuildRead::Node(node.to_string())
        })
    };
    #[cfg(any(test, feature = "test-util"))]
    let read = match early {
        Some(early)
            if crate::plant::fires(crate::plant::Plant::GbBuildSnapshotBeforeLocks, true) =>
        {
            RebuildRead::Early(early)
        }
        _ => read,
    };
    txn.batch_execute(REBUILD_PLAN_SETTINGS).await?;
    let rows = txn
        .query(&plan.rebuild_sql(image_columns.as_deref(), &read), &[])
        .await?;
    txn.batch_execute(REBUILD_PLAN_RESET).await?;
    let (_, w, d) = written_groups(plan, rows, mutations);
    written += w;
    deleted += d;
    Ok((written, deleted))
}

/// [`rebuild`] of `definition`'s target in `txn`, then the seam's rows for
/// every visible row that changed. Returns `None` when the group basis
/// doesn't take `definition`, and does nothing then; otherwise the visible
/// rows written and deleted. `fresh`: a fresh build or a resume, not a
/// rebuild in place.
pub(crate) async fn rebuild_definition(
    txn: &Transaction<'_>,
    catalog_schema: &str,
    definition: &crate::defs::model::Definition,
    scope: Option<&RebuildScope>,
    fresh: bool,
) -> Result<Option<(usize, usize)>, ApplyError> {
    let Some(plan) = plan_of(txn, catalog_schema, definition).await? else {
        return Ok(None);
    };
    let mut mutations = TargetMutations::new();
    let counts = rebuild(txn, catalog_schema, &plan, scope, fresh, &mut mutations).await?;
    mutations.flush(txn).await?;
    Ok(Some(counts))
}

/// What one statement wrote per group, read from the rows
/// [`GroupTargetPlan::visible_tail_sql`] returns, with each changed visible
/// row recorded into `mutations`; and how many visible rows it wrote and
/// deleted.
fn written_groups(
    plan: &GroupTargetPlan,
    rows: Vec<tokio_postgres::Row>,
    mutations: &mut TargetMutations,
) -> (Vec<AppliedGroup>, usize, usize) {
    let mut applied = Vec::with_capacity(rows.len());
    let (mut written, mut deleted) = (0, 0);
    for row in rows {
        let key: String = row.get(0);
        let changed: bool = row.get(1);
        let visible: bool = row.get(2);
        if changed {
            if visible {
                written += 1;
            } else {
                deleted += 1;
            }
            mutations.record(
                &plan.target,
                key.clone(),
                row.get(4),
                plan.hop_gen,
                plan.src_changed,
                plan.origin_lsn,
            );
        }
        let mut column = 5;
        let n: i64 = row.get(column);
        column += 1;
        let mut counts = Vec::with_capacity(plan.shape.args.len());
        let mut sums = Vec::with_capacity(plan.shape.args.len());
        for arg in &plan.shape.args {
            counts.push(row.get(column));
            column += 1;
            if arg.summed {
                sums.push(row.get(column));
                column += 1;
            } else {
                sums.push(None);
            }
        }
        let probe = !plan.shape.extremes().is_empty() && row.get::<_, bool>(column);
        applied.push(AppliedGroup {
            key,
            n,
            counts,
            sums,
            probe,
        });
    }
    (applied, written, deleted)
}

/// One page's work on one group-basis target: [`lock_groups`], the
/// interleaving tests' pause point, [`apply_locked_groups`], then
/// [`recompute_locked_groups`] when an image-less change named groups.
/// Returns the visible rows written and deleted.
#[tracing::instrument(
    name = "staging.apply_group_target",
    skip_all,
    fields(target = %plan.target, sides = plan.sides.len())
)]
pub(crate) async fn apply_group_target(
    txn: &Transaction<'_>,
    plan: &GroupTargetPlan,
    mutations: &mut TargetMutations,
) -> Result<(usize, usize), ApplyError> {
    lock_groups(txn, plan).await?;
    // Test-only pause point: between the lock and the read of the
    // bases. See `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        txn,
        super::interleave::PausePoint::AfterEntryLock,
        &plan.target,
    )
    .await?;
    let (applied, mut written, mut deleted) = apply_locked_groups(txn, plan, mutations).await?;
    let probes = applied.iter().any(|group| group.probe);
    // Planted bug `gbx_probe_before_lock`: probed before the lock instead.
    #[cfg(any(test, feature = "test-util"))]
    let probes = probes && crate::plant::armed() != Some(crate::plant::Plant::GbxProbeBeforeLock);
    // A retraction reached a group's extreme (Rx4): re-read it.
    if probes {
        // Test-only pause point: the page's sides are applied, and its
        // groups' extremes are not probed yet. See `super::interleave`.
        #[cfg(any(test, feature = "test-util"))]
        super::interleave::pause_at(
            txn,
            super::interleave::PausePoint::BeforeExtremeProbe,
            &plan.target,
        )
        .await?;
        let (w, d) = probe_locked_groups(txn, plan, mutations).await?;
        written += w;
        deleted += d;
    }
    // Only an image-less change names a group to recompute: its key, and
    // its prior-image hint, which rides on the same ring row.
    if !plan.recompute_keys.is_empty() {
        let (w, d) = recompute_locked_groups(txn, plan, mutations).await?;
        written += w;
        deleted += d;
    }
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        txn,
        super::interleave::PausePoint::AfterGroupUpsert,
        &plan.target,
    )
    .await?;
    Ok((written, deleted))
}

/// A source `TRUNCATE`'s clear of a group-basis target's hidden table
/// `hidden` ([`hidden_table_ident`]; ADR-0002 "Truncate, DDL, drop"):
/// empties every group's partials, basis
/// and stamp, zero groups included, and raises the target's truncate floor
/// to `lsn`, so a change from before the truncate that still reaches a page
/// is refused. The caller clears the visible target. It runs on the
/// truncate's own page, which the drain barrier orders after every page
/// of earlier segments and before every page of later ones
/// (`super::apply::next_claimable_segments`), so no page of the source
/// holds a group meanwhile, and which passes the same claim check as any
/// page.
pub(crate) async fn truncate_groups(
    txn: &Transaction<'_>,
    hidden: &str,
    target: &str,
    lsn: PgLsn,
) -> Result<(), ApplyError> {
    txn.batch_execute(&format!("truncate {hidden}")).await?;
    super::ledger::raise_truncate_floor(txn, target, lsn).await?;
    Ok(())
}

/// The plan of [`apply_locked_groups`]' statement on the group-basis target
/// `target` (its bare name), as `explain`'s text, under the settings a page
/// runs it with and over an empty staging table. For tests of the plan's
/// shape. It locks and writes nothing.
#[cfg(any(test, feature = "internals"))]
pub async fn explain_apply(pool: &crate::pool::Pool, target: &str) -> Result<String, ApplyError> {
    let Some(definition) = crate::defs::catalog::definition_by_target(pool, target).await? else {
        return Err(ApplyError::TransformNotFound {
            transform: target.to_string(),
        });
    };
    let Some(shape) = route(&definition.def, &definition.source_columns) else {
        return Err(ApplyError::GroupBasisUnsupported {
            target: definition.target_table,
            what: "a definition the group basis doesn't take",
        });
    };
    let mut client = pool.get().await?;
    let plan = GroupTargetPlan::read(&**client, pool.schema(), &definition, shape).await?;
    let txn = client.transaction().await?;
    txn.batch_execute(&plan.staged_ddl()).await?;
    txn.batch_execute(PLAN_SETTINGS).await?;
    let rows = txn
        .query(
            &format!("explain {}", plan.apply_sql(None)),
            &[&plan.target],
        )
        .await?;
    txn.rollback().await?;
    Ok(rows
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n"))
}

/// The plans of the three statements that read a whole source (or node) by
/// one `GROUP BY` and match its groups to others: the node form of
/// [`GroupTargetPlan::recompute_sql`] (a `JOIN` side's build, `RESUME` and
/// rebuild), [`GroupTargetPlan::rebuild_sql`]'s source read (a plain
/// aggregate's) and [`GroupTargetPlan::write_once_sql`] (a plain
/// aggregate's fresh build), for `target`'s group-basis definition, each
/// read from the whole source. Planned with nested loops disabled, so a
/// nested loop that matches the groups shows only where the match can't be
/// hashed or merged; the lateral lookups of the hidden rows stay nested
/// loops. The rebuild's is planned under its own settings too
/// ([`REBUILD_PLAN_SETTINGS`]). It locks and writes nothing.
#[cfg(any(test, feature = "internals"))]
pub async fn explain_whole_source_reads(
    pool: &crate::pool::Pool,
    target: &str,
) -> Result<[String; 3], ApplyError> {
    let Some(definition) = crate::defs::catalog::definition_by_target(pool, target).await? else {
        return Err(ApplyError::TransformNotFound {
            transform: target.to_string(),
        });
    };
    let Some(shape) = route(&definition.def, &definition.source_columns) else {
        return Err(ApplyError::GroupBasisUnsupported {
            target: definition.target_table,
            what: "a definition the group basis doesn't take",
        });
    };
    let mut client = pool.get().await?;
    let plan = GroupTargetPlan::read(&**client, pool.schema(), &definition, shape).await?;
    let txn = client.transaction().await?;
    txn.batch_execute(&format!(
        "{}; {}; set local enable_nestloop = off",
        plan.staged_ddl(),
        plan.recomputed_ddl()
    ))
    .await?;
    let record = plan.image_columns(&txn).await?;
    let statements = [
        (plan.recompute_sql(None, Some(plan.source_row())), ""),
        (
            plan.rebuild_sql(None, &RebuildRead::Source),
            REBUILD_PLAN_SETTINGS,
        ),
        (
            plan.write_once_sql(None, None, None, &record),
            REBUILD_PLAN_RESET,
        ),
    ];
    let mut plans = [String::new(), String::new(), String::new()];
    for (out, (sql, settings)) in plans.iter_mut().zip(statements) {
        txn.batch_execute(settings).await?;
        let explain = format!("explain {sql}");
        let rows = if sql.contains("$1") {
            txn.query(&explain, &[&plan.source]).await?
        } else {
            txn.query(&explain, &[]).await?
        };
        *out = rows
            .iter()
            .map(|row| row.get::<_, String>(0))
            .collect::<Vec<_>>()
            .join("\n");
    }
    txn.rollback().await?;
    Ok(plans)
}

/// The plan of [`probe_locked_groups`]' statement on the group-basis target
/// `target` (its bare name), as `explain`'s text, over an empty table of
/// probed groups and with sequential scans disabled, so a small test source
/// plans the way a large one does: which index (if any) serves each
/// extreme's read, and whether it reads an endpoint or sorts the group. For
/// tests of the probe's path. It locks and writes nothing.
#[cfg(any(test, feature = "internals"))]
pub async fn explain_probe(pool: &crate::pool::Pool, target: &str) -> Result<String, ApplyError> {
    let Some(definition) = crate::defs::catalog::definition_by_target(pool, target).await? else {
        return Err(ApplyError::TransformNotFound {
            transform: target.to_string(),
        });
    };
    let Some(shape) = route(&definition.def, &definition.source_columns) else {
        return Err(ApplyError::GroupBasisUnsupported {
            target: definition.target_table,
            what: "a definition the group basis doesn't take",
        });
    };
    if shape.extremes().is_empty() {
        return Err(ApplyError::GroupBasisUnsupported {
            target: definition.target_table,
            what: "a probe of a definition with no MIN or MAX",
        });
    }
    let mut client = pool.get().await?;
    let plan = GroupTargetPlan::read(&**client, pool.schema(), &definition, shape).await?;
    let txn = client.transaction().await?;
    txn.batch_execute(&format!(
        "{}; {}; set local enable_seqscan = off",
        plan.staged_ddl(),
        plan.probed_ddl()
    ))
    .await?;
    let rows = txn
        .query(&format!("explain {}", plan.probe_sql(None)), &[])
        .await?;
    txn.rollback().await?;
    Ok(rows
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n"))
}

pub(crate) mod exact_sums;
#[cfg(test)]
pub(super) mod golden;

#[cfg(test)]
mod tests {
    use super::*;

    fn columns() -> HashMap<String, ValueType> {
        [
            ("g", ValueType::Integer(IntWidth::Int4)),
            ("h", ValueType::Text),
            ("a", ValueType::Integer(IntWidth::Int4)),
            ("b", ValueType::Integer(IntWidth::Int8)),
            ("m", ValueType::Numeric),
            ("f", ValueType::Float(crate::float::FloatWidth::Float8)),
        ]
        .into_iter()
        .map(|(name, ty)| (name.to_string(), ty))
        .collect()
    }

    fn shape(text: &str) -> Option<GroupShape> {
        let def = crate::defs::parse(text).expect("parses");
        route(&def, &columns())
    }

    /// A `JOIN` side whose group column was re-collated after define: a value
    /// read from the source enters under the hidden table's collation, the
    /// source's index is probed under the source's, and the visible target's
    /// groups meet the hidden table's under the hidden table's. Where the
    /// collations agree, or a column has none, the statements are untouched.
    #[test]
    fn a_join_columns_move_to_another_collation_only_where_they_differ() {
        let icu = "\"pg_catalog\".\"und-x-icu\"".to_string();
        let posix = "\"pg_catalog\".\"POSIX\"".to_string();
        let shape = shape("TRANSFORM t FROM s GROUP BY g, h SELECT g AS g, h AS h, COUNT(*) AS n")
            .expect("admitted");
        let side = |source: &[Option<&String>],
                    hidden: &[Option<&String>],
                    target: &[Option<&String>]| {
            let owned = |c: &[Option<&String>]| c.iter().map(|c| c.cloned()).collect::<Vec<_>>();
            GroupTargetPlan::for_join(
                "public.t",
                hidden_table_ident("trellis", 7),
                "staged",
                Some(("public.s", "recomputed", Vec::new())),
                Vec::new(),
                shape.clone(),
                Writer::JoinPartials {
                    deltas: "pg_temp.\"d\"".to_string(),
                },
                None,
                String::new(),
            )
            .with_collations(GroupCollations {
                source: owned(source),
                hidden: owned(hidden),
                target: owned(target),
            })
        };
        let plain = side(&[None, None], &[None, None], &[None, None]);
        let agree = side(
            &[None, Some(&icu)],
            &[None, Some(&icu)],
            &[None, Some(&icu)],
        );
        for same in [&plain, &agree] {
            assert!(!same.group_values().join(", ").contains("collate"));
            assert!(!same.probe_rows_sql().contains("collate"));
            assert!(!same.target_group_values().contains("collate"));
            assert!(
                !same
                    .group_lookup(&same.target_ident, Population::Target, "nv", "x.ctid")
                    .contains("collate")
            );
        }
        // The integer column never takes a collation; the text one does.
        let moved = side(
            &[None, Some(&posix)],
            &[None, Some(&icu)],
            &[None, Some(&posix)],
        );
        assert_eq!(
            moved.group_values(),
            [
                "s.\"g\" as \"g\"".to_string(),
                format!("s.\"h\" collate {icu} as \"h\""),
            ]
        );
        let probe = moved.probe_rows_sql();
        assert!(
            probe.contains(&format!("s.\"h\" = rg.\"h\" collate {posix}")),
            "{probe}"
        );
        assert!(probe.contains("s.\"g\" = rg.\"g\" "), "{probe}");
        assert_eq!(
            moved.target_group_values(),
            format!("\"g\" as \"g\", \"h\" collate {icu} as \"h\"")
        );
        let lookup = moved.group_lookup(&moved.target_ident, Population::Target, "nv", "x.ctid");
        assert!(
            lookup.contains(&format!("x.\"h\" = nv.\"h\" collate {posix}")),
            "{lookup}"
        );
        // The hidden table's own lookups are under its own collation.
        let hidden = moved.group_lookup(&moved.hidden_ident, Population::Hidden, "rg", "x.ctid");
        assert!(!hidden.contains("collate"), "{hidden}");
    }

    /// The widths a definition is checked against are the widths of the
    /// tables its DDL creates, whatever mix of arguments it has: a count-only
    /// argument has no sum column, a repeated argument no second pair.
    #[test]
    fn the_checked_widths_are_the_widths_of_the_created_tables() {
        for text in [
            "TRANSFORM t FROM s GROUP BY g SELECT COUNT(*) AS n",
            "TRANSFORM t FROM s GROUP BY g, h SELECT g AS g, COUNT(h) AS n, SUM(a) AS s, AVG(b) AS v",
            "TRANSFORM t FROM s GROUP BY g SELECT SUM(a) AS s, AVG(a) AS v, COUNT(a) AS c",
            "TRANSFORM t FROM s GROUP BY g SELECT SUM(a + 1) AS s, COUNT(b) AS c, SUM(m) AS d",
        ] {
            let shape = shape(text).expect("routes");
            let hidden =
                crate::defs::ddl::declared_column_counts(&hidden_table_ddl("trellis", 3, &shape));
            assert_eq!(
                hidden.iter().map(|(_, n)| *n).collect::<Vec<_>>(),
                [hidden_table_width(&shape)],
                "{text}"
            );
            let target = crate::defs::ddl::declared_column_counts(&target_table_ddl("t", &shape));
            assert_eq!(
                target.iter().map(|(_, n)| *n).collect::<Vec<_>>(),
                [target_table_width(&shape)],
                "{text}"
            );
        }
        // Spelled out once: 2 group columns, the count, 2 columns for `SUM(a)`
        // and 1 for `COUNT(h)`, then basis, stamp and zero flag.
        let shape = shape("TRANSFORM t FROM s GROUP BY g, h SELECT COUNT(h) AS n, SUM(a) AS s")
            .expect("routes");
        assert_eq!(hidden_table_width(&shape), 2 + 1 + 1 + 2 + 3);
        assert_eq!(target_table_width(&shape), 2 + 2);
    }

    #[test]
    fn takes_the_admitted_aggregates_and_their_compositions() {
        for text in [
            "TRANSFORM t FROM s GROUP BY g SELECT COUNT(*) AS n",
            "TRANSFORM t FROM s GROUP BY g, h SELECT COUNT(h) AS n, SUM(a) AS s, AVG(b) AS v",
            "TRANSFORM t FROM s GROUP BY g SELECT SUM(m) AS s, AVG(m) AS v",
            "TRANSFORM t FROM s GROUP BY g SELECT SUM(a + b) AS s, COUNT(f) AS n",
            "TRANSFORM t FROM s GROUP BY g SELECT SUM(a) + COUNT(b) AS x, \
             COALESCE(SUM(a), 0) AS y, SUM(a) > COUNT(*) AS z",
            // An aggregate whose argument is read only under `NOT`,
            // `IS NULL` or a `CASE` still gets its partial.
            "TRANSFORM t FROM s GROUP BY g SELECT NOT (SUM(a) > 0) AS x",
            "TRANSFORM t FROM s GROUP BY g SELECT SUM(b) IS NULL AS x",
            "TRANSFORM t FROM s GROUP BY g SELECT CASE WHEN COUNT(*) > 1 THEN SUM(a) END AS x, \
             CASE WHEN COUNT(h) > 0 THEN 1 ELSE AVG(b) END AS y",
        ] {
            assert!(shape(text).is_some(), "{text}");
        }
    }

    #[test]
    fn takes_no_refused_aggregate_and_no_one_to_one() {
        for text in [
            // `MIN`/`MAX` over an expression, or a collatable column.
            "TRANSFORM t FROM s GROUP BY g SELECT MIN(a + 1) AS n",
            "TRANSFORM t FROM s GROUP BY g SELECT MAX(h) AS n",
            "TRANSFORM t FROM s SELECT a AS a",
        ] {
            assert!(shape(text).is_none(), "{text}");
        }
        // A `numeric` expression keeps a `numeric` argument's partials.
        let taken = shape("TRANSFORM t FROM s GROUP BY g SELECT SUM(m + a) AS n").expect("taken");
        assert!(taken.args[0].numeric);
        // So does a float, converted exactly (`exact_sums`), whose `SUM` is
        // its own type and whose `AVG` is `double precision`.
        let taken =
            shape("TRANSFORM t FROM s GROUP BY g SELECT SUM(f) AS n, AVG(f) AS m").expect("taken");
        assert!(taken.args[0].numeric);
        assert!(matches!(taken.args[0].kind, SumKind::Float(_)));
    }

    /// `MIN`/`MAX` over a plain column of an ordered, uncollated type is one
    /// hidden extreme per distinct call, typed as its argument, composed with
    /// the other aggregates; the hidden table gains the extremes and their
    /// own basis and stamp, and a definition with none keeps its columns.
    #[test]
    fn takes_min_and_max_over_a_plain_column() {
        let shape = shape(
            "TRANSFORM t FROM s GROUP BY g \
             SELECT MIN(a) AS lo, MAX(a) + COUNT(*) AS hi, MIN(a) AS lo2, MAX(f) AS fx, \
                    MIN(m) AS mm, SUM(a) AS total",
        )
        .expect("admitted");
        let extremes: Vec<(bool, usize, String)> = shape
            .extremes()
            .into_iter()
            .map(|x| (x.max, x.arg, x.pg_type))
            .collect();
        assert_eq!(
            extremes,
            [
                (false, 0, "integer".to_string()),
                (true, 0, "integer".to_string()),
                (true, 1, "double precision".to_string()),
                (false, 2, "numeric".to_string()),
            ]
        );
        let columns = hidden_table_columns(&shape);
        assert_eq!(
            columns[columns.len() - 9..],
            [
                "__min_1 integer",
                "__max_1 integer",
                "__max_2 double precision",
                "__min_3 numeric",
                "__basis pg_snapshot",
                "__stamp bigint",
                "__xbasis pg_snapshot",
                "__xstamp bigint",
                "__zero boolean not null generated always as \
                 (__n = 0 and __count_1 = 0 and __sum_1 = 0 and __count_2 = 0 and __count_3 = 0) \
                 stored",
            ]
        );
        let plain = shape_of("TRANSFORM t FROM s GROUP BY g SELECT SUM(a) AS total");
        assert!(
            !hidden_table_columns(&plain)
                .iter()
                .any(|c| c.starts_with("__xbasis") || c.starts_with("__min")),
            "a definition with no MIN/MAX keeps its hidden table"
        );
    }

    fn shape_of(text: &str) -> GroupShape {
        shape(text).expect("admitted")
    }

    /// Every branch of an extreme's probe, the `NULL` groups' included,
    /// orders by the `GROUP BY` columns then the argument, all in the
    /// extreme's direction: the index's order, which Postgres reads as one
    /// endpoint. Ordered by the argument alone, a branch fixing a column by
    /// `is null` sorts the whole group (Postgres drops only an `=`-fixed
    /// column from the order).
    #[test]
    fn an_extreme_probe_reads_the_index_in_its_own_order() {
        let shape = shape_of("TRANSFORM t FROM s GROUP BY g, b SELECT MIN(a) AS lo, MAX(a) AS hi");
        let plan = GroupTargetPlan::new(
            "trellis",
            7,
            "public.t",
            "public.s",
            Vec::new(),
            Vec::new(),
            shape.clone(),
        );
        for (x, order) in shape.extremes().iter().zip([
            r#"order by s."g", s."b", s."a" limit 1"#,
            r#"order by s."g" desc, s."b" desc, s."a" desc limit 1"#,
        ]) {
            let sql = plan.extreme_probe_sql(x);
            // The all-`=` branch and one per pattern of `NULL` columns.
            assert_eq!(sql.matches("order by").count(), 4, "{sql}");
            assert_eq!(sql.matches(order).count(), 4, "{sql}");
        }
    }

    /// A session keeps the temp table it created under a name, and a resume
    /// keeps the definition id while re-reading the column types: the name
    /// must change with the shape, or a connection reuses the old table.
    #[test]
    fn the_staging_table_name_follows_its_shape() {
        let text = "TRANSFORM t FROM s GROUP BY g SELECT SUM(a) AS s";
        let name = |cols: &HashMap<String, ValueType>| {
            let def = crate::defs::parse(text).expect("parses");
            let shape = route(&def, cols).expect("admitted");
            GroupTargetPlan::new(
                "trellis",
                7,
                "public.t",
                "public.s",
                Vec::new(),
                Vec::new(),
                shape,
            )
            .staged
        };
        let int4 = columns();
        let mut int8 = columns();
        int8.insert("g".to_string(), ValueType::Integer(IntWidth::Int8));
        assert_eq!(name(&int4), name(&columns()));
        assert_ne!(name(&int4), name(&int8));
        assert!(name(&int4).starts_with("pg_temp.\"trellis_group_sides_7_"));
        let def = crate::defs::parse(text).expect("parses");
        let shape = route(&def, &int4).expect("admitted");
        let longest = GroupTargetPlan::new(
            "trellis",
            i64::MIN,
            "public.t",
            "public.s",
            Vec::new(),
            Vec::new(),
            shape,
        )
        .staged;
        let bare = longest
            .trim_start_matches("pg_temp.\"")
            .trim_end_matches('"');
        assert!(bare.len() <= 63, "{bare} fits a Postgres identifier");
    }

    /// The recompute table is a session table too: its name follows its
    /// group columns' types, and fits an identifier for any id.
    #[test]
    fn the_recompute_table_name_follows_its_shape() {
        let text = "TRANSFORM t FROM s GROUP BY g SELECT SUM(a) AS s";
        let name = |id: i64, cols: &HashMap<String, ValueType>| {
            let def = crate::defs::parse(text).expect("parses");
            let shape = route(&def, cols).expect("admitted");
            GroupTargetPlan::new(
                "trellis",
                id,
                "public.t",
                "public.s",
                Vec::new(),
                Vec::new(),
                shape,
            )
            .recomputed
        };
        let int4 = columns();
        let mut int8 = columns();
        int8.insert("g".to_string(), ValueType::Integer(IntWidth::Int8));
        assert_eq!(name(7, &int4), name(7, &columns()));
        assert_ne!(name(7, &int4), name(7, &int8));
        assert!(name(7, &int4).starts_with("pg_temp.\"trellis_group_recompute_7_"));
        let longest = name(i64::MIN, &int4);
        let bare = longest
            .trim_start_matches("pg_temp.\"")
            .trim_end_matches('"');
        assert!(bare.len() <= 63, "{bare} fits a Postgres identifier");
    }

    /// One page staged and locked on `client` for definition 7 over the
    /// source columns `cols`, after recreating its hidden table for that
    /// shape: one insert of group `g`. Returns the hidden table's groups.
    async fn stage_one_page(
        client: &mut tokio_postgres::Client,
        cols: &HashMap<String, ValueType>,
        g: i64,
    ) -> Vec<i64> {
        let schema = crate::config::DEFAULT_SCHEMA;
        let def =
            crate::defs::parse("TRANSFORM t FROM s GROUP BY g SELECT SUM(a) AS s").expect("parses");
        let shape = route(&def, cols).expect("admitted");
        let mut plan = GroupTargetPlan::new(
            schema,
            7,
            "public.t",
            "public.s",
            Vec::new(),
            Vec::new(),
            shape.clone(),
        );
        plan.sides = vec![format!(
            r#"{{"op":"insert","t":"100","l":"0/10","n":{{"id":1,"g":{g},"a":5}}}}"#
        )];
        let txn = crate::fence::begin(client).await.expect("begin");
        txn.batch_execute(&format!(
            "{}; {}",
            drop_hidden_table_sql(schema, 7),
            hidden_table_ddl(schema, 7, &shape)
        ))
        .await
        .expect("hidden table");
        if let Err(error) = lock_groups(&txn, &plan).await {
            panic!("staging group {g}: {error:?}");
        }
        let groups = txn
            .query(&format!("select g::bigint from {}", plan.hidden_ident), &[])
            .await
            .expect("hidden rows")
            .iter()
            .map(|row| row.get(0))
            .collect();
        txn.commit().await.expect("commit");
        groups
    }

    /// The same connection stages a page for one definition id under two
    /// shapes, as after a resume that re-typed the group column (the hidden
    /// table and the plan are rebuilt here by hand): the second page's group, out of the
    /// first shape's range, stages into a table of its own type.
    #[tokio::test]
    async fn a_session_stages_a_retyped_group_into_a_table_of_its_shape() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute("create table public.s (id integer primary key, g integer, a integer)")
            .await
            .expect("source");
        assert_eq!(stage_one_page(&mut client, &columns(), 1).await, [1]);
        client
            .batch_execute("alter table public.s alter column g type bigint")
            .await
            .expect("re-type the group column");
        let mut int8 = columns();
        int8.insert("g".to_string(), ValueType::Integer(IntWidth::Int8));
        assert_eq!(
            stage_one_page(&mut client, &int8, 5_000_000_000).await,
            [5_000_000_000]
        );
    }

    /// Names group `g` into the recompute table on `client`, as a recompute
    /// does, for definition 7 over the source columns `cols`.
    async fn name_one_group(
        client: &mut tokio_postgres::Client,
        cols: &HashMap<String, ValueType>,
        g: i64,
    ) {
        let def =
            crate::defs::parse("TRANSFORM t FROM s GROUP BY g SELECT SUM(a) AS s").expect("parses");
        let shape = route(&def, cols).expect("admitted");
        let plan = GroupTargetPlan::new(
            crate::config::DEFAULT_SCHEMA,
            7,
            "public.t",
            "public.s",
            vec![PrimaryKeyColumn {
                name: "id".to_string(),
                data_type: "integer".to_string(),
                nullable: false,
                collation: None,
            }],
            Vec::new(),
            shape,
        );
        let txn = crate::fence::begin(client).await.expect("begin");
        txn.batch_execute(&format!("{}; {}", plan.staged_ddl(), plan.recomputed_ddl()))
            .await
            .expect("session tables");
        if let Err(error) = name_groups(&txn, &plan, &[format!(r#"{{"g":{g}}}"#)], &[]).await {
            panic!("naming group {g}: {error:?}");
        }
        txn.commit().await.expect("commit");
    }

    /// The recompute's table follows a re-typed group column the same way:
    /// the second recompute, of a group out of the first shape's range,
    /// names it into a table of its own type.
    #[tokio::test]
    async fn a_session_recomputes_a_retyped_group_into_a_table_of_its_shape() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute("create table public.s (id integer primary key, g integer, a integer)")
            .await
            .expect("source");
        name_one_group(&mut client, &columns(), 1).await;
        client
            .batch_execute("alter table public.s alter column g type bigint")
            .await
            .expect("re-type the group column");
        let mut int8 = columns();
        int8.insert("g".to_string(), ValueType::Integer(IntWidth::Int8));
        name_one_group(&mut client, &int8, 5_000_000_000).await;
    }

    /// The `explain` text of `sql` on `txn`.
    async fn explain(txn: &Transaction<'_>, sql: &str) -> String {
        txn.query(&format!("explain {sql}"), &[])
            .await
            .expect("explain")
            .iter()
            .map(|row| row.get::<_, String>(0))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// A `JOIN` build's cell write over a hidden table that already holds
    /// its cells (a rebuild, a resume) matches every set by hash joins: the
    /// cells to the hidden rows and to the `GROUP BY`, then the cells to
    /// insert by an anti-join against the update's rows, planned for the
    /// cells there are. A correlated subplan there rescans the update's rows
    /// once per cell, and a hash table sized for the match's guessed rows
    /// (Postgres has no statistics for its arrays) loops over its batches:
    /// either way a 100M-row rebuild ran for hours.
    #[tokio::test]
    async fn a_join_build_write_over_held_cells_hashes_every_match() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let def =
            crate::defs::parse("TRANSFORM t FROM s GROUP BY g SELECT SUM(a) AS s").expect("parses");
        let shape = route(&def, &columns()).expect("admitted");
        let hidden = hidden_table_ident("trellis", 7);
        let deltas = "pg_temp.\"trellis_test_deltas\"".to_string();
        let plan = GroupTargetPlan::for_join(
            "public.t",
            hidden.clone(),
            "trellis_test_staged",
            Some(("public.s", "trellis_test_cells", Vec::new())),
            Vec::new(),
            shape.clone(),
            Writer::JoinPartials {
                deltas: deltas.clone(),
            },
            None,
            String::new(),
        );
        client
            .batch_execute(&format!(
                "create schema if not exists trellis; {}; \
                 create table public.segments (seg_seq bigint); \
                 create table public.s (id integer primary key, g integer, b bigint, a integer); \
                 insert into public.s select i, i, i % 100, i from generate_series(1, 20000) i; \
                 insert into {hidden} (g, __n, __count_1, __sum_1) \
                     select g, 1, 1, 1 from public.s; \
                 analyze public.s, {hidden}",
                hidden_table_ddl("trellis", 7, &shape)
            ))
            .await
            .expect("source and held cells");
        let grouped = "pg_temp.\"trellis_test_grouped\"";
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        txn.batch_execute(&format!(
            "{}; {}; insert into {} (g) select g from {hidden}",
            plan.working_ddl(),
            plan.deltas_ddl().expect("a side's deltas"),
            plan.recomputed,
        ))
        .await
        .expect("working tables");
        txn.batch_execute(&plan.join_group_sql("public.s", grouped, false))
            .await
            .expect("group");
        analyze(&txn, &[&plan.recomputed, grouped])
            .await
            .expect("analyze");
        txn.batch_execute(BULK_PLAN_SETTINGS)
            .await
            .expect("settings");
        let matched = "pg_temp.\"trellis_test_matched\"";
        let [fill, write] = plan.join_build_sql(grouped, matched, &deltas);
        let fill_plan = explain(&txn, &fill).await;
        assert!(!fill_plan.contains("Nested Loop"), "{fill_plan}");
        txn.batch_execute(&fill).await.expect("fill");
        analyze(&txn, &[matched]).await.expect("analyze");
        let write_plan = explain(&txn, &write).await;
        assert!(!write_plan.contains("SubPlan"), "{write_plan}");
        let anti = write_plan
            .lines()
            .find(|line| line.contains("Hash") && line.contains("Anti Join"))
            .unwrap_or_else(|| panic!("no hash anti-join: {write_plan}"));
        let rows: f64 = anti
            .split("rows=")
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|rows| rows.parse().ok())
            .expect("estimated rows");
        assert!(rows <= 40_000.0, "planned for 20000 cells: {write_plan}");
    }

    /// A rebuild's replace updates the hidden rows in the order they are
    /// stored (ADR-0028 W2), freshly inserted by the lock statement or held
    /// and analyzed: `r` read in that order, then a merge join on `ctid` or,
    /// for few groups, one TID probe per row. A hash join there spills into
    /// batches and scatters the updates.
    #[tokio::test]
    async fn a_rebuild_updates_the_hidden_rows_in_their_stored_order() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let shape = shape_of("TRANSFORM t FROM s GROUP BY g SELECT COUNT(*) AS n, SUM(a) AS s");
        let plan = GroupTargetPlan::new(
            "trellis",
            7,
            "public.t",
            "public.s",
            Vec::new(),
            golden::identity(&shape),
            shape.clone(),
        );
        client
            .batch_execute(&format!(
                "create schema if not exists trellis; {}; {}; \
                 create table public.segments (seg_seq bigint); \
                 create table public.s (id integer primary key, g integer, a integer); \
                 insert into public.s select i, i, i from generate_series(1, 20000) i; \
                 analyze public.s",
                hidden_table_ddl("trellis", 7, &shape),
                target_table_ddl("public.t", &shape),
            ))
            .await
            .expect("source, hidden and visible tables");
        for analyzed in [false, true] {
            let txn = crate::fence::begin(&mut client).await.expect("begin");
            txn.batch_execute(&format!(
                "{}; {}; insert into {} (g) select g from public.s; {}",
                plan.staged_ddl(),
                plan.recomputed_ddl(),
                plan.recomputed,
                plan.lock_sql(),
            ))
            .await
            .expect("lock");
            if analyzed {
                analyze(&txn, &[&plan.hidden_ident]).await.expect("analyze");
            }
            txn.batch_execute(REBUILD_PLAN_SETTINGS)
                .await
                .expect("settings");
            for read in [RebuildRead::Source, RebuildRead::Probe] {
                let sql = plan.rebuild_sql(None, &read);
                let shown = explain(&txn, &sql).await;
                let up = &shown[shown.find("CTE up").expect("an update")..];
                let up = &up[..up.find("CTE cur").expect("the visible tail")];
                assert!(
                    up.lines().any(|l| {
                        (l.contains("Merge Cond") || l.contains("TID Cond")) && l.contains("r.__hc")
                    }) && !up.lines().any(|l| l.contains("Hash") && l.contains("Join")),
                    "{read:?}, analyzed {analyzed}: {shown}"
                );
            }
            txn.rollback().await.expect("rollback");
        }
    }

    /// ADR-0019's strict `T` write: a `JOIN`'s `T` page whose staged group
    /// has no hidden row (a writer that skipped
    /// [`GroupTargetPlan::lock_sql`], which inserts the missing rows) fails
    /// with [`ApplyError::GroupLockGap`], and rolls nothing in; the same
    /// page after the lock applies.
    #[tokio::test]
    async fn a_join_t_write_of_a_group_with_no_hidden_row_is_an_error() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(crate::defs::recorded_keys::TEST_TABLE_DDL)
            .await
            .expect("definition_keys");
        let def =
            crate::defs::parse("TRANSFORM t FROM s GROUP BY g SELECT SUM(a) AS s").expect("parses");
        let shape = route(&def, &columns()).expect("admitted");
        let hidden = hidden_table_ident("trellis", 7);
        client
            .batch_execute(&format!(
                "create schema if not exists trellis; {}; \
                 create table public.t (g integer primary key, s bigint)",
                hidden_table_ddl("trellis", 7, &shape)
            ))
            .await
            .expect("tables");
        let identity = ddl::identity_key_columns(&client, "public.t")
            .await
            .expect("identity");
        let plan = GroupTargetPlan::for_join(
            "public.t",
            hidden.clone(),
            "trellis_test_t_staged",
            None,
            identity,
            shape,
            Writer::JoinTarget,
            None,
            String::new(),
        );
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        txn.batch_execute(&plan.staged_ddl()).await.expect("staged");
        // Group 1 gains a row; group 2 nets to zero, and is staged too.
        txn.batch_execute(&format!(
            "insert into {} (g, __txid, __lsn, __n, __c1, __s1) values \
                 (1, pg_current_xact_id(), '0/10', 1, 1, 5), \
                 (2, pg_current_xact_id(), '0/10', 0, 0, 0)",
            plan.staged
        ))
        .await
        .expect("stage");
        let is_gap = |err: ApplyError, groups: i64| {
            assert!(
                matches!(&err, ApplyError::GroupLockGap { target, groups: n }
                    if target == "public.t" && *n == groups),
                "{err:?}"
            );
        };
        // No lock: both groups are missing.
        let mut mutations = TargetMutations::assuming_read();
        let err = apply_locked_groups(&txn, &plan, &mut mutations)
            .await
            .expect_err("a page over groups with no hidden row");
        is_gap(err, 2);
        txn.rollback().await.expect("rollback");

        // Locked first, as every writer is: applies.
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        txn.batch_execute(&plan.staged_ddl()).await.expect("staged");
        txn.batch_execute(&format!(
            "insert into {} (g, __txid, __lsn, __n, __c1, __s1) values \
                 (1, pg_current_xact_id(), '0/10', 1, 1, 5), \
                 (2, pg_current_xact_id(), '0/10', 0, 0, 0)",
            plan.staged
        ))
        .await
        .expect("stage");
        txn.batch_execute(&plan.lock_sql()).await.expect("lock");
        let (_, written, deleted) =
            apply_locked_groups(&txn, &plan, &mut TargetMutations::assuming_read())
                .await
                .expect("a locked page applies");
        assert_eq!((written, deleted), (1, 0));
        let visible: Vec<(i32, i64)> = txn
            .query("select g, s from public.t order by g", &[])
            .await
            .expect("target")
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        assert_eq!(visible, vec![(1, 5)]);
        txn.rollback().await.expect("rollback");
    }

    /// [`a_join_t_write_of_a_group_with_no_hidden_row_is_an_error`] over a
    /// composite text-keyed group and a `COUNT(*)`, `COUNT(h)`, `AVG(b)`
    /// shape (a counted-only argument next to a summed one), with one staged
    /// group locked and one not: the page's statement returns a written
    /// group's row and the sentinel together, so their columns must agree,
    /// and the page still fails, counting only the unlocked group.
    #[tokio::test]
    async fn a_join_t_write_with_one_unlocked_group_fails_for_any_shape() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(crate::defs::recorded_keys::TEST_TABLE_DDL)
            .await
            .expect("definition_keys");
        let def = crate::defs::parse(
            "TRANSFORM t FROM s GROUP BY g, h SELECT COUNT(*) AS n, COUNT(h) AS c, AVG(b) AS v",
        )
        .expect("parses");
        let shape = route(&def, &columns()).expect("admitted");
        assert!(
            shape.args.iter().any(|arg| arg.summed) && shape.args.iter().any(|arg| !arg.summed),
            "a counted-only and a summed argument"
        );
        let hidden = hidden_table_ident("trellis", 8);
        client
            .batch_execute(&format!(
                "create schema if not exists trellis; {}; \
                 create table public.t (g integer, h text, n bigint, c bigint, v numeric, \
                                        primary key (g, h))",
                hidden_table_ddl("trellis", 8, &shape)
            ))
            .await
            .expect("tables");
        let identity = ddl::identity_key_columns(&client, "public.t")
            .await
            .expect("identity");
        let plan = GroupTargetPlan::for_join(
            "public.t",
            hidden,
            "trellis_test_t_staged_shape",
            None,
            identity,
            shape,
            Writer::JoinTarget,
            None,
            String::new(),
        );
        // One row per group: `__n` 1, and per argument a count of 1 and a
        // sum of 4 where summed.
        let mut partials = vec!["__n".to_string()];
        let mut ones = vec!["1".to_string()];
        for (i, arg) in plan.shape.args.iter().enumerate() {
            partials.push(format!("__c{}", i + 1));
            ones.push("1".to_string());
            if arg.summed {
                partials.push(format!("__s{}", i + 1));
                ones.push("4".to_string());
            }
        }
        let stage = |g: i32, h: &str| {
            format!(
                "insert into {} (g, h, __txid, __lsn, {}) values \
                     ({g}, '{h}', pg_current_xact_id(), '0/10', {})",
                plan.staged,
                partials.join(", "),
                ones.join(", ")
            )
        };
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        txn.batch_execute(&plan.staged_ddl()).await.expect("staged");
        txn.batch_execute(&stage(1, "x")).await.expect("stage");
        txn.batch_execute(&plan.lock_sql()).await.expect("lock");
        // Staged after the lock: no hidden row.
        txn.batch_execute(&stage(2, "y")).await.expect("stage");
        let err = apply_locked_groups(&txn, &plan, &mut TargetMutations::assuming_read())
            .await
            .expect_err("a page with an unlocked group");
        assert!(
            matches!(&err, ApplyError::GroupLockGap { target, groups: 1 } if target == "public.t"),
            "{err:?}"
        );
        txn.rollback().await.expect("rollback");

        // Both locked: the page applies, and writes both groups.
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        txn.batch_execute(&plan.staged_ddl()).await.expect("staged");
        txn.batch_execute(&stage(1, "x")).await.expect("stage");
        txn.batch_execute(&stage(2, "y")).await.expect("stage");
        txn.batch_execute(&plan.lock_sql()).await.expect("lock");
        let (applied, written, deleted) =
            apply_locked_groups(&txn, &plan, &mut TargetMutations::assuming_read())
                .await
                .expect("a locked page applies");
        assert_eq!((applied.len(), written, deleted), (2, 2, 0));
        txn.rollback().await.expect("rollback");
    }

    /// A `JOIN` build's `T` write ([`upsert_join_build_groups`]), with no
    /// lock statement before it: every staged group gets a hidden row, a
    /// zero one included, inserted in group order; a group's delta adds to
    /// the row there, the `NULL` group's included, with no second row; and
    /// a row whose delta is zero is locked but not rewritten.
    #[tokio::test]
    async fn a_join_build_upserts_every_staged_group_of_t() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let connect = || async {
            let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
                .await
                .expect("connect");
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
        };
        let mut client = connect().await;
        client
            .batch_execute(crate::defs::recorded_keys::TEST_TABLE_DDL)
            .await
            .expect("definition_keys");
        let def =
            crate::defs::parse("TRANSFORM t FROM s GROUP BY g SELECT SUM(a) AS s").expect("parses");
        let shape = route(&def, &columns()).expect("admitted");
        let hidden = hidden_table_ident("trellis", 9);
        client
            .batch_execute(&format!(
                "create schema if not exists trellis; {}; \
                 create table public.t (g integer, s bigint)",
                hidden_table_ddl("trellis", 9, &shape)
            ))
            .await
            .expect("tables");
        let plan = GroupTargetPlan::for_join(
            "public.t",
            hidden.clone(),
            "trellis_test_t_upsert",
            None,
            Vec::new(),
            shape,
            Writer::JoinTarget,
            None,
            String::new(),
        );
        let stage = |rows: &str| {
            format!(
                "insert into {} (g, __txid, __lsn, __n, __c1, __s1) \
                 select g, pg_current_xact_id(), '0/10', n, c, s from (values {rows}) \
                     as v(g, n, c, s)",
                plan.staged
            )
        };
        let rows_sql =
            format!("select g, __n, __count_1, __sum_1::bigint from {hidden} order by ctid");
        type Row = (Option<i32>, i64, i64, i64);
        let read = |rows: Vec<tokio_postgres::Row>| -> Vec<Row> {
            rows.iter()
                .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
                .collect()
        };

        // An empty `T`: groups staged out of order, a zero one and the
        // `NULL` one among them, each inserted, in group order.
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        txn.batch_execute(&plan.staged_ddl()).await.expect("staged");
        let descending: Vec<String> = (1..=40)
            .rev()
            .map(|g| format!("({g}, 1, 1, {g})"))
            .collect();
        txn.batch_execute(&stage(&format!(
            "{}, (null::integer, 2, 2, 7), (41, 0, 0, 0)",
            descending.join(", ")
        )))
        .await
        .expect("stage");
        upsert_join_build_groups(&txn, &plan).await.expect("upsert");
        let rows = read(txn.query(&rows_sql, &[]).await.expect("rows"));
        let mut expected: Vec<Row> = (1..=40).map(|g| (Some(g), 1, 1, i64::from(g))).collect();
        expected.push((Some(41), 0, 0, 0));
        expected.push((None, 2, 2, 7));
        assert_eq!(rows, expected, "every staged group, in group order");
        txn.commit().await.expect("commit");

        // Over those rows: group 1 and the `NULL` group add, as does group
        // 41 to its zero row, and group 2's zero delta leaves its row as it
        // was.
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        txn.batch_execute(&plan.staged_ddl()).await.expect("staged");
        txn.batch_execute(&stage(
            "(1, 1, 1, 5), (1, 1, 1, 6), (2, 0, 0, 0), (41, 1, 1, 9), \
             (null::integer, 1, 1, 3)",
        ))
        .await
        .expect("stage");
        let ctid_of_2 = format!("select ctid::text from {hidden} where g = 2");
        let before: String = txn.query_one(&ctid_of_2, &[]).await.expect("ctid").get(0);
        upsert_join_build_groups(&txn, &plan).await.expect("upsert");
        let after: String = txn.query_one(&ctid_of_2, &[]).await.expect("ctid").get(0);
        assert_eq!(before, after, "a zero delta does not rewrite its row");
        let mut changed: Vec<Row> = read(txn.query(&rows_sql, &[]).await.expect("rows"))
            .into_iter()
            .filter(|(g, ..)| matches!(g, None | Some(1) | Some(2) | Some(41)))
            .collect();
        changed.sort();
        assert_eq!(
            changed,
            vec![
                (None, 3, 3, 10),
                (Some(1), 3, 3, 12),
                (Some(2), 1, 1, 2),
                (Some(41), 1, 1, 9)
            ],
            "deltas add to the rows there; no second row for any group"
        );
        // Group 2's row is locked all the same: another writer waits on it.
        let other = connect().await;
        let err = other
            .query(
                &format!("select 1 from {hidden} where g = 2 for update nowait"),
                &[],
            )
            .await
            .expect_err("group 2 is locked");
        assert_eq!(
            err.code(),
            Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE),
            "{err:?}"
        );
        txn.rollback().await.expect("rollback");
    }

    #[test]
    fn shares_partials_between_calls_on_one_argument() {
        let shape = shape(
            "TRANSFORM t FROM s GROUP BY g \
             SELECT SUM(a) AS s, AVG(a) AS v, COUNT(a) AS c, COUNT(b) AS d, COUNT(*) AS n",
        )
        .expect("taken");
        assert_eq!(
            shape.args,
            vec![
                Arg {
                    sql: "s.\"a\"".to_string(),
                    expr: Expr::Column("a".to_string()),
                    summed: true,
                    numeric: false,
                    scale: None,
                    kind: SumKind::Exact,
                    scale_read: false,
                },
                Arg {
                    sql: "s.\"b\"".to_string(),
                    expr: Expr::Column("b".to_string()),
                    summed: false,
                    numeric: false,
                    scale: None,
                    kind: SumKind::Exact,
                    scale_read: false,
                },
            ]
        );
        assert_eq!(
            shape.aggs,
            vec![
                Agg::Sum(0, "bigint"),
                Agg::Avg(0),
                Agg::Count(0),
                Agg::Count(1),
                Agg::CountStar
            ]
        );
    }

    #[test]
    fn hidden_and_visible_tables_hold_what_the_module_doc_says() {
        let mut shape = shape("TRANSFORM t FROM s GROUP BY g SELECT SUM(m) AS s, COUNT(h) AS c")
            .expect("taken");
        assert!(shape.args[0].numeric && !shape.args[1].numeric);
        shape.set_scales(&[Some(2), None]);
        assert_eq!(
            hidden_table_ddl("trellis", 7, &shape),
            "create table \"trellis\".\"agg_7\" (\"g\" integer, __n bigint not null default 0, \
             __count_1 bigint not null default 0, __sum_1 numeric not null default 0, \
             __scales_1 jsonb, \
             __count_2 bigint not null default 0, __basis pg_snapshot, __stamp bigint, \
             __zero boolean not null generated always as \
             (__n = 0 and __count_1 = 0 and __sum_1 = 0 and __scales_1 is null \
             and __count_2 = 0) stored, \
             unique nulls not distinct (\"g\")); \
             create index on \"trellis\".\"agg_7\" (\"g\") where __zero;\n\
             comment on column \"trellis\".\"agg_7\".__scales_1 is '2';\n"
        );
        assert_eq!(
            target_table_ddl("\"public\".\"t\"", &shape),
            "create table \"public\".\"t\" (\"g\" integer, \"s\" numeric, \"c\" bigint, \
             unique nulls not distinct (\"g\"))"
        );
        assert_eq!(
            drop_hidden_table_sql("trellis", 7),
            "drop table if exists \"trellis\".\"agg_7\""
        );
    }

    /// Postgres's `NUMERIC_TYPMOD_SCALE`, a negative scale included.
    #[test]
    fn a_numeric_type_modifier_declares_its_scale() {
        // `numeric(10,2)`, `numeric(5,0)`, `numeric(5,-2)`, `numeric(1000,1000)`.
        for (typmod, scale) in [
            ((10 << 16) + 2 + 4, 2),
            ((5 << 16) + 4, 0),
            ((5 << 16) + (-2_i32 & 0x7ff) + 4, -2),
            ((1000 << 16) + 1000 + 4, 1000),
        ] {
            assert_eq!(numeric_scale(typmod), scale, "{typmod}");
        }
    }

    /// A reference scale changes only what a map of exceptions holds, never
    /// a value read from it (see "Numeric sums" in the module doc): over
    /// sets of values at the reference scale, at others, special and `NULL`,
    /// each partial under reference scale 2 is the general one (no reference)
    /// less the key `2`, the `SUM` read back is Postgres's `sum()` text, and
    /// the maps add, subtract and multiply as the sets they count. A
    /// mutation that forgets the values at the reference scale is told
    /// apart, a strict build refuses exactly the sets with exceptions, and
    /// the scales a hidden table records read back.
    #[tokio::test]
    async fn a_reference_scale_is_exact_for_any_values() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let text = |sql: String| {
            let client = &client;
            async move {
                client
                    .query_one(&format!("select ({sql})::text"), &[])
                    .await
                    .unwrap_or_else(|e| panic!("{sql}: {e}"))
                    .get::<_, Option<String>>(0)
            }
        };
        let sets: [&[&str]; 9] = [
            &["1.25", "2.50", "3.75"],
            &["1.25", "2.5", "1.12345", "'NaN'", "null"],
            &["1.25", "1.5"],
            &["1.25", "'Infinity'", "'-Infinity'"],
            &["1.25", "'Infinity'"],
            &["'-Infinity'", "2"],
            &["null"],
            &["1.250", "2.5"],
            &["1.25", "-1.25"],
        ];
        let rows = |set: &[&str]| -> String {
            let values: Vec<String> = set.iter().map(|v| format!("({v}::numeric)")).collect();
            format!("(values {}) as v(x)", values.join(", "))
        };
        let part = SumPart::Scales;
        let of = |set: &[&str], scale: Option<i32>| {
            format!(
                "select {} from {}",
                part.of_rows("x", true, "1", scale),
                rows(set)
            )
        };
        // The map counts every value but the finite ones at its reference
        // scale.
        for set in sets {
            assert_eq!(
                text(of(set, Some(2))).await,
                text(format!("nullif(({}) - '2', '{{}}'::jsonb)", of(set, None))).await,
                "{set:?}"
            );
        }
        // The `SUM` read back from the partials is Postgres's, under either
        // reference, and a mutation that drops the reference scale's values
        // (reads a count no larger than the map's) is caught.
        let mut caught = false;
        for set in sets {
            for scale in [Some(2), None] {
                let read = |count: &str| {
                    format!(
                        "select {} from (select {sum} as s, {map} as m, count(x) as c from {rows}) as p \
                         where p.c > 0",
                        sum_value(true, scale, count, &|p| match p {
                            SumPart::Sum => "p.s".to_string(),
                            SumPart::Scales => "p.m".to_string(),
                        }),
                        sum = SumPart::Sum.of_rows("x", true, "1", scale),
                        map = part.of_rows("x", true, "1", scale),
                        rows = rows(set),
                    )
                };
                let expected = text(format!(
                    "select sum(x) from {} having count(x) > 0",
                    rows(set)
                ))
                .await;
                assert_eq!(text(read("p.c")).await, expected, "{set:?} {scale:?}");
                if scale.is_some() {
                    caught |= text(read("0")).await != expected;
                }
            }
        }
        assert!(
            caught,
            "no set tells a read that drops the reference scale apart"
        );
        // Maps add and subtract as the sets they count, and multiply as
        // repeated adds.
        for a in sets {
            for b in sets {
                let both: Vec<&str> = a.iter().chain(b.iter()).copied().collect();
                let (ma, mb, mab) = (of(a, Some(2)), of(b, Some(2)), of(&both, Some(2)));
                let (ma, mb, mab) = (format!("({ma})"), format!("({mb})"), format!("({mab})"));
                assert_eq!(
                    text(part.add(&ma, &mb)).await,
                    text(mab.clone()).await,
                    "{a:?} + {b:?}"
                );
                assert_eq!(
                    text(part.sub(&mab, &mb)).await,
                    text(ma.clone()).await,
                    "{a:?} + {b:?} - {b:?}"
                );
            }
            let ma = format!("({})", of(a, Some(2)));
            assert_eq!(text(part.times(&ma, "0")).await, None, "{a:?} * 0");
            assert_eq!(
                text(part.times(&ma, "1")).await,
                text(ma.clone()).await,
                "{a:?} * 1"
            );
            assert_eq!(
                text(part.times(&ma, "2")).await,
                text(part.add(&ma, &ma)).await,
                "{a:?} * 2"
            );
        }
        // Totals over maps fold only the non-null ones, with a condition too.
        for (values, condition, expected) in [
            ("(null::jsonb, true)", None, None),
            (
                "('{\"3\": 1}'::jsonb, true), (null, true), ('{\"3\": -1}', true)",
                None,
                None,
            ),
            (
                "('{\"3\": 1}'::jsonb, true), ('{\"NaN\": 2}', false), (null, true)",
                Some("c"),
                Some("{\"3\": 1}"),
            ),
        ] {
            assert_eq!(
                text(format!(
                    "select {} from (values {values}) as v(m, c)",
                    part.total("m", condition)
                ))
                .await
                .as_deref(),
                expected,
                "{values} {condition:?}"
            );
        }
        // A strict build reads `NULL` for a set with no exceptions, and
        // refuses any other with an error the caller recognises.
        for set in sets {
            let general = text(of(set, Some(2))).await;
            let built = client
                .query_one(
                    &format!(
                        "select ({})::text from {}",
                        strict_build_scales("x", 2),
                        rows(set)
                    ),
                    &[],
                )
                .await;
            match built {
                Ok(row) => {
                    assert_eq!(general, None, "{set:?}");
                    assert_eq!(row.get::<_, Option<String>>(0), None, "{set:?}");
                }
                Err(e) => assert!(general.is_some() && is_off_scale(&e), "{set:?}: {e}"),
            }
        }
        // A `JOIN` product's fast paths: a delta map no delta holds is the
        // literal `NULL`, which multiplies to `NULL` and subtracts to the
        // map it is taken from, as a `NULL` column does.
        for a in sets {
            let ma = format!("({})", of(a, Some(2)));
            for n in ["0", "1", "2", "-1"] {
                assert_eq!(text(part.times(NO_SCALES, n)).await, None);
            }
            let nothing = format!("coalesce({NO_SCALES}, {NO_SCALES})");
            assert_eq!(
                text(part.sub(&ma, &nothing)).await,
                text(ma.clone()).await,
                "{a:?} - NULL"
            );
        }
        // `T`'s maps summed apart, over only the terms that hold one, and
        // joined back to their groups, are the totals over every term; a
        // fast path that judged a group by its first term alone is caught.
        let terms = "(values (1, null::jsonb), (1, '{\"3\": 1}'), (2, null), (2, null), \
                     (3, '{\"NaN\": 1}'), (3, '{\"NaN\": -1}'), (4, '{\"5\": 2}'), (4, null), \
                     (5, '{\"3\": 1}'), (5, '{\"3\": 2}')) as v(g, m)";
        let listed =
            |select: String| format!("select array_agg(r order by g)::text from ({select}) r");
        let general = text(listed(format!(
            "select g, {} as m from {terms} group by g",
            part.total("m", None)
        )))
        .await;
        let split = text(listed(format!(
            "select a.g, km.m from (select g from {terms} group by g) a \
             left join (select g, {} as m from {terms} where m is not null group by g) km \
             on array[a.g] = array[km.g]",
            part.total("m", None)
        )))
        .await;
        assert_eq!(split, general);
        let first_term = text(listed(format!(
            "select g, case when (array_agg(m))[1] is null then {NO_SCALES} else {} end as m \
             from {terms} group by g",
            part.total("m", None)
        )))
        .await;
        assert_ne!(first_term, general, "a first-term fast path goes unnoticed");
        // Define reads the scale a column declares, and the hidden table
        // records it for every plan to read back.
        client
            .batch_execute(
                "create schema if not exists trellis; \
                 create table public.s (a numeric(10,2), b numeric, c numeric(5,-2), d integer)",
            )
            .await
            .expect("source");
        let def = crate::defs::parse(
            "TRANSFORM t FROM s GROUP BY d SELECT SUM(a) AS a, SUM(b) AS b, SUM(c) AS c, \
             SUM(a + 1) AS e, COUNT(a) AS n",
        )
        .expect("parses");
        let mut cols = HashMap::new();
        for c in ["a", "b", "c"] {
            cols.insert(c.to_string(), ValueType::Numeric);
        }
        cols.insert("d".to_string(), ValueType::Integer(IntWidth::Int4));
        let mut shape = route(&def, &cols).expect("admitted");
        shape
            .declare_scales(&client, "public.s")
            .await
            .expect("declared scales");
        let scales: Vec<Option<i32>> = shape.args.iter().map(|arg| arg.scale).collect();
        assert_eq!(scales, [Some(2), None, Some(0), None]);
        client
            .batch_execute(&hidden_table_ddl("trellis", 7, &shape))
            .await
            .expect("hidden table");
        assert_eq!(
            stored_scales(&client, "trellis.agg_7", shape.args.len())
                .await
                .expect("stored scales"),
            scales
        );
    }

    /// A leaf's first statement takes the combined settings only in a
    /// session set as Trellis sets its own, with none of the objects their
    /// argument excludes ([`set_leaf_settings`]); each of those turns the
    /// leaf back to the rebuild's three statements. The combined settings
    /// are gone again after [`restore_settings`], and after a failed
    /// statement's rollback.
    #[tokio::test]
    async fn a_leaf_takes_the_combined_settings_only_where_their_argument_holds() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(&format!(
                "create schema if not exists trellis; \
                 create function trellis.trellis_test_wake() returns void \
                     language sql as ''; \
                 {}; {}",
                crate::pool::search_path_sql("trellis"),
                crate::pool::DETERMINISTIC_TEXT_OUTPUT_GUCS
            ))
            .await
            .expect("a session as Trellis sets its own");
        let agree = async |client: &mut tokio_postgres::Client, change: &str| -> bool {
            let txn = crate::fence::begin(client).await.expect("begin");
            txn.batch_execute(change).await.expect("change");
            let agree = leaf_settings_agree(&txn, "trellis").await.expect("check");
            txn.rollback().await.expect("rollback");
            agree
        };
        assert!(agree(&mut client, "").await, "Trellis's own session");
        for change in [
            "set local datestyle = 'German, DMY'",
            "set local timezone = 'America/Los_Angeles'",
            "set local search_path = trellis, public",
            "create function trellis.lower(text) returns text language sql as 'select $1'",
            "create operator trellis.=== (leftarg = integer, rightarg = integer, \
                 function = pg_catalog.int4eq)",
            "create temporary table int4 (x integer)",
            "create temporary table pg_class (x integer)",
            // A relation with no row type, which only `pg_class` lists.
            "create temporary sequence pg_am",
        ] {
            assert!(!agree(&mut client, change).await, "{change}");
        }

        let path = async |txn: &Transaction<'_>| -> String {
            txn.query_one("select current_setting('search_path')", &[])
                .await
                .expect("path")
                .get(0)
        };
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        let saved = set_leaf_settings(&txn).await.expect("set");
        assert_eq!(path(&txn).await, "pg_catalog, pg_temp, trellis");
        restore_settings(&txn, &saved).await.expect("restore");
        assert_eq!(path(&txn).await, "trellis");
        set_leaf_settings(&txn).await.expect("set");
        assert!(txn.batch_execute("select 1 / 0").await.is_err());
        txn.rollback().await.expect("rollback");
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        assert_eq!(
            path(&txn).await,
            "trellis",
            "the failed statement's rollback"
        );
        txn.rollback().await.expect("rollback");
    }
}

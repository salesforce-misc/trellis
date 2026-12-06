//! The independent recompute oracle (design doc §2): renders a
//! [`trellis::dev::defs::ast::TransformDef`]'s formulas back to a `SELECT` against
//! the source and treats Postgres itself as the correctness authority. Uses
//! only the shared components design doc §2 names: the parser AST and a small
//! AST→`SELECT` printer written here, sharing no code with the engine's
//! renderer.
//!
//! # The comparison
//!
//! Per op the persisted target ([`crate::backend::Backend::snapshot`] read back
//! from the maintained target table) is compared with the **SQL oracle**: the
//! definition rendered back to a `SELECT` and run by Postgres itself. The SQL
//! oracle is the authority (ADR-0004: the grammar is an immutable subset of
//! Postgres, so a rendered `SELECT` can never be outgrown by the language). A
//! divergence is a pipeline / apply / fold / ordering bug, or a rendering bug
//! in the engine's compiler, which the independent printer here catches.
//! The exception is a `SUM`/`AVG` over a float or `interval`, whose
//! Postgres `sum()` depends on scan order: [`exact_sums`] computes the exact
//! sum the engine keeps (#1119) from the group's values.
//!
//! # DB access
//!
//! The oracle takes a [`trellis::dev::pool::Pool`] (a connection handle). The oracle
//! *reads*; it never imports `trellis::client`/`trellis::staging` or otherwise
//! drives the maintenance pipeline (that seam is [`crate::backend`]'s alone). A
//! pool connection has Trellis's schema alone on its `search_path`, so the
//! oracle names a definition's source and joined table as the catalog
//! persisted them at define, and computes every expression with the same
//! built-ins the engine's SQL resolves to.

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use trellis::dev::defs::ast::{Expr, KeySpace, Predicate, TransformDef, ValueType};
use trellis::dev::defs::registry;
use trellis::dev::defs::typed_literal;
use trellis::dev::defs::{FloatWidth, IntWidth, PgType};
use trellis::dev::pool::Pool;

use crate::model::{Column, PRIMARY_KEY_VALUE_TYPE, Program, Table, group_key};

mod exact_sums;

/// Why an oracle read failed: a Postgres query error, or no pooled connection.
#[derive(Debug)]
pub struct OracleError(Box<dyn std::error::Error + Send + Sync>);

impl fmt::Display for OracleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "oracle read failed: {}", self.0)
    }
}

impl<E: std::error::Error + Send + Sync + 'static> From<E> for OracleError {
    fn from(err: E) -> Self {
        OracleError(Box::new(err))
    }
}

/// One logical target's rows: `pk (rendered text) -> column -> value
/// (rendered text, `None` is SQL `NULL`)`. Matches the inner shape of
/// [`crate::backend::Snapshot`], and always excludes the primary-key column
/// itself (the pk is the row key, so carrying it as a column too would show
/// up as a spurious divergence against the SQL oracle, which keys by
/// pk but never emits it as a field).
pub type Rows = BTreeMap<String, BTreeMap<String, Option<String>>>;

/// How two rendered-text cell values are judged equal (design doc §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Comparison {
    /// Byte-exact text equality — int, text, date, timestamp, uuid, boolean.
    Exact,
    /// Decimal by value, ignoring scale (`2.50 ≡ 2.5`).
    DecimalByValue,
    /// A `real` (parsed as one) or `double precision` by value, by
    /// Postgres's float equality ([`postgres_float_equal`]: `NaN = NaN`,
    /// `-0 = 0`). Exact: a float expression is Postgres's own on both sides,
    /// a `MIN`/`MAX` a stored value, and a `SUM`/`AVG` the exact sum rounded
    /// once ([`exact_sums`]), so the bits agree.
    FloatByValue(FloatWidth),
    /// `interval` by value, as Postgres's `=` compares it: a month is 30
    /// days and a day 24 hours, so `1 day 02:00:00`, `26:00:00` and
    /// `1 day 120 minutes` are one value ([`interval_micros`]). Only an
    /// aggregate's field compares this way, a `SUM`/`AVG` included
    /// (ADR-0020: it holds an equal value, so `1 mon` and `30 days` are no
    /// divergence); a 1-1 field holds the source's exact text.
    IntervalByValue,
}

impl Comparison {
    /// The comparison a column of `value_type` uses.
    fn for_type(value_type: ValueType) -> Comparison {
        match value_type {
            ValueType::Numeric => Comparison::DecimalByValue,
            // An exact integer has exactly one text rendering
            // per value on both sides — Postgres's `int4out` and Rust's
            // `i64` `Display` agree character for character — so byte-exact
            // comparison is both correct *and* strictly stronger than
            // `DecimalByValue` here: it would catch a scale or padding
            // difference that a by-value decimal compare would forgive, and
            // for this type any such difference is a real bug.
            ValueType::Integer(_) => Comparison::Exact,
            ValueType::Float(width) => Comparison::FloatByValue(width),
            // `Other` is passthrough-only (no arithmetic, no
            // scale-insensitive semantics defined for it yet), same footing
            // as `Text`/`Boolean`/`Uuid` — byte-exact text equality is the
            // right default until a family's own epic child teaches it
            // something more specific.
            ValueType::Text | ValueType::Boolean | ValueType::Uuid | ValueType::Other(_) => {
                Comparison::Exact
            }
        }
    }

    /// The comparison a field of `value_type` uses in a target of
    /// `key_space` (ADR-0020): an aggregate's field holds an equal value
    /// ([`Comparison::for_type`], and an `interval` by value), any other
    /// target's field its source's exact text.
    fn for_field(value_type: ValueType, key_space: &KeySpace) -> Comparison {
        match (value_type, key_space) {
            (ValueType::Other(PgType::Interval), KeySpace::Aggregate { .. }) => {
                Comparison::IntervalByValue
            }
            (_, KeySpace::Aggregate { .. }) => Comparison::for_type(value_type),
            _ => Comparison::Exact,
        }
    }

    fn equal(self, expected: &Option<String>, got: &Option<String>) -> bool {
        match self {
            Comparison::Exact => expected == got,
            Comparison::IntervalByValue => match (expected, got) {
                (None, None) => true,
                (Some(a), Some(b)) => match (interval_micros(a), interval_micros(b)) {
                    (Some(a), Some(b)) => a == b,
                    // Text this parser doesn't read compares exactly, so a
                    // difference still surfaces.
                    _ => a == b,
                },
                _ => false,
            },
            Comparison::DecimalByValue => match (expected, got) {
                (None, None) => true,
                (Some(a), Some(b)) => decimal_text(a) == decimal_text(b),
                _ => false,
            },
            Comparison::FloatByValue(width) => match (expected, got) {
                (None, None) => true,
                (Some(a), Some(b)) => {
                    let parse = |text: &str| match width {
                        FloatWidth::Float4 => text.parse::<f32>().ok().map(f64::from),
                        FloatWidth::Float8 => text.parse::<f64>().ok(),
                    };
                    match (parse(a), parse(b)) {
                        (Some(a), Some(b)) => postgres_float_equal(a, b),
                        // Text that isn't a float (an oracle raise) compares
                        // exactly, so a difference still surfaces.
                        _ => a == b,
                    }
                }
                _ => false,
            },
        }
    }
}

/// An `interval`'s text, as `IntervalStyle = postgres` prints it (the
/// harness's connections pin it), as the one number Postgres's `=` and
/// ordering compare (`interval_cmp_value`): microseconds, a month counting
/// 30 days and a day 24 hours. `None` for text it doesn't read.
///
/// The text is a list of `<number> <unit>` pairs (`year`, `mon`, `day` and
/// the smaller units Postgres reads on input) and at most one
/// `[+-]HH:MM:SS[.f]`, each signed on its own (`-1 days +19:00:00` is minus
/// five hours).
fn interval_micros(text: &str) -> Option<i128> {
    const DAY: i128 = 86_400_000_000;
    let mut total: i128 = 0;
    let mut tokens = text.split_whitespace();
    while let Some(token) = tokens.next() {
        if token.contains(':') {
            let (negative, clock) = match token.as_bytes()[0] {
                b'-' => (true, &token[1..]),
                b'+' => (false, &token[1..]),
                _ => (false, token),
            };
            let mut parts = clock.split(':');
            let hours: i128 = parts.next()?.parse().ok()?;
            let minutes: i128 = parts.next()?.parse().ok()?;
            let seconds = micros_of(parts.next().unwrap_or("0"))?;
            if parts.next().is_some() {
                return None;
            }
            let span = (hours * 60 + minutes) * 60_000_000 + seconds;
            total += if negative { -span } else { span };
            continue;
        }
        let unit = tokens.next()?;
        let unit = unit.strip_suffix('s').unwrap_or(unit);
        let scale: i128 = match unit {
            "year" => 12 * 30 * DAY,
            "mon" | "month" => 30 * DAY,
            "week" => 7 * DAY,
            "day" => DAY,
            "hour" => 3_600_000_000,
            "min" | "minute" => 60_000_000,
            "sec" | "second" => 1_000_000,
            _ => return None,
        };
        let value: i128 = token.parse().ok()?;
        total += value * scale;
    }
    Some(total)
}

/// `SS[.f]` (up to six digits of fraction) in microseconds.
fn micros_of(seconds: &str) -> Option<i128> {
    let (whole, fraction) = seconds.split_once('.').unwrap_or((seconds, ""));
    if fraction.len() > 6 || !fraction.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let whole: i128 = whole.parse().ok()?;
    let fraction: i128 = format!("{fraction:0<6}").parse().ok()?;
    Some(whole * 1_000_000 + fraction)
}

/// Postgres's float equality: `NaN = NaN` is true (IEEE says false) and
/// `-0 = 0` is true.
fn postgres_float_equal(a: f64, b: f64) -> bool {
    a == b || (a.is_nan() && b.is_nan())
}

/// A decimal's text with its scale and sign-of-zero normalized away, so two
/// spellings of one value (`2.50`, `2.5`, `-0`, `0.0`) compare equal. Text that
/// is not a plain decimal is returned as is, so a genuine difference still
/// surfaces rather than being swallowed.
fn decimal_text(text: &str) -> String {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let plain = !digits.is_empty()
        && digits.chars().all(|c| c.is_ascii_digit() || c == '.')
        && digits.matches('.').count() <= 1;
    if !plain {
        return text.to_string();
    }
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    let int = int.trim_start_matches('0');
    let frac = frac.trim_end_matches('0');
    if int.is_empty() && frac.is_empty() {
        return "0".to_string();
    }
    format!(
        "{}{}{}{}",
        if negative { "-" } else { "" },
        if int.is_empty() { "0" } else { int },
        if frac.is_empty() { "" } else { "." },
        frac
    )
}

/// One differing cell, row, or column found while comparing a candidate
/// rendering against the SQL-oracle authority. `expected` is always the SQL
/// oracle's value; `got` is the persisted target's.
#[derive(Debug, Clone, PartialEq)]
pub enum Divergence {
    Cell {
        table: String,
        pk: String,
        column: String,
        expected: Option<String>,
        got: Option<String>,
    },
    /// A row the SQL oracle produced but the candidate is missing.
    MissingRow { table: String, pk: String },
    /// A row the candidate has but the SQL oracle did not produce.
    ExtraRow { table: String, pk: String },
    /// A column the SQL oracle produced but the candidate's row is missing.
    MissingColumn {
        table: String,
        pk: String,
        column: String,
    },
    /// A column the candidate's row has but the SQL oracle did not produce.
    ExtraColumn {
        table: String,
        pk: String,
        column: String,
    },
}

fn show(value: &Option<String>) -> String {
    match value {
        Some(text) => text.clone(),
        None => "NULL".to_string(),
    }
}

impl fmt::Display for Divergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Divergence::Cell {
                table,
                pk,
                column,
                expected,
                got,
            } => write!(
                f,
                "{table}[{pk}].{column}: expected={} got={}",
                show(expected),
                show(got)
            ),
            Divergence::MissingRow { table, pk } => {
                write!(
                    f,
                    "{table}[{pk}]: present in SQL oracle, absent in candidate"
                )
            }
            Divergence::ExtraRow { table, pk } => {
                write!(
                    f,
                    "{table}[{pk}]: present in candidate, absent in SQL oracle"
                )
            }
            Divergence::MissingColumn { table, pk, column } => write!(
                f,
                "{table}[{pk}].{column}: present in SQL oracle, absent in candidate"
            ),
            Divergence::ExtraColumn { table, pk, column } => write!(
                f,
                "{table}[{pk}].{column}: present in candidate, absent in SQL oracle"
            ),
        }
    }
}

/// The result of comparing one definition's persisted target with the SQL
/// oracle. Prints the whole [`Program`] on any divergence: a diff without the
/// program is unactionable (design doc §5).
#[derive(Debug, Clone)]
pub struct OracleReport {
    /// `persisted target ≠ SQL oracle`: a pipeline/apply/fold/ordering bug, or
    /// a rendering bug in the engine's compiler.
    pub target_vs_sql: Vec<Divergence>,
    /// One line per definition of the program: its status and, if it has
    /// one, why it paused. Filled in by the run that found the divergence
    /// ([`OracleReport::with_definition_states`]), so a target that stopped
    /// following its source says so in the report.
    definition_states: Vec<String>,
    program: String,
}

impl OracleReport {
    /// This report with `states` (one rendered line per definition) printed
    /// beside the divergences.
    pub fn with_definition_states(mut self, states: Vec<String>) -> Self {
        self.definition_states = states;
        self
    }

    /// A report over `target_vs_sql` and no program, for the tests of what
    /// wraps one.
    #[cfg(test)]
    pub(crate) fn for_test(target_vs_sql: Vec<Divergence>) -> Self {
        OracleReport {
            target_vs_sql,
            definition_states: Vec::new(),
            program: "<program>".to_string(),
        }
    }

    /// Whether the comparison diverged.
    pub fn diverged(&self) -> bool {
        !self.target_vs_sql.is_empty()
    }
}

impl fmt::Display for OracleReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.diverged() {
            return write!(f, "no divergence");
        }
        writeln!(f, "target != SQL oracle:")?;
        for divergence in &self.target_vs_sql {
            writeln!(f, "  {divergence}")?;
        }
        if !self.definition_states.is_empty() {
            writeln!(f, "definitions:")?;
            for state in &self.definition_states {
                writeln!(f, "  {state}")?;
            }
        }
        write!(f, "program:\n{}", self.program)
    }
}

/// Quotes a Postgres identifier for safe interpolation into rendered SQL,
/// mirroring `trellis::pool`'s own (crate-private) helper of the same name.
fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Renders a calculated-field expression back to Postgres SQL text.
///
/// Deliberately independent of
/// `trellis::dev::defs::oracle::render_expr_sql` — the oracle's whole value is that
/// its `SELECT` shares no code with the thing it checks (both happen to
/// choose the same idiomatic rendering — quoted identifiers, an explicit cast
/// on every literal, `name(args)` for a function call — independently, not by
/// sharing an implementation). It covers `Operator::GreaterThan`,
/// `Expr::StringLiteral`, and the five scalar functions
/// (`STRPOS`/`OCTET_LENGTH`/`CHAR_LENGTH`/`REGEXP_COUNT`/`COALESCE`) the
/// generator draws (see `crate::generate::DerivedShape`), and the
/// `KeySpace::Aggregate` functions
/// (`SUM`/`COUNT`/`AVG`/`MIN`/`MAX`, plus `BOOL_AND`/`BOOL_OR`, see
/// `crate::generate::AggregateFn`). Every one of those renders as the same generic `name(args)`
/// Postgres call syntax (the fallthrough `FunctionCall` arm below) except `COUNT`'s
/// argument-less `COUNT(*)`, which the grammar's AST carries with an empty
/// `args` list — special-cased so it doesn't fall through to the generic arm
/// and emit the invalid `count()`. Anything still beyond that (a path into
/// another table, which only a `JOIN` reads, rendered by
/// [`render_join_select`] instead) panics naming the missing work rather than guessing (design doc §2
/// "refuse to guess"), so a future widening fails loudly instead of emitting
/// a false differential.
///
/// **Collation.** `>` here is `Numeric, Numeric -> Boolean`
/// (`trellis::dev::defs::registry::OPERATORS` never gives it a `Text` operand), and
/// none of the five scalar functions performs a collation-sensitive
/// comparison: `STRPOS` is a plain substring search (byte/character match,
/// not locale ordering), `OCTET_LENGTH`/`CHAR_LENGTH` just count,
/// `REGEXP_COUNT`'s patterns are drawn only from
/// `generate::strategy::REGEXP_COUNT_PATTERN_POOL` (literal text and
/// `.`/`*`/`+`/`?`/`[...]`/`|`/`^`/`$` — no locale-dependent POSIX bracket
/// classes like `[[:alpha:]]`), and `COALESCE` does no comparison at all (it
/// just returns its first non-`NULL` argument). `SUM`/`COUNT`/`AVG`/`MIN`/
/// `MAX` are likewise all numeric aggregation, and `BOOL_AND`/`BOOL_OR`
/// boolean aggregation, with no text/collation involvement. So unlike a text *ordering* comparison
/// (the load-bearing collation risk), nothing here needs the oracle and the engine's underlying
/// Postgres session pinned to the same collation — there is no ordering comparison in this
/// grammar for the two to disagree about.
fn render_expr(expr: &Expr) -> String {
    match expr {
        Expr::Column(name) | Expr::SourceColumn { column: name, .. } => quote_ident(name),
        Expr::NumberLiteral(text) => text.clone(),
        Expr::StringLiteral(text) => format!("'{}'::text", text.replace('\'', "''")),
        Expr::BooleanLiteral(value) => value.to_string(),
        Expr::Null => "null".to_string(),
        Expr::TypedLiteral { value_type, text } => typed_literal::render_sql(*value_type, text),
        Expr::BinaryOp { op, lhs, rhs } => {
            let symbol = registry::operator_spec(*op).symbol;
            format!("({} {symbol} {})", render_expr(lhs), render_expr(rhs))
        }
        Expr::Negate(operand) => format!("(-({}))", render_expr(operand)),
        Expr::Cast { expr, target } => format!("cast({} as {target})", render_expr(expr)),
        Expr::Not(operand) => format!("(not {})", render_expr(operand)),
        Expr::IsNull { expr, negated } => format!(
            "({} is {}null)",
            render_expr(expr),
            if *negated { "not " } else { "" }
        ),
        Expr::InList {
            expr,
            list,
            negated,
        } => format!(
            "({} {}in ({}))",
            render_expr(expr),
            if *negated { "not " } else { "" },
            list.iter().map(render_expr).collect::<Vec<_>>().join(", ")
        ),
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => format!(
            "({} {}between {} and {})",
            render_expr(expr),
            if *negated { "not " } else { "" },
            render_expr(low),
            render_expr(high)
        ),
        Expr::Case {
            branches,
            otherwise,
        } => render_case(branches, otherwise.as_deref(), render_expr),
        // `COUNT(*)` (mirroring `trellis::dev::defs::oracle::render_expr_sql`'s
        // own special case): the parser's only accepted `COUNT` shape has no
        // argument at all in the AST (`args` is empty), so `*` is rendered
        // back explicitly rather than falling through to the generic
        // `name(args)` arm below, which would emit the invalid `count()`.
        Expr::FunctionCall { name, args } if name == "COUNT" && args.is_empty() => {
            "count(*)".to_string()
        }
        Expr::FunctionCall { name, args } => {
            if let Some((field, operand)) = trellis::dev::defs::ast::as_extract(name, args) {
                return format!("extract({field} from {})", render_expr(operand));
            }
            let rendered_args: Vec<String> = args.iter().map(render_expr).collect();
            format!("{}({})", name.to_lowercase(), rendered_args.join(", "))
        }
    }
}

/// Renders a 1-1 `def` back to `SELECT <pk>, (<expr>) AS <field>, ... FROM
/// <source>`, or an `Aggregate` `def` back to `SELECT (<expr>) AS
/// <field>, ... FROM <source> GROUP BY <group_by>`. Every projection is cast
/// to `text` so the read-back matches the rendered-text shape
/// [`crate::backend::Snapshot`] uses. The `Aggregate` arm renders every field
/// through the same per-field loop as the 1-1 arm — including the
/// grouping-column passthrough field(s) (`SELECT order_id AS order_id, ...`)
/// — rather than special-casing them out of the select list: [`sql_oracle`]
/// is what picks the grouping columns back out of the result by name to build
/// each row's key (see its doc comment), so no separate "leading pk
/// expression" is needed here the way the 1-1 arm needs one for `pk_column`.
///
/// A `WHERE` is the definition's own, verbatim (#2043): `SELECT … WHERE
/// <p> [GROUP BY …]`.
///
/// # Panics
///
/// On a `JOIN` (its own renderers).
fn render_select(def: &TransformDef, pk_column: &str, exact: &ExactFields) -> String {
    let filter = where_sql(def, render_expr);
    match &def.key_space {
        KeySpace::Join(_) | KeySpace::JoinOneToOne(_) => {
            unreachable!("the generator never produces a JOIN definition")
        }
        KeySpace::OneToOne => {
            // A `KEY (...)` source's rows are keyed by its key columns.
            let key = def
                .source_key
                .clone()
                .unwrap_or_else(|| vec![pk_column.to_string()]);
            let mut select_list: Vec<String> = key
                .iter()
                .map(|c| format!("{}::text", quote_ident(c)))
                .collect();
            for field in &def.fields {
                select_list.push(format!(
                    "({})::text as {}",
                    render_expr(&field.expr),
                    quote_ident(&field.name)
                ));
            }
            format!(
                "select {} from {}{filter}",
                select_list.join(", "),
                table_sql(&def.source, def.explicit_source_schema.as_deref())
            )
        }
        KeySpace::Aggregate { group_by } => {
            let select_list: Vec<String> = def
                .fields
                .iter()
                .map(|field| {
                    format!(
                        "({})::text as {}",
                        field_sql(field, exact, &render_expr),
                        quote_ident(&field.name)
                    )
                })
                .collect();
            let group_cols: Vec<String> =
                group_by.iter().map(|k| quote_ident(k.as_str())).collect();
            format!(
                "select {} from {}{filter} group by {}",
                select_list.join(", "),
                table_sql(&def.source, def.explicit_source_schema.as_deref()),
                group_cols.join(", ")
            )
        }
    }
}

/// ` where (<p>)`, `def`'s `WHERE` rendered by `render` as the definition
/// wrote it, or nothing for `TRUE`. The parentheses let a caller append
/// ` and <condition>`.
fn where_sql(def: &TransformDef, render: fn(&Expr) -> String) -> String {
    match &def.predicate {
        Predicate::True => String::new(),
        Predicate::Filter(expr) => format!(" where ({})", render(expr)),
    }
}

/// The fields of a definition the oracle sums exactly ([`exact_sums`]):
/// each `SUM`/`AVG` whose argument is `real`, `double precision` or
/// `interval`, by name.
type ExactFields = HashMap<String, (exact_sums::Kind, exact_sums::Func)>;

/// The argument of a top-level `SUM`/`AVG` call, and which it is.
fn sum_or_avg_argument(expr: &Expr) -> Option<(&Expr, exact_sums::Func)> {
    match expr {
        Expr::FunctionCall { name, args } if args.len() == 1 => match name.as_str() {
            "SUM" => Some((&args[0], exact_sums::Func::Sum)),
            "AVG" => Some((&args[0], exact_sums::Func::Avg)),
            _ => None,
        },
        _ => None,
    }
}

/// `def`'s exact-sum fields, the type of each `SUM`/`AVG` argument read off
/// Postgres's description of `select (<argument>) from <from>`. A call
/// nested in a larger expression isn't modelled: one over a float or
/// `interval` panics, naming the missing work, rather than letting
/// Postgres's own `sum()` stand in for the exact sum.
async fn exact_fields(
    client: &tokio_postgres::Client,
    def: &TransformDef,
    render: &dyn Fn(&Expr) -> String,
    from: &str,
) -> Result<ExactFields, OracleError> {
    use tokio_postgres::types::Type;
    let kind_of = async |arg: &Expr| -> Result<Option<exact_sums::Kind>, OracleError> {
        let probe = format!("select ({}) from {from}", render(arg));
        let statement = client.prepare(&probe).await?;
        let pg_type = statement.columns()[0].type_();
        Ok(if *pg_type == Type::FLOAT4 {
            Some(exact_sums::Kind::Real)
        } else if *pg_type == Type::FLOAT8 {
            Some(exact_sums::Kind::Double)
        } else if *pg_type == Type::INTERVAL {
            Some(exact_sums::Kind::Interval)
        } else {
            None
        })
    };
    let mut exact = ExactFields::new();
    for field in &def.fields {
        if let Some((arg, func)) = sum_or_avg_argument(&field.expr) {
            if let Some(kind) = kind_of(arg).await? {
                exact.insert(field.name.clone(), (kind, func));
            }
            continue;
        }
        let mut nested = Vec::new();
        collect_sum_or_avg(&field.expr, &mut nested);
        for arg in nested {
            assert!(
                kind_of(arg).await?.is_none(),
                "oracle: {:?}'s field {:?} nests a SUM/AVG over a float or interval in an \
                 expression; the exact-sum oracle models only a top-level call",
                def.target,
                field.name
            );
        }
    }
    Ok(exact)
}

/// Every `SUM`/`AVG` argument within `expr`.
fn collect_sum_or_avg<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Some((arg, _)) = sum_or_avg_argument(expr) {
        out.push(arg);
    }
    for child in expr.children() {
        collect_sum_or_avg(child, out);
    }
}

/// A field's select-list expression: the group's argument values as text,
/// comma-separated, for an exact-sum field ([`evaluate_exact`] sums them),
/// else the field rendered by `render`.
fn field_sql(
    field: &trellis::dev::defs::ast::FieldDef,
    exact: &ExactFields,
    render: &dyn Fn(&Expr) -> String,
) -> String {
    match sum_or_avg_argument(&field.expr) {
        Some((arg, _)) if exact.contains_key(&field.name) => {
            format!("array_to_string(array_agg(({})::text), ',')", render(arg))
        }
        _ => render(&field.expr),
    }
}

/// Replaces each exact-sum cell of `rows` (its group's values, as
/// [`field_sql`] gathers them) with the field's value ([`exact_sums::evaluate`]).
async fn evaluate_exact(
    client: &tokio_postgres::Client,
    rows: &mut Rows,
    exact: &ExactFields,
) -> Result<(), OracleError> {
    if exact.is_empty() {
        return Ok(());
    }
    let pg17: bool = client
        .query_one(
            "select current_setting('server_version_num')::int >= 170000",
            &[],
        )
        .await?
        .get(0);
    for by_column in rows.values_mut() {
        for (name, (kind, func)) in exact {
            let Some(cell) = by_column.get_mut(name) else {
                continue;
            };
            let gathered = cell.take().unwrap_or_default();
            let values: Vec<&str> = gathered.split(',').filter(|v| !v.is_empty()).collect();
            *cell = exact_sums::evaluate(*kind, *func, &values, pg17);
        }
    }
    Ok(())
}

/// How an exact-sum field's cell compares.
fn exact_comparison(kind: exact_sums::Kind, func: exact_sums::Func) -> Comparison {
    match (kind, func) {
        // An aggregate holds an equal value (ADR-0020), so a sum or average
        // moving to an equal value in other fields (`30 days` to `1 mon`)
        // is no divergence.
        (exact_sums::Kind::Interval, _) => Comparison::IntervalByValue,
        (exact_sums::Kind::Real, exact_sums::Func::Sum) => {
            Comparison::FloatByValue(FloatWidth::Float4)
        }
        _ => Comparison::FloatByValue(FloatWidth::Float8),
    }
}

/// A table reference for a `FROM`/`JOIN`: `"schema"."table"` when the
/// schema is known, the bare quoted name otherwise. A column reference
/// qualified by the bare table name (`"fa"."k"`) still reads it.
fn table_sql(table: &str, schema: Option<&str>) -> String {
    match schema {
        Some(schema) => format!("{}.{}", quote_ident(schema), quote_ident(table)),
        None => quote_ident(table),
    }
}

/// `def` with its source and a `JOIN`'s joined table qualified the way the
/// catalog persisted them at define, or `def` as it is when it isn't
/// installed. The oracle reads on a Trellis connection, whose `search_path`
/// holds Trellis's schema alone, so a bare name the definition resolved
/// through the target schema or `public` wouldn't resolve there.
async fn as_persisted(
    client: &tokio_postgres::Client,
    def: &TransformDef,
) -> Result<TransformDef, OracleError> {
    let mut def = def.clone();
    let Some(row) = client
        .query_opt(
            "select source_table, join_table from transform_definitions \
             where split_part(target_table, '.', 2) = $1",
            &[&def.target],
        )
        .await?
    else {
        return Ok(def);
    };
    let schema_of = |qualified: &str| qualified.split_once('.').map(|(s, _)| s.to_string());
    if def.explicit_source_schema.is_none() {
        def.explicit_source_schema = schema_of(row.get::<_, &str>(0));
    }
    if let (KeySpace::Join(join) | KeySpace::JoinOneToOne(join), Some(joined)) =
        (&mut def.key_space, row.get::<_, Option<&str>>(1))
        && join.joins[0].explicit_right_schema.is_none()
    {
        join.joins[0].explicit_right_schema = schema_of(joined);
    }
    // A star's joined tables past the first (`definition_join_tables`).
    if let KeySpace::Join(join) | KeySpace::JoinOneToOne(join) = &mut def.key_space
        && join.joins.len() > 1
    {
        let later = client
            .query(
                "select j.position, j.table_name from definition_join_tables j \
                 join transform_definitions d on d.id = j.transform_id \
                 where split_part(d.target_table, '.', 2) = $1",
                &[&def.target],
            )
            .await?;
        for row in later {
            let position = usize::try_from(row.get::<_, i16>(0)).expect("position >= 2");
            if let Some(joined) = join.joins.get_mut(position - 1)
                && joined.explicit_right_schema.is_none()
            {
                joined.explicit_right_schema = schema_of(row.get::<_, &str>(1));
            }
        }
    }
    Ok(def)
}

/// Runs `def` rendered as a `SELECT` (see [`render_select`]) in `pool`'s
/// cluster and reads the result back into field-only [`Rows`] keyed by the
/// primary key (1-1) or the grouping columns' composite [`group_key`]
/// (`Aggregate`). The authority side of the comparison.
///
/// For an `Aggregate` def, `pk_column` is unused: there is no single leading
/// pk expression in the rendered `SELECT` (see [`render_select`]'s doc
/// comment), so this instead locates each `group_by` column by name among
/// `def.fields` (every grouping column has a passthrough field of the same
/// name — enforced by `defs::validate::validate`'s
/// `GroupingColumnFieldMustBePassthrough` check) and excludes it from the
/// row's own `by_column` map, exactly as [`target_fields`] excludes the 1-1
/// pk column.
pub async fn sql_oracle(
    pool: &Pool,
    def: &TransformDef,
    pk_column: &str,
) -> Result<Rows, OracleError> {
    Ok(sql_oracle_exact(pool, def, pk_column).await?.0)
}

/// [`sql_oracle`], and the definition's exact-sum fields ([`exact_fields`]).
async fn sql_oracle_exact(
    pool: &Pool,
    def: &TransformDef,
    pk_column: &str,
) -> Result<(Rows, ExactFields), OracleError> {
    let client = pool.get().await?;
    let def = &as_persisted(&client, def).await?;
    let exact = match def.key_space {
        KeySpace::Aggregate { .. } => {
            let from = table_sql(&def.source, def.explicit_source_schema.as_deref());
            exact_fields(&client, def, &render_expr, &from).await?
        }
        _ => ExactFields::new(),
    };
    let sql = render_select(def, pk_column, &exact);
    let db_rows = client.query(sql.as_str(), &[]).await?;

    match &def.key_space {
        KeySpace::Join(_) | KeySpace::JoinOneToOne(_) => {
            unreachable!("the generator never produces a JOIN definition")
        }
        KeySpace::OneToOne => {
            let mut rows: Rows = BTreeMap::new();
            let key_len = def.source_key.as_ref().map_or(1, Vec::len);
            for db_row in db_rows {
                let pk = match &def.source_key {
                    // Keyed exactly as `read_keyed_table` keys the target.
                    Some(_) => crate::model::source_key_text(
                        &(0..key_len).map(|i| db_row.get(i)).collect::<Vec<_>>(),
                    ),
                    None => {
                        let pk: Option<String> = db_row.get(0);
                        pk.expect("primary key column is never NULL")
                    }
                };
                let mut by_column = BTreeMap::new();
                for (i, field) in def.fields.iter().enumerate() {
                    by_column.insert(
                        field.name.clone(),
                        db_row.get::<_, Option<String>>(i + key_len),
                    );
                }
                rows.insert(pk, by_column);
            }
            Ok((rows, exact))
        }
        KeySpace::Aggregate { group_by } => {
            let mut rows: Rows = BTreeMap::new();
            for db_row in db_rows {
                let values: Vec<Option<String>> = (0..def.fields.len())
                    .map(|i| db_row.get::<_, Option<String>>(i))
                    .collect();
                let group_values: Vec<Option<String>> = group_by
                    .iter()
                    .map(|key| {
                        let column = key.as_str();
                        let index = def
                            .fields
                            .iter()
                            .position(|f| f.name == column)
                            .unwrap_or_else(|| {
                                panic!(
                                    "oracle: GROUP BY column {column:?} has no matching \
                                     passthrough field on {:?} — a generator bug, or a \
                                     definition that should have failed validation",
                                    def.target
                                )
                            });
                        values[index].clone()
                    })
                    .collect();
                let key = group_key(&group_values);
                let mut by_column = BTreeMap::new();
                for (field, value) in def.fields.iter().zip(values) {
                    if group_by.iter().any(|k| k.as_str() == field.name) {
                        continue;
                    }
                    by_column.insert(field.name.clone(), value);
                }
                rows.insert(key, by_column);
            }
            evaluate_exact(&client, &mut rows, &exact).await?;
            Ok((rows, exact))
        }
    }
}

/// A plain 1-1 `def`'s rows computed one source row at a time, as the engine
/// computes them: the rows whose fields Postgres computes, and the keys of
/// the rows a field raises a data exception for (SQLSTATE class `22`:
/// `division by zero`, an overflow), which the engine holds in quarantine
/// rather than apply. One `SELECT` over the source aborts on the first such
/// row, so this runs that `SELECT` first and reads row by row only when it
/// raises. The held-key run's oracle
/// ([`crate::run::run_convergence_with_held_keys`]).
pub async fn sql_oracle_per_row(
    pool: &Pool,
    def: &TransformDef,
    pk_column: &str,
) -> Result<(Rows, std::collections::BTreeSet<String>), OracleError> {
    assert!(
        matches!(def.key_space, KeySpace::OneToOne) && def.source_key.is_none(),
        "the per-row oracle models a plain 1-1 definition over a primary key only"
    );
    let mut raised = std::collections::BTreeSet::new();
    match sql_oracle(pool, def, pk_column).await {
        Ok(rows) => return Ok((rows, raised)),
        Err(err) if !is_data_exception(&err) => return Err(err),
        Err(_) => {}
    }
    let client = pool.get().await?;
    let def = &as_persisted(&client, def).await?;
    let source = table_sql(&def.source, def.explicit_source_schema.as_deref());
    let pk = quote_ident(pk_column);
    let keys = client
        .query(
            format!("select {pk}::text from {source} order by {pk}").as_str(),
            &[],
        )
        .await?;
    // A filtered select already ends in ` where (<p>)` ([`where_sql`]).
    let filtered = def.predicate != Predicate::True;
    let one_row = format!(
        "{} {} {pk}::text = $1",
        render_select(def, pk_column, &ExactFields::new()),
        if filtered { "and" } else { "where" }
    );
    let mut rows: Rows = BTreeMap::new();
    for key in keys {
        let key: String = key.get(0);
        match client.query_opt(one_row.as_str(), &[&key]).await {
            Ok(Some(db_row)) => {
                let mut by_column = BTreeMap::new();
                for (i, field) in def.fields.iter().enumerate() {
                    by_column.insert(field.name.clone(), db_row.get::<_, Option<String>>(i + 1));
                }
                rows.insert(key, by_column);
            }
            // The row fails the `WHERE`: it has no target row.
            Ok(None) if filtered => {}
            // Deleted since the key list was read: the harness writes nothing
            // while it checks, so this is a bug in the oracle's own reads.
            Ok(None) => panic!("oracle: {key:?} vanished from {source} mid-check"),
            Err(err) if is_pg_data_exception(&err) => {
                raised.insert(key);
            }
            Err(err) => return Err(err.into()),
        }
    }
    Ok((rows, raised))
}

/// [`sql_oracle_per_row`] for a 1-1 `JOIN` or star: the definition's own
/// query ([`render_join_one_to_one_select`]), keyed by the `FROM` table's
/// primary key, and the `FROM` rows whose fields raise a data exception. A
/// field reading a joined table raises for the `FROM` row it is computed
/// on, so every raised key is a key of the `FROM` table. A `FROM` row the
/// query keeps no row for (an unmatched `INNER` position) neither has a row
/// nor raises.
pub async fn join_one_to_one_sql_oracle_per_row(
    pool: &Pool,
    def: &TransformDef,
    pk_column: &str,
) -> Result<(Rows, std::collections::BTreeSet<String>), OracleError> {
    assert!(
        matches!(def.key_space, KeySpace::JoinOneToOne(_)) && def.source_key.is_none(),
        "the per-row JOIN oracle models a 1-1 JOIN over the FROM table's primary key"
    );
    let mut raised = std::collections::BTreeSet::new();
    match join_one_to_one_sql_oracle(pool, def, pk_column, &table_sql).await {
        Ok(rows) => return Ok((rows, raised)),
        Err(err) if !is_data_exception(&err) => return Err(err),
        Err(_) => {}
    }
    let client = pool.get().await?;
    let def = &as_persisted(&client, def).await?;
    let source = table_sql(&def.source, def.explicit_source_schema.as_deref());
    let pk = format!("{}.{}", quote_ident(&def.source), quote_ident(pk_column));
    let keys = client
        .query(
            format!("select {pk}::text from {source} order by 1").as_str(),
            &[],
        )
        .await?;
    let one_row = format!(
        "{} {} {pk}::text = $1",
        render_join_one_to_one_select(def, pk_column),
        if def.predicate == Predicate::True {
            "where"
        } else {
            "and"
        }
    );
    let mut rows: Rows = BTreeMap::new();
    for key in keys {
        let key: String = key.get(0);
        match client.query_opt(one_row.as_str(), &[&key]).await {
            Ok(Some(db_row)) => {
                let by_column = def
                    .fields
                    .iter()
                    .enumerate()
                    .map(|(i, field)| (field.name.clone(), db_row.get::<_, Option<String>>(i + 1)))
                    .collect();
                rows.insert(key, by_column);
            }
            Ok(None) => {}
            Err(err) if is_pg_data_exception(&err) => {
                raised.insert(key);
            }
            Err(err) => return Err(err.into()),
        }
    }
    Ok((rows, raised))
}

/// Diffs a 1-1 `JOIN`'s `target` (its fields, keyed by the `FROM` table's
/// primary key) against `expected`, byte for byte, as [`check_over`] does.
pub fn compare_join_one_to_one(
    program: &Program,
    def: &TransformDef,
    target: &Rows,
    expected: &Rows,
) -> OracleReport {
    OracleReport {
        target_vs_sql: diff(&def.target, expected, target, &|_| Comparison::Exact),
        definition_states: Vec::new(),
        program: format!("{program:#?}"),
    }
}

/// Whether `err` is a Postgres data exception (SQLSTATE class `22`), the
/// class a field's computation raises for a row.
fn is_data_exception(err: &OracleError) -> bool {
    err.0
        .downcast_ref::<tokio_postgres::Error>()
        .is_some_and(is_pg_data_exception)
}

/// [`is_data_exception`] for a query's own error.
fn is_pg_data_exception(err: &tokio_postgres::Error) -> bool {
    err.code().is_some_and(|code| code.code().starts_with("22"))
}

/// Strips the primary-key column from a target's rows as read back by
/// [`crate::backend::Backend::snapshot`], yielding the field-only [`Rows`] the
/// comparison expects. The pk stays as each row's key.
pub fn target_fields(target: &Rows, pk_column: &str) -> Rows {
    target
        .iter()
        .map(|(pk, columns)| {
            let fields = columns
                .iter()
                .filter(|(name, _)| name.as_str() != pk_column)
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect();
            (pk.clone(), fields)
        })
        .collect()
}

/// Diffs a `candidate` rendering against the SQL-oracle `authority`,
/// classifying each cell by the comparison its field's [`ValueType`] uses.
/// A column present on one side and absent on the other is a divergence, not
/// a silent skip (design doc §5).
fn diff(
    table: &str,
    authority: &Rows,
    candidate: &Rows,
    comparison_for: &dyn Fn(&str) -> Comparison,
) -> Vec<Divergence> {
    let mut divergences = Vec::new();

    let mut pks: BTreeMap<&String, ()> = BTreeMap::new();
    for pk in authority.keys().chain(candidate.keys()) {
        pks.insert(pk, ());
    }

    for pk in pks.keys() {
        match (authority.get(*pk), candidate.get(*pk)) {
            (Some(expected), Some(got)) => {
                let mut columns: BTreeMap<&String, ()> = BTreeMap::new();
                for column in expected.keys().chain(got.keys()) {
                    columns.insert(column, ());
                }
                for column in columns.keys() {
                    match (expected.get(*column), got.get(*column)) {
                        (Some(a), Some(b)) => {
                            if !comparison_for(column).equal(a, b) {
                                divergences.push(Divergence::Cell {
                                    table: table.to_string(),
                                    pk: (*pk).clone(),
                                    column: (*column).clone(),
                                    expected: a.clone(),
                                    got: b.clone(),
                                });
                            }
                        }
                        (Some(_), None) => divergences.push(Divergence::MissingColumn {
                            table: table.to_string(),
                            pk: (*pk).clone(),
                            column: (*column).clone(),
                        }),
                        (None, Some(_)) => divergences.push(Divergence::ExtraColumn {
                            table: table.to_string(),
                            pk: (*pk).clone(),
                            column: (*column).clone(),
                        }),
                        (None, None) => unreachable!("column came from the union of both sides"),
                    }
                }
            }
            (Some(_), None) => divergences.push(Divergence::MissingRow {
                table: table.to_string(),
                pk: (*pk).clone(),
            }),
            (None, Some(_)) => divergences.push(Divergence::ExtraRow {
                table: table.to_string(),
                pk: (*pk).clone(),
            }),
            (None, None) => unreachable!("pk came from the union of both sides"),
        }
    }

    divergences
}

/// Compares `def`'s persisted `target` (field-only, see [`target_fields`])
/// with the SQL oracle `sql`, producing an [`OracleReport`].
///
/// A 1-1 target's cells compare byte-exact (ADR-0020: a copy holds its
/// source's exact text). An aggregate's field types drive the per-cell
/// comparison: numeric fields compare by decimal value, floats and
/// intervals by Postgres's equality, the rest byte-exact. This resolves
/// each field's type from `def` and `source_columns` rather than assuming
/// it, so it stays correct as the grammar widens.
pub fn compare(
    program: &Program,
    def: &TransformDef,
    source_columns: &HashMap<String, ValueType>,
    target: &Rows,
    sql: &Rows,
) -> OracleReport {
    let comparisons: HashMap<&str, Comparison> = def
        .fields
        .iter()
        .map(|f| {
            let value_type = field_value_type(&f.expr, source_columns);
            (
                f.name.as_str(),
                Comparison::for_field(value_type, &def.key_space),
            )
        })
        .collect();
    let comparison_for = |column: &str| {
        comparisons
            .get(column)
            .copied()
            .unwrap_or(Comparison::Exact)
    };

    // ADR-0020: an aggregate's group holds an equal value, so a `numeric`
    // key whose text a re-type re-rendered (`0.00` and `0.0`) is one group.
    let (target, sql) = match &def.key_space {
        KeySpace::Aggregate { group_by }
            if group_by
                .iter()
                .any(|c| comparison_for(c) == Comparison::DecimalByValue) =>
        {
            // Both sides hold one row per value (the target's key is its
            // primary key, the oracle's a `GROUP BY`), so two rows keyed
            // alike here is a harness bug that would hide one of them.
            let rekey = |rows: &Rows| -> Rows {
                let rekeyed: Rows = rows
                    .iter()
                    .map(|(key, columns)| {
                        let parts = group_key_parts(key);
                        assert_eq!(parts.len(), group_by.len(), "group key {key:?}");
                        let values: Vec<Option<String>> = group_by
                            .iter()
                            .zip(parts)
                            .map(|(c, part)| match comparison_for(c) {
                                Comparison::DecimalByValue => Some(decimal_key(&part)),
                                _ => Some(part),
                            })
                            .collect();
                        (crate::model::group_key(&values), columns.clone())
                    })
                    .collect();
                assert_eq!(
                    rekeyed.len(),
                    rows.len(),
                    "two groups of one value: {rows:?}"
                );
                rekeyed
            };
            (
                std::borrow::Cow::Owned(rekey(target)),
                std::borrow::Cow::Owned(rekey(sql)),
            )
        }
        _ => (
            std::borrow::Cow::Borrowed(target),
            std::borrow::Cow::Borrowed(sql),
        ),
    };

    OracleReport {
        target_vs_sql: diff(&def.target, &sql, &target, &comparison_for),
        definition_states: Vec::new(),
        program: format!("{program:#?}"),
    }
}

/// The parts [`crate::model::group_key`] joined into `key`, each
/// length-prefixed (a `NULL` part reads as `''`, as it was written).
fn group_key_parts(key: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut rest = key;
    while let Some((len, tail)) = rest.split_once(':') {
        let len: usize = len.parse().expect("a group key part's length");
        parts.push(tail[..len].to_string());
        rest = &tail[len..];
    }
    parts
}

/// `text`, a `numeric`'s rendering, with the trailing zeros of its scale
/// dropped: one text for every rendering of one value.
fn decimal_key(text: &str) -> String {
    match text.split_once('.') {
        Some((whole, fraction)) => match fraction.trim_end_matches('0') {
            "" => whole.to_string(),
            fraction => format!("{whole}.{fraction}"),
        },
        None => text.to_string(),
    }
}

/// The [`ValueType`] a field expression produces, given `source_columns` (the
/// source table's own column types — the same map `check` threads through). Panics on any shape [`render_expr`] also
/// refuses, keeping the two in lockstep so the oracle never infers a type for
/// a shape it can't render.
///
/// The generator draws bare
/// `Expr::Column` passthrough fields over `Text`/`Boolean`/`Uuid` source
/// columns (`SELECT <col> AS <col>`), not just the numeric operands of
/// `total = c1 + c2` — so a `Column` reference is not always Numeric;
/// this looks its actual type up on the source schema.
///
/// `BinaryOp`/`FunctionCall`'s return type is not
/// hardcoded `Numeric` either — it's read off
/// `trellis::dev::defs::registry::operator_spec`/`lookup_function`, the same
/// source of truth the parser and validator already share
/// (ADR-0004), rather than this oracle keeping its own separate copy of
/// "which operator/function returns which type" that could silently drift
/// from the registry's. `COALESCE` is the one function whose return type
/// isn't a fixed registry entry (it types as its *arguments'* common type,
/// exactly as `validate.rs`'s `infer_expr` computes it) — self-recursing into
/// the first argument mirrors that.
///
/// A `FunctionCall` that isn't registered in
/// `registry::FUNCTIONS` (the scalar functions) is also checked against
/// `registry::lookup_aggregate_function` (`SUM`/`COUNT`/`AVG`/`MIN`/`MAX`,
/// `registry::AGGREGATE_FUNCTION_SPECS`) before giving up — both registries'
/// entries happen to return `Numeric` today, but this looks each one up
/// rather than hardcoding that, for the same "don't keep a second, driftable
/// copy of the registry's answer" reason as the scalar-function case above.
fn field_value_type(expr: &Expr, source_columns: &HashMap<String, ValueType>) -> ValueType {
    match expr {
        Expr::Column(name) | Expr::SourceColumn { column: name, .. } => {
            *source_columns.get(name).unwrap_or_else(|| {
                panic!(
                    "oracle: field expression references source column {name:?} that isn't in \
                 source_columns — a generator/caller bug (source_columns must list every column \
                 on the def's actual source table)"
                )
            })
        }
        // Postgres's own literal-typing rule — a bare integral
        // literal is `integer` if it fits, else `bigint`; anything else is
        // `numeric`.
        Expr::NumberLiteral(text) => match text.contains('.') {
            false => match text.parse::<i64>() {
                Ok(value) => ValueType::Integer(IntWidth::narrowest_for(value)),
                Err(_) => ValueType::Numeric,
            },
            true => ValueType::Numeric,
        },
        Expr::StringLiteral(_) => ValueType::Text,
        Expr::BooleanLiteral(_) => ValueType::Boolean,
        // The end-to-end profile never draws a bare `NULL` (`Profile::bare_null`).
        Expr::Null => panic!("oracle: a bare NULL has no type of its own"),
        Expr::TypedLiteral { value_type, .. } => *value_type,
        // `+`'s result type depends on its operands (`int4 +
        // int4` is `integer`, `int4 + numeric` is `numeric`), so it has to
        // be resolved rather than read off a constant.
        Expr::BinaryOp { op, lhs, rhs } => {
            let lhs_t = field_value_type(lhs, source_columns);
            let rhs_t = field_value_type(rhs, source_columns);
            // A float against a bare number literal is the one mixed
            // float/exact comparison define admits: Postgres types the
            // literal as the float.
            let literal_beside_float = registry::is_mixed_float_exact(lhs_t, rhs_t)
                && matches!(
                    (&**lhs, &**rhs),
                    (Expr::NumberLiteral(_), _) | (_, Expr::NumberLiteral(_))
                );
            if literal_beside_float
                && registry::operator_result_type(
                    *op,
                    ValueType::Float(FloatWidth::Float8),
                    ValueType::Float(FloatWidth::Float8),
                ) == Some(ValueType::Boolean)
            {
                return ValueType::Boolean;
            }
            registry::operator_result_type(*op, lhs_t, rhs_t).unwrap_or_else(|| {
                panic!(
                    "oracle: operator {op:?} has no result type for operands \
                     {lhs_t}/{rhs_t} — the generator only ever builds \
                     well-typed expressions"
                )
            })
        }
        // `NULLIF` is typed by its first argument (the generator never draws the
        // pairs Postgres casts it for).
        Expr::FunctionCall { name, args } if name == "COALESCE" || name == "NULLIF" => {
            field_value_type(&args[0], source_columns)
        }
        // `EXTRACT` is an unconstrained `numeric` for any operand.
        Expr::FunctionCall { name, .. } if name == "EXTRACT" => ValueType::Numeric,
        // `MIN`/`MAX` (#1117) are their argument's type, as Postgres's are.
        Expr::FunctionCall { name, args }
            if (name == "MIN" || name == "MAX") && args.len() == 1 =>
        {
            field_value_type(&args[0], source_columns)
        }
        // Likewise for the aggregates — `sum(int4)` is `bigint`,
        // `sum(numeric)` is `numeric`. `COUNT` is excluded on purpose:
        // `registry::aggregate_result_type` deliberately has no row for it
        // (both `COUNT(*)` and `COUNT(<expr>)` are type-agnostic — Postgres
        // accepts any argument type and always returns `bigint`), so its
        // constant `FunctionSpec` return type (below, `Integer(Int8)`) is the
        // right answer regardless of which shape reaches here. Its
        // one-argument form (`COUNT(<col>)`) is why this needs naming rather
        // than falling out of the `args.is_empty()` guard.
        Expr::FunctionCall { name, args }
            if name != "COUNT"
                && registry::lookup_aggregate_function(name).is_some()
                && !args.is_empty() =>
        {
            let arg_t = field_value_type(&args[0], source_columns);
            registry::aggregate_result_type(name, arg_t).unwrap_or_else(|| {
                panic!(
                    "oracle: aggregate {name:?} has no result type for argument \
                     {arg_t} — the generator only ever builds well-typed \
                     expressions"
                )
            })
        }
        Expr::Negate(operand) => {
            let operand_t = field_value_type(operand, source_columns);
            registry::negate_result_type(operand_t).unwrap_or_else(|| {
                panic!("oracle: unary minus has no result type for operand {operand_t}")
            })
        }
        Expr::Cast { target, .. } => *target,
        Expr::Not(_) | Expr::IsNull { .. } | Expr::InList { .. } | Expr::Between { .. } => {
            ValueType::Boolean
        }
        // The results unify as `COALESCE`'s arguments do: an exact numeric
        // beside a float is the float, two integers the wider, otherwise
        // `numeric`; equal types are themselves.
        Expr::Case {
            branches,
            otherwise,
        } => branches
            .iter()
            .map(|(_, result)| result)
            .chain(otherwise.as_deref())
            .map(|result| field_value_type(result, source_columns))
            .reduce(|a, b| match (a, b) {
                _ if a == b => a,
                (ValueType::Float(x), ValueType::Float(y)) => ValueType::Float(x.wider(y)),
                (ValueType::Float(x), _) | (_, ValueType::Float(x)) => ValueType::Float(x),
                (ValueType::Integer(x), ValueType::Integer(y)) => ValueType::Integer(x.wider(y)),
                _ => ValueType::Numeric,
            })
            .expect("a CASE has a branch"),
        Expr::FunctionCall { name, args }
            if registry::function_overloads(name).nth(1).is_some() =>
        {
            let arg_types: Vec<ValueType> = args
                .iter()
                .map(|a| field_value_type(a, source_columns))
                .collect();
            registry::resolve_function(name, &arg_types)
                .unwrap_or_else(|| panic!("oracle: no overload of {name} for {arg_types:?}"))
                .return_type
        }
        Expr::FunctionCall { name, .. } => registry::lookup_function(name)
            .or_else(|| registry::lookup_aggregate_function(name))
            .map(|spec| spec.return_type)
            .unwrap_or_else(|| {
                panic!(
                    "oracle: unknown function {name:?} — the generator only ever builds calls \
                     registered in trellis::dev::defs::registry::FUNCTIONS or \
                     AGGREGATE_FUNCTION_SPECS; extend field_value_type (and render_expr) if \
                     that set ever widens"
                )
            }),
    }
}

/// The type of each of `def`'s fields, in field order: the types of the
/// columns of the target table the engine builds for it. A
/// second instance that reads that target as a source needs them to model it
/// as a [`Table`].
///
/// `source_columns` lists every column of the definition's source table.
pub fn field_types(
    def: &TransformDef,
    source_columns: &HashMap<String, ValueType>,
) -> Vec<(String, ValueType)> {
    def.fields
        .iter()
        .map(|field| {
            (
                field.name.clone(),
                field_value_type(&field.expr, source_columns),
            )
        })
        .collect()
}

/// The SQL oracle of a `JOIN` definition: the definition's own
/// `select … from a [left] join b on … group by …`, each column as text,
/// group columns first in `GROUP BY` order, then every other field.
///
/// # Panics
///
/// If `def` isn't a `JOIN`.
pub fn render_join_select(def: &TransformDef) -> String {
    render_join_select_over(def, &table_sql, &ExactFields::new())
}

/// [`render_join_select`] with each side read from `relation(table)`: the
/// table itself, or a subquery aliased to its name ([`chained_relation`]).
fn render_join_select_over(
    def: &TransformDef,
    relation: &dyn Fn(&str, Option<&str>) -> String,
    exact: &ExactFields,
) -> String {
    let KeySpace::Join(join) = &def.key_space else {
        panic!("render_join_select: {:?} is not a JOIN", def.target);
    };
    let column =
        |table: &str, column: &str| format!("{}.{}", quote_ident(table), quote_ident(column));
    let mut select: Vec<String> = join
        .group_by
        .iter()
        .map(|key| format!("{}::text", column(&key.table, &key.column)))
        .collect();
    for field in &def.fields {
        if join.group_by.iter().any(|key| key.column == field.name) {
            continue;
        }
        select.push(format!(
            "({})::text as {}",
            field_sql(field, exact, &render_join_expr),
            quote_ident(&field.name)
        ));
    }
    let group_by: Vec<String> = join
        .group_by
        .iter()
        .map(|key| column(&key.table, &key.column))
        .collect();
    format!(
        "select {} from {}{} group by {}",
        select.join(", "),
        join_from(def, relation),
        where_sql(def, render_join_expr),
        group_by.join(", ")
    )
}

/// The `FROM` clause of a `JOIN` definition: `a [left] join b on …`, each
/// side read from `relation(table)`.
fn join_from(def: &TransformDef, relation: &dyn Fn(&str, Option<&str>) -> String) -> String {
    let KeySpace::Join(join) = &def.key_space else {
        panic!("join_from: {:?} is not a JOIN", def.target);
    };
    let column =
        |table: &str, column: &str| format!("{}.{}", quote_ident(table), quote_ident(column));
    let on: Vec<String> = join.joins[0]
        .on
        .iter()
        .map(|on| {
            format!(
                "{} = {}",
                column(&on.lhs.table, &on.lhs.column),
                column(&on.rhs.table, &on.rhs.column)
            )
        })
        .collect();
    format!(
        "{} {} {} on {}",
        relation(&def.source, def.explicit_source_schema.as_deref()),
        match join.joins[0].kind {
            trellis::dev::defs::ast::JoinKind::Inner => "join",
            trellis::dev::defs::ast::JoinKind::Left => "left join",
        },
        relation(
            &join.joins[0].right,
            join.joins[0].explicit_right_schema.as_deref()
        ),
        on.join(" and "),
    )
}

/// The SQL oracle of a 1-1 `JOIN` definition (ADR-0021): the definition's own
/// `select … from a [left] join b on …` with no `GROUP BY`, `a`'s primary key
/// first as text, then every field as text. One row per `FROM` row that the
/// join keeps: every one for a `LEFT` join, only the matched ones for an
/// `INNER` join. A star joins every position's table in the definition's
/// order, each clause with its own kind and `ON`, and keeps a `FROM` row
/// that every `INNER` position matches.
///
/// # Panics
///
/// If `def` isn't a 1-1 `JOIN`.
pub fn render_join_one_to_one_select(def: &TransformDef, pk_column: &str) -> String {
    render_join_one_to_one_select_over(def, pk_column, &table_sql)
}

/// [`render_join_one_to_one_select`] with each side read from
/// `relation(table)`, as [`render_join_select_over`].
fn render_join_one_to_one_select_over(
    def: &TransformDef,
    pk_column: &str,
    relation: &dyn Fn(&str, Option<&str>) -> String,
) -> String {
    let KeySpace::JoinOneToOne(join) = &def.key_space else {
        panic!(
            "render_join_one_to_one_select: {:?} is not a 1-1 JOIN",
            def.target
        );
    };
    let column =
        |table: &str, column: &str| format!("{}.{}", quote_ident(table), quote_ident(column));
    let mut select = vec![format!("{}::text", column(&def.source, pk_column))];
    for field in &def.fields {
        select.push(format!(
            "({})::text as {}",
            render_join_expr(&field.expr),
            quote_ident(&field.name)
        ));
    }
    // One clause per position, in the definition's order: each joins one
    // table to the root, so the clauses' order changes no row (the star's
    // metamorphic check, `generate::join_one_to_one::StarCase`).
    let joins: Vec<String> = join
        .joins
        .iter()
        .map(|joined| {
            let on: Vec<String> = joined
                .on
                .iter()
                .map(|on| {
                    format!(
                        "{} = {}",
                        column(&on.lhs.table, &on.lhs.column),
                        column(&on.rhs.table, &on.rhs.column)
                    )
                })
                .collect();
            format!(
                "{} {} on {}",
                match joined.kind {
                    trellis::dev::defs::ast::JoinKind::Inner => "join",
                    trellis::dev::defs::ast::JoinKind::Left => "left join",
                },
                relation(&joined.right, joined.explicit_right_schema.as_deref()),
                on.join(" and ")
            )
        })
        .collect();
    format!(
        "select {} from {} {}{}",
        select.join(", "),
        relation(&def.source, def.explicit_source_schema.as_deref()),
        joins.join(" "),
        where_sql(def, render_join_expr)
    )
}

/// A searched `CASE` as SQL, each part rendered by `render`.
fn render_case(
    branches: &[(Expr, Expr)],
    otherwise: Option<&Expr>,
    render: fn(&Expr) -> String,
) -> String {
    let mut sql = String::from("(case");
    for (condition, result) in branches {
        sql.push_str(&format!(
            " when {} then {}",
            render(condition),
            render(result)
        ));
    }
    if let Some(otherwise) = otherwise {
        sql.push_str(&format!(" else {}", render(otherwise)));
    }
    sql.push_str(" end)");
    sql
}

/// One `JOIN` field expression as SQL: every column is read through the
/// table it names (`a.x`, or a joined `b.y`).
fn render_join_expr(expr: &Expr) -> String {
    match expr {
        Expr::SourceColumn { table, column, .. } => {
            format!("{}.{}", quote_ident(table), quote_ident(column))
        }
        Expr::BinaryOp { op, lhs, rhs } => format!(
            "({} {} {})",
            render_join_expr(lhs),
            registry::operator_spec(*op).symbol,
            render_join_expr(rhs)
        ),
        Expr::Negate(operand) => format!("(-({}))", render_join_expr(operand)),
        Expr::Cast { expr, target } => format!("cast({} as {target})", render_join_expr(expr)),
        Expr::Not(operand) => format!("(not {})", render_join_expr(operand)),
        Expr::IsNull { expr, negated } => format!(
            "({} is {}null)",
            render_join_expr(expr),
            if *negated { "not " } else { "" }
        ),
        Expr::InList {
            expr,
            list,
            negated,
        } => format!(
            "({} {}in ({}))",
            render_join_expr(expr),
            if *negated { "not " } else { "" },
            list.iter()
                .map(render_join_expr)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => format!(
            "({} {}between {} and {})",
            render_join_expr(expr),
            if *negated { "not " } else { "" },
            render_join_expr(low),
            render_join_expr(high)
        ),
        Expr::Case {
            branches,
            otherwise,
        } => render_case(branches, otherwise.as_deref(), render_join_expr),
        Expr::FunctionCall { name, args } if name == "COUNT" && args.is_empty() => {
            "count(*)".to_string()
        }
        Expr::FunctionCall { name, args } => {
            if let Some((field, operand)) = trellis::dev::defs::ast::as_extract(name, args) {
                return format!("extract({field} from {})", render_join_expr(operand));
            }
            format!(
                "{}({})",
                name.to_lowercase(),
                args.iter()
                    .map(render_join_expr)
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
        other => trellis::dev::defs::oracle::render_expr_sql(other),
    }
}

/// Runs [`render_join_select`] and keys its rows the way
/// [`crate::backend::Backend::snapshot`] keys a `JOIN` target's: by the
/// group columns' [`group_key`].
async fn join_sql_oracle(
    pool: &Pool,
    def: &TransformDef,
    relation: &dyn Fn(&str, Option<&str>) -> String,
) -> Result<(Rows, ExactFields), OracleError> {
    let KeySpace::Join(join) = &def.key_space else {
        unreachable!("join_sql_oracle is only called on a JOIN");
    };
    let client = pool.get().await?;
    let def = &as_persisted(&client, def).await?;
    let exact = exact_fields(&client, def, &render_join_expr, &join_from(def, relation)).await?;
    let db_rows = client
        .query(render_join_select_over(def, relation, &exact).as_str(), &[])
        .await?;
    let fields: Vec<&str> = def
        .fields
        .iter()
        .map(|f| f.name.as_str())
        .filter(|name| !join.group_by.iter().any(|key| key.column == *name))
        .collect();
    let groups = join.group_by.len();
    let mut rows: Rows = BTreeMap::new();
    for db_row in db_rows {
        let values: Vec<Option<String>> = (0..groups).map(|i| db_row.get(i)).collect();
        let by_column = fields
            .iter()
            .enumerate()
            .map(|(i, name)| ((*name).to_string(), db_row.get(groups + i)))
            .collect();
        rows.insert(group_key(&values), by_column);
    }
    evaluate_exact(&client, &mut rows, &exact).await?;
    Ok((rows, exact))
}

/// Runs [`render_join_one_to_one_select`] and keys its rows the way
/// [`crate::backend::Backend::snapshot`] keys a 1-1 target's: by `a`'s primary
/// key as text, holding the fields only.
async fn join_one_to_one_sql_oracle(
    pool: &Pool,
    def: &TransformDef,
    pk_column: &str,
    relation: &dyn Fn(&str, Option<&str>) -> String,
) -> Result<Rows, OracleError> {
    let client = pool.get().await?;
    let def = &as_persisted(&client, def).await?;
    let db_rows = client
        .query(
            render_join_one_to_one_select_over(def, pk_column, relation).as_str(),
            &[],
        )
        .await?;
    let mut rows: Rows = BTreeMap::new();
    for db_row in db_rows {
        let pk: Option<String> = db_row.get(0);
        let pk = pk.expect("primary key column is never NULL");
        let by_column = def
            .fields
            .iter()
            .enumerate()
            .map(|(i, field)| (field.name.clone(), db_row.get::<_, Option<String>>(i + 1)))
            .collect();
        // `b`'s side of the `ON` holds a unique key, so a `FROM` row joins
        // at most one `b` row; a second would be lost in the map.
        let repeated = rows.insert(pk.clone(), by_column).is_some();
        assert!(
            !repeated,
            "{}: the query yields `a` row {pk} twice",
            def.target
        );
    }
    Ok(rows)
}

/// Runs the comparison for `def`: reads the SQL oracle from `pool`, strips
/// the pk column from the caller-supplied persisted `target` rows (as read back
/// by [`crate::backend::Backend::snapshot`]), and diffs them.
pub async fn check(
    pool: &Pool,
    program: &Program,
    def: &TransformDef,
    pk_column: &str,
    source_columns: &HashMap<String, ValueType>,
    target: &Rows,
) -> Result<OracleReport, OracleError> {
    check_over(pool, program, &[], def, pk_column, source_columns, target).await
}

/// The plain 1-1 target `def` writes, as a [`Table`]: `source`'s primary key
/// and a column per field, typed as define types it. What a definition that
/// reads that target reads.
pub fn one_to_one_target_table(def: &TransformDef, source: &Table) -> Table {
    let source_columns: HashMap<String, ValueType> = source
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.value_type))
        .collect();
    let mut columns = vec![Column {
        name: source.pk_col.clone(),
        value_type: PRIMARY_KEY_VALUE_TYPE,
    }];
    columns.extend(
        field_types(def, &source_columns)
            .into_iter()
            .map(|(name, value_type)| Column { name, value_type }),
    );
    Table {
        name: def.target.clone(),
        pk_col: source.pk_col.clone(),
        columns,
        unique_cols: Vec::new(),
        unique_sets: Vec::new(),
        partitioning: None,
        source_key: None,
    }
}

/// How a `JOIN`'s oracle reads `table` (qualified by `schema` when known, as
/// [`table_sql`]): the table itself, or, when it is the
/// target of a plain 1-1 definition in `upstreams`, that definition's own
/// query over its source, aliased to the target's name. So a `JOIN` over
/// another definition's target is checked against its query written over the
/// upstream's query, which holds once both have converged, and an upstream
/// target that went wrong can't hide the `JOIN`'s own divergence. An
/// upstream's source is read through its `explicit_source_schema`, so
/// `upstreams` come from [`as_persisted`] when the session's `search_path`
/// is Trellis's schema alone.
///
/// # Panics
///
/// If an upstream's source isn't one of `program`'s tables: a chain of more
/// than one hop is outside what the generator draws.
pub fn chained_relation(
    program: &Program,
    upstreams: &[TransformDef],
    table: &str,
    schema: Option<&str>,
) -> String {
    let Some(upstream) = upstreams
        .iter()
        .find(|d| d.target == table && matches!(d.key_space, KeySpace::OneToOne))
    else {
        return table_sql(table, schema);
    };
    let source = program
        .tables
        .iter()
        .find(|t| t.name == upstream.source)
        .unwrap_or_else(|| {
            panic!(
                "oracle: {:?}'s upstream {:?} reads {:?}, which isn't a source table: the \
                 generator draws one hop",
                table, upstream.target, upstream.source
            )
        });
    let mut select = vec![quote_ident(&source.pk_col)];
    for field in &upstream.fields {
        select.push(format!(
            "({}) as {}",
            render_expr(&field.expr),
            quote_ident(&field.name)
        ));
    }
    format!(
        "(select {} from {}{}) as {}",
        select.join(", "),
        table_sql(&source.name, upstream.explicit_source_schema.as_deref()),
        where_sql(upstream, render_expr),
        quote_ident(table)
    )
}

/// `upstreams` with each source qualified the way the catalog persisted it
/// ([`as_persisted`]).
async fn persisted_upstreams(
    pool: &Pool,
    upstreams: &[TransformDef],
) -> Result<Vec<TransformDef>, OracleError> {
    if upstreams.is_empty() {
        return Ok(Vec::new());
    }
    let client = pool.get().await?;
    let mut persisted = Vec::with_capacity(upstreams.len());
    for upstream in upstreams {
        persisted.push(as_persisted(&client, upstream).await?);
    }
    Ok(persisted)
}

/// [`check`] for a definition that may read the target of a plain 1-1
/// definition in `upstreams` ([`chained_relation`]).
pub async fn check_over(
    pool: &Pool,
    program: &Program,
    upstreams: &[TransformDef],
    def: &TransformDef,
    pk_column: &str,
    source_columns: &HashMap<String, ValueType>,
    target: &Rows,
) -> Result<OracleReport, OracleError> {
    let upstreams = persisted_upstreams(pool, upstreams).await?;
    let relation =
        |table: &str, schema: Option<&str>| chained_relation(program, &upstreams, table, schema);
    // A `JOIN`'s oracle is its own `JOIN … GROUP BY` query over the
    // two tables, compared byte for byte.
    if matches!(def.key_space, KeySpace::Join(_)) {
        let (sql, exact) = join_sql_oracle(pool, def, &relation).await?;
        let comparison_for = |column: &str| {
            exact
                .get(column)
                .map(|(kind, func)| exact_comparison(*kind, *func))
                .unwrap_or(Comparison::Exact)
        };
        return Ok(OracleReport {
            target_vs_sql: diff(&def.target, &sql, target, &comparison_for),
            definition_states: Vec::new(),
            program: format!("{program:#?}"),
        });
    }
    // A 1-1 `JOIN`'s is its own query without `GROUP BY`, compared byte for
    // byte: its fields are Postgres's own expressions over both tables.
    if matches!(def.key_space, KeySpace::JoinOneToOne(_)) {
        let sql = join_one_to_one_sql_oracle(pool, def, pk_column, &relation).await?;
        let target = target_fields(target, pk_column);
        return Ok(OracleReport {
            target_vs_sql: diff(&def.target, &sql, &target, &|_| Comparison::Exact),
            definition_states: Vec::new(),
            program: format!("{program:#?}"),
        });
    }
    let (sql, _) = sql_oracle_exact(pool, def, pk_column).await?;
    let target = target_fields(target, pk_column);
    Ok(compare(program, def, source_columns, &target, &sql))
}

#[cfg(test)]
mod tests {
    use super::*;
    use trellis::dev::defs::ast::Operator;

    /// Each rendering of one `numeric` value keys one group.
    #[test]
    fn a_decimal_key_is_one_text_per_value() {
        assert_eq!(decimal_key("0.00"), "0");
        assert_eq!(decimal_key("0.0"), "0");
        assert_eq!(decimal_key("10.50"), "10.5");
        assert_eq!(decimal_key("10"), "10");
        assert_eq!(decimal_key("NaN"), "NaN");
        assert_ne!(decimal_key("1.05"), decimal_key("1.5"));
        let key =
            crate::model::group_key(&[Some("0.00".to_string()), None, Some("a:b".to_string())]);
        assert_eq!(group_key_parts(&key), ["0.00", "", "a:b"]);
    }

    /// `compare` matches an aggregate's `numeric` group by value, and still
    /// tells two values apart: a group the target lacks, or holds under
    /// another value, diverges. A 1-1 key compares by its text.
    #[test]
    fn compare_matches_a_numeric_group_by_value_and_no_further() {
        let field = |name: &str, expr: Expr| trellis::dev::defs::ast::FieldDef {
            name: name.into(),
            expr,
        };
        let def = |key_space| TransformDef {
            target: "d0".into(),
            source: "t0".into(),
            key_space,
            fields: vec![
                field("grain", Expr::Column("grain".into())),
                field(
                    "cnt",
                    Expr::FunctionCall {
                        name: "COUNT".into(),
                        args: Vec::new(),
                    },
                ),
            ],
            predicate: Predicate::True,
            without_source_index: false,
            adopt_target: false,
            source_key: None,
            explicit_source_schema: None,
            explicit_target_schema: None,
        };
        let aggregate = def(KeySpace::Aggregate {
            group_by: vec!["grain".into()],
        });
        let program = Program {
            tables: Vec::new(),
            defs: Vec::new(),
            def_install_after_op: Vec::new(),
            ops: Vec::new(),
            restart_after_ops: Vec::new(),
            scale_out_after_ops: Vec::new(),
        };
        let columns = HashMap::from([("grain".to_string(), ValueType::Numeric)]);
        let rows = |groups: &[(&str, &str)]| -> Rows {
            groups
                .iter()
                .map(|(grain, cnt)| {
                    (
                        crate::model::group_key(&[Some(grain.to_string())]),
                        BTreeMap::from([
                            ("grain".to_string(), Some(grain.to_string())),
                            ("cnt".to_string(), Some(cnt.to_string())),
                        ]),
                    )
                })
                .collect()
        };
        let diverged = |def: &TransformDef, target: &[(&str, &str)], sql: &[(&str, &str)]| {
            compare(&program, def, &columns, &rows(target), &rows(sql)).diverged()
        };
        let sql = [("1.5", "1"), ("10", "2"), ("NaN", "3")];
        // Equal values under other renderings: one group each.
        assert!(!diverged(
            &aggregate,
            &[("1.50", "1"), ("10.0", "2"), ("NaN", "3")],
            &sql
        ));
        // Another value, a group missing, or a group's count off.
        assert!(diverged(
            &aggregate,
            &[("1.05", "1"), ("10", "2"), ("NaN", "3")],
            &sql
        ));
        assert!(diverged(
            &aggregate,
            &[("1.5", "1"), ("100", "2"), ("NaN", "3")],
            &sql
        ));
        assert!(diverged(&aggregate, &[("1.5", "1"), ("10", "2")], &sql));
        let close = [("1.05", "1"), ("1.5", "1")];
        assert!(diverged(&aggregate, &[("1.05", "1")], &close));
        assert!(diverged(&aggregate, &[("1.5", "1")], &close));
        assert!(diverged(
            &aggregate,
            &[("1.5", "1"), ("10", "3"), ("NaN", "3")],
            &sql
        ));
        // A 1-1 key is exact text.
        assert!(diverged(
            &def(KeySpace::OneToOne),
            &[("1.50", "1")],
            &[("1.5", "1")]
        ));
    }

    /// Every expression the end-to-end tiers draw is one this oracle types:
    /// a bare `NULL`, which only its context types, is never among them,
    /// while the conformance profile, whose oracle is Postgres, still draws
    /// it.
    #[cfg(feature = "proptest")]
    #[test]
    fn the_oracle_types_every_end_to_end_draw() {
        use crate::expr_gen::{Profile, strategy::any_expr};
        use proptest::strategy::{Strategy, ValueTree};
        use proptest::test_runner::TestRunner;
        fn has_bare_null(expr: &Expr) -> bool {
            match expr {
                Expr::Null => true,
                Expr::BinaryOp { lhs, rhs, .. } => has_bare_null(lhs) || has_bare_null(rhs),
                Expr::FunctionCall { args, .. } => args.iter().any(has_bare_null),
                Expr::Negate(operand) => has_bare_null(operand),
                // `CAST(NULL AS <type>)` is typed.
                Expr::Cast { .. } => false,
                _ => expr.children().into_iter().any(has_bare_null),
            }
        }
        let slots: Vec<crate::expr_gen::Column> = crate::generate::DERIVED_SLOTS
            .iter()
            .map(|(name, ty)| ((*name).to_string(), *ty))
            .collect();
        let source_columns: HashMap<String, ValueType> = slots.iter().cloned().collect();
        let mut runner = TestRunner::deterministic();
        let mut bare_nulls = |profile: Profile, typed_here: bool| {
            let strategy = any_expr(&slots, profile);
            (0..2000)
                .filter(|_| {
                    let expr = strategy
                        .new_tree(&mut runner)
                        .expect("a draw")
                        .current()
                        .expr;
                    if typed_here {
                        field_value_type(&expr, &source_columns);
                    }
                    has_bare_null(&expr)
                })
                .count()
        };
        assert_eq!(bare_nulls(Profile::END_TO_END, true), 0);
        assert!(bare_nulls(Profile::CONFORMANCE, false) > 0);
    }

    /// The SQL oracle reads a qualified name inside an aggregate
    /// as the source column it names.
    #[test]
    fn render_expr_reads_a_qualified_source_column_as_the_column() {
        let expr = Expr::FunctionCall {
            name: "SUM".to_string(),
            args: vec![Expr::SourceColumn {
                schema: Some("app".to_string()),
                table: "t0".to_string(),
                column: "c1".to_string(),
            }],
        };
        assert_eq!(render_expr(&expr), r#"sum("c1")"#);
    }

    // A nested slice of literals is the most legible way to spell a fixture
    // inline; the complexity lint isn't worth a wrapper type for a test.
    #[allow(clippy::type_complexity)]
    fn rows(entries: &[(&str, &[(&str, Option<&str>)])]) -> Rows {
        entries
            .iter()
            .map(|(pk, cols)| {
                let by_column = cols
                    .iter()
                    .map(|(name, value)| (name.to_string(), value.map(|v| v.to_string())))
                    .collect();
                (pk.to_string(), by_column)
            })
            .collect()
    }

    fn numeric_kind(_: &str) -> Comparison {
        Comparison::DecimalByValue
    }

    #[test]
    fn decimals_compare_equal_ignoring_scale() {
        assert!(Comparison::DecimalByValue.equal(&Some("2.50".into()), &Some("2.5".into())));
        assert!(Comparison::DecimalByValue.equal(&Some("2.5".into()), &Some("2.50".into())));
        assert!(!Comparison::DecimalByValue.equal(&Some("2.5".into()), &Some("2.6".into())));
        assert!(Comparison::DecimalByValue.equal(&None, &None));
        assert!(!Comparison::DecimalByValue.equal(&Some("2.5".into()), &None));
    }

    /// A numeric `NaN` equals `NaN` and nothing else, as Postgres's `=` has it
    /// for `numeric` (so a converged `NaN` aggregate or column isn't a
    /// perpetual divergence), whichever side holds it.
    #[test]
    fn numeric_nan_equals_only_nan() {
        let eq = |a: Option<&str>, b: Option<&str>| {
            Comparison::DecimalByValue.equal(&a.map(String::from), &b.map(String::from))
        };
        assert!(eq(Some("NaN"), Some("NaN")));
        assert!(!eq(Some("NaN"), Some("0")));
        assert!(!eq(Some("0.00"), Some("NaN")));
        assert!(!eq(Some("NaN"), None));
        assert!(!eq(Some("NaN"), Some("Infinity")));
    }

    /// The decimal comparison normalizes scale, leading zeros and the sign of
    /// zero, and nothing else: a different value, a different sign or a
    /// non-decimal spelling (`NaN`, `Infinity`) still compares by its text.
    #[test]
    fn decimal_text_normalizes_only_spellings_of_one_value() {
        let same = |a: &str, b: &str| {
            Comparison::DecimalByValue.equal(&Some(a.to_string()), &Some(b.to_string()))
        };
        for (a, b) in [
            ("2.50", "2.5"),
            ("10", "10.000"),
            ("0", "0.00"),
            ("-0", "0"),
            ("-0.000", "0.0"),
            ("0.5", ".50"),
            ("007", "7"),
            ("-1.10", "-1.1"),
            (
                "123456789012345678901234567890.10",
                "123456789012345678901234567890.1",
            ),
            ("NaN", "NaN"),
            ("Infinity", "Infinity"),
            ("-Infinity", "-Infinity"),
        ] {
            assert!(same(a, b), "{a} and {b} are one value");
        }
        for (a, b) in [
            ("1.5", "-1.5"),
            ("10", "1"),
            ("100", "1.00"),
            ("0.01", "0.1"),
            ("1", "1.0000000000000000000001"),
            ("NaN", "0"),
            ("Infinity", "-Infinity"),
            ("1e2", "100"),
        ] {
            assert!(!same(a, b), "{a} and {b} differ");
        }
    }

    /// Floats compare by value with Postgres's equality (`NaN = NaN`,
    /// `-0 = 0`), a `real` read as one; an interval exact sum by value,
    /// still microsecond-exact.
    #[test]
    fn floats_and_interval_sums_compare_by_value() {
        assert!(postgres_float_equal(f64::NAN, f64::NAN));
        assert!(postgres_float_equal(-0.0, 0.0));
        assert!(postgres_float_equal(f64::INFINITY, f64::INFINITY));
        assert!(!postgres_float_equal(f64::INFINITY, f64::NEG_INFINITY));
        assert!(!postgres_float_equal(f64::NAN, 1.0));

        let equal =
            |c: Comparison, a: &str, b: &str| c.equal(&Some(a.to_string()), &Some(b.to_string()));
        let double = Comparison::FloatByValue(FloatWidth::Float8);
        let real = Comparison::FloatByValue(FloatWidth::Float4);
        assert!(equal(double, "NaN", "NaN"));
        assert!(equal(double, "-0", "0"));
        assert!(equal(double, "Infinity", "Infinity"));
        assert!(equal(double, "1e+20", "1e20"));
        assert!(!equal(double, "Infinity", "-Infinity"));
        assert!(!equal(double, "0.30000000000000004", "0.3"));
        assert!(equal(real, "0.1", "1e-1"));
        assert!(!equal(real, "0.1", "0.10000001"));
        assert!(!equal(double, "ERROR: value out of range: overflow", "1"));

        let by_value = Comparison::IntervalByValue;
        assert!(equal(by_value, "1 mon", "1 mon"));
        assert!(equal(by_value, "1 year", "12 mons"));
        // An aggregate holds an equal value (#2141).
        assert!(equal(by_value, "1 mon", "30 days"));
        assert!(equal(by_value, "1 day", "24:00:00"));
        // A microsecond off is still a difference.
        assert!(!equal(by_value, "1 mon", "30 days 00:00:00.000001"));
        assert!(!equal(by_value, "1 mon 00:00:00.000001", "30 days"));
        assert!(equal(by_value, "infinity", "infinity"));
        assert!(!equal(by_value, "ERROR: interval out of range", "1 day"));
    }

    #[test]
    fn exact_comparison_distinguishes_text_scale() {
        // The exact path must NOT treat "1.50" and "1.500" as equal — only
        // the decimal path does. This is why comparison is per-type.
        assert!(!Comparison::Exact.equal(&Some("1.50".into()), &Some("1.500".into())));
        assert!(Comparison::Exact.equal(&Some("hi".into()), &Some("hi".into())));
    }

    /// An aggregate's `interval` compares by value, the way Postgres's `=`
    /// does: equal spellings of one span are equal, and a month is 30 days.
    /// A 1-1 field's stays exact text.
    #[test]
    fn an_aggregates_interval_compares_by_value() {
        let interval = ValueType::Other(PgType::Interval);
        let aggregate = KeySpace::Aggregate {
            group_by: vec!["g".into()],
        };
        let by_value = Comparison::for_field(interval, &aggregate);
        assert_eq!(by_value, Comparison::IntervalByValue);
        // A `JOIN`'s exact `SUM`/`AVG(interval)` too (#2141).
        for func in [exact_sums::Func::Sum, exact_sums::Func::Avg] {
            assert_eq!(
                exact_comparison(exact_sums::Kind::Interval, func),
                Comparison::IntervalByValue
            );
        }
        assert_eq!(
            Comparison::for_field(interval, &KeySpace::OneToOne),
            Comparison::Exact
        );
        let equal = |a: &str, b: &str| by_value.equal(&Some(a.into()), &Some(b.into()));
        for (a, b) in [
            ("1 day", "24:00:00"),
            ("1 day 02:00:00", "26:00:00"),
            ("-1 days +19:00:00", "-05:00:00"),
            ("1 mon", "30 days"),
            ("1 year 2 mons", "420 days"),
            ("00:00:00", "0 days"),
            ("00:01:30.5", "00:01:30.500"),
            ("1 day 120 minutes", "26:00:00"),
            ("-1 days -02:00:00", "-26:00:00"),
        ] {
            assert!(equal(a, b), "{a} = {b}");
            assert!(equal(b, a), "{b} = {a}");
        }
        for (a, b) in [
            ("1 day", "23:00:00"),
            ("-1 days +19:00:00", "-1 days -19:00:00"),
            ("00:00:00.000001", "00:00:00"),
        ] {
            assert!(!equal(a, b), "{a} <> {b}");
        }
        assert!(by_value.equal(&None, &None));
        assert!(!by_value.equal(&Some("1 day".into()), &None));
        // Text it doesn't read compares exactly.
        assert!(equal("P1D", "P1D"));
        assert!(!equal("P1D", "1 day"));
    }

    #[test]
    fn a_present_absent_cell_is_a_divergence_not_a_skip() {
        let authority = rows(&[("1", &[("total", Some("5"))])]);
        let candidate = rows(&[("1", &[])]);
        let divergences = diff("t", &authority, &candidate, &numeric_kind);
        assert_eq!(
            divergences,
            vec![Divergence::MissingColumn {
                table: "t".into(),
                pk: "1".into(),
                column: "total".into(),
            }]
        );
    }

    #[test]
    fn a_missing_row_is_a_divergence() {
        let authority = rows(&[("1", &[("total", Some("5"))])]);
        let candidate = rows(&[]);
        let divergences = diff("t", &authority, &candidate, &numeric_kind);
        assert_eq!(
            divergences,
            vec![Divergence::MissingRow {
                table: "t".into(),
                pk: "1".into(),
            }]
        );
    }

    #[test]
    fn a_decimal_cell_matches_across_scale_but_a_wrong_value_diverges() {
        let authority = rows(&[("1", &[("total", Some("2.50"))])]);
        let equal = rows(&[("1", &[("total", Some("2.5"))])]);
        assert!(diff("t", &authority, &equal, &numeric_kind).is_empty());

        let wrong = rows(&[("1", &[("total", Some("2.6"))])]);
        assert_eq!(
            diff("t", &authority, &wrong, &numeric_kind),
            vec![Divergence::Cell {
                table: "t".into(),
                pk: "1".into(),
                column: "total".into(),
                expected: Some("2.50".into()),
                got: Some("2.6".into()),
            }]
        );
    }

    #[test]
    fn report_display_includes_the_program_and_the_diverging_comparison() {
        let program = Program {
            tables: Vec::new(),
            defs: Vec::new(),
            def_install_after_op: Vec::new(),
            ops: Vec::new(),
            restart_after_ops: Vec::new(),
            scale_out_after_ops: Vec::new(),
        };
        let report = OracleReport {
            target_vs_sql: vec![Divergence::Cell {
                table: "d0".into(),
                pk: "1".into(),
                column: "total".into(),
                expected: Some("5".into()),
                got: Some("4".into()),
            }],
            definition_states: Vec::new(),
            program: format!("{program:#?}"),
        };
        let printed = report.to_string();
        assert!(printed.contains("target != SQL oracle"));
        assert!(printed.contains("d0[1].total: expected=5 got=4"));
        assert!(printed.contains("program:"));
        assert!(printed.contains("Program"));
    }

    #[test]
    fn a_chained_upstream_keeps_its_where() {
        let mut names = crate::model::NamePool::new();
        let table = Table::new(&mut names, &[ValueType::Numeric]);
        let c1 = table.columns[1].name.clone();
        let upstream = TransformDef {
            target: "up".into(),
            source: table.name.clone(),
            key_space: KeySpace::OneToOne,
            fields: vec![trellis::dev::defs::ast::FieldDef {
                name: "v".into(),
                expr: Expr::Column(c1.clone()),
            }],
            predicate: Predicate::Filter(Expr::BinaryOp {
                op: Operator::GreaterThan,
                lhs: Box::new(Expr::Column(c1.clone())),
                rhs: Box::new(Expr::NumberLiteral("5".into())),
            }),
            without_source_index: false,
            adopt_target: false,
            source_key: None,
            explicit_source_schema: None,
            explicit_target_schema: None,
        };
        let program = Program {
            tables: vec![table.clone()],
            defs: vec![upstream.clone()],
            def_install_after_op: vec![0],
            ops: Vec::new(),
            restart_after_ops: Vec::new(),
            scale_out_after_ops: Vec::new(),
        };
        let relation = chained_relation(&program, &[upstream], "up", None);
        assert!(
            relation.ends_with(&format!(" where ((\"{c1}\" > 5))) as \"up\"")),
            "{relation}"
        );
    }

    #[test]
    fn render_select_renders_a_one_to_one_numeric_add() {
        let def = TransformDef {
            target: "d0".into(),
            source: "t0".into(),
            key_space: KeySpace::OneToOne,
            fields: vec![trellis::dev::defs::ast::FieldDef {
                name: "total".into(),
                expr: Expr::BinaryOp {
                    op: Operator::Add,
                    lhs: Box::new(Expr::Column("c1".into())),
                    rhs: Box::new(Expr::Column("c2".into())),
                },
            }],
            predicate: Predicate::True,
            without_source_index: false,
            adopt_target: false,
            source_key: None,
            explicit_source_schema: None,
            explicit_target_schema: None,
        };
        assert_eq!(
            render_select(&def, "c0", &ExactFields::new()),
            "select \"c0\"::text, ((\"c1\" + \"c2\"))::text as \"total\" from \"t0\""
        );
    }

    /// `render_select` renders a real `GROUP BY` over an `order_summary`
    /// model aggregate definition.
    #[test]
    fn render_select_renders_a_group_by_aggregate() {
        let def = TransformDef {
            target: "d0".into(),
            source: "t0".into(),
            key_space: KeySpace::Aggregate {
                group_by: vec!["grain".into()],
            },
            fields: vec![
                trellis::dev::defs::ast::FieldDef {
                    name: "grain".into(),
                    expr: Expr::Column("grain".into()),
                },
                trellis::dev::defs::ast::FieldDef {
                    name: "total".into(),
                    expr: Expr::FunctionCall {
                        name: "SUM".into(),
                        args: vec![Expr::Column("c1".into())],
                    },
                },
                trellis::dev::defs::ast::FieldDef {
                    name: "cnt".into(),
                    expr: Expr::FunctionCall {
                        name: "COUNT".into(),
                        args: Vec::new(),
                    },
                },
            ],
            predicate: Predicate::True,
            without_source_index: false,
            adopt_target: false,
            source_key: None,
            explicit_source_schema: None,
            explicit_target_schema: None,
        };
        assert_eq!(
            render_select(&def, "c0", &ExactFields::new()),
            "select (\"grain\")::text as \"grain\", (sum(\"c1\"))::text as \"total\", \
             (count(*))::text as \"cnt\" from \"t0\" group by \"grain\""
        );
    }

    /// `render_expr` renders `MIN`/`MAX`/`AVG` as well as
    /// `SUM`/`COUNT` (the two above already get end-to-end coverage via
    /// `render_select_renders_a_group_by_aggregate` and
    /// `field_value_type_classifies_every_aggregate_function_as_numeric`
    /// below) — a direct, narrow pin on the rendering itself, independent of
    /// a full `TransformDef`.
    #[test]
    fn render_expr_renders_min_max_avg_over_a_column() {
        for (name, expected) in [
            ("MIN", "min(\"c1\")"),
            ("MAX", "max(\"c1\")"),
            ("AVG", "avg(\"c1\")"),
        ] {
            let expr = Expr::FunctionCall {
                name: name.to_string(),
                args: vec![Expr::Column("c1".into())],
            };
            assert_eq!(render_expr(&expr), expected);
        }
    }

    /// `render_expr` does not refuse any function name (its `FunctionCall`
    /// arm is fully generic, see its doc comment) — the real "refuse to guess" boundary
    /// moved to [`field_value_type`], which panics on a function name absent
    /// from *both* `registry::FUNCTIONS` and `registry::AGGREGATE_FUNCTION_SPECS`
    /// (nothing in this grammar reaches `render_expr` with such a name
    /// without `field_value_type` refusing it first via `check`'s call
    /// sequence) — that's what this test pins instead.
    #[test]
    #[should_panic(expected = "unknown function \"NOT_A_REAL_FUNCTION\"")]
    fn field_value_type_panics_on_an_unregistered_function_name() {
        let expr = Expr::FunctionCall {
            name: "NOT_A_REAL_FUNCTION".into(),
            args: vec![Expr::Column("c1".into())],
        };
        let source_columns = HashMap::from([("c1".to_string(), ValueType::Numeric)]);
        let _ = field_value_type(&expr, &source_columns);
    }

    /// ADR-0020: a 1-1 cell holds its source's exact text, so a `numeric`
    /// (or float) cell that differs from the oracle only in its rendering
    /// diverges, while an aggregate's field of the same type compares by
    /// value.
    #[test]
    fn compare_holds_a_one_to_one_cell_to_exact_text() {
        let field = |name: &str, expr: Expr| trellis::dev::defs::ast::FieldDef {
            name: name.into(),
            expr,
        };
        let def = |key_space| TransformDef {
            target: "d0".into(),
            source: "t0".into(),
            key_space,
            fields: vec![
                field("n", Expr::Column("n".into())),
                field("f", Expr::Column("f".into())),
            ],
            predicate: Predicate::True,
            without_source_index: false,
            adopt_target: false,
            source_key: None,
            explicit_source_schema: None,
            explicit_target_schema: None,
        };
        let program = Program {
            tables: Vec::new(),
            defs: Vec::new(),
            def_install_after_op: Vec::new(),
            ops: Vec::new(),
            restart_after_ops: Vec::new(),
            scale_out_after_ops: Vec::new(),
        };
        let columns = HashMap::from([
            ("n".to_string(), ValueType::Numeric),
            ("f".to_string(), ValueType::Float(FloatWidth::Float8)),
            ("g".to_string(), ValueType::Integer(IntWidth::Int4)),
        ]);
        let rows = |n: &str, f: &str| -> Rows {
            BTreeMap::from([(
                "1".to_string(),
                BTreeMap::from([
                    ("n".to_string(), Some(n.to_string())),
                    ("f".to_string(), Some(f.to_string())),
                ]),
            )])
        };
        let diverged = |def: &TransformDef, target: Rows, sql: Rows| {
            compare(&program, def, &columns, &target, &sql).diverged()
        };
        let one_to_one = def(KeySpace::OneToOne);
        assert!(!diverged(&one_to_one, rows("10.0", "0"), rows("10.0", "0")));
        assert!(diverged(&one_to_one, rows("10.00", "0"), rows("10.0", "0")));
        assert!(diverged(&one_to_one, rows("10.0", "-0"), rows("10.0", "0")));
        let aggregate = def(KeySpace::Aggregate {
            group_by: vec!["g".into()],
        });
        assert!(!diverged(
            &aggregate,
            rows("10.00", "-0"),
            rows("10.0", "0")
        ));
        assert!(diverged(&aggregate, rows("10.01", "0"), rows("10.0", "0")));
    }

    /// `field_value_type` (which drives per-cell comparison choice) must
    /// agree that every aggregate function a definition keeps (`SUM`,
    /// `COUNT`, `AVG`) produces the type Postgres itself would: `Numeric` for
    /// `SUM`/`AVG` over
    /// a `Numeric` column, and
    /// `Integer(Int8)` (`bigint`) for `COUNT`, matching
    /// `pg_typeof(count(*))`/`pg_typeof(count(x))`, which selects
    /// `Comparison::Exact` rather than `Comparison::DecimalByValue` for the
    /// field (`Comparison::for_type`'s own `ValueType::Integer(_) =>
    /// Comparison::Exact` arm).
    #[test]
    fn field_value_type_classifies_count_as_bigint_and_the_rest_as_numeric() {
        let source_columns = HashMap::from([("c1".to_string(), ValueType::Numeric)]);
        let count_expr = Expr::FunctionCall {
            name: "COUNT".into(),
            args: Vec::new(),
        };
        assert_eq!(
            field_value_type(&count_expr, &source_columns),
            ValueType::Integer(IntWidth::Int8)
        );
        for name in ["SUM", "AVG"] {
            let expr = Expr::FunctionCall {
                name: name.to_string(),
                args: vec![Expr::Column("c1".into())],
            };
            assert_eq!(
                field_value_type(&expr, &source_columns),
                ValueType::Numeric,
                "{name} must classify as Numeric"
            );
        }
    }

    /// A `JOIN`'s oracle is its own query: group columns first, read
    /// through their tables, then each other field, a joined-side column
    /// read through the joined table.
    #[test]
    fn render_join_select_is_the_definitions_own_query() {
        use crate::generate::join::{JoinDefSpec, JoinField, JoinGroups, JoinKey, join_definition};
        let def = join_definition(
            "j",
            &JoinDefSpec {
                left: true,
                key: JoinKey::Pair,
                groups: JoinGroups::Both,
                fields: vec![JoinField::SumY, JoinField::CoalesceSumY],
            },
        );
        assert_eq!(
            render_join_select(&def),
            r#"select "ja"."ga"::text, "jb"."gb"::text, (count(*))::text as "n", (sum("jb"."y"))::text as "sy", (coalesce(sum("jb"."y"), 0::integer))::text as "sy0" from "ja" left join "jb" on "ja"."t" = "jb"."t" and "ja"."k" = "jb"."k" group by "ja"."ga", "jb"."gb""#
        );
    }

    /// `>` renders like `+` (parenthesized, operator between the two rendered
    /// operands).
    #[test]
    fn render_expr_renders_greater_than() {
        let expr = Expr::BinaryOp {
            op: Operator::GreaterThan,
            lhs: Box::new(Expr::Column("c1".into())),
            rhs: Box::new(Expr::Column("c2".into())),
        };
        assert_eq!(render_expr(&expr), "(\"c1\" > \"c2\")");
    }

    /// A string literal renders as a single-quote-escaped, explicitly
    /// `::text`-cast Postgres literal — the same explicit-cast convention
    /// `trellis::dev::defs::oracle::render_expr_sql` independently uses for the
    /// same reason (an unadorned string constant leaves Postgres to infer a
    /// type, and an explicit cast removes that ambiguity).
    #[test]
    fn render_expr_renders_a_string_literal_with_an_escaped_quote() {
        let expr = Expr::StringLiteral("o'clock".into());
        assert_eq!(render_expr(&expr), "'o''clock'::text");
    }

    /// A function call renders as `<lowercased name>(<rendered args>)` —
    /// Postgres's own function-call syntax, matching every function name the
    /// grammar accepts case-insensitively either way.
    #[test]
    fn render_expr_renders_a_function_call() {
        let expr = Expr::FunctionCall {
            name: "STRPOS".into(),
            args: vec![
                Expr::Column("text_col".into()),
                Expr::StringLiteral("x".into()),
            ],
        };
        assert_eq!(render_expr(&expr), "strpos(\"text_col\", 'x'::text)");
    }

    /// A nested, mixed operator-and-function expression renders with every
    /// `BinaryOp` operand parenthesized and the function call nested inside —
    /// `STRPOS(text_col, 'x') > 0`, the exact shape
    /// `generate::DerivedShape::StrposGreaterThan` draws and
    /// `tests/convergence.rs`'s hand-built pin exercises end-to-end.
    #[test]
    fn render_expr_renders_a_nested_function_and_operator_expression() {
        let expr = Expr::BinaryOp {
            op: Operator::GreaterThan,
            lhs: Box::new(Expr::FunctionCall {
                name: "STRPOS".into(),
                args: vec![
                    Expr::Column("text_col".into()),
                    Expr::StringLiteral("x".into()),
                ],
            }),
            rhs: Box::new(Expr::NumberLiteral("0".into())),
        };
        assert_eq!(render_expr(&expr), "(strpos(\"text_col\", 'x'::text) > 0)");
    }

    /// [`field_value_type`] reads `>`'s return type off the shared registry
    /// (`trellis::dev::defs::registry::operator_spec`) rather than hardcoding it —
    /// this pins that it actually gets `Boolean`, not the `Numeric` every
    /// prior operator (`+`) happened to return.
    #[test]
    fn field_value_type_of_greater_than_is_boolean() {
        let expr = Expr::BinaryOp {
            op: Operator::GreaterThan,
            lhs: Box::new(Expr::Column("c1".into())),
            rhs: Box::new(Expr::Column("c2".into())),
        };
        let source_columns = HashMap::from([
            ("c1".to_string(), ValueType::Numeric),
            ("c2".to_string(), ValueType::Numeric),
        ]);
        assert_eq!(field_value_type(&expr, &source_columns), ValueType::Boolean);
    }

    /// A float against a bare number literal is a comparison define admits,
    /// so the oracle types it `boolean` instead of panicking on the
    /// float/exact mix it refuses between two columns.
    #[test]
    fn a_float_compared_with_a_bare_literal_is_boolean() {
        let source_columns = HashMap::from([
            ("f".to_string(), ValueType::Float(FloatWidth::Float4)),
            ("n".to_string(), ValueType::Numeric),
        ]);
        let compare = |lhs: Expr, rhs: Expr| Expr::BinaryOp {
            op: Operator::GreaterThan,
            lhs: Box::new(lhs),
            rhs: Box::new(rhs),
        };
        let literal = || Expr::NumberLiteral("0.5".to_string());
        let col = |name: &str| Expr::Column(name.to_string());
        for expr in [compare(col("f"), literal()), compare(literal(), col("f"))] {
            assert_eq!(field_value_type(&expr, &source_columns), ValueType::Boolean);
        }
    }

    /// Every one of the four scalar functions type-checks to its registered
    /// return type via [`field_value_type`] — `integer`, the return type
    /// `pg_proc.prorettype` actually reports — and
    /// `COALESCE` specifically types as its first argument's type rather
    /// than a fixed registry entry.
    #[test]
    fn field_value_type_of_each_scalar_function_matches_its_registry_return_type() {
        let source_columns = HashMap::from([("text_col".to_string(), ValueType::Text)]);
        for name in ["STRPOS", "OCTET_LENGTH", "CHAR_LENGTH", "REGEXP_COUNT"] {
            let args = match name {
                "STRPOS" | "REGEXP_COUNT" => vec![
                    Expr::Column("text_col".into()),
                    Expr::StringLiteral("x".into()),
                ],
                _ => vec![Expr::Column("text_col".into())],
            };
            let expr = Expr::FunctionCall {
                name: name.to_string(),
                args,
            };
            assert_eq!(
                field_value_type(&expr, &source_columns),
                ValueType::Integer(IntWidth::Int4),
                "{name} must type-check as integer"
            );
        }

        let coalesce = Expr::FunctionCall {
            name: "COALESCE".into(),
            args: vec![
                Expr::Column("text_col".into()),
                Expr::StringLiteral("x".into()),
            ],
        };
        assert_eq!(
            field_value_type(&coalesce, &source_columns),
            ValueType::Text
        );
    }
}

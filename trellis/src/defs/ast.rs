//! The typed AST a transform definition parses into.
//!
//! Shapes mirror the logical model in `docs/transforms.md`: a definition
//! ([`TransformDef`]) picks a key-space ([`KeySpace`]), a set of calculated
//! fields ([`FieldDef`], [`Expr`]) and a partial-data predicate
//! ([`Predicate`]). [`Statement`] is one whole statement of any form.
//!
//! The value model is [`ValueType`]; see `docs/expressions.md` and ADR-0004's
//! growth policy.

use std::fmt;

use super::pg_type::PgType;
use crate::float::FloatWidth;
use crate::integer::IntWidth;

/// A parsed transform definition, ready for the validator and
/// the SQL renderer.
///
/// `target`/`source` are always bare table names, never a dotted
/// `schema.table` spelling, even when the definition qualified one
/// (ADR-0011): callers pass them straight to `quote_ident`, which quotes its
/// argument as a single identifier, and `intake::qualify` rejects a component
/// containing a `.`. [`Self::explicit_source_schema`] and
/// [`Self::explicit_target_schema`] carry the schema separately; they only
/// decide how each bare name is resolved (the named schema, or
/// `search_path`).
#[derive(Debug, Clone, PartialEq)]
pub struct TransformDef {
    pub target: String,
    /// `Some(schema)` when the `TRANSFORM <target>` clause spelled
    /// `<schema>.<target>`. [`super::catalog::create_definition_inner`] then
    /// validates that exact relation and persists it qualified, skipping
    /// `Config::target_schema` resolution. `None` resolves through
    /// `Config::target_schema`.
    pub explicit_target_schema: Option<String>,
    pub source: String,
    /// The source-side twin of [`Self::explicit_target_schema`]: `Some(schema)`
    /// when `FROM <schema>.<source>` was written explicitly, in which case
    /// `create_definition_inner` validates that exact relation instead of
    /// walking `search_path` the way bare-name resolution
    /// ([`super::catalog::resolve_source_schema_in_txn`]) does. `None` for a
    /// bare `FROM <source>`.
    pub explicit_source_schema: Option<String>,
    /// `KEY (<column>, ...)` written directly after the `FROM` table: the
    /// columns Trellis keys that table by, in the order written, instead of
    /// its primary key (`docs/decisions/0026-source-keys.md`). `None` keys it
    /// by its primary key, or, for another transform's target, by the key
    /// Trellis gave that target.
    pub source_key: Option<Vec<String>>,
    pub key_space: KeySpace,
    pub fields: Vec<FieldDef>,
    pub predicate: Predicate,
    /// `WITHOUT SOURCE INDEX` was written: the definition runs without
    /// the source index Trellis requires of a `GROUP BY` or `JOIN` target
    /// (`super::source_index`), accepting the per-page scan a `self_check`
    /// walk then costs. Never set for a 1-1 target, which pages by its
    /// primary key.
    pub without_source_index: bool,
    /// `ADOPT EXISTING TABLE` was written after the target: define builds
    /// into a table of the target's name that already exists, is empty and
    /// has exactly the shape define would create
    /// (`super::adopt`), rather than refusing it. Once defined, the
    /// target is Trellis's like any other.
    pub adopt_target: bool,
}

/// One whole statement in Trellis's grammar, as
/// [`super::parser::parse_statement`] returns it: the single shape
/// [`crate::Trellis::apply`] dispatches on (ADR-0012).
///
/// Every variant's leading keyword is what distinguishes it, so the parser
/// needs no lookahead past the first token to choose: `TRANSFORM` defines,
/// `PAUSE` / `RESUME` / `DROP` act on something already defined, `ALTER`
/// edits one. The kind keyword is repeated on the imperative forms
/// (`PAUSE TRANSFORM x`, not `PAUSE x`).
///
/// `AMEND` is deliberately absent: it needs its own semantics ADR before it
/// can be a grammar addition.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    /// `TRANSFORM <target> FROM <source> ... SELECT ...`, boxed: a definition
    /// is far larger than the other forms.
    DefineTransform(Box<TransformDef>),
    /// `PAUSE TRANSFORM <target>[.<column>]` — ADR-0014's operator-driven
    /// freeze. Idempotent.
    Pause(TransformRef),
    /// `RESUME TRANSFORM <target>[.<column>]` — ADR-0014's
    /// rebuild-by-backfill recovery (*not* a catch-up).
    Resume(TransformRef),
    /// `DROP TRANSFORM <target>` — ADR-0014's terminal reap. Idempotent; refused if a still-registered dependent
    /// chains off the subject.
    Drop(DefinitionRef),
    /// `ALTER TRANSFORM <target> <clause>[, <clause> ...]` (ADR-0015) — edits an
    /// already-registered transform's calculated fields in place: `ADD`, `DROP`, and
    /// `ALTER` clauses, one calculated field each. The key-space is not named and
    /// cannot change; a granularity change is a new transform plus cutover, not an edit
    /// — the grammar has no key-space clause here to write, rather than a validator
    /// rejecting one. Idempotent per-clause, matching pause/resume/drop's discipline:
    /// re-adding a field with the same formula, re-altering to the formula it already
    /// has, and dropping an already-absent field are all no-op successes.
    AlterTransform(AlterTransform),
}

impl Statement {
    /// Which form this statement is — the same decision
    /// [`crate::Trellis::apply`] dispatches on, with the parsed payload
    /// dropped.
    pub fn kind(&self) -> StatementKind {
        match self {
            Statement::DefineTransform(_) => StatementKind::DefineTransform,
            Statement::Pause(_) => StatementKind::PauseTransform,
            Statement::Resume(_) => StatementKind::ResumeTransform,
            Statement::Drop(DefinitionRef::Transform(_)) => StatementKind::DropTransform,
            Statement::AlterTransform(_) => StatementKind::AlterTransform,
        }
    }
}

/// Which form a statement of Trellis's grammar is, without what it says —
/// what [`crate::statement_kind`] returns.
///
/// One variant per statement head: the verb *and* the kind of definition it
/// acts on, as the grammar spells them ([`StatementKind::keywords`]). A
/// binding that accepts only one of them (a `drop_transform` that must not
/// pause one) can check for exactly that.
///
/// `#[non_exhaustive]` for the reason [`crate::Applied`] is: the grammar
/// grows a form at a time (`AMEND` is next once it has its own ADR), and a
/// binding matching on this must already handle a kind it doesn't know.
/// [`StatementKind::ALL`] is the list a binding checks its own mapping
/// against.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StatementKind {
    /// `TRANSFORM <target> FROM <source> ...` — defines a transform.
    DefineTransform,
    /// `PAUSE TRANSFORM <target>[.<column>]`.
    PauseTransform,
    /// `RESUME TRANSFORM <target>[.<column>]`.
    ResumeTransform,
    /// `DROP TRANSFORM <target>`.
    DropTransform,
    /// `ALTER TRANSFORM <target> <clause>[, <clause> ...]`.
    AlterTransform,
}

impl StatementKind {
    /// Every variant, once — the list a binding checks its own mapping
    /// against, since `#[non_exhaustive]` stops any crate but this one from
    /// matching the enum exhaustively. `every_statement_kind_is_listed_in_all`
    /// fails until a new variant is added here.
    pub const ALL: [StatementKind; 5] = [
        StatementKind::DefineTransform,
        StatementKind::PauseTransform,
        StatementKind::ResumeTransform,
        StatementKind::DropTransform,
        StatementKind::AlterTransform,
    ];

    /// A stable `snake_case` name for this kind (`"drop_transform"`) —
    /// the identifier a host language keys off of, in the style of
    /// [`crate::TransformStatus::as_str`].
    pub fn as_str(self) -> &'static str {
        match self {
            StatementKind::DefineTransform => "define_transform",
            StatementKind::PauseTransform => "pause_transform",
            StatementKind::ResumeTransform => "resume_transform",
            StatementKind::DropTransform => "drop_transform",
            StatementKind::AlterTransform => "alter_transform",
        }
    }

    /// The keywords a statement of this kind opens with, as the grammar
    /// spells them (`"DROP TRANSFORM"`, `"TRANSFORM"`) — for a message
    /// that names the form a user wrote, so a binding needn't spell the
    /// grammar out a second time.
    pub fn keywords(self) -> &'static str {
        match self {
            StatementKind::DefineTransform => "TRANSFORM",
            StatementKind::PauseTransform => "PAUSE TRANSFORM",
            StatementKind::ResumeTransform => "RESUME TRANSFORM",
            StatementKind::DropTransform => "DROP TRANSFORM",
            StatementKind::AlterTransform => "ALTER TRANSFORM",
        }
    }
}

impl fmt::Display for StatementKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a [`Statement::Pause`]/[`Statement::Resume`] addresses: a registered
/// transform, whole (`column: None`) or one of its calculated fields.
///
/// The parser reads a dotted address as `<transform>.<column>`
/// ([`crate::QuarantineTarget`]'s `"transform"`/`"transform.column"`
/// addressing, folded into this grammar), with `target` the bare transform.
/// `<transform>.<column>` and `<schema>.<table>` are the same token shape, so
/// [`crate::Trellis::apply`] reads `a.b` as the whole transform registered as
/// `a.b` when transform `a` declares no field `b`; the column reading wins
/// otherwise, since the transform can still be named bare.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransformRef {
    pub target: String,
    pub column: Option<String>,
}

impl fmt::Display for TransformRef {
    /// Renders the address back in the spelling the grammar accepts, so an
    /// error message can name what it was handed.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.column {
            None => write!(f, "{}", self.target),
            Some(column) => write!(f, "{}.{column}", self.target),
        }
    }
}

/// What a [`Statement::Drop`] addresses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefinitionRef {
    /// `TRANSFORM <target>` — the target table, bare or `<schema>.<table>`.
    ///
    /// No column half, unlike [`TransformRef`]: dropping one calculated field
    /// is an `ALTER TRANSFORM ... DROP <field>`, a different operation
    /// entirely, so a dotted
    /// address is a qualified name. [`crate::Trellis::apply`] refuses one that
    /// names no transform while its first half does, as the column address it
    /// reads as.
    Transform(String),
}

impl fmt::Display for DefinitionRef {
    /// Renders the address back in the spelling the grammar accepts, so an
    /// error message can name what it was handed.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DefinitionRef::Transform(target) => write!(f, "{target}"),
        }
    }
}

/// `ALTER TRANSFORM <target> <clause>[, <clause> ...]` (ADR-0015).
///
/// `target` is the registered transform's target table, bare or
/// `<schema>.<table>`, as [`DefinitionRef::Transform`] takes it: an edit acts
/// on an already-registered definition, rather than re-declaring the table.
#[derive(Debug, Clone, PartialEq)]
pub struct AlterTransform {
    pub target: String,
    /// At least one clause — the parser refuses an empty list (there is
    /// nothing to apply `ALTER TRANSFORM <target>` alone would mean).
    pub clauses: Vec<AlterClause>,
}

/// One clause of an [`AlterTransform`] statement — one calculated field, one
/// operation.
#[derive(Debug, Clone, PartialEq)]
pub enum AlterClause {
    /// `ADD <expr> AS <field>` — introduces a new calculated field.
    Add(FieldDef),
    /// `DROP <field>` — removes a calculated field and the data it computed.
    Drop(String),
    /// `ALTER <field> AS <expr>` — replaces an existing field's formula.
    Alter(FieldDef),
}

/// The target table's primary-key space (see `docs/transforms.md#granularity`).
///
/// [`KeySpace::Aggregate`] is a `GROUP BY <cols>`
/// definition, whose target's primary key is the grouping columns rather
/// than an inherited source column. [`KeySpace::Join`] is the same over the
/// join of two tables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeySpace {
    OneToOne,
    /// `group_by` holds the source columns named after `GROUP BY`, in the
    /// order they were written — that order becomes the target table's
    /// composite primary key column order. A key's target column is named
    /// after it (a key has no aliasing syntax), and a two-part
    /// `<source>.<column>` key parses to its bare column.
    Aggregate {
        group_by: Vec<String>,
    },
    /// `FROM a [LEFT|INNER] JOIN b ON <equi-join> GROUP BY <keys>` (ADR-0019):
    /// an aggregate over the join of two tables.
    Join(JoinSpec),
    /// `FROM a [LEFT|INNER] JOIN b ON <equi-join>` with no `GROUP BY`
    /// (ADR-0021): one target row per `a` row, with `b`'s columns copied onto
    /// it. The spec's `group_by` is empty.
    JoinOneToOne(JoinSpec),
}

/// Which rows of the `FROM` table a [`JoinSpec`] keeps when no `JOIN` table
/// row matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    /// `INNER JOIN` (or bare `JOIN`): a row with no match contributes nothing.
    Inner,
    /// `LEFT [OUTER] JOIN`: a row with no match still contributes, with the
    /// joined side's columns `NULL`.
    Left,
}

/// A column reference as written in a `JOIN` definition: always qualified
/// with its table, optionally with the schema too.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QualifiedColumn {
    pub schema: Option<String>,
    pub table: String,
    pub column: String,
}

/// One `<table>.<column> = <table>.<column>` term of a `JOIN ... ON` clause,
/// in the order written. Which side each column belongs to is the
/// validator's to resolve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinOn {
    pub lhs: QualifiedColumn,
    pub rhs: QualifiedColumn,
}

/// The `JOIN` half of a [`KeySpace::Join`] or [`KeySpace::JoinOneToOne`]
/// definition. The `FROM` table is [`TransformDef::source`]; [`Self::joins`]
/// are the other tables, in the order written, each with how it joins, and
/// [`Self::group_by`] the `GROUP BY` keys, each of which may come from any
/// table.
///
/// Every qualifier in the tree ([`QualifiedColumn::table`],
/// [`Expr::SourceColumn`]'s `table`) names its table by its bare name, even
/// where the text wrote the table's alias: the parser resolves each alias to
/// its table once, so nothing past it sees an alias. The aliases are kept
/// only so [`render_definition_text`] writes them back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinSpec {
    /// The alias the `FROM` table was given (`FROM <table> [AS] <alias>`),
    /// as written.
    pub source_alias: Option<String>,
    /// The joined tables, in the order their `JOIN`s were written. At least
    /// one; how many a definition may have is the validator's.
    pub joins: Vec<JoinedTable>,
    /// The `GROUP BY` keys in the order written; at least one for an
    /// aggregate JOIN, none for a 1-1 JOIN.
    pub group_by: Vec<QualifiedColumn>,
}

/// One `[LEFT|INNER] JOIN <table> [KEY (...)] [[AS] <alias>] ON ...` of a
/// [`JoinSpec`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinedTable {
    pub kind: JoinKind,
    /// The joined table's bare name.
    pub right: String,
    /// `Some(schema)` when the joined table was written `<schema>.<table>`;
    /// the twin of [`TransformDef::explicit_source_schema`].
    pub explicit_right_schema: Option<String>,
    /// `KEY (<column>, ...)` written directly after the joined table: the
    /// twin of [`TransformDef::source_key`].
    pub right_key: Option<Vec<String>>,
    /// The alias the joined table was given (`JOIN <table> [AS] <alias>`),
    /// as written.
    pub right_alias: Option<String>,
    /// The `ON` terms, joined by `AND`. At least one.
    pub on: Vec<JoinOn>,
}

/// Whether `name` is one of `group_by`'s keys' target column names: whether
/// a field of an [`super::ast::KeySpace::Aggregate`] definition is a
/// `GROUP BY` passthrough.
pub fn group_by_contains(group_by: &[String], name: &str) -> bool {
    group_by.iter().any(|key| key == name)
}

/// One `<expr> AS <name>` calculated-field entry.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldDef {
    pub name: String,
    pub expr: Expr,
}

/// A calculated-field scalar expression.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// A reference to a column on the (single, 1-1) source row.
    Column(String),
    /// A numeric literal, kept as the source text so the validator picks
    /// the numeric type/precision rather than the parser.
    NumberLiteral(String),
    /// A single-quoted string literal.
    StringLiteral(String),
    /// A **typed literal**: a constant of a Postgres type that
    /// has no literal syntax of its own in this grammar, spelled either
    /// `<type> '<text>'` (Postgres's typed-literal form — `DATE '2024-01-01'`)
    /// or `CAST('<text>' AS <type>)`. Both spellings build *this* node,
    /// because Postgres itself folds them to the same constant: `explain
    /// (verbose) select cast('2024-01-01' as date), date '2024-01-01'` prints
    /// `'2024-01-01'::date` twice.
    ///
    /// This is the one way a calculated field can *produce* a
    /// [`ValueType::Other`] or [`ValueType::Float`] value rather than pass one
    /// through: `docs/type-support.md`'s **computed 1-1 target** role.
    ///
    /// `value_type` is restricted to [`super::typed_literal::TYPED_LITERALS`]'s
    /// allowlist — not every type the OID registry recognizes — and `text`
    /// is the literal's *raw source text* (quotes stripped, `''` unescaped),
    /// required by [`super::validate`] to already be in that type's
    /// canonical Postgres output spelling. See
    /// [`super::typed_literal::TYPED_LITERALS`] for why both restrictions exist.
    ///
    /// `value_type` is a full [`ValueType`] (not a bare [`PgType`]) so
    /// `REAL '1.5'` / `CAST('1.5' AS double precision)` can
    /// produce a first-class [`ValueType::Float`] — floats need this grammar
    /// because Postgres gives them no bare literal syntax at all
    /// (`pg_typeof(1.5)` is `numeric`).
    TypedLiteral { value_type: ValueType, text: String },
    /// `TRUE` or `FALSE`, a `boolean` constant.
    BooleanLiteral(bool),
    /// The `NULL` literal. It has no type of its own (Postgres's `unknown`):
    /// [`super::validate`] types it from its context as Postgres's parser
    /// does (the other operand of an operator, the other results of a `CASE`
    /// or arguments of a `COALESCE` or `NULLIF`, `boolean` under `AND`, `OR`,
    /// `NOT` and a `WHEN`, the target of a `CAST`) and refuses it where
    /// Postgres's resolution would be ambiguous or this grammar's would
    /// differ. A field that is only `NULL` is `text`, as `CREATE TABLE AS`
    /// gives it. Every renderer emits it as a bare `NULL`, so Postgres
    /// resolves it in the same context.
    Null,
    /// A source column named through the `FROM` table:
    /// `<table>.<column>` or `<schema>.<table>.<column>`. It always reads the
    /// source column, never a calculated field of the same name, which is how
    /// a definition reads a column that a field's name shadows (a bare name
    /// that could mean either is refused at define, see
    /// [`super::validate::ValidationError::AmbiguousColumnReference`]).
    ///
    /// `table` and `schema` are kept as written. The parser builds this node
    /// for every two- and three-part name outside a `JOIN` definition (in a
    /// `JOIN`, a head naming the joined table builds it too). The validator
    /// checks that `table` is the `FROM` table
    /// ([`super::validate::ValidationError::QualifiedColumnNotFromSource`]
    /// names any other head) and, when the `FROM` clause names its schema,
    /// that `schema` matches; the catalog checks `schema` against the schema
    /// a bare `FROM` resolved to.
    SourceColumn {
        schema: Option<String>,
        table: String,
        column: String,
    },
    BinaryOp {
        op: Operator,
        lhs: Box<Expr>,
        rhs: Box<Expr>,
    },
    /// A `name(args)` function call. `name` is the uppercased canonical form
    /// looked up in [`super::registry::FUNCTIONS`]; arity and argument types
    /// are checked against that registry entry.
    ///
    /// In an [`KeySpace::Aggregate`] definition, `name` may instead be one of
    /// `SUM`/`MIN`/`MAX`/`AVG` (looked up in
    /// [`super::registry::AGGREGATE_FUNCTION_SPECS`]) with a single argument
    /// (`MIN`/`MAX` accept any type with a real Postgres ordering, see
    /// [`super::registry::aggregate_result_type`]), or `COUNT` with either an
    /// empty `args` (`COUNT(*)`: `*` is not an expression, so this is the one
    /// arity-0 shape) or a single argument of any type (`COUNT(<expr>)` counts
    /// non-null occurrences of `<expr>`). Aggregate calls have no AST node of
    /// their own: they are `name(args)` calls resolved against a different
    /// registry depending on key-space.
    FunctionCall { name: String, args: Vec<Expr> },
    /// Prefix `-<operand>` over anything but a number literal (`-5` is one
    /// negative [`Expr::NumberLiteral`], as Postgres reads it). The result
    /// has the operand's type.
    Negate(Box<Expr>),
    /// `CAST(<operand> AS <target>)` for the casts (the lossless integer widenings,
    /// a cast to the operand's own type and `date` to `timestamp`)
    /// [`super::registry::cast_result_type`] admits. A cast of a quoted
    /// literal is an [`Expr::TypedLiteral`] instead.
    Cast { expr: Box<Expr>, target: ValueType },
    /// Prefix `NOT <operand>` over a `boolean`.
    Not(Box<Expr>),
    /// `<operand> IS NULL` (or `IS NOT NULL` when `negated`), which is never
    /// itself `NULL`.
    IsNull { expr: Box<Expr>, negated: bool },
    /// `<operand> IN (<e1>, <e2>, ...)`, or `NOT IN` when `negated`: `=`
    /// against each element joined by `OR` (`<>` joined by `AND`), with
    /// three-valued `NULL` logic. `list` is never empty. Typed element by
    /// element as [`Expr::comparisons`] spells it, and rendered as written.
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
    },
    /// `<operand> BETWEEN <low> AND <high>`, or `NOT BETWEEN` when
    /// `negated`: `>= low AND <= high` (`< low OR > high`). Rendered as
    /// written.
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
    },
    /// The searched `CASE WHEN <condition> THEN <result> [WHEN ...]
    /// [ELSE <result>] END`. Without an `ELSE` the value is `NULL` where no
    /// condition is true.
    Case {
        branches: Vec<(Expr, Expr)>,
        otherwise: Option<Box<Expr>>,
    },
}

impl Expr {
    /// The direct subexpressions, in source order (a `CASE`'s conditions and
    /// results interleaved, then its `ELSE`); none for a leaf.
    pub fn children(&self) -> Vec<&Expr> {
        match self {
            Expr::Column(_)
            | Expr::SourceColumn { .. }
            | Expr::NumberLiteral(_)
            | Expr::StringLiteral(_)
            | Expr::TypedLiteral { .. }
            | Expr::BooleanLiteral(_)
            | Expr::Null => Vec::new(),
            Expr::BinaryOp { lhs, rhs, .. } => vec![lhs, rhs],
            Expr::FunctionCall { args, .. } => args.iter().collect(),
            Expr::Negate(operand)
            | Expr::Cast { expr: operand, .. }
            | Expr::Not(operand)
            | Expr::IsNull { expr: operand, .. } => vec![operand],
            Expr::InList { expr, list, .. } => std::iter::once(&**expr).chain(list).collect(),
            Expr::Between {
                expr, low, high, ..
            } => vec![expr, low, high],
            Expr::Case {
                branches,
                otherwise,
            } => branches
                .iter()
                .flat_map(|(condition, result)| [condition, result])
                .chain(otherwise.as_deref())
                .collect(),
        }
    }

    /// This node rebuilt with `f` applied to each of its
    /// [`children`](Expr::children), in the same order; a leaf is cloned.
    pub fn try_map_children<E>(
        &self,
        mut f: impl FnMut(&Expr) -> Result<Expr, E>,
    ) -> Result<Expr, E> {
        Ok(match self {
            Expr::Column(_)
            | Expr::SourceColumn { .. }
            | Expr::NumberLiteral(_)
            | Expr::StringLiteral(_)
            | Expr::TypedLiteral { .. }
            | Expr::BooleanLiteral(_)
            | Expr::Null => self.clone(),
            Expr::BinaryOp { op, lhs, rhs } => Expr::BinaryOp {
                op: *op,
                lhs: Box::new(f(lhs)?),
                rhs: Box::new(f(rhs)?),
            },
            Expr::FunctionCall { name, args } => Expr::FunctionCall {
                name: name.clone(),
                args: args.iter().map(&mut f).collect::<Result<_, _>>()?,
            },
            Expr::Negate(operand) => Expr::Negate(Box::new(f(operand)?)),
            Expr::Cast { expr, target } => Expr::Cast {
                expr: Box::new(f(expr)?),
                target: *target,
            },
            Expr::Not(operand) => Expr::Not(Box::new(f(operand)?)),
            Expr::IsNull { expr, negated } => Expr::IsNull {
                expr: Box::new(f(expr)?),
                negated: *negated,
            },
            Expr::InList { .. } | Expr::Between { .. } => self.try_map_in_or_between(&mut f)?,
            Expr::Case {
                branches,
                otherwise,
            } => Expr::Case {
                branches: branches
                    .iter()
                    .map(|(condition, result)| Ok((f(condition)?, f(result)?)))
                    .collect::<Result<_, _>>()?,
                otherwise: match otherwise {
                    Some(e) => Some(Box::new(f(e)?)),
                    None => None,
                },
            },
        })
    }

    /// [`Self::try_map_children`] of an [`Expr::InList`] or [`Expr::Between`].
    /// Kept out of it so its frame, which every level of a substituted
    /// expression stacks, stays small.
    #[inline(never)]
    fn try_map_in_or_between<E>(
        &self,
        f: &mut impl FnMut(&Expr) -> Result<Expr, E>,
    ) -> Result<Expr, E> {
        Ok(match self {
            Expr::InList {
                expr,
                list,
                negated,
            } => Expr::InList {
                expr: Box::new(f(expr)?),
                list: list.iter().map(f).collect::<Result<_, _>>()?,
                negated: *negated,
            },
            Expr::Between {
                expr,
                low,
                high,
                negated,
            } => Expr::Between {
                expr: Box::new(f(expr)?),
                low: Box::new(f(low)?),
                high: Box::new(f(high)?),
                negated: *negated,
            },
            _ => unreachable!("an IN list or a BETWEEN"),
        })
    }

    /// The comparisons an [`Expr::InList`] or [`Expr::Between`] stands for,
    /// each its own two-operand [`Expr::BinaryOp`]: `<operand> = <e>` for
    /// each element of an `IN` or `NOT IN` (an element is typed as `=`
    /// types it either way), `<operand> >= <low>` and `<operand> <= <high>`
    /// for a `BETWEEN` (`<` and `>` for `NOT BETWEEN`, as Postgres rewrites
    /// it). Empty for any other node. The checks that read a comparison's
    /// two operands (typing, collations) read these.
    pub fn comparisons(&self) -> Vec<Expr> {
        let compare = |op: Operator, lhs: &Expr, rhs: &Expr| Expr::BinaryOp {
            op,
            lhs: Box::new(lhs.clone()),
            rhs: Box::new(rhs.clone()),
        };
        match self {
            Expr::InList { expr, list, .. } => list
                .iter()
                .map(|element| compare(Operator::Equal, expr, element))
                .collect(),
            Expr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let (low_op, high_op) = if *negated {
                    (Operator::LessThan, Operator::GreaterThan)
                } else {
                    (Operator::GreaterThanOrEqual, Operator::LessThanOrEqual)
                };
                vec![compare(low_op, expr, low), compare(high_op, expr, high)]
            }
            _ => Vec::new(),
        }
    }

    /// Calls `f` on this node, then on each node below it: depth first, in
    /// source order.
    pub fn walk<'a>(&'a self, f: &mut impl FnMut(&'a Expr)) {
        f(self);
        for child in self.children() {
            child.walk(f);
        }
    }

    /// The bare names this expression reads ([`Expr::Column`]), in source
    /// order. A [`Expr::SourceColumn`] always reads the source, so it is not
    /// one of them.
    pub fn columns(&self) -> Vec<&str> {
        let mut out = Vec::new();
        self.walk(&mut |e| {
            if let Expr::Column(name) = e {
                out.push(name.as_str());
            }
        });
        out
    }
}

/// The value type a column or expression carries.
///
/// `Uuid` is representable, comparable and passthrough-able (including as
/// an aggregate `GROUP BY` key), but [`super::registry`] grants it no
/// operator or function.
///
/// [`ValueType::Other`] is any Postgres type the [`super::pg_type`] OID
/// registry recognizes as a distinct family but that has no variant of its
/// own here; it carries its [`PgType`] tag. Per `docs/type-support.md`,
/// it's passthrough-only: [`super::registry`] grants it no operator or
/// function, [`super::validate`] rejects it as a key/predicate/computed
/// target. `Other` only says truthfully what the column is; it adds no
/// semantics.
///
/// [`ValueType::Integer`] carries its width as an [`IntWidth`] payload, so
/// exact-integer arithmetic overflows where Postgres's does and a derived
/// integer column keeps an integer type. `oid` deliberately stays an
/// `Other(PgType::Oid)`. See [`crate::integer`] for the rationale.
///
/// [`ValueType::Float`] is `real`/`double precision`: fixed-width *binary*
/// floats with their own arithmetic (inexact, non-associative,
/// overflowing), their own special values (`NaN`/`±Infinity`) and their own
/// deliberately-non-IEEE comparison order. See [`crate::float`] for the
/// rationale, including why `NaN = NaN` is true here and why ±0's text
/// instability keeps floats off the join and primary key roles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueType {
    Numeric,
    /// An exact integer of a known Postgres width. Match `Integer(_)` unless
    /// the width genuinely matters (range/overflow, DDL rendering).
    Integer(IntWidth),
    /// An IEEE binary float of a known Postgres width. Match `Float(_)`
    /// unless the width genuinely matters (rounding grid, overflow, DDL
    /// rendering).
    Float(FloatWidth),
    Text,
    Boolean,
    Uuid,
    Other(PgType),
}

impl ValueType {
    /// Whether this is an *exact-numeric-family* type: either
    /// [`ValueType::Numeric`] itself or any [`ValueType::Integer`] width.
    ///
    /// This is the set Postgres's implicit `int -> numeric` coercion makes
    /// mutually admissible. Ask this rather than enumerating widths (see
    /// [`super::registry::operator_result_type`] and
    /// [`super::registry::aggregate_result_type`]).
    pub fn is_exact_numeric_family(self) -> bool {
        matches!(self, ValueType::Numeric | ValueType::Integer(_))
    }

    /// Whether this is *any* numeric type: [`Self::is_exact_numeric_family`]
    /// widened with [`ValueType::Float`].
    ///
    /// This is the admissibility set for `+`, `>` and the four aggregates,
    /// because Postgres admits a float operand everywhere it admits an
    /// exact one. The *exact* family is closed under arbitrary precision
    /// (`int + numeric` cannot overflow, `sum(int8)` is `numeric`), while a
    /// float operand pulls the result out of it: `real + numeric` is
    /// `double precision`. Anything asking "can these be added" wants this
    /// one; anything asking "does the arbitrary-precision path apply" wants
    /// the other.
    pub fn is_numeric_family(self) -> bool {
        self.is_exact_numeric_family() || matches!(self, ValueType::Float(_))
    }
}

impl fmt::Display for ValueType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ValueType::Numeric => write!(f, "numeric"),
            ValueType::Integer(width) => write!(f, "{width}"),
            ValueType::Float(width) => write!(f, "{width}"),
            ValueType::Text => write!(f, "text"),
            ValueType::Boolean => write!(f, "boolean"),
            ValueType::Uuid => write!(f, "uuid"),
            ValueType::Other(pg_type) => write!(f, "{pg_type}"),
        }
    }
}

/// An operator accepted by the expression grammar; see [`super::registry`]
/// for the list the parser validates against and the renderer reuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operator {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    GreaterThan,
    GreaterThanOrEqual,
    LessThan,
    LessThanOrEqual,
    Equal,
    NotEqual,
    /// `a IS DISTINCT FROM b`: `<>` that treats `NULL` as a value.
    IsDistinctFrom,
    /// `a IS NOT DISTINCT FROM b`: `=` that treats `NULL` as a value.
    IsNotDistinctFrom,
    And,
    Or,
    /// `<timestamptz> AT TIME ZONE 'UTC'`: the right operand is the zone, a
    /// string literal that validation admits only as `UTC`.
    AtTimeZone,
}

/// Renders `def` back into valid Trellis grammar text, the inverse of
/// [`super::parser::parse`], so [`super::catalog::alter_transform`] can
/// persist an edited field list as `definition_text`, re-parsed on read
/// like every definition ([`super::catalog`]).
///
/// Always fully parenthesizes a [`Expr::BinaryOp`] rather than reproducing
/// [`super::registry`]'s precedence table in reverse: a render need not
/// look like the original text, only re-parse into the same
/// [`TransformDef`].
pub(crate) fn render_definition_text(def: &TransformDef) -> String {
    let mut out = String::from("TRANSFORM ");
    render_table_ref(&mut out, &def.target, def.explicit_target_schema.as_deref());
    if def.adopt_target {
        out.push_str(" ADOPT EXISTING TABLE");
    }
    out.push_str(" FROM ");
    render_table_ref(&mut out, &def.source, def.explicit_source_schema.as_deref());
    render_key(&mut out, def.source_key.as_deref());
    let aliases = Aliases::of(def);

    match &def.key_space {
        KeySpace::OneToOne => {}
        KeySpace::Aggregate { group_by } => {
            out.push_str(" GROUP BY ");
            out.push_str(&quote_names(group_by));
        }
        KeySpace::Join(join) | KeySpace::JoinOneToOne(join) => {
            let qualified = |column: &QualifiedColumn| {
                aliases.qualified(column.schema.as_deref(), &column.table, &column.column)
            };
            render_alias(&mut out, join.source_alias.as_deref());
            for joined in &join.joins {
                out.push_str(match joined.kind {
                    JoinKind::Inner => " INNER JOIN ",
                    JoinKind::Left => " LEFT JOIN ",
                });
                render_table_ref(
                    &mut out,
                    &joined.right,
                    joined.explicit_right_schema.as_deref(),
                );
                render_key(&mut out, joined.right_key.as_deref());
                render_alias(&mut out, joined.right_alias.as_deref());
                out.push_str(" ON ");
                let terms: Vec<String> = joined
                    .on
                    .iter()
                    .map(|term| format!("{} = {}", qualified(&term.lhs), qualified(&term.rhs)))
                    .collect();
                out.push_str(&terms.join(" AND "));
            }
            if matches!(def.key_space, KeySpace::Join(_)) {
                out.push_str(" GROUP BY ");
                let keys: Vec<String> = join.group_by.iter().map(qualified).collect();
                out.push_str(&keys.join(", "));
            }
        }
    }

    if def.without_source_index {
        out.push_str(" WITHOUT SOURCE INDEX");
    }

    out.push_str(" SELECT ");
    let fields: Vec<String> = def
        .fields
        .iter()
        .map(|field| {
            format!(
                "{} AS {}",
                render_expr(&field.expr, &aliases),
                quote_name(&field.name)
            )
        })
        .collect();
    out.push_str(&fields.join(", "));

    // An omitted `WHERE` and a lone `WHERE TRUE` parse to the same
    // `Predicate::True`, so it renders nothing.
    if let Predicate::Filter(expr) = &def.predicate {
        out.push_str(" WHERE ");
        out.push_str(&render_filter(expr, &aliases));
    }

    out
}

/// A `WHERE` filter as [`render_definition_text`] renders it. A filter that
/// is the lone literal keeps its parentheses: a bare `WHERE TRUE` would read
/// back as `Predicate::True`, with the older floor.
fn render_filter(expr: &Expr, aliases: &Aliases<'_>) -> String {
    if matches!(expr, Expr::BooleanLiteral(true)) {
        "(TRUE)".to_string()
    } else {
        render_expr(expr, aliases)
    }
}

/// `def`'s `WHERE` as its definition text reads it
/// ([`render_definition_text`]), or `None` for `TRUE`.
pub(crate) fn render_filter_text(def: &TransformDef) -> Option<String> {
    let expr = def.predicate.filter()?;
    Some(render_filter(expr, &Aliases::of(def)))
}

/// `name` as definition text: bare when the grammar reads the bare word as
/// this name, else quoted, with each `"` doubled (ADR-0022). Bare only for
/// `[a-z_][a-z0-9_]*` that is no word Postgres reserves and none this grammar
/// refuses as a column (`now`); everything else is quoted, so the rendered
/// text parses back to the same name in every position.
pub(crate) fn quote_name(name: &str) -> std::borrow::Cow<'_, str> {
    let mut chars = name.chars();
    let plain = chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    let upper = name.to_ascii_uppercase();
    if plain
        && !super::registry::is_reserved_word(name)
        && !super::registry::NON_IMMUTABLE_NAMES.contains(&upper.as_str())
    {
        std::borrow::Cow::Borrowed(name)
    } else {
        std::borrow::Cow::Owned(format!("\"{}\"", name.replace('"', "\"\"")))
    }
}

/// `names`, each [`quote_name`]d, joined by `, `.
fn quote_names(names: &[String]) -> String {
    names
        .iter()
        .map(|name| quote_name(name))
        .collect::<Vec<_>>()
        .join(", ")
}

/// `<schema>.<table>.<column>` (or `<table>.<column>`) as definition text,
/// each part [`quote_name`]d.
fn render_qualified_column(schema: Option<&str>, table: &str, column: &str) -> String {
    let (table, column) = (quote_name(table), quote_name(column));
    match schema {
        Some(schema) => format!("{}.{table}.{column}", quote_name(schema)),
        None => format!("{table}.{column}"),
    }
}

fn render_table_ref(out: &mut String, table: &str, explicit_schema: Option<&str>) {
    if let Some(schema) = explicit_schema {
        out.push_str(&quote_name(schema));
        out.push('.');
    }
    out.push_str(&quote_name(table));
}

/// ` KEY (<column>, ...)`, a table's declared key, or nothing.
fn render_key(out: &mut String, key: Option<&[String]>) {
    if let Some(key) = key {
        out.push_str(" KEY (");
        out.push_str(&quote_names(key));
        out.push(')');
    }
}

/// ` AS <alias>`, the canonical spelling of a table alias, or nothing.
fn render_alias(out: &mut String, alias: Option<&str>) {
    if let Some(alias) = alias {
        out.push_str(" AS ");
        out.push_str(&quote_name(alias));
    }
}

/// The aliases a `JOIN` definition gave its tables, by bare table name: how
/// [`render_definition_text`] writes a qualifier the parser resolved to a
/// table back as the alias it was written with.
struct Aliases<'a>(Vec<(&'a str, &'a str)>);

impl<'a> Aliases<'a> {
    fn of(def: &'a TransformDef) -> Self {
        let mut aliases = Vec::new();
        if let KeySpace::Join(join) | KeySpace::JoinOneToOne(join) = &def.key_space {
            if let Some(alias) = &join.source_alias {
                aliases.push((def.source.as_str(), alias.as_str()));
            }
            for joined in &join.joins {
                if let Some(alias) = &joined.right_alias {
                    aliases.push((joined.right.as_str(), alias.as_str()));
                }
            }
        }
        Self(aliases)
    }

    /// `<qualifier>.<column>`: the alias of `table`'s side if it has one
    /// (an aliased side's qualifier never carries a schema), else the
    /// qualifier as [`qualified_column_text`] writes it.
    fn qualified(&self, schema: Option<&str>, table: &str, column: &str) -> String {
        match self.0.iter().find(|(aliased, _)| *aliased == table) {
            Some((_, alias)) if schema.is_none() => {
                format!("{}.{}", quote_name(alias), quote_name(column))
            }
            _ => render_qualified_column(schema, table, column),
        }
    }
}

/// `expr` as definition text, every qualifier as the tree holds it: a
/// table's name, never an alias ([`JoinSpec`]).
pub(crate) fn render_field_expr(expr: &Expr) -> String {
    render_expr(expr, &Aliases(Vec::new()))
}

/// [`render_expr`] of an [`Expr::InList`] or [`Expr::Between`], as written.
/// Kept out of it so its frame, which every level of an expression stacks,
/// stays small.
#[inline(never)]
fn render_in_or_between(expr: &Expr, aliases: &Aliases<'_>) -> String {
    let render = |expr: &Expr| render_expr(expr, aliases);
    match expr {
        Expr::InList {
            expr,
            list,
            negated,
        } => format!(
            "({} {}IN ({}))",
            render(expr),
            if *negated { "NOT " } else { "" },
            list.iter().map(render).collect::<Vec<_>>().join(", ")
        ),
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => format!(
            "({} {}BETWEEN {} AND {})",
            render(expr),
            if *negated { "NOT " } else { "" },
            render(low),
            render(high)
        ),
        _ => unreachable!("an IN list or a BETWEEN"),
    }
}

fn render_expr(expr: &Expr, aliases: &Aliases<'_>) -> String {
    let render_field_expr = |expr: &Expr| render_expr(expr, aliases);
    match expr {
        Expr::Column(name) => quote_name(name).into_owned(),
        Expr::NumberLiteral(text) => text.clone(),
        Expr::StringLiteral(text) => format!("'{}'", text.replace('\'', "''")),
        Expr::BooleanLiteral(true) => "TRUE".to_string(),
        Expr::BooleanLiteral(false) => "FALSE".to_string(),
        Expr::Null => "NULL".to_string(),
        Expr::TypedLiteral { value_type, text } => format!(
            "CAST('{}' AS {})",
            text.replace('\'', "''"),
            typed_literal_keyword(*value_type)
        ),
        Expr::SourceColumn {
            schema,
            table,
            column,
        } => aliases.qualified(schema.as_deref(), table, column),
        Expr::BinaryOp { op, lhs, rhs } => format!(
            "({} {} {})",
            render_field_expr(lhs),
            render_operator(*op),
            render_field_expr(rhs)
        ),
        // `COUNT(*)` is the only call this grammar parses with an empty
        // argument list (`*` is not an expression).
        Expr::FunctionCall { name, args } if name == "COUNT" && args.is_empty() => {
            "COUNT(*)".to_string()
        }
        Expr::FunctionCall { name, args } => match as_extract(name, args) {
            Some((field, operand)) => {
                format!("EXTRACT({field} FROM {})", render_field_expr(operand))
            }
            None => {
                let rendered_args: Vec<String> = args.iter().map(render_field_expr).collect();
                format!("{name}({})", rendered_args.join(", "))
            }
        },
        Expr::Negate(operand) => format!("(-{})", render_field_expr(operand)),
        Expr::Cast { expr, target } => {
            format!("CAST({} AS {target})", render_field_expr(expr))
        }
        Expr::Not(operand) => format!("(NOT {})", render_field_expr(operand)),
        Expr::IsNull { expr, negated } => format!(
            "({} IS {}NULL)",
            render_field_expr(expr),
            if *negated { "NOT " } else { "" }
        ),
        Expr::InList { .. } | Expr::Between { .. } => render_in_or_between(expr, aliases),
        Expr::Case {
            branches,
            otherwise,
        } => {
            let mut text = String::from("CASE");
            for (condition, result) in branches {
                text.push_str(&format!(
                    " WHEN {} THEN {}",
                    render_field_expr(condition),
                    render_field_expr(result)
                ));
            }
            if let Some(otherwise) = otherwise {
                text.push_str(&format!(" ELSE {}", render_field_expr(otherwise)));
            }
            text.push_str(" END");
            text
        }
    }
}

/// The field and operand of an `EXTRACT(<field> FROM <operand>)` call. The
/// call is a [`Expr::FunctionCall`] named `EXTRACT` whose first argument is
/// the field as a [`Expr::StringLiteral`], so every walk over a call's
/// arguments visits the operand, and a renderer spells the pair with `FROM`
/// instead of a comma.
pub fn as_extract<'e>(name: &str, args: &'e [Expr]) -> Option<(&'e str, &'e Expr)> {
    match (name, args) {
        ("EXTRACT", [Expr::StringLiteral(field), operand]) => Some((field, operand)),
        _ => None,
    }
}

impl Expr {
    /// Whether this is exactly a read of source column `column`: the bare
    /// name, or the name qualified with the `FROM` table
    /// (`s.order`, `public.s.order`), which Postgres reads as the same column.
    /// The qualified spelling is the only one for a column Postgres reserves
    /// (ADR-0022), so every check that recognises a column's passthrough
    /// (`order AS order`) asks this rather than matching [`Expr::Column`].
    ///
    /// A [`Expr::SourceColumn`] is taken to name the `FROM` table: the
    /// validator refuses one that names another table or schema
    /// ([`super::validate::ValidationError::QualifiedColumnNotFromSource`])
    /// before any check that asks this.
    pub(crate) fn reads_source_column(&self, column: &str) -> bool {
        match self {
            Expr::Column(name) | Expr::SourceColumn { column: name, .. } => name == column,
            _ => false,
        }
    }
}

impl FieldDef {
    /// The column this field passes through, if its expression is exactly one
    /// column reference that reads a column rather than another field: a
    /// qualified [`Expr::SourceColumn`], its own name (`val AS val`), or a
    /// bare name no other field of `fields` takes. Whether that column exists
    /// on the source is the caller's to check.
    pub(crate) fn passthrough_column<'a>(&'a self, fields: &[FieldDef]) -> Option<&'a str> {
        match &self.expr {
            Expr::SourceColumn { column, .. } => Some(column),
            Expr::Column(name) if name == &self.name || !fields.iter().any(|f| &f.name == name) => {
                Some(name)
            }
            _ => None,
        }
    }
}

/// How an [`Expr::SourceColumn`] is written: `<table>.<column>`, or
/// `<schema>.<table>.<column>` when a schema is given.
pub(crate) fn qualified_column_text(schema: Option<&str>, table: &str, column: &str) -> String {
    match schema {
        Some(schema) => format!("{schema}.{table}.{column}"),
        None => format!("{table}.{column}"),
    }
}

fn render_operator(op: Operator) -> &'static str {
    super::registry::operator_spec(op).symbol
}

/// The typed-literal keyword [`super::typed_literal::TYPED_LITERALS`] spells
/// `value_type` with: the reverse of
/// [`super::typed_literal::lookup_typed_literal`]. A keyword is unique per
/// [`ValueType`] (`type_keyword_matches_value_type`), so a
/// [`Expr::TypedLiteral`] always finds its keyword back here.
fn typed_literal_keyword(value_type: ValueType) -> &'static str {
    super::typed_literal::TYPED_LITERALS
        .iter()
        .find(|spec| spec.value_type == value_type)
        .map(|spec| spec.keyword)
        .unwrap_or_else(|| {
            panic!(
                "render_definition_text: no typed-literal keyword registered for {value_type} — \
                 every TypedLiteral this grammar can parse must have one"
            )
        })
}

/// The partial-data predicate (ADR-0004): which source rows the target
/// holds.
#[derive(Debug, Clone, PartialEq)]
pub enum Predicate {
    /// Every row: `WHERE` omitted, or the lone unquoted token `TRUE`.
    True,
    /// A `boolean` expression over source columns; a row is a member when
    /// `(<expr>) IS TRUE`. Every other accepted text, `WHERE (TRUE)`
    /// included, so its floor is the predicate's (ADR-0024).
    Filter(Expr),
}

impl Predicate {
    /// The filter's expression, `None` for [`Predicate::True`].
    pub fn filter(&self) -> Option<&Expr> {
        match self {
            Predicate::True => None,
            Predicate::Filter(expr) => Some(expr),
        }
    }
}

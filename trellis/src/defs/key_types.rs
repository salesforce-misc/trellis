//! Re-validating a definition's key columns after define: an
//! `ALTER COLUMN ... TYPE` or `... COLLATE` can give a key column a type
//! define refuses, or render the keys Trellis already stored differently,
//! and a table rewrite fires no capture trigger. The rule is
//! `docs/staging-and-claiming/capture-drift.md#a-re-typed-key-column-or-an-outgrown-copy`.
//!
//! A key column is one Trellis matches rows by ([`KeyUse`], [`key_uses`]):
//! the source's row-identity key, a `GROUP BY` key, and a `JOIN`'s `ON`
//! columns and each of its tables' row-identity key.
//!
//! The staging worker's capture pass
//! (`staging::schema_change::pause_readers_of_retyped`) pauses a definition
//! when
//!
//! 1. define would refuse the column now ([`refusal`]);
//! 2. its new type renders the values already stored differently
//!    ([`renders_differently`]), against the type recorded in
//!    `definition_key_types` ([`record`], [`rerecord`]); or
//! 3. a typed copy ([`super::copies`]) can't hold the live type
//!    ([`widens`]). Only an integer or float width change is one: a copy
//!    has no type modifier (ADR-0020).
//!
//! [`pure_widening`] is the set of changes the pass never acts on.
//!
//! A resume re-records the types ([`record_definition`]), after it has
//! re-validated the definition and brought its copies to their live types.
//! The capture pass re-records a key column whose type changed without a
//! pause ([`rerecord`]), so the next change is measured from the type keys
//! are stored under now: a `GROUP BY` key widened from `numeric(10,2)` to
//! `numeric(10,3)` and then narrowed back rounds the keys stored in
//! between, and pauses.

use std::collections::HashMap;
use std::fmt;

use tokio_postgres::GenericClient;

use super::ast::{KeySpace, TransformDef};

/// How a definition uses one of its key columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KeyUse {
    /// Part of the definition's source's row-identity key.
    SourceKey,
    /// A `GROUP BY` key.
    GroupBy,
    /// A column of a `JOIN` transform's `ON` clause.
    JoinOn,
}

impl fmt::Display for KeyUse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KeyUse::SourceKey => write!(f, "part of this definition's source key"),
            KeyUse::GroupBy => write!(f, "one of its GROUP BY keys"),
            KeyUse::JoinOn => write!(f, "a join column of its JOIN"),
        }
    }
}

/// The key columns `def` (sourced from the qualified `source`) uses on
/// `table`, and how. `table_key` is `table`'s row-identity key columns. A
/// column can appear once per use.
pub(crate) fn key_uses(
    def: &TransformDef,
    source: &str,
    table: &str,
    table_key: &[String],
) -> Vec<(String, KeyUse)> {
    // Each table of a JOIN is keyed by its own row-identity key, and
    // matched by its join and `GROUP BY` columns.
    if let Some(side) = super::join::side_of_table(def, table) {
        let mut uses: Vec<(String, KeyUse)> = table_key
            .iter()
            .map(|c| (c.clone(), KeyUse::SourceKey))
            .collect();
        uses.extend(
            super::join::group_columns(def, side)
                .into_iter()
                .map(|c| (c, KeyUse::GroupBy)),
        );
        uses.extend(
            super::join::join_key(def, side)
                .into_iter()
                .map(|c| (c, KeyUse::JoinOn)),
        );
        return uses;
    }
    let group_by: &[String] = match &def.key_space {
        KeySpace::Aggregate { group_by } => group_by,
        _ => &[],
    };
    let mut uses = Vec::new();
    if source == table {
        uses.extend(table_key.iter().map(|c| (c.clone(), KeyUse::SourceKey)));
        uses.extend(group_by.iter().map(|key| (key.clone(), KeyUse::GroupBy)));
    }
    uses
}

/// A column's type, as `definition_key_types` records it: the type's OID,
/// its identity (ADR-0020), its `schema.typname`, the rendering Trellis
/// casts by, and the column's `atttypmod`. Two types are the same type when
/// their OIDs are: a renamed type keeps its OID, and the pass re-records its
/// name before it compares ([`crate::capture::baseline::follow_renamed_types`]).
/// Two are equal when their OIDs and modifiers are: the name never counts.
#[derive(Debug, Clone)]
pub(crate) struct ColumnType {
    pub type_oid: u32,
    pub type_name: String,
    pub typmod: i32,
}

impl PartialEq for ColumnType {
    fn eq(&self, other: &Self) -> bool {
        (self.type_oid, self.typmod) == (other.type_oid, other.typmod)
    }
}

impl Eq for ColumnType {}

impl ColumnType {
    fn base(&self) -> &str {
        self.type_name
            .strip_prefix("pg_catalog.")
            .unwrap_or(&self.type_name)
    }

    fn builtin(&self) -> bool {
        self.type_name.starts_with("pg_catalog.")
    }

    /// The width of a builtin integer type: 2, 4 or 8 bytes.
    fn int_width(&self) -> Option<u8> {
        match self.base() {
            "int2" if self.builtin() => Some(2),
            "int4" if self.builtin() => Some(4),
            "int8" if self.builtin() => Some(8),
            _ => None,
        }
    }

    /// A builtin string type's length bound: `Some(None)` for `text` and an
    /// unbounded `varchar`, `Some(Some(n))` for `varchar(n)`, `None` for any
    /// other type.
    fn string_bound(&self) -> Option<Option<i32>> {
        match self.base() {
            "text" if self.builtin() => Some(None),
            // `varchar(n)`'s `atttypmod` is `n + 4`.
            "varchar" if self.builtin() => Some((self.typmod >= 4).then(|| self.typmod - 4)),
            _ => None,
        }
    }

    /// Whether this is `text` or `varchar`, bounded or not: one family to
    /// Postgres, which checks a `varchar(n)`'s length only on assignment.
    /// Trellis's copies of a string column are unbounded `varchar`, so a
    /// copy and its source column are one family however either is spelled.
    pub(crate) fn is_string(&self) -> bool {
        self.string_bound().is_some()
    }

    /// A temporal type's fractional-second precision, `-1` meaning the
    /// default, 6.
    fn precision(&self) -> i32 {
        if self.typmod < 0 { 6 } else { self.typmod }
    }
}

/// Whether string bound `is` holds fewer characters than `was` (`None` is
/// unbounded).
fn narrower_bound(is: Option<i32>, was: Option<i32>) -> bool {
    match (is, was) {
        (Some(is), Some(was)) => is < was,
        (Some(_), None) => true,
        (None, _) => false,
    }
}

/// Whether a key column that had type `old` when Trellis built its state
/// would render that state's values differently now that it has `new`
/// (see the module doc).
///
/// - **Integers** (`smallint`, `integer`, `bigint`) render every value the
///   same within their family. A narrowing `ALTER` fails on a value that
///   doesn't fit, rather than changing it.
/// - **Strings** (`text`, `varchar(n)`) render the same unless the new bound
///   is narrower: the rewrite drops trailing spaces past it, silently
///   (`'abc   '` becomes `'abc'` under `varchar(3)`), so the stored key and
///   the source's no longer match.
/// - **The same type with another modifier** renders the same for `bit
///   varying`, whose stored bits don't change, and for a `numeric` change
///   that keeps or widens the scale (only a `GROUP BY` key can be `numeric`;
///   its groups are matched as numbers, and a wider scale re-renders `1.50`
///   as `1.500`, the same as two rows already can). A precision too narrow
///   for a value fails the `ALTER`. A narrower scale, or any scale on a
///   column that had none, rounds the stored values instead: `1.555` and
///   `1.556` both become `1.56`, merging two groups without a capture
///   trigger firing ([`numeric_rounds`]).
/// - **A temporal precision change** rounds the stored values when it
///   narrows. A wider one keeps them; a typed copy that can't hold the new
///   precision is [`widens`]'s.
/// - **Anything else** (another type, `character(n)`'s length, `bit(n)`'s)
///   renders differently.
pub(crate) fn renders_differently(old: &ColumnType, new: &ColumnType) -> bool {
    if old == new {
        return false;
    }
    if old.int_width().is_some() && new.int_width().is_some() {
        return false;
    }
    if let (Some(was), Some(is)) = (old.string_bound(), new.string_bound()) {
        return narrower_bound(is, was);
    }
    if old.type_oid != new.type_oid || !old.builtin() {
        return true;
    }
    match old.base() {
        "numeric" => numeric_rounds(old.typmod, new.typmod),
        "varbit" => false,
        "time" | "timetz" | "timestamp" | "timestamptz" => new.precision() < old.precision(),
        _ => true,
    }
}

/// Whether a typed copy of type `copy` can't hold every value of its source
/// column's live type `live`, because `live` is a wider *type* than it:
///
/// - a wider integer (`smallint` → `integer` → `bigint`), or `real` →
///   `double precision`;
/// - an integer to a `numeric` with fractional digits, or with more integer
///   digits than the integer holds, or with no limit at all
///   ([`integer_outgrown_by_numeric`]): `bigint` → `numeric`.
///
/// `live` carries the source column's own modifier; `copy` has none, because
/// a copy is declared with no modifier (ADR-0020). So no change of a
/// modifier is a widening here: `numeric(10,2)` to `numeric(12,2)`, a
/// temporal or `interval` precision, a `bit varying` length, a string bound.
/// A copy of any of them holds every value of every modifier. These integer
/// and float widths are the only types with no unmodified form to copy as.
pub(crate) fn widens(copy: &ColumnType, live: &ColumnType) -> bool {
    if copy == live {
        return false;
    }
    if let (Some(was), Some(is)) = (copy.int_width(), live.int_width()) {
        return is > was;
    }
    if copy.is_string() && live.is_string() {
        return false;
    }
    if copy.builtin() && live.builtin() && copy.base() == "float4" && live.base() == "float8" {
        return true;
    }
    if let Some(width) = copy.int_width()
        && live.builtin()
        && live.base() == "numeric"
    {
        return integer_outgrown_by_numeric(width, live.typmod);
    }
    false
}

/// Whether a column retyped from `old` to `new` kept every value's text: a
/// pure widening, which the capture pass's column check never
/// acts on. Exactly these:
///
/// - a wider integer: `smallint` to `integer` to `bigint`;
/// - a string bound that doesn't narrow: `varchar(n)` to `varchar(m>n)`, an
///   unbounded `varchar` or `text`, and `varchar` to `text` or back;
/// - `numeric(p,s)` to `numeric(q,s)` with `q > p`: more precision at the
///   same scale, or to an unconstrained `numeric`;
/// - a wider fractional-second precision of the same temporal type, or a
///   longer `bit varying`;
/// - an `interval` with a wider field range and precision.
///
/// Anything else changes the text of some value (`real` to `double
/// precision`, a `numeric` scale change, which re-renders `1.50` as
/// `1.5000` or rounds it), narrows, or is another type.
pub(crate) fn pure_widening(old: &ColumnType, new: &ColumnType) -> bool {
    if old == new {
        return true;
    }
    if let (Some(was), Some(is)) = (old.int_width(), new.int_width()) {
        return is > was;
    }
    if let (Some(was), Some(is)) = (old.string_bound(), new.string_bound()) {
        return !narrower_bound(is, was);
    }
    if old.type_oid != new.type_oid || !old.builtin() {
        return false;
    }
    match old.base() {
        "numeric" => match (numeric_modifier(old.typmod), numeric_modifier(new.typmod)) {
            (Some((p, s)), Some((q, t))) => t == s && q > p,
            // Constrained to unconstrained: every value keeps its digits.
            (Some(_), None) => true,
            _ => false,
        },
        "varbit" => new.typmod < 0 || (old.typmod >= 0 && new.typmod > old.typmod),
        "time" | "timetz" | "timestamp" | "timestamptz" => new.precision() >= old.precision(),
        "interval" => !interval_narrows(old.typmod, new.typmod),
        _ => false,
    }
}

/// A `numeric(p,s)` modifier's precision and scale. A modifier is
/// `((p << 16) | (s & 0x7ff)) + 4`, with `s` an 11-bit two's complement,
/// since Postgres 15 allows a negative scale. `None` for an unconstrained
/// `numeric` (`-1`).
fn numeric_modifier(typmod: i32) -> Option<(i32, i32)> {
    (typmod >= 4).then(|| {
        let precision = ((typmod - 4) >> 16) & 0xffff;
        let s = (typmod - 4) & 0x7ff;
        (precision, if s & 0x400 != 0 { s - 0x800 } else { s })
    })
}

/// Whether re-typing a `numeric` column from modifier `old` to `new` rounds
/// a value it holds: when `new` has a scale and `old` had none, or a larger
/// one. An unconstrained `numeric` (`-1`) keeps every value.
fn numeric_rounds(old: i32, new: i32) -> bool {
    match (numeric_modifier(old), numeric_modifier(new)) {
        (_, None) => false,
        (None, Some(_)) => true,
        (Some((_, was)), Some((_, is))) => is < was,
    }
}

/// Whether a `numeric` of modifier `live` holds a value an integer of
/// `width` bytes can't: it has no limit, or a fractional digit, or more
/// integer digits (`p - s`) than every value of the integer's range has (4,
/// 9 and 18 for 2, 4 and 8 bytes).
fn integer_outgrown_by_numeric(width: u8, live: i32) -> bool {
    let digits = match width {
        2 => 4,
        4 => 9,
        _ => 18,
    };
    match numeric_modifier(live) {
        None => true,
        Some((precision, scale)) => scale > 0 || precision - scale > digits,
    }
}

/// Whether an `interval` of modifier `new` rounds a value stored under
/// modifier `old` finer than `new` keeps it: its finest field is coarser, or
/// its fractional-second precision is smaller. Only the finest field of a
/// modifier rounds a value; the coarser fields are kept as they are. A
/// modifier is `(range << 16) | precision`, the range a bit mask of fields
/// (`YEAR` 2, `MONTH` 1, `DAY` 3, `HOUR` 10, `MINUTE` 11, `SECOND` 12, as
/// bit positions), the precision `0xffff` for the full one; `-1` is the full
/// range at full precision.
fn interval_narrows(old: i32, new: i32) -> bool {
    const FULL_PRECISION: i32 = 0xffff;
    // Fields from the coarsest to the finest, by bit position.
    const FIELDS: [i32; 6] = [2, 1, 3, 10, 11, 12];
    let finest = |typmod: i32| -> (usize, i32) {
        if typmod < 0 {
            return (FIELDS.len() - 1, 6);
        }
        let range = (typmod >> 16) & 0x7fff;
        let rank = FIELDS
            .iter()
            .rposition(|bit| range & (1 << bit) != 0)
            .unwrap_or(FIELDS.len() - 1);
        let precision = typmod & 0xffff;
        (
            rank,
            if rank != FIELDS.len() - 1 {
                0
            } else if precision == FULL_PRECISION {
                6
            } else {
                precision
            },
        )
    };
    finest(new) < finest(old)
}

pub(crate) use super::live_table::LiveColumn;

/// Every live column of `table` (an unquoted `schema.table`)
/// ([`super::live_table::LiveTable::read`]), and the table's row-identity
/// key ([`super::ddl::identity_key_columns`]). Both empty for a table that
/// doesn't exist.
pub(crate) async fn live_columns(
    client: &impl GenericClient,
    table: &str,
) -> Result<(HashMap<String, LiveColumn>, Vec<String>), tokio_postgres::Error> {
    let columns = super::live_table::LiveTable::read(client, table)
        .await?
        .columns;
    if columns.is_empty() {
        return Ok((columns, Vec::new()));
    }
    let key = super::ddl::identity_key_columns(client, table)
        .await?
        .into_iter()
        .map(|c| c.name)
        .collect();
    Ok((columns, key))
}

/// Why define would refuse `column`, with `live`'s type, for `key_use`, or
/// `None` if it wouldn't. The sentence names the column, its use and its new
/// type or collation.
pub(crate) fn refusal(
    table: &str,
    column: &str,
    key_use: &KeyUse,
    live: &LiveColumn,
) -> Option<String> {
    let supported = match key_use {
        KeyUse::GroupBy => {
            super::validate::reject_unsupported_group_by_key_type(column, live.info.value_type)
                .is_ok()
        }
        // By the type's identity, not its name (ADR-0020): a domain named
        // `"integer"` is not `integer`.
        _ => {
            super::join_key_types::is_text_stable_join_key_type(live.info.type_oid)
                || live.info.is_enum
        }
    };
    if !supported {
        return Some(format!(
            "column {column:?} of {table}, {key_use}, is now {}, a type Trellis refuses as such a \
             key at define: it can't match that type's values by their text",
            live.qualified_display()
        ));
    }
    live.nondeterministic_collation().map(|collation| {
        format!(
            "column {column:?} of {table}, {key_use}, now has the nondeterministic collation \
             {collation:?}, which Trellis refuses for a key at define: its `=` matches strings \
             that differ (e.g. by case), while Trellis matches keys by their exact text"
        )
    })
}

/// The sentence for `column` of `table`, used as `key_use`, having changed
/// from type `was` (a `format_type` rendering) to `new`'s, which
/// [`renders_differently`].
pub(crate) fn retyped_error(
    table: &str,
    column: &str,
    key_use: &KeyUse,
    was: &str,
    new: &LiveColumn,
) -> String {
    format!(
        "column {column:?} of {table}, {key_use}, changed type from {was} to {}, which renders \
         its existing values differently, so the keys Trellis stored for this definition no \
         longer match",
        new.display()
    )
}

/// Locks the rows of those of definitions `ids` that still exist `FOR KEY
/// SHARE`, in id order in one statement, and returns them. A `DROP
/// TRANSFORM` deleting one waits for the caller's transaction; one already
/// deleted is absent from the result, so the caller records nothing for it
/// (its rows reference the definition, and a write for a dropped one fails
/// the foreign key). Taken in one sorted statement, as every taker of
/// several rows takes them (ADR-0028 I5), so it waits behind a `FOR UPDATE`
/// holder (a pause, a drop) without forming a cycle with it.
pub(crate) async fn lock_present(
    txn: &tokio_postgres::Transaction<'_>,
    ids: &[i64],
) -> Result<Vec<i64>, tokio_postgres::Error> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    Ok(txn
        .query(
            "select id from transform_definitions where id = any($1) order by id \
             for key share",
            &[&ids],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect())
}

/// Records, for definition `id`, the live type of each `(table, column)` in
/// `columns` that has none recorded yet (`definition_key_types`), by OID and
/// name, and the OID of each such type that isn't builtin beside its name
/// ([`record_types`]). A column that doesn't exist is skipped.
pub(crate) async fn record(
    client: &impl GenericClient,
    id: i64,
    columns: &[(String, String)],
) -> Result<(), tokio_postgres::Error> {
    upsert(client, id, columns, "nothing").await
}

/// [`record`], replacing the type recorded for each column: for a key
/// column whose type changed without re-rendering the keys stored, so the
/// next change is measured from the type keys are stored under now.
pub(crate) async fn rerecord(
    client: &impl GenericClient,
    id: i64,
    columns: &[(String, String)],
) -> Result<(), tokio_postgres::Error> {
    upsert(
        client,
        id,
        columns,
        "update set type_oid = excluded.type_oid, type_name = excluded.type_name, \
         typmod = excluded.typmod",
    )
    .await
}

/// [`record`] and [`rerecord`]: `on conflict do {on_conflict}`.
async fn upsert(
    client: &impl GenericClient,
    id: i64,
    columns: &[(String, String)],
    on_conflict: &str,
) -> Result<(), tokio_postgres::Error> {
    if columns.is_empty() {
        return Ok(());
    }
    let tables: Vec<&str> = columns.iter().map(|(t, _)| t.as_str()).collect();
    let regclasses: Vec<String> = columns
        .iter()
        .map(|(t, _)| super::ddl::regclass_arg(t))
        .collect();
    let names: Vec<&str> = columns.iter().map(|(_, c)| c.as_str()).collect();
    client
        .execute(
            &format!(
                "insert into definition_key_types \
                 (transform_id, table_name, column_name, type_oid, type_name, typmod) \
             select $1, k.t, k.c, a.atttypid, n.nspname::text || '.' || ty.typname::text, \
                    a.atttypmod \
             from unnest($2::text[], $3::text[], $4::text[]) as k(t, r, c) \
             join pg_catalog.pg_attribute a \
               on a.attrelid = pg_catalog.to_regclass(k.r) and a.attname = k.c \
              and a.attnum > 0 and not a.attisdropped \
             join pg_catalog.pg_type ty on ty.oid = a.atttypid \
             join pg_catalog.pg_namespace n on n.oid = ty.typnamespace \
             on conflict (transform_id, table_name, column_name) do {on_conflict}"
            ),
            &[&id, &tables, &regclasses, &names],
        )
        .await?;
    record_types(client, id, false).await
}

/// Records, for definition `id`, the OID of every user-defined type it names
/// beside the name it persists for it (`definition_types`, ADR-0020): each
/// key column's type that isn't builtin (`definition_key_types`), and each
/// enum token (`enum:schema.typname`) in its `source_columns`,
/// `join_columns` and `definition_join_tables.columns`, by the OID of the type its column has, while that type
/// still has the name the token gives. A type already recorded keeps its
/// row; with `replace`, the definition's rows are deleted first (a resume,
/// which records every type from the live columns). Then the values of
/// every enum type it reads ([`record_enum_values`]).
///
/// The capture pass compares these rows with `pg_type` by OID: the same OID
/// under another name is a rename, which it follows in place
/// ([`crate::capture::baseline::follow_renamed_types`]).
pub(crate) async fn record_types(
    client: &impl GenericClient,
    id: i64,
    replace: bool,
) -> Result<(), tokio_postgres::Error> {
    if replace {
        client
            .execute(
                "delete from definition_types where transform_id = $1",
                &[&id],
            )
            .await?;
        client
            .execute(
                "delete from definition_enum_values where transform_id = $1",
                &[&id],
            )
            .await?;
    }
    client
        .execute(
            "insert into definition_types (transform_id, type_oid, type_name) \
             select $1, k.type_oid, k.type_name from definition_key_types k \
             where k.transform_id = $1 and k.type_name not like 'pg_catalog.%' \
             union \
             select $1, a.atttypid, n.nspname::text || '.' || ty.typname::text \
             from transform_definitions d \
             cross join lateral ( \
                 select d.source_table as tbl, e.key, e.value \
                 from pg_catalog.jsonb_each_text(d.source_columns) e \
                 union all \
                 select d.join_table, e.key, e.value \
                 from pg_catalog.jsonb_each_text(coalesce(d.join_columns, '{}'::jsonb)) e \
                 union all \
                 select j.table_name, e.key, e.value from definition_join_tables j \
                 cross join lateral pg_catalog.jsonb_each_text(j.columns) e \
                 where j.transform_id = d.id) e \
             join pg_catalog.pg_attribute a \
               on a.attrelid = pg_catalog.to_regclass( \
                      pg_catalog.quote_ident(pg_catalog.split_part(e.tbl, '.', 1)) || '.' || \
                      pg_catalog.quote_ident(pg_catalog.split_part(e.tbl, '.', 2))) \
              and a.attname = e.key and a.attnum > 0 and not a.attisdropped \
             join pg_catalog.pg_type ty on ty.oid = a.atttypid \
             join pg_catalog.pg_namespace n on n.oid = ty.typnamespace \
             where d.id = $1 \
               and e.value = 'enum:' || n.nspname::text || '.' || ty.typname::text \
             on conflict (transform_id, type_oid) do nothing",
            &[&id],
        )
        .await?;
    record_enum_values(client, id).await
}

/// `(transform_id, type_oid)`, one row for each enum type each definition
/// reads now, by the live type of every column it reads: its
/// `source_columns` on its source, its `join_columns` on its joined table
/// at position 1 and `definition_join_tables.columns` on each later one,
/// and its key columns (`definition_key_types`), the source's row-identity
/// key among them. A SQL subquery.
///
/// The type a definition read before a re-type of its column isn't in it:
/// that type's `definition_types` row stays until the next resume
/// ([`record_types`] only adds rows outside one), so the relabel check
/// reads this, not those rows.
pub(crate) const READ_ENUM_TYPES: &str = "\
    select d.id as transform_id, a.atttypid as type_oid \
    from transform_definitions d \
    cross join lateral ( \
        select d.source_table as tbl, e.col \
        from pg_catalog.jsonb_object_keys(d.source_columns) as e(col) \
        union all \
        select d.join_table, e.col \
        from pg_catalog.jsonb_object_keys(coalesce(d.join_columns, '{}'::jsonb)) as e(col) \
        union all \
        select j.table_name, e.col from definition_join_tables j \
        cross join lateral pg_catalog.jsonb_object_keys(j.columns) as e(col) \
        where j.transform_id = d.id \
        union all \
        select k.table_name, k.column_name from definition_key_types k \
        where k.transform_id = d.id) c \
    join pg_catalog.pg_attribute a \
      on a.attrelid = pg_catalog.to_regclass( \
             pg_catalog.quote_ident(pg_catalog.split_part(c.tbl, '.', 1)) || '.' || \
             pg_catalog.quote_ident(pg_catalog.split_part(c.tbl, '.', 2))) \
     and a.attname = c.col and a.attnum > 0 and not a.attisdropped \
    join pg_catalog.pg_type t on t.oid = a.atttypid and t.typtype = 'e' \
    group by 1, 2";

/// Records, for definition `id`, every value of every enum type it reads
/// now ([`READ_ENUM_TYPES`]) by its `pg_enum` OID, beside its label
/// (`definition_enum_values`, ADR-0020). A value already recorded
/// keeps its label: a relabel the capture pass hasn't seen yet stays
/// visible to it. A resume deletes the rows first
/// ([`record_definition`]).
///
/// The capture pass compares these rows with `pg_enum` by OID: a recorded
/// OID whose label changed is a relabel, which pauses the definition
/// (`staging::schema_change::pause_readers_of_relabelled`).
pub(crate) async fn record_enum_values(
    client: &impl GenericClient,
    id: i64,
) -> Result<(), tokio_postgres::Error> {
    client
        .execute(
            &format!(
                "insert into definition_enum_values (transform_id, type_oid, value_oid, label) \
                 select r.transform_id, e.enumtypid, e.oid, e.enumlabel::text \
                 from ({READ_ENUM_TYPES}) r \
                 join pg_catalog.pg_enum e on e.enumtypid = r.type_oid \
                 where r.transform_id = $1 \
                 on conflict (transform_id, value_oid) do nothing"
            ),
            &[&id],
        )
        .await?;
    Ok(())
}

/// Records the live type of every key column definition `id` uses
/// ([`key_uses`]): on its qualified `source`, keyed by the source's
/// row-identity key, and on each of a JOIN's qualified `joined`
/// tables, by position, keyed by its own; then the OID of every type the definition names ([`record_types`]), so
/// its `source_columns` and `join_columns` must already be written.
/// Define calls it with nothing recorded yet; a
/// resume with `replace`, which deletes what was recorded first, so the
/// types the capture pass compares against are the ones the rebuild builds
/// from.
pub(crate) async fn record_definition(
    client: &impl GenericClient,
    id: i64,
    def: &TransformDef,
    source: &str,
    joined: &[&str],
    replace: bool,
) -> Result<(), tokio_postgres::Error> {
    let mut tables: Vec<&str> = vec![source];
    tables.extend(joined);
    let mut columns: Vec<(String, String)> = Vec::new();
    for table in tables {
        let key: Vec<String> = super::ddl::identity_key_columns(client, table)
            .await?
            .into_iter()
            .map(|c| c.name)
            .collect();
        for (column, _) in key_uses(def, source, table, &key) {
            let entry = (table.to_string(), column);
            if !columns.contains(&entry) {
                columns.push(entry);
            }
        }
    }
    if replace {
        client
            .execute(
                "delete from definition_key_types where transform_id = $1",
                &[&id],
            )
            .await?;
        client
            .execute(
                "delete from definition_types where transform_id = $1",
                &[&id],
            )
            .await?;
        // The labels a resume rebuilds under.
        client
            .execute(
                "delete from definition_enum_values where transform_id = $1",
                &[&id],
            )
            .await?;
    }
    record(client, id, &columns).await?;
    // `record` records nothing for a definition with no key column on a
    // table that exists; its source and joined columns still name types.
    record_types(client, id, false).await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A pass that read the catalog before a `DROP TRANSFORM` committed
    /// records nothing for the dropped definition, and no error: without
    /// `lock_present`, the insert fails `definition_key_types`' foreign key.
    #[tokio::test]
    async fn a_dropped_definition_is_skipped_not_recorded_against() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("config");
        let pool = crate::pool::Pool::new(&config).expect("pool");
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(&format!(
                "set search_path to {}, public; \
                 create table public.s (id bigint primary key, x numeric)",
                crate::config::DEFAULT_SCHEMA
            ))
            .await
            .expect("source");
        let columns: std::collections::HashMap<String, crate::defs::ValueType> = ["id", "x"]
            .iter()
            .map(|name| (name.to_string(), crate::defs::ValueType::Numeric))
            .collect();
        let kept = crate::defs::catalog::create_definition(
            &pool,
            "TRANSFORM kept FROM public.s SELECT x AS v",
            &columns,
        )
        .await
        .expect("kept")
        .id;
        let dropped = crate::defs::catalog::create_definition(
            &pool,
            "TRANSFORM dropped FROM public.s SELECT x AS v",
            &columns,
        )
        .await
        .expect("dropped")
        .id;
        // The drop commits after the pass chose both ids.
        client
            .execute(
                "delete from transform_definitions where id = $1",
                &[&dropped],
            )
            .await
            .expect("drop");
        let txn = crate::fence::begin(&mut client).await.expect("txn");
        let present = lock_present(&txn, &[kept, dropped]).await.expect("lock");
        assert_eq!(present, vec![kept]);
        let cols = [("public.s".to_string(), "x".to_string())];
        for id in present {
            rerecord(&*txn, id, &cols).await.expect("record");
        }
        txn.commit().await.expect("commit");
        let recorded: i64 = client
            .query_one(
                "select count(*) from definition_key_types where column_name = 'x'",
                &[],
            )
            .await
            .expect("count")
            .get(0);
        assert_eq!(recorded, 1);
    }

    /// A type by its qualified name, with an OID made up from it: distinct
    /// names, distinct OIDs, as in a catalog with no rename.
    fn ty(type_name: &str, typmod: i32) -> ColumnType {
        let type_name = if type_name.contains('.') {
            type_name.to_string()
        } else {
            format!("pg_catalog.{type_name}")
        };
        let type_oid = type_name.bytes().fold(2_166_136_261_u32, |h, b| {
            (h ^ u32::from(b)).wrapping_mul(16_777_619)
        });
        ColumnType {
            type_oid,
            type_name,
            typmod,
        }
    }

    /// `varchar(n)`'s `atttypmod` is `n + 4`.
    fn varchar(n: i32) -> ColumnType {
        ty("varchar", n + 4)
    }

    #[test]
    fn a_join_uses_each_sides_key_group_and_join_columns() {
        let def = crate::defs::parse(
            "TRANSFORM t FROM orders JOIN items ON orders.id = items.order_id \
             GROUP BY orders.region SELECT COUNT(*) AS n",
        )
        .unwrap();
        let key = ["id".to_string()];
        assert_eq!(
            key_uses(&def, "public.orders", "public.orders", &key),
            [
                ("id".to_string(), KeyUse::SourceKey),
                ("region".to_string(), KeyUse::GroupBy),
                ("id".to_string(), KeyUse::JoinOn),
            ]
        );
        assert_eq!(
            key_uses(&def, "public.orders", "public.items", &key),
            [
                ("id".to_string(), KeyUse::SourceKey),
                ("order_id".to_string(), KeyUse::JoinOn),
            ]
        );
    }

    #[test]
    fn routine_changes_render_the_same() {
        for (old, new) in [
            (ty("int4", -1), ty("int8", -1)),
            (ty("int2", -1), ty("int4", -1)),
            (ty("int8", -1), ty("int4", -1)),
            (varchar(50), varchar(100)),
            (varchar(50), ty("text", -1)),
            (ty("varchar", -1), ty("text", -1)),
            (ty("text", -1), ty("varchar", -1)),
            // numeric(10,2) -> numeric(12,2), -> numeric(10,3), -> numeric.
            (ty("numeric", 655366), ty("numeric", 786438)),
            (ty("numeric", 655366), ty("numeric", 655367)),
            (ty("numeric", 655366), ty("numeric", -1)),
            (ty("numeric", -1), ty("numeric", -1)),
            // numeric(10,-2) -> numeric(10,0).
            (ty("numeric", 657410), ty("numeric", 655364)),
            (ty("varbit", 8), ty("varbit", 16)),
            // A wider precision keeps the values.
            (ty("timestamp", 3), ty("timestamp", 6)),
            (ty("timestamp", 3), ty("timestamp", -1)),
            (ty("timetz", 0), ty("timetz", 6)),
            (ty("timestamp", 6), ty("timestamp", -1)),
        ] {
            assert!(!renders_differently(&old, &new), "{old:?} -> {new:?}");
        }
    }

    #[test]
    fn changes_that_re_render_existing_values_are_caught() {
        for (old, new) in [
            (ty("timestamp", -1), ty("timestamptz", -1)),
            (ty("timestamptz", -1), ty("timestamp", -1)),
            (ty("date", -1), ty("timestamp", -1)),
            (ty("time", -1), ty("timetz", -1)),
            (ty("text", -1), ty("uuid", -1)),
            (ty("uuid", -1), ty("text", -1)),
            (ty("text", -1), ty("int4", -1)),
            (ty("int4", -1), ty("text", -1)),
            (ty("int4", -1), ty("numeric", -1)),
            // A narrower or new scale rounds the stored values: numeric(10,3)
            // -> numeric(10,2), numeric -> numeric(12,2), numeric(10,0) ->
            // numeric(10,-2).
            (ty("numeric", 655367), ty("numeric", 655366)),
            (ty("numeric", -1), ty("numeric", 786438)),
            (ty("numeric", 655364), ty("numeric", 657410)),
            (ty("int4", -1), ty("oid", -1)),
            (ty("macaddr", -1), ty("macaddr8", -1)),
            (varchar(5), ty("bpchar", 9)),
            (ty("bpchar", 9), ty("bpchar", 12)),
            (ty("bit", 4), ty("bit", 8)),
            (ty("public.mood", -1), ty("text", -1)),
            (ty("text", -1), ty("public.mood", -1)),
            (ty("public.mood", -1), ty("public.feeling", -1)),
            // A narrower precision rounds the stored values.
            (ty("timestamp", -1), ty("timestamp", 3)),
            (ty("timestamp", 6), ty("timestamp", 0)),
            (ty("timestamptz", 3), ty("timestamptz", 0)),
            (ty("time", 6), ty("time", 2)),
            // A narrower string bound strips trailing spaces past it.
            (varchar(100), varchar(50)),
            (ty("text", -1), varchar(255)),
            (ty("varchar", -1), varchar(255)),
        ] {
            assert!(renders_differently(&old, &new), "{old:?} -> {new:?}");
        }
    }

    /// A renamed type keeps its OID: the same type, whatever either name.
    #[test]
    fn a_type_is_its_oid_not_its_name() {
        let was = ColumnType {
            type_oid: 16_400,
            type_name: "public.tone".to_string(),
            typmod: -1,
        };
        let renamed = ColumnType {
            type_name: "other.tone2".to_string(),
            ..was.clone()
        };
        assert!(!renders_differently(&was, &renamed));
        assert!(pure_widening(&was, &renamed));
        assert!(!widens(&was, &renamed));
        let recreated = ColumnType {
            type_oid: 16_500,
            ..was.clone()
        };
        assert!(renders_differently(&was, &recreated));
        assert!(!pure_widening(&was, &recreated));
    }

    /// A user type named like a builtin family is not in it.
    #[test]
    fn a_user_type_is_never_in_a_builtin_family() {
        assert!(renders_differently(
            &ty("public.int4", -1),
            &ty("pg_catalog.int8", -1)
        ));
        assert!(renders_differently(
            &ty("public.text", -1),
            &ty("pg_catalog.text", -1)
        ));
        assert!(!widens(&ty("public.int4", -1), &ty("pg_catalog.int8", -1)));
    }

    /// `numeric(p,s)`'s `atttypmod`.
    fn numeric(precision: i32, scale: i32) -> ColumnType {
        ty("numeric", ((precision << 16) | (scale & 0x7ff)) + 4)
    }

    /// The study's pure widenings keep every value's text; every
    /// other change, narrowing or not, is acted on.
    #[test]
    fn only_a_widening_that_keeps_the_text_is_pure() {
        for (old, new) in [
            (ty("int2", -1), ty("int4", -1)),
            (ty("int4", -1), ty("int8", -1)),
            (varchar(50), varchar(255)),
            (varchar(50), ty("text", -1)),
            (varchar(50), ty("varchar", -1)),
            (ty("text", -1), ty("varchar", -1)),
            (numeric(10, 2), numeric(12, 2)),
            (numeric(10, 2), ty("numeric", -1)),
            (ty("timestamp", 3), ty("timestamp", 6)),
            (ty("timestamp", 6), ty("timestamp", -1)),
            (ty("varbit", 8), ty("varbit", -1)),
            (interval(0x1000, 3), interval(0x1000, 6)),
            (interval(0x0008, 0xffff), ty("interval", -1)),
            (interval(0x0008, 0xffff), interval(0x000c, 0xffff)),
            // `interval hour` to `interval minute`.
            (interval(0x0400, 0xffff), interval(0x0800, 0xffff)),
            (ty("interval", -1), ty("interval", -1)),
        ] {
            assert!(pure_widening(&old, &new), "{old:?} -> {new:?}");
        }
        for (old, new) in [
            (ty("int8", -1), ty("int4", -1)),
            (varchar(50), varchar(10)),
            (ty("text", -1), varchar(255)),
            (numeric(10, 2), numeric(10, 4)),
            (numeric(10, 2), numeric(10, 1)),
            (numeric(12, 2), numeric(10, 2)),
            (ty("timestamp", 6), ty("timestamp", 3)),
            (ty("float4", -1), ty("float8", -1)),
            (ty("int4", -1), ty("float8", -1)),
            (ty("int4", -1), ty("numeric", -1)),
            (ty("int4", -1), ty("text", -1)),
            (ty("numeric", -1), numeric(10, 2)),
            (ty("interval", -1), interval(0x0008, 0xffff)),
            (ty("interval", -1), interval(0x1000, 3)),
            (interval(0x1000, 6), interval(0x1000, 3)),
            (ty("bpchar", 9), ty("bpchar", 12)),
            (ty("public.int4", -1), ty("pg_catalog.int8", -1)),
        ] {
            assert!(!pure_widening(&old, &new), "{old:?} -> {new:?}");
        }
    }

    /// `interval`'s `atttypmod` for a field range and a precision.
    fn interval(range: i32, precision: i32) -> ColumnType {
        ty("interval", (range << 16) | precision)
    }

    #[test]
    fn a_copy_is_widened_only_by_a_wider_type_of_its_family() {
        for (copy, live) in [
            (ty("int2", -1), ty("int4", -1)),
            (ty("int4", -1), ty("int8", -1)),
            (ty("int2", -1), ty("int8", -1)),
            (ty("float4", -1), ty("float8", -1)),
            (ty("int4", -1), ty("numeric", -1)),
            (ty("int8", -1), ty("numeric", -1)),
            (ty("int8", -1), numeric(19, 0)),
            (ty("int4", -1), numeric(10, 0)),
            (ty("int4", -1), numeric(5, 2)),
            (ty("int2", -1), numeric(5, 0)),
            (ty("int2", -1), numeric(2, -3)),
        ] {
            assert!(widens(&copy, &live), "{copy:?} -> {live:?}");
        }
        for (copy, live) in [
            (ty("int4", -1), ty("int4", -1)),
            (ty("int8", -1), ty("int4", -1)),
            // A string column of any bound: the copy is an unbounded
            // `varchar`.
            (varchar(50), varchar(100)),
            (varchar(50), ty("text", -1)),
            (varchar(50), ty("varchar", -1)),
            (varchar(100), varchar(50)),
            (ty("text", -1), varchar(50)),
            (ty("varchar", -1), varchar(50)),
            (ty("varchar", -1), ty("text", -1)),
            (ty("text", -1), ty("varchar", -1)),
            // A copy has no modifier, so no modifier change is a widening
            // (ADR-0020).
            (ty("numeric", -1), numeric(12, 2)),
            (ty("numeric", -1), numeric(10, 2)),
            (ty("timestamp", -1), ty("timestamp", 3)),
            (ty("timestamptz", -1), ty("timestamptz", 3)),
            (ty("time", -1), ty("time", 2)),
            (ty("timetz", -1), ty("timetz", 6)),
            (ty("varbit", -1), ty("varbit", 16)),
            (ty("interval", -1), interval(0x1000, 6)),
            (ty("interval", -1), interval(0x0008, 0xffff)),
            (ty("timestamp", 6), ty("timestamp", 3)),
            (ty("timestamp", 6), ty("timestamp", -1)),
            (ty("timestamp", -1), ty("timestamptz", -1)),
            (ty("int4", -1), numeric(9, 0)),
            (ty("int8", -1), numeric(18, 0)),
            (ty("int2", -1), numeric(4, 0)),
            (ty("int4", -1), numeric(3, -2)),
            (ty("numeric", -1), ty("int8", -1)),
            (ty("int4", -1), ty("float8", -1)),
            (ty("public.int4", -1), ty("pg_catalog.numeric", -1)),
            (ty("float8", -1), ty("float4", -1)),
            (ty("public.float4", -1), ty("pg_catalog.float8", -1)),
            (ty("text", -1), ty("uuid", -1)),
            (ty("bpchar", 9), ty("bpchar", 12)),
            (ty("varbit", 16), ty("varbit", 8)),
            (ty("interval", -1), interval(0x0008, 0xffff)),
        ] {
            assert!(!widens(&copy, &live), "{copy:?} -> {live:?}");
        }
    }

    #[test]
    fn a_one_to_one_definition_uses_its_source_key() {
        let def = crate::defs::parse("TRANSFORM t FROM public.posts SELECT title AS title")
            .expect("parse");
        let key = vec!["id".to_string()];
        assert_eq!(
            key_uses(&def, "public.posts", "public.posts", &key),
            vec![("id".to_string(), KeyUse::SourceKey)]
        );
        assert!(key_uses(&def, "public.posts", "public.other", &key).is_empty());
    }

    #[test]
    fn an_aggregate_uses_its_source_key_and_group_by_keys() {
        let def =
            crate::defs::parse("TRANSFORM t FROM public.posts GROUP BY kind SELECT COUNT(*) AS n")
                .expect("parse");
        let key = vec!["id".to_string()];
        assert_eq!(
            key_uses(&def, "public.posts", "public.posts", &key),
            vec![
                ("id".to_string(), KeyUse::SourceKey),
                ("kind".to_string(), KeyUse::GroupBy),
            ]
        );
    }

    /// A 1-1 JOIN's sides are keyed by their row identity and matched by
    /// their join columns, as an aggregate JOIN's are.
    #[test]
    fn a_one_to_one_join_side_uses_its_source_key_and_its_join_columns() {
        let def = crate::defs::parse("TRANSFORM v FROM a LEFT JOIN b ON a.k = b.j SELECT b.x AS x")
            .unwrap();
        let key = ["id".to_string()];
        assert_eq!(
            key_uses(&def, "public.a", "public.a", &key),
            [
                ("id".to_string(), KeyUse::SourceKey),
                ("k".to_string(), KeyUse::JoinOn)
            ]
        );
        assert_eq!(
            key_uses(&def, "public.a", "public.b", &key),
            [
                ("id".to_string(), KeyUse::SourceKey),
                ("j".to_string(), KeyUse::JoinOn)
            ]
        );
    }

    /// A live column of the `pg_catalog` type `ty`, rendered `pg_type` by
    /// `format_type`, and `value_type`, with no collation.
    fn live(
        pg_type: &str,
        ty: tokio_postgres::types::Type,
        value_type: super::super::ast::ValueType,
    ) -> LiveColumn {
        LiveColumn {
            info: super::super::validate::JoinColumnInfo {
                value_type,
                pg_type: pg_type.to_string(),
                type_oid: ty.oid(),
                typmod: -1,
                collation_oid: 0,
                collation: None,
                collation_deterministic: true,
                is_enum: false,
                enum_labels: None,
                copy_type: pg_type.to_string(),
                copy_collation: None,
                trellis_target: false,
            },
            type_name: format!("pg_catalog.{}", ty.name()),
        }
    }

    /// Each key use is held to its own type rule: a `GROUP BY` key to the
    /// `GROUP BY` gate (which admits `numeric`), a source or join key to the
    /// key allowlist (which doesn't), and every key to a deterministic
    /// collation.
    #[test]
    fn a_key_column_is_refused_by_its_own_use_s_rule() {
        use super::super::ast::ValueType;
        use tokio_postgres::types::Type;
        let numeric = live("numeric", Type::NUMERIC, ValueType::Numeric);
        let float = live(
            "double precision",
            Type::FLOAT8,
            ValueType::Float(crate::float::FloatWidth::Float8),
        );
        let integer = live(
            "integer",
            Type::INT4,
            ValueType::Integer(crate::integer::IntWidth::Int4),
        );
        let refused = |column: &LiveColumn, key_use: KeyUse| {
            refusal("public.t", "k", &key_use, column).is_some()
        };
        assert!(!refused(&numeric, KeyUse::GroupBy));
        assert!(refused(&float, KeyUse::GroupBy));
        assert!(refused(&numeric, KeyUse::SourceKey));
        assert!(refused(&numeric, KeyUse::JoinOn));
        for key_use in [KeyUse::SourceKey, KeyUse::GroupBy, KeyUse::JoinOn] {
            assert!(!refused(&integer, key_use.clone()), "{key_use}");
        }
        let mut folded = live("text", Type::TEXT, ValueType::Text);
        folded.info.collation = Some("case_insensitive".to_string());
        folded.info.collation_deterministic = false;
        let reason = refusal("public.t", "k", &KeyUse::GroupBy, &folded).unwrap();
        assert!(
            reason.contains(r#"nondeterministic collation "case_insensitive""#),
            "{reason}"
        );
    }

    /// A source or join key's type is told by its identity, not by the name
    /// `format_type` gives it (ADR-0020): a domain named `"integer"` (over
    /// `numeric`, say) is refused, and named by its qualified name, and an
    /// enum named like a listed type is admitted as the enum it is.
    #[test]
    fn a_key_type_is_told_by_its_identity_not_its_name() {
        use super::super::ast::ValueType;
        use super::super::pg_type::PgType;
        let mut domain = live(
            r#""integer""#,
            tokio_postgres::types::Type::INT4,
            ValueType::Other(PgType::Unrecognized),
        );
        domain.info.type_oid = super::super::join_key_types::USER_TYPE_OID;
        domain.info.copy_type = r#"public."integer""#.to_string();
        domain.type_name = "public.integer".to_string();
        for key_use in [KeyUse::SourceKey, KeyUse::JoinOn] {
            let reason = refusal("public.t", "k", &key_use, &domain)
                .unwrap_or_else(|| panic!("{key_use}: the domain is refused"));
            assert!(
                reason.contains(r#"is now public."integer", a type Trellis refuses"#),
                "{reason}"
            );
        }
        let mut named_enum = domain.clone();
        named_enum.info.is_enum = true;
        for key_use in [KeyUse::SourceKey, KeyUse::JoinOn] {
            assert_eq!(refusal("public.t", "k", &key_use, &named_enum), None);
        }
    }
}

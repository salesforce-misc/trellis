//! Generates one table's capture functions and triggers.
//!
//! Each captured table gets one function per event (insert, update, delete,
//! truncate) and one `AFTER … FOR EACH STATEMENT` trigger per function, plus
//! a `BEFORE INSERT OR UPDATE OR DELETE … FOR EACH STATEMENT` begin trigger
//! and function that only mark where a statement's span starts. What a ring
//! row holds is `docs/staging-and-claiming/01-capture-by-triggers.md#the-capture-function`.
//!
//! # Entry points
//!
//! - [`CaptureSpec`]: what one table's functions image.
//! - [`install_statements`], [`function_statements`], [`uninstall_statements`]:
//!   the DDL the installer runs ([`super::install`]).
//! - [`function_body`]: the PL/pgSQL, with the argument for each guard.
//!   [`ring_select`] is the one `INSERT … SELECT` from the transition tables
//!   into the active ring slot, chosen by a `CASE` over the four static
//!   `seg_N` inserts so every arm keeps a cached plan.
//! - [`comment_text`]: the spec a function records in `COMMENT ON FUNCTION`,
//!   which the installer reads back and `pg_dump` carries.
//! - [`function_name`], [`trigger_name`]: a function's name hashes the
//!   table's qualified name, so no two tables collide; a trigger is named
//!   after the instance schema, so two instances can capture one table.
//!
//! # What keeps a function safe in the writer's session
//!
//! - **It runs as its owner.** Each function is `SECURITY DEFINER`, so the
//!   application's role needs no privilege on Trellis's schema. Its owner is
//!   the ring's (`docs/recommendations.md#one-trellis-role`).
//! - **It doesn't trust the writer's session.** `search_path` is pinned to
//!   `pg_catalog, pg_temp`, and every ring and mirror reference is
//!   schema-qualified. The five output settings Trellis pins everywhere
//!   ([`crate::pool::DETERMINISTIC_TEXT_OUTPUT_GUCS`]) are `SET` clauses on
//!   the function, parsed from that constant so there is one list: an image
//!   never depends on the application session's settings. Literals in the
//!   body never contain a backslash, so `standard_conforming_strings` can't
//!   change their meaning either.
//! - **It renders a value with the type's output function**, which is what
//!   `format('%s', col)` calls and what the rest of Trellis compares a
//!   value's text against (`tests/capture/capture_parity.rs`). `::text` is
//!   not the same: it strips `char(n)` padding, for one. A `NULL` stays a
//!   JSON `null`, because `format('%s', NULL)` is an empty string.
//! - **It reads the active slot the way every ring writer must**: from
//!   `ring_slot_mirror` with `pg_sequence_last_value`, in the same expression
//!   that assigns the writer's xid (`staging::append::active_ring_slot`).
//! - **It skips a statement that changed nothing.** An `UPDATE … WHERE false`
//!   still fires a statement trigger; returning early keeps it from
//!   assigning an xid it doesn't need.

use std::collections::BTreeSet;

use crate::defs::ddl::{composite_key_escape_sql, null_key_escape_sql};
use crate::pool::{
    DETERMINISTIC_TEXT_OUTPUT_GUCS, jsonb_build_object_calls, quote_ident, value_text_sql,
};
use crate::staging::append::{
    NODE_TRUNCATE_SENTINEL_KEY, RING_SIZE, SCHEMA_CHANGED_SENTINEL_KEY, TRUNCATE_SENTINEL_KEY,
};

use super::CaptureError;

/// The ring `op` of the marker a capture function writes when a column it
/// images has been renamed or dropped, keyed by
/// [`SCHEMA_CHANGED_SENTINEL_KEY`]. Its `new_image` is `{"missing": [<column
/// names, sorted>], "key_missing": <bool>}`, and it has no `old_image`.
///
/// The same marker, with `new_image` `{"refused": <Postgres's message>,
/// "role": <the ring's owner>}`, records a live re-read Postgres refused
/// (see "A refused re-read" on [`function_body`]).
pub const SCHEMA_CHANGED_OP: &str = "schema_changed";

/// The ring `op` of the marker a partitioned source's truncate function
/// writes when the table truncated is a leaf or middle of the tree rather
/// than the root, keyed by [`NODE_TRUNCATE_SENTINEL_KEY`] under the root's
/// `src_table`
/// (`docs/staging-and-claiming/01-capture-by-triggers.md#a-partitioned-sources-truncate`).
/// Its `new_image` names the node: `{"node": "<schema>.<table>", "oid":
/// <oid>}`, unquoted as `src_table` is. It has no `old_image`.
pub const NODE_TRUNCATE_OP: &str = "node_truncate";

/// The transition-table names the insert, update and delete triggers
/// declare with `REFERENCING`.
const OLD_ROWS: &str = "trellis_old";
const NEW_ROWS: &str = "trellis_new";

/// The ring columns a capture insert writes. Everything else (`hop_gen`,
/// `row_txid`, `change_id`, `appended_at`, `route`) comes from the ring
/// tables' own defaults, exactly as for `staging::append::append`.
const RING_COLUMNS: &str =
    "src_table, key, op, lsn, old_image, new_image, origin_lsn, src_changed, transition_images";

/// Postgres truncates a longer identifier, so every generated name stays
/// within this many bytes.
const MAX_IDENT_BYTES: usize = 63;

/// What one table's capture functions image.
///
/// Built by [`super::columns::capture_spec`] from the catalog, or by hand in
/// a test. [`CaptureSpec::new`] checks the invariants the generator relies
/// on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureSpec {
    /// The captured table's unquoted `schema.table` identity, the same
    /// spelling `intake::qualify` builds and the ring's
    /// `src_table` holds.
    table: String,
    /// The primary key's columns, in the key's declared order
    /// (`ddl::pk_key_sql_expr`'s "declared-order convention").
    key: Vec<String>,
    /// Every column an image carries, sorted. Includes every key column.
    columns: Vec<String>,
    /// Whether `table` is a partitioned root (ADR-0017). Its functions then
    /// stage nothing for a table that has left its tree (see "A table that
    /// left the tree stages nothing" on [`function_body`]). A plain table's
    /// functions are unchanged. Not part of the function's comment: the
    /// catalog says it (`relkind = 'p'`).
    partitioned: bool,
    /// Whether `key` is a `KEY (...)` its readers declare (ADR-0026), not
    /// the table's primary key: a primary key other than `key` is then no
    /// key change (`staging::schema_change`). Recorded in the comment only
    /// when set, so a primary-key capture's comment doesn't change.
    declared: bool,
    /// The key columns that can hold `NULL` (`not attnotnull`: a `KEY`
    /// column on a `NULLS NOT DISTINCT` index, ADR-0026), in key order. Each
    /// one's ring key part takes the build's `NULL` encoding
    /// ([`crate::defs::ddl::null_key_escape_sql`]); see [`key_expr`].
    /// Recorded in the comment only when non-empty, so a `NOT NULL` key's
    /// comment doesn't change.
    nullable: Vec<String>,
}

impl CaptureSpec {
    /// Checks that `table` has exactly one `.` and that `key` is non-empty.
    /// Every key column is also an image column.
    pub fn new(
        table: impl Into<String>,
        key: Vec<String>,
        columns: impl IntoIterator<Item = String>,
    ) -> Result<Self, CaptureError> {
        let table = table.into();
        split_table(&table)?;
        if key.is_empty() {
            return Err(CaptureError::NoPrimaryKey { table });
        }
        let mut columns: BTreeSet<String> = columns.into_iter().collect();
        columns.extend(key.iter().cloned());
        Ok(CaptureSpec {
            table,
            key,
            columns: columns.into_iter().collect(),
            partitioned: false,
            declared: false,
            nullable: Vec::new(),
        })
    }

    /// The same spec, its key a `KEY (...)` its readers declare when
    /// `declared` (ADR-0026).
    #[must_use]
    pub fn with_declared_key(mut self, declared: bool) -> Self {
        self.declared = declared;
        self
    }

    /// Whether the key is a declared `KEY (...)`, not the primary key.
    #[cfg(any(test, feature = "internals"))]
    pub fn declared_key(&self) -> bool {
        self.declared
    }

    /// The same spec, its key columns named in `nullable` able to hold
    /// `NULL`. A name that isn't a key column is ignored.
    #[must_use]
    pub fn with_nullable_key(mut self, nullable: impl IntoIterator<Item = String>) -> Self {
        let nullable: BTreeSet<String> = nullable.into_iter().collect();
        self.nullable = self
            .key
            .iter()
            .filter(|c| nullable.contains(*c))
            .cloned()
            .collect();
        self
    }

    /// The key columns that can hold `NULL`, in key order.
    pub fn nullable_key(&self) -> &[String] {
        &self.nullable
    }

    fn is_nullable(&self, column: &str) -> bool {
        self.nullable.iter().any(|c| c == column)
    }

    /// The same spec, marked as the capture of a partitioned root.
    #[must_use]
    pub fn with_partitioned(mut self, partitioned: bool) -> Self {
        self.partitioned = partitioned;
        self
    }

    /// Whether the table is a partitioned root.
    #[cfg(any(test, feature = "internals"))]
    pub fn is_partitioned(&self) -> bool {
        self.partitioned
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn key(&self) -> &[String] {
        &self.key
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }
}

/// One of the five statement triggers capture installs on a table, each with
/// its own function: the four events it images into the ring, and
/// [`CaptureEvent::Begin`], the `BEFORE` statement trigger that marks where a
/// statement's span starts (see "The live re-read is conditional" on
/// [`function_body`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CaptureEvent {
    Insert,
    Update,
    Delete,
    Truncate,
    Begin,
}

impl CaptureEvent {
    /// Every trigger and function capture installs, checks and removes.
    pub const ALL: [CaptureEvent; 5] = [
        CaptureEvent::Insert,
        CaptureEvent::Update,
        CaptureEvent::Delete,
        CaptureEvent::Truncate,
        CaptureEvent::Begin,
    ];

    /// The events whose functions write ring rows.
    #[cfg(any(test, feature = "internals"))]
    pub const CAPTURED: [CaptureEvent; 4] = [
        CaptureEvent::Insert,
        CaptureEvent::Update,
        CaptureEvent::Delete,
        CaptureEvent::Truncate,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            CaptureEvent::Insert => "insert",
            CaptureEvent::Update => "update",
            CaptureEvent::Delete => "delete",
            CaptureEvent::Truncate => "truncate",
            CaptureEvent::Begin => "begin",
        }
    }

    /// The trigger's `REFERENCING` clause. A truncate or `BEFORE` trigger
    /// can't have transition tables.
    fn referencing(self) -> String {
        match self {
            CaptureEvent::Insert => format!(" referencing new table as {NEW_ROWS}"),
            CaptureEvent::Update => {
                format!(" referencing old table as {OLD_ROWS} new table as {NEW_ROWS}")
            }
            CaptureEvent::Delete => format!(" referencing old table as {OLD_ROWS}"),
            CaptureEvent::Truncate | CaptureEvent::Begin => String::new(),
        }
    }
}

/// The `set <name> to <value>` clauses of
/// [`crate::pool::DETERMINISTIC_TEXT_OUTPUT_GUCS`], one per setting. The same
/// text is valid both as a session statement and as a `CREATE FUNCTION`
/// `SET` clause, so the generator and a test that pins a session use it
/// as-is.
pub fn pinned_output_settings() -> Vec<&'static str> {
    DETERMINISTIC_TEXT_OUTPUT_GUCS
        .split(';')
        .map(str::trim)
        .filter(|clause| !clause.is_empty())
        .inspect(|clause| {
            assert!(
                clause.starts_with("set ") && clause.contains(" to "),
                "DETERMINISTIC_TEXT_OUTPUT_GUCS clause {clause:?} is not `set <name> to <value>`"
            )
        })
        .collect()
}

/// Planner and row-security settings every capture function runs (and so
/// plans) under, as `SET` clauses.
///
/// PL/pgSQL plans each statement once per session, often on the first
/// write to a table that is still empty or that a `VACUUM` last saw empty.
/// Costed against an empty table, a sequential scan beats the primary-key
/// index for the live re-read, and the cached plan would then scan the whole
/// table for every captured row once it has grown. The function's other
/// reads are transition tables (not sequential scans) and catalog probes
/// that use their indexes anyway.
///
/// `row_security` is off as on every session Trellis opens
/// ([`crate::pool::ROW_SECURITY_OFF`]), so a policy that applies to the
/// ring's owner makes the re-read raise instead of filtering it (see "A
/// refused re-read" on [`function_body`]). The clause is the function's, so
/// the application's statement keeps its own `row_security`.
pub const PLANNER_SETTINGS: &[&str] = &["set enable_seqscan to 'off'", "set row_security to 'off'"];

/// The search path every capture function pins, as its `SET` clause's value.
const FUNCTION_SEARCH_PATH: &str = "pg_catalog, pg_temp";

/// What `pg_proc.proconfig` holds for `event`'s function as
/// [`function_ddl`] creates it, sorted, each entry `name=value` with the name
/// lowercased. [`crate::capture::install::installed`] compares it with the
/// installed function's (through [`normalized_config`]), so a function an
/// older generator created under other settings isn't current.
pub fn function_config(event: CaptureEvent) -> Vec<String> {
    let mut config = vec![format!("search_path={FUNCTION_SEARCH_PATH}")];
    if event != CaptureEvent::Begin {
        for clause in pinned_output_settings()
            .into_iter()
            .chain(PLANNER_SETTINGS.iter().copied())
        {
            let (name, value) = clause
                .strip_prefix("set ")
                .and_then(|rest| rest.split_once(" to "))
                .unwrap_or_else(|| panic!("setting {clause:?} is not `set <name> to <value>`"));
            let value = value.trim();
            let value = value
                .strip_prefix('\'')
                .and_then(|v| v.strip_suffix('\''))
                .unwrap_or(value);
            config.push(format!("{}={value}", name.trim().to_lowercase()));
        }
    }
    config.sort();
    config
}

/// `proconfig` entries in [`function_config`]'s form: each name lowercased
/// (Postgres stores a setting's canonical spelling, `DateStyle`), sorted.
pub fn normalized_config(proconfig: &[String]) -> Vec<String> {
    let mut config: Vec<String> = proconfig
        .iter()
        .map(|entry| match entry.split_once('=') {
            Some((name, value)) => format!("{}={value}", name.to_lowercase()),
            None => entry.to_lowercase(),
        })
        .collect();
    config.sort();
    config
}

/// The unquoted name of `table`'s capture function for `event`, in the
/// instance schema: `cap_<event>_<table>_<hash>`, where `<table>` is the
/// table's name cut to fit and `<hash>` is 16 hex digits of a hash of the
/// whole qualified name. The hash keeps `a_b.c` and `a.b_c`, or two long
/// names sharing a prefix, apart.
pub fn function_name(table: &str, event: CaptureEvent) -> Result<String, CaptureError> {
    let (_, name) = split_table(table)?;
    let hash = format!("{:016x}", fnv1a64(table.as_bytes()));
    let fixed = "cap_".len() + event.as_str().len() + 2 + hash.len();
    let name = truncate_to(name, MAX_IDENT_BYTES - fixed);
    Ok(format!("cap_{}_{name}_{hash}", event.as_str()))
}

/// The unquoted name of the instance's `event` trigger on a captured table:
/// `<schema>_capture_<event>`, so the default instance's insert trigger is
/// `trellis_capture_insert`. A schema too long for that to fit keeps a
/// prefix of its name plus a hash of the whole name.
pub fn trigger_name(schema: &str, event: CaptureEvent) -> String {
    let suffix = format!("_capture_{}", event.as_str());
    if schema.len() + suffix.len() <= MAX_IDENT_BYTES {
        return format!("{schema}{suffix}");
    }
    let hash = format!("{:016x}", fnv1a64(schema.as_bytes()));
    let prefix = truncate_to(schema, MAX_IDENT_BYTES - suffix.len() - 1 - hash.len());
    format!("{prefix}_{hash}{suffix}")
}

/// Every statement that installs `spec`'s capture in instance schema
/// `schema`, in order: per event, the function, the revoke of `PUBLIC`'s
/// `EXECUTE` ([`revoke_ddl`]), its comment, the trigger and `ENABLE ALWAYS`
/// (which keeps capture on for a session in `session_replication_role =
/// replica`).
///
/// `CREATE OR REPLACE TRIGGER` needs PostgreSQL 14.
pub fn install_statements(schema: &str, spec: &CaptureSpec) -> Result<Vec<String>, CaptureError> {
    let mut statements = Vec::with_capacity(CaptureEvent::ALL.len() * 5);
    for event in CaptureEvent::ALL {
        statements.push(function_ddl(schema, spec, event)?);
        statements.push(revoke_ddl(schema, spec, event)?);
        statements.push(comment_ddl(schema, spec, event)?);
        statements.extend(trigger_ddl(schema, spec, event)?);
    }
    Ok(statements)
}

/// The five triggers (and their `ENABLE ALWAYS`) on `node`, a table of the
/// partition tree rooted at `spec.table()`, each calling the root's
/// function ([`trigger_ddl_on`]). A statement trigger isn't copied to a
/// partition, so each node of the tree needs its own.
pub fn node_trigger_statements(
    schema: &str,
    spec: &CaptureSpec,
    node: &str,
) -> Result<Vec<String>, CaptureError> {
    let mut statements = Vec::with_capacity(CaptureEvent::ALL.len() * 2);
    for event in CaptureEvent::ALL {
        statements.extend(trigger_ddl_on(schema, spec, node, event)?);
    }
    Ok(statements)
}

/// `DROP TRIGGER IF EXISTS` for each of the instance's five capture triggers
/// on `quoted`, a node's identifier already quoted (so a node whose schema
/// or name holds a `.` can be named).
pub fn drop_quoted_node_trigger_statements(schema: &str, quoted: &str) -> Vec<String> {
    CaptureEvent::ALL
        .iter()
        .map(|event| {
            format!(
                "drop trigger if exists {} on {quoted}",
                quote_ident(&trigger_name(schema, *event))
            )
        })
        .collect()
}

/// Every statement that replaces `spec`'s capture functions without touching
/// the triggers, in order: per event, the function, the revoke of `PUBLIC`'s
/// `EXECUTE` and the comment. A widen or narrow runs these
/// (`capture::install`); `CREATE OR REPLACE FUNCTION` keeps the function's
/// owner and privileges, and the revoke is repeated anyway so the statements
/// stand on their own.
pub fn function_statements(schema: &str, spec: &CaptureSpec) -> Result<Vec<String>, CaptureError> {
    let mut statements = Vec::with_capacity(CaptureEvent::ALL.len() * 3);
    for event in CaptureEvent::ALL {
        statements.push(function_ddl(schema, spec, event)?);
        statements.push(revoke_ddl(schema, spec, event)?);
        statements.push(comment_ddl(schema, spec, event)?);
    }
    Ok(statements)
}

/// Every statement that removes `table`'s capture in instance schema
/// `schema`, in order: the five triggers, then the five functions, each `if
/// exists`, so a partial install is removed as well. With `table_exists`
/// false (the application dropped the table, and its triggers with it) only
/// the functions are dropped.
pub fn uninstall_statements(
    schema: &str,
    table: &str,
    table_exists: bool,
) -> Result<Vec<String>, CaptureError> {
    let quoted = quoted_table(table)?;
    let mut statements = Vec::with_capacity(CaptureEvent::ALL.len() * 2);
    if table_exists {
        for event in CaptureEvent::ALL {
            statements.push(format!(
                "drop trigger if exists {} on {quoted}",
                quote_ident(&trigger_name(schema, event))
            ));
        }
    }
    for event in CaptureEvent::ALL {
        statements.push(format!(
            "drop function if exists {}()",
            qualified_function_name(schema, table, event)?
        ));
    }
    Ok(statements)
}

/// `ALTER FUNCTION … OWNER TO` `owner` for each of `table`'s capture
/// functions: the functions run as their owner (`SECURITY DEFINER`), which
/// is the role that owns the ring, whoever installs them.
pub fn owner_statements(
    schema: &str,
    table: &str,
    owner: &str,
) -> Result<Vec<String>, CaptureError> {
    CaptureEvent::ALL
        .iter()
        .map(|event| {
            Ok(format!(
                "alter function {}() owner to {}",
                qualified_function_name(schema, table, *event)?,
                quote_ident(owner)
            ))
        })
        .collect()
}

/// `REVOKE ALL ON FUNCTION … FROM PUBLIC` for `spec`'s `event` capture
/// function.
///
/// A new function is executable by `PUBLIC`. For a `SECURITY DEFINER`
/// capture function that would let any role with `USAGE` on the instance
/// schema attach it to a table of its own with `CREATE TRIGGER` and forge
/// ring rows for the captured table. A trigger fires without an `EXECUTE`
/// check on the writer, so revoking it costs the application nothing; only
/// `CREATE TRIGGER` checks it, and the owner keeps it.
pub fn revoke_ddl(
    schema: &str,
    spec: &CaptureSpec,
    event: CaptureEvent,
) -> Result<String, CaptureError> {
    Ok(format!(
        "revoke all on function {}() from public",
        qualified_function(schema, spec, event)?
    ))
}

/// `CREATE OR REPLACE FUNCTION` for `spec`'s `event` capture function in
/// instance schema `schema`.
pub fn function_ddl(
    schema: &str,
    spec: &CaptureSpec,
    event: CaptureEvent,
) -> Result<String, CaptureError> {
    let function = qualified_function(schema, spec, event)?;
    let body = function_body(schema, spec, event);
    let tag = dollar_tag(&body);
    // The begin function renders and reads nothing, so it skips the
    // settings' save and restore on every statement.
    let settings: String = match event {
        CaptureEvent::Begin => String::new(),
        _ => pinned_output_settings()
            .iter()
            .chain(PLANNER_SETTINGS)
            .map(|clause| format!("\n    {clause}"))
            .collect(),
    };
    Ok(format!(
        "create or replace function {function}()\n    returns trigger\n    language plpgsql\n    \
         security definer\n    set search_path = {FUNCTION_SEARCH_PATH}{settings}\nas {tag}\n{body}{tag}"
    ))
}

/// `COMMENT ON FUNCTION` recording [`comment_text`].
pub fn comment_ddl(
    schema: &str,
    spec: &CaptureSpec,
    event: CaptureEvent,
) -> Result<String, CaptureError> {
    Ok(format!(
        "comment on function {}() is {}",
        qualified_function(schema, spec, event)?,
        string_constant(&comment_text(schema, spec, event))
    ))
}

/// What a capture function's comment records, as a JSON object: the table,
/// the event, the key (whether it is declared, and its nullable columns)
/// and image columns, and a hash of the
/// function's source as generated ([`body_hash`]). `capture::install::installed`
/// reads the spec back to decide whether the installed functions match the
/// spec the catalog now asks for; the capture pass compares the hash with
/// the live source to tell a function an older generator left behind (its
/// source still is what was recorded) from one replaced by hand.
pub fn comment_text(schema: &str, spec: &CaptureSpec, event: CaptureEvent) -> String {
    let list = |names: &[String]| {
        let items: Vec<String> = names
            .iter()
            .map(|n| crate::intake::json_string(n))
            .collect();
        format!("[{}]", items.join(","))
    };
    format!(
        "{{\"trellis_capture\":1,\"table\":{},\"event\":{},\"key\":{},{}{}\"columns\":{},\"body\":\"{}\"}}",
        crate::intake::json_string(&spec.table),
        crate::intake::json_string(event.as_str()),
        list(&spec.key),
        if spec.declared {
            "\"declared\":true,"
        } else {
            ""
        },
        if spec.nullable.is_empty() {
            String::new()
        } else {
            format!("\"nullable\":{},", list(&spec.nullable))
        },
        list(&spec.columns),
        body_hash(&function_source(schema, spec, event)),
    )
}

/// The hash of a capture function's source that its comment records
/// (`"body"`): 64 bits of FNV-1a in hex. It guards against a hand edit, not
/// an adversary.
pub fn body_hash(source: &str) -> String {
    format!("{:016x}", fnv1a64(source.as_bytes()))
}

/// `CREATE OR REPLACE TRIGGER` plus `ALTER TABLE … ENABLE ALWAYS TRIGGER` for
/// `spec`'s `event` trigger.
pub fn trigger_ddl(
    schema: &str,
    spec: &CaptureSpec,
    event: CaptureEvent,
) -> Result<Vec<String>, CaptureError> {
    trigger_ddl_on(schema, spec, &spec.table, event)
}

/// [`trigger_ddl`] for `node`, a table of the partition tree rooted at
/// `spec.table()` (ADR-0017): the trigger on the node calls the *root's*
/// function, so every node of the tree stages under the root's identity.
/// The function bodies name columns rather than numbering them, so one
/// function set serves nodes whose attribute numbers differ.
pub fn trigger_ddl_on(
    schema: &str,
    spec: &CaptureSpec,
    node: &str,
    event: CaptureEvent,
) -> Result<Vec<String>, CaptureError> {
    let table = quoted_table(node)?;
    let trigger = quote_ident(&trigger_name(schema, event));
    let function = qualified_function(schema, spec, event)?;
    let timing = match event {
        CaptureEvent::Begin => "before insert or update or delete".to_string(),
        _ => format!("after {}", event.as_str()),
    };
    Ok(vec![
        format!(
            "create or replace trigger {trigger} {timing} on {table}{} \
             for each statement execute function {function}()",
            event.referencing(),
        ),
        format!("alter table {table} enable always trigger {trigger}"),
    ])
}

fn qualified_function(
    schema: &str,
    spec: &CaptureSpec,
    event: CaptureEvent,
) -> Result<String, CaptureError> {
    qualified_function_name(schema, &spec.table, event)
}

fn qualified_function_name(
    schema: &str,
    table: &str,
    event: CaptureEvent,
) -> Result<String, CaptureError> {
    Ok(format!(
        "{}.{}",
        quote_ident(schema),
        quote_ident(&function_name(table, event)?)
    ))
}

/// What `pg_proc.prosrc` holds for the function [`function_ddl`] creates:
/// the text between the dollar quotes. `capture::install::installed` compares the two to
/// tell a function this build would generate from one an older generator,
/// or a hand edit, left behind.
pub(crate) fn function_source(schema: &str, spec: &CaptureSpec, event: CaptureEvent) -> String {
    format!("\n{}", function_body(schema, spec, event))
}

/// The PL/pgSQL body, from `#variable_conflict` through `end;`.
///
/// The insert and delete statements name the variables `l` and `ts`
/// unqualified in a `SELECT … FROM` the transition table, which carries every
/// column of the captured table. Under PL/pgSQL's default
/// (`plpgsql.variable_conflict = error`), a captured table with a column named
/// `l` or `ts` would make every write to it fail with "column reference is
/// ambiguous", and under a server-wide `use_column` the ring would silently
/// get that column's value as its `lsn`. `#variable_conflict use_variable`
/// pins the resolution to the variables. Every column reference in the body
/// is qualified by its alias, so nothing needs the other resolution.
///
/// # A renamed or dropped column never fails the write
///
/// The static ring inserts name every imaged column. Once one of them is
/// renamed or dropped, planning them fails, and with them the application's
/// statement. So the insert, update and delete functions first count, in
/// one `pg_attribute` probe, how many of their imaged columns the table
/// still has. The probe rides in the empty-statement guard's query, which
/// the function runs anyway. On a miss the function takes
/// [`schema_changed_branch`] instead of the static inserts. PL/pgSQL plans a
/// statement only when it first runs it, so the stale inserts are never
/// planned.
///
/// The check is sound per statement because `ALTER TABLE … RENAME` and `DROP
/// COLUMN` take `ACCESS EXCLUSIVE`: no captured statement runs across one,
/// and a statement after one in the same transaction probes the new catalog.
/// The truncate function images nothing, so it has no probe.
///
/// # A table that left the tree stages nothing
///
/// ADR-0017, "Capture stages nothing for a table that has left the tree".
///
/// For a partitioned source, each function first compares
/// `pg_partition_root(tg_relid)` with the source root and returns unless
/// they are equal ([`root_guard`]). A table detached from the tree keeps its
/// triggers until the reconcile pass drops them, and a write to it in that
/// interval must never count. The lookup reads the catalog snapshot, so it
/// is right for a `REPEATABLE READ` or `SERIALIZABLE` writer whose snapshot
/// predates the `DETACH` too: a `pg_inherits` probe there is stale and
/// stages the write.
/// It returns NULL after a plain `DETACH` and the leaf itself while a
/// `DETACH CONCURRENTLY` is pending, takes no lock and does not wait behind
/// uncommitted DDL. While the source root is attached under another table it
/// returns the outer root, so the source's own writes stage nothing and the
/// rebuild on resume repairs them. A plain table's functions have no check.
///
/// # The live re-read is conditional
///
/// Under `SERIALIZABLE` the live re-read ([`ring_select`]) takes a SIREAD
/// lock per probe, which cancels writers that would commit without capture
/// (`docs/staging-and-claiming/01-capture-by-triggers.md#when-capture-re-reads`).
/// So a function re-reads only when the live row can differ from the
/// transition row, and otherwise images the transition tables, reading no
/// relation at all.
///
/// The live version of a key this statement wrote can differ from its
/// transition row only if some other write to the same table changed it
/// after this statement's row change and before this capture runs: a nested
/// statement (an application trigger, an FK cascade, a function the
/// statement calls) or a sibling event of the same statement (a writable
/// CTE, `MERGE`, `INSERT … ON CONFLICT DO UPDATE`). Every such write is a
/// statement on this table, so its own capture function runs before this one
/// returns. The table's plain-table check (`defs::catalog::change_keyed`)
/// rules out partitions and inheritance children, whose writes would fire
/// another table's triggers.
///
/// So each instance keeps, per table, a transaction-local setting
/// ([`span_setting`]) holding `{seq, open, start}`:
///
/// - `seq` counts this transaction's capture calls that staged rows;
/// - the [`CaptureEvent::Begin`] function, a `BEFORE` statement trigger,
///   increments `open`, and when `open` was 0 sets `start` to `seq`;
/// - each capture call decrements `open`, re-reads if `seq <> start`, and
///   then increments `seq` if its statement changed any row.
///
/// While any statement on the table is between its `BEFORE` and its capture
/// `open` stays above 0, so `start` was set no later than the start of the
/// statement now capturing, and any capture call that staged rows since then
/// has moved `seq`. Every inexact case errs towards re-reading: a `start`
/// older than the statement (a nested or sibling statement's), a `BEFORE`
/// with no matching capture (several `ModifyTable` nodes share one `AFTER`
/// call), or no `start` at all (`-1`: the begin trigger was disabled or
/// missing, which the capture audit (`staging::capture_audit`) reports). A
/// subtransaction that rolls back restores the setting with the writes it
/// undid. The setting is the application's to overwrite, as it could disable
/// the triggers; doing so can only cost it its own derived data, and the
/// re-read itself never reads another transaction's row either way.
///
/// One write reaches the table without a capture call of its own: the
/// update a foreign key's action makes on it (`ON UPDATE CASCADE`, `SET
/// NULL` or `SET DEFAULT`, or `ON DELETE SET NULL` or `SET DEFAULT`).
/// Postgres runs it in the trigger query level of the statement whose row
/// fired the action, not in one of its own. So if that level already fired
/// the table's `BEFORE UPDATE` statement trigger, it fires none, and its rows
/// join the transition tables of the table's update queued there that hasn't
/// fired yet: one capture call for both. A row both updates changed (a
/// self-referencing key that cascades, or two cascading keys on one row) is
/// then in the transition tables twice, and the join can pair an old version
/// with an intermediate new one and emit that pair last. A key's first
/// update can also move it onto a key the second then updates (a
/// self-referencing `ON UPDATE CASCADE` of a row that references itself), so
/// a key can occur twice among the new rows only, and pairing by key would
/// image one old row twice. So the update function also re-reads
/// whenever a key occurs twice on either side (`capture_ssi.rs` pins it), and
/// the re-read pairs one to one (see "Every transition row counts once" on
/// [`ring_select`]). An `ON DELETE CASCADE` merges the same way, harmlessly: a
/// row is deleted once, and no action inserts.
///
/// The schema-changed branch ([`schema_changed_branch`]) always re-reads:
/// it is rare, and its `EXECUTE` builds one statement shape.
///
/// # A refused re-read
///
/// The function is `SECURITY DEFINER` as the ring's owner, so its re-read
/// needs `SELECT` on the source (and `USAGE` on its schema) as that role,
/// which holds it through ownership of the table. An ownership change to a
/// role it doesn't inherit, a revoked grant, or row-level security that
/// applies to it (the function pins `row_security = off`,
/// [`PLANNER_SETTINGS`], so a policy refuses rather than filters) makes
/// Postgres refuse the re-read with `insufficient_privilege` (`42501`),
/// which would fail the application's statement (ADR-0002 I6). So each
/// re-read runs in a block that traps that one condition and, instead of the
/// statement's rows, stages a [`SCHEMA_CHANGED_OP`] marker recording the
/// refusal ([`refused_marker`]). The drain then halts every reader of the table
/// (`staging::schema_change`), whose `RESUME` rebuilds it. Every other error
/// still raises.
///
/// The block is a subtransaction, and the ring insert inside it takes a
/// subtransaction id: an ORM's transaction of single-row statements that
/// each re-read would overflow the backend's cache of 64 past its 64th
/// statement, and every snapshot in the cluster would then consult
/// `pg_subtrans`. So the block runs only when a check says the re-read
/// could be refused (`exposed`, [`exposed_check`]), and otherwise the
/// re-read runs bare, as a statement that images its transition tables
/// does. An ownership change, row-level security being enabled or forced,
/// and a policy created all take `ACCESS EXCLUSIVE` on the table, which
/// can't land while the writer holds it. A `REVOKE` (of the table, of its
/// schema's `USAGE`, or of the role that owns it) and `ALTER ROLE … NOINHERIT`
/// take no table lock. Both the check and the re-read's own privilege check
/// read the backend's catalog caches, which take in other sessions' catalog
/// changes only when the backend newly takes a lock, so the check could be
/// stale by a whole transaction. So [`exposed_check`] first takes every lock
/// the re-read takes before Postgres checks its privileges: the re-read is
/// then checked against the catalog the check read. What stays open is a
/// re-read that must re-plan (an `ANALYZE` invalidated its plan, say):
/// planning newly locks the table's indexes, so a lock-free revoke that
/// commits in the microseconds between the check and that planning still
/// fails that one statement.
fn function_body(schema: &str, spec: &CaptureSpec, event: CaptureEvent) -> String {
    let span = text_expr(&span_setting(schema, &spec.table));
    let span_state = format!(
        "coalesce(nullif(pg_catalog.current_setting({span}, true), ''), '{{0,0,-1}}')::bigint[]"
    );
    if event == CaptureEvent::Begin {
        return format!(
            "declare\n    st bigint[];\nbegin\n    \
             -- The statement-span state (see capture::sql's function_body).\n    \
             st := {span_state};\n    \
             if st[2] > 0 then\n        st[2] := st[2] + 1;\n    \
             else\n        st := array[st[1], 1, st[1]];\n    end if;\n    \
             perform pg_catalog.set_config({span}, cast(st as text), true);\n    \
             return null;\nend;\n"
        );
    }
    let mirror = text_expr(&format!(
        "{}.{}",
        quote_ident(schema),
        quote_ident("ring_slot_mirror")
    ));
    let rows = match event {
        CaptureEvent::Insert | CaptureEvent::Update => Some(NEW_ROWS),
        CaptureEvent::Delete => Some(OLD_ROWS),
        CaptureEvent::Truncate | CaptureEvent::Begin => None,
    };
    let mut body = String::from(
        "#variable_conflict use_variable\n\
         declare\n    slot smallint;\n    l pg_lsn;\n    ts timestamptz;\n",
    );
    if rows.is_some() {
        body.push_str(
            "    present bigint;\n    have text[];\n    st bigint[];\n    reread boolean;\n    \
             exposed boolean := false;\n",
        );
    }
    let node_truncate = spec.partitioned && event == CaptureEvent::Truncate;
    if node_truncate {
        body.push_str("    st bigint[];\n    tr bigint[];\n    node boolean;\n");
    }
    body.push_str("begin\n");
    if spec.partitioned {
        body.push_str(&root_guard(spec));
    }
    if node_truncate {
        body.push_str(&node_truncate_prelude(schema, spec, &span_state));
    }
    #[allow(unused_mut)]
    let mut nested = "st[3] <> st[1]";
    // Planted bug: no re-read after a nested statement's capture. See
    // `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    if crate::plant::fires(crate::plant::Plant::CaptureSkipNestedReread, rows.is_some()) {
        nested = "st[3] < 0";
    }
    if let Some(rows) = rows {
        body.push_str(&format!(
            "    -- How many imaged columns the table still has, or -1 for a\n    \
             -- statement that changed nothing.\n    \
             present := case when exists (select 1 from {rows})\n        \
             then {} else -1 end;\n    \
             -- Re-read only if another capture of this table staged rows\n    \
             -- since this statement's span started.\n    \
             st := {span_state};\n    \
             reread := {nested};\n    \
             st[2] := case when st[2] > 0 then st[2] - 1 else 0 end;\n    \
             if present >= 0 then\n        st[1] := st[1] + 1;\n    end if;\n    \
             perform pg_catalog.set_config({span}, cast(st as text), true);\n    \
             if present < 0 then\n        return null;\n    end if;\n",
            column_probe("count(*)", &spec.columns),
        ));
    }
    #[allow(unused_mut)]
    let mut slot_read = format!("pg_sequence_last_value(({mirror})::regclass)::smallint");
    // Planted bug: the slot comes from `segment_pointer`, at the writer's
    // snapshot. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    if crate::plant::fires(crate::plant::Plant::CaptureSlotFromSnapshot, true) {
        slot_read = format!(
            "(select ring_slot from {}.segment_pointer)",
            quote_ident(schema)
        );
    }
    body.push_str(&format!(
        "    -- The xid is assigned in the same expression that reads the mirror.\n    \
         slot := case when pg_current_xact_id() is not null\n        \
         then {slot_read} end;\n    \
         l := pg_current_wal_insert_lsn();\n    \
         ts := clock_timestamp();\n"
    ));
    if rows.is_some() {
        body.push_str(&schema_changed_branch(schema, spec, event));
    }
    if event == CaptureEvent::Update {
        // After the schema-changed branch, which handles a renamed key.
        body.push_str(&format!(
            "    -- An FK action's update shares these transition tables,\n    \
             -- and a row updated twice leaves two versions of one key on a side.\n    \
             if not reread then\n        \
             reread := exists (select 1 from {OLD_ROWS} o\n            \
             group by {} having count(*) > 1)\n            \
             or exists (select 1 from {NEW_ROWS} n\n            \
             group by {} having count(*) > 1);\n    \
             end if;\n",
            typed_key(spec, "o"),
            typed_key(spec, "n")
        ));
    }
    if rows.is_some() {
        body.push_str(&exposed_check(schema, spec));
    }
    body.push_str("    case slot\n");
    for slot in 0..RING_SIZE {
        let ring = format!(
            "{}.{}",
            quote_ident(schema),
            quote_ident(&format!("seg_{slot}"))
        );
        let insert = |live: bool| {
            format!(
                "insert into {ring} ({RING_COLUMNS})\n{}",
                ring_select(spec, event, Render::Static, live)
            )
        };
        if rows.is_some() {
            body.push_str(&format!(
                "    when {slot} then\n        if exposed then\n        begin\n        {live};\n        \
                 exception when insufficient_privilege then\n        {};\n        end;\n        \
                 elsif reread then\n        {live};\n        \
                 else\n        {};\n        end if;\n",
                refused_marker(spec, &ring),
                insert(false),
                live = insert(true),
            ));
        } else {
            body.push_str(&format!(
                "    when {slot} then\n        {};\n",
                insert(false)
            ));
        }
    }
    body.push_str(
        "    else\n        raise exception 'trellis capture: ring_slot_mirror returned %', slot;\n    \
         end case;\n    return null;\nend;\n",
    );
    body
}

/// The statement that sets `exposed` for a statement that re-reads: whether
/// the ring's owner might be refused the re-read, so it runs in the
/// trapping block (see "A refused re-read" on [`function_body`]). It reads
/// what Postgres checks, from the catalog: `SELECT` on the table (on a
/// partitioned source, its root, which the re-read reads), `USAGE` on its
/// schema, and whether row-level security applies to the role. A column
/// grant alone, rather than the table's, counts as exposed. The table is
/// named by the trigger's `tg_relid`, and the schema by its name as text: a
/// `regclass` lookup of the name would itself be refused without `USAGE`.
///
/// It first takes every lock the re-read takes before Postgres checks its
/// privileges, so that the re-read takes in no catalog change the check
/// missed: `ROW EXCLUSIVE` on the slot's ring segment, `ACCESS SHARE` on a
/// partitioned source's partitions (`pg_partition_tree` keeps them), and
/// `ACCESS SHARE` on the table by a probe that reads no row. Postgres checks
/// the probe's privileges as the re-read's, so the probe runs in a block that
/// traps a refusal: it writes nothing, so its subtransaction takes no id and
/// costs the backend's cache nothing. A refused probe marks the re-read
/// exposed.
fn exposed_check(ring_schema: &str, spec: &CaptureSpec) -> String {
    let rel = if spec.partitioned {
        "pg_catalog.pg_partition_root(tg_relid)"
    } else {
        "tg_relid"
    };
    let (schema, name) = split_table(&spec.table).expect("CaptureSpec::new checked the table name");
    let tree = if spec.partitioned {
        format!("        perform 1 from pg_catalog.pg_partition_tree({rel}) limit 1;\n")
    } else {
        String::new()
    };
    let segments: String = (0..RING_SIZE)
        .map(|slot| {
            format!(
                "        when {slot} then\n            lock table {}.{} in row exclusive mode;\n",
                quote_ident(ring_schema),
                quote_ident(&format!("seg_{slot}"))
            )
        })
        .collect();
    format!(
        "    -- Whether the re-read could be refused, so it traps the refusal,\n    \
         -- after the locks the re-read takes before its privilege check.\n    \
         if reread then\n        \
         case slot\n{segments}        else\n            null;\n        end case;\n\
         {tree}        \
         begin\n            \
         perform 1 from {}.{} t where false;\n        \
         exception when insufficient_privilege then\n            \
         exposed := true;\n        \
         end;\n        \
         exposed := exposed or not (pg_catalog.has_table_privilege({rel}, 'SELECT')\n            \
         and pg_catalog.has_schema_privilege(cast({} as text), 'USAGE')\n            \
         and not pg_catalog.row_security_active({rel}));\n    \
         end if;\n",
        quote_ident(schema),
        quote_ident(name),
        text_expr(schema)
    )
}

/// The `new_image` of the marker a refused re-read stages (see "A refused
/// re-read" on [`function_body`]): Postgres's message, which names the table
/// and the condition, and the role refused, which is the function's owner.
/// Only valid in an `insufficient_privilege` handler, where `sqlerrm` is set.
const REFUSED_IMAGE: &str =
    "pg_catalog.jsonb_build_object('refused', sqlerrm, 'role', current_user::text)";

/// The statement that stages the marker for a refused re-read into the ring
/// segment `ring` (see "A refused re-read" on [`function_body`]).
fn refused_marker(spec: &CaptureSpec, ring: &str) -> String {
    format!(
        "insert into {ring} ({RING_COLUMNS})\n        \
         values ({}, {}, '{SCHEMA_CHANGED_OP}', l, null, {REFUSED_IMAGE}, l, ts, null)",
        text_expr(&spec.table),
        text_expr(SCHEMA_CHANGED_SENTINEL_KEY),
    )
}

/// The first statement of a partitioned source's capture function: stage
/// nothing unless the firing table's root is the source root (see "A table
/// that left the tree stages nothing" on [`function_body`]).
///
/// `to_regclass` rather than a `::regclass` cast, so a root that no longer
/// exists reads as a mismatch instead of failing a write to a detached table
/// that still carries the triggers. Either side may be NULL (a detached plain
/// table is no partition, so its root is NULL, and so is a dropped root's
/// name), and a NULL comparison is a mismatch too.
fn root_guard(spec: &CaptureSpec) -> String {
    let root =
        text_expr(&quoted_table(&spec.table).expect("CaptureSpec::new checked the table name"));
    format!(
        "    -- ADR-0017: a table that left the tree stages nothing.\n    \
         if not coalesce(pg_catalog.pg_partition_root(tg_relid)\n        \
         = pg_catalog.to_regclass({root}), false) then\n        \
         return null;\n    end if;\n"
    )
}

/// The partitioned source's truncate function's second statement, after the
/// [`root_guard`]: decide what the truncate stages, the root's sentinel, a
/// node's [`NODE_TRUNCATE_OP`] marker, or nothing for a node under a table
/// already truncated
/// (`docs/staging-and-claiming/01-capture-by-triggers.md#a-partitioned-sources-truncate`).
///
/// Each instance keeps, per source, a transaction-local setting
/// ([`truncate_setting`]) holding `{seq, oid, …}`: the oids of the tables of
/// the tree this transaction truncated since its capture last staged a row,
/// with `seq` the span state's count of capture calls that staged rows (see
/// "The live re-read is conditional" on [`function_body`]) when the list
/// started. A list whose `seq` is not the current one is stale and starts
/// again. A node with an ancestor (or itself) on a current list stages
/// nothing: that table was emptied, nothing captured has been written to the
/// source since, so the node has no row its truncate could have removed that
/// the earlier truncate's correction or clearing doesn't already cover.
///
/// Postgres fires each named table's truncate trigger before those of the
/// partitions it adds under it, a parent before its children, so the list
/// holds an ancestor before its nodes fire. A leaf can still fire before its
/// root (named first, or reached by a `CASCADE` that adds tables in oid
/// order): its marker is then only a correction too many. A subtransaction
/// that rolls back restores the list with the truncate it undid.
fn node_truncate_prelude(schema: &str, spec: &CaptureSpec, span_state: &str) -> String {
    let setting = text_expr(&truncate_setting(schema, &spec.table));
    let root =
        text_expr(&quoted_table(&spec.table).expect("CaptureSpec::new checked the table name"));
    format!(
        "    -- ADR-0017 P5: a node's truncate names the node, and a node under a table\n    \
         -- truncated since capture last staged a row stages nothing.\n    \
         st := {span_state};\n    \
         tr := coalesce(nullif(pg_catalog.current_setting({setting}, true), ''), '{{}}')::bigint[];\n    \
         if tr[1] is distinct from st[1] then\n        tr := array[st[1]];\n    end if;\n    \
         node := tg_relid <> pg_catalog.to_regclass({root});\n    \
         if node and exists (select 1 from pg_catalog.pg_partition_ancestors(tg_relid) a\n            \
         where a.relid::pg_catalog.oid::bigint = any (tr[2:])) then\n        \
         return null;\n    end if;\n    \
         perform pg_catalog.set_config({setting},\n        \
         cast(tr || tg_relid::pg_catalog.oid::bigint as text), true);\n"
    )
}

/// The transaction-local setting holding instance `schema`'s list of the
/// tables of `table`'s tree truncated since capture last staged a row (see
/// [`node_truncate_prelude`]): `trellis_capture.t_<hash>`, the hash
/// [`span_setting`]'s. Two sources whose hashes collide share one list, which
/// holds distinct oids, so the only cost is a list restarted more often.
pub(crate) fn truncate_setting(schema: &str, table: &str) -> String {
    span_setting(schema, table).replacen(".s_", ".t_", 1)
}

/// The transaction-local setting holding instance `schema`'s statement-span
/// state for `table` (see "The live re-read is conditional" on
/// [`function_body`]): `trellis_capture.s_<hash>`, a custom setting any
/// session may set. Two tables whose hashes collide share one state, which
/// only makes both re-read more often.
pub(crate) fn span_setting(schema: &str, table: &str) -> String {
    let mut bytes = schema.as_bytes().to_vec();
    bytes.push(0);
    bytes.extend_from_slice(table.as_bytes());
    format!("trellis_capture.s_{:016x}", fnv1a64(&bytes))
}

/// A subquery over the table's live columns (`tg_relid`) named in `columns`,
/// selecting `select`: `count(*)` for the guard's probe, or the names.
fn column_probe(select: &str, columns: &[String]) -> String {
    let names: Vec<String> = columns.iter().map(|c| text_expr(c)).collect();
    format!(
        "(select {select} from pg_catalog.pg_attribute a\n            \
         where a.attrelid = tg_relid and a.attnum > 0 and not a.attisdropped\n              \
         and a.attname = any (array[{}]::name[]))",
        names.join(", ")
    )
}

/// The miss path of [`function_body`]'s column probe, taken when
/// some column the function images is gone. It never fails the statement:
///
/// 1. It appends one [`SCHEMA_CHANGED_OP`] marker for the table, whose
///    `new_image` names the missing columns. The drain pauses every
///    definition that reads one of them before it applies anything later
///    (`staging::schema_change`), and the staging worker's reconcile then
///    regenerates the functions over the columns the remaining readers need.
/// 2. If every key column is still there, it images the statement's rows over
///    the columns that are left, with the same shape as the static inserts
///    but built at run time and run with `EXECUTE`. PL/pgSQL registers the
///    transition tables for the whole trigger call, so dynamic SQL reads
///    them too. Definitions that don't read a missing column keep applying.
///    If a key column is gone, it writes the marker only: every row would be
///    keyed wrongly, and every definition on the table pauses.
///
/// Neither statement is in an `EXCEPTION` block, so the path takes no
/// subtransaction.
fn schema_changed_branch(schema: &str, spec: &CaptureSpec, event: CaptureEvent) -> String {
    let all: Vec<String> = spec.columns.iter().map(|c| text_expr(c)).collect();
    let key: Vec<String> = spec.key.iter().map(|c| text_expr(c)).collect();
    let schema_lit = text_expr(&quote_ident(schema));
    let ring = format!("{schema_lit} || '.' || pg_catalog.quote_ident('seg_' || slot)");
    let key_present = format!("array[{}]::text[] <@ have", key.join(", "));
    let marker = format!(
        "pg_catalog.jsonb_build_object('missing', pg_catalog.to_jsonb((\
         select coalesce(pg_catalog.array_agg(m.c order by m.c), '{{}}') \
         from pg_catalog.unnest(array[{}]::text[]) as m(c) where m.c <> all (have))), \
         'key_missing', not ({key_present}))",
        all.join(", ")
    );
    let marker_sql = format!(
        "insert into %s ({RING_COLUMNS}) \
         values ($1, $2, '{SCHEMA_CHANGED_OP}', $3, null, $4, $3, $5, null)"
    );

    // The static select, with the column-dependent parts as `format()`
    // arguments (see [`Render::Dynamic`]). Every `%` the select holds, such
    // as `format('%s', …)`'s, is doubled first.
    let template = format!(
        "insert into {} ({RING_COLUMNS}) {}",
        placeholder(1),
        ring_select(spec, event, Render::Dynamic, true)
    )
    .replace('\n', " ")
    .replace('%', "%%");
    let template = (1..=6).fold(template, |t, n| {
        t.replace(&placeholder(n), &format!("%{n}$s"))
    });

    // `alias`'s fragment per column, `render`ed, joined by `sep` over the
    // columns the table still has.
    let fragments =
        |alias: &str, render: fn(&str, &str) -> String, columns: &[String], sep: &str| {
            let rows: Vec<String> = columns
                .iter()
                .enumerate()
                .map(|(i, c)| format!("({i}, {}, {})", text_expr(c), text_expr(&render(alias, c))))
                .collect();
            format!(
                "(select pg_catalog.string_agg(f.frag, {} order by f.i) \
             from (values {}) as f(i, c, frag) where f.c = any (have))",
                text_expr(sep),
                rows.join(", ")
            )
        };
    // Only the aliases the event reads (its transition tables and the live
    // table `t`) have arguments; the others are `null`, which `format()`
    // never reads.
    let reads = |alias: &str| match event {
        CaptureEvent::Insert => alias != "o",
        CaptureEvent::Delete => alias != "n",
        CaptureEvent::Update => true,
        CaptureEvent::Truncate | CaptureEvent::Begin => false,
    };
    let image_arg = |alias: &str| {
        if !reads(alias) {
            return "null".to_string();
        }
        fragments(alias, image_pair, &spec.columns, " || ")
    };
    // Only the update's pairing reads the select lists.
    let columns_arg = |alias: &str| {
        if event != CaptureEvent::Update {
            return "null".to_string();
        }
        fragments(alias, column_ref, &spec.columns, ", ")
    };
    format!(
        "    if present <> {count} then\n        \
         -- An imaged column was renamed or dropped.\n        \
         have := array{names};\n        \
         execute pg_catalog.format({marker_sql}, {ring})\n            \
         using {src}, {marker_key}, l, {marker}, ts;\n        \
         if not ({key_present}) then\n            return null;\n        end if;\n        \
         begin\n        \
         execute pg_catalog.format({template},\n                {ring},\n                \
         {img_o},\n                {img_n},\n                {img_t},\n                \
         {cols_o},\n                {cols_n})\n            \
         using l, ts;\n        \
         exception when insufficient_privilege then\n        \
         execute pg_catalog.format({marker_sql}, {ring})\n            \
         using {src}, {marker_key}, l, {REFUSED_IMAGE}, ts;\n        \
         end;\n        \
         return null;\n    end if;\n",
        count = spec.columns.len(),
        names = column_probe("a.attname::text", &spec.columns),
        marker_sql = text_expr(&marker_sql),
        src = text_expr(&spec.table),
        marker_key = text_expr(SCHEMA_CHANGED_SENTINEL_KEY),
        template = text_expr(&template),
        img_o = image_arg("o"),
        img_n = image_arg("n"),
        img_t = image_arg("t"),
        cols_o = columns_arg("o"),
        cols_n = columns_arg("n"),
    )
}

/// A token [`Render::Dynamic`] leaves where [`schema_changed_branch`] puts
/// `format()` argument `n`. A NUL can't occur in an identifier or in the
/// generated SQL, so it can't collide.
fn placeholder(n: usize) -> String {
    format!("\u{0}{n}\u{0}")
}

/// `alias`'s `column`, qualified.
fn column_ref(alias: &str, column: &str) -> String {
    format!("{alias}.{}", quote_ident(column))
}

/// The name of the update re-read's pair number: `trellis_pair`, with
/// underscores added until no imaged column has it.
fn pair_column(spec: &CaptureSpec) -> String {
    let mut name = "trellis_pair".to_string();
    while spec.columns.contains(&name) {
        name.push('_');
    }
    quote_ident(&name)
}

/// `alias`'s `column` as a one-pair image: [`image_expr`]'s pair, alone.
fn image_pair(alias: &str, column: &str) -> String {
    format!(
        "jsonb_build_object({}, {})",
        text_expr(column),
        value_text(alias, column)
    )
}

/// How [`ring_select`] renders the parts that depend on which columns the
/// table has, and the statement's `lsn` and change time.
#[derive(Clone, Copy)]
enum Render {
    /// The static inserts: every spec column named, and `l` and `ts` the
    /// function's variables.
    Static,
    /// [`schema_changed_branch`]'s template: [`placeholder`]s for the images
    /// of `o`, `n` and `t` (2, 3, 4) and the select lists of `o` and `n`
    /// (5, 6; the update's pairing), and
    /// `$1`/`$2` for `l` and `ts`. It has no skip-no-op filter, so an
    /// update in the branch stages every row it changed.
    Dynamic,
}

/// The aliases [`ring_select`] reads: the old transition table, the new one,
/// and the live table re-read by primary key.
const ALIASES: [&str; 3] = ["o", "n", "t"];

fn alias_index(alias: &str) -> usize {
    ALIASES
        .iter()
        .position(|a| *a == alias)
        .expect("ring_select reads only o, n and t")
}

impl Render {
    fn lsn(self) -> &'static str {
        match self {
            Render::Static => "l",
            Render::Dynamic => "$1",
        }
    }

    fn ts(self) -> &'static str {
        match self {
            Render::Static => "ts",
            Render::Dynamic => "$2",
        }
    }

    fn image(self, spec: &CaptureSpec, alias: &str) -> String {
        match self {
            Render::Static => image_expr(spec, alias),
            Render::Dynamic => placeholder(2 + alias_index(alias)),
        }
    }

    /// `alias`'s imaged columns as a select list (see the update's pairing
    /// in [`ring_select`]).
    fn projection(self, spec: &CaptureSpec, alias: &str) -> String {
        match self {
            Render::Static => spec
                .columns
                .iter()
                .map(|c| column_ref(alias, c))
                .collect::<Vec<_>>()
                .join(", "),
            Render::Dynamic => placeholder(5 + alias_index(alias)),
        }
    }
}

/// The rows a capture insert writes: a `SELECT` over the event's transition
/// tables (a `VALUES` row for truncate), in [`RING_COLUMNS`] order.
///
/// # The image is the live row
///
/// With `live` (see "The live re-read is conditional" on [`function_body`]
/// for when), every row a statement wrote is re-read from the live table `t`
/// by primary key, and its `new_image` is that row, not the transition
/// table's
/// (`docs/staging-and-claiming/01-capture-by-triggers.md#nested-writes-to-the-same-key`).
/// Without it, [`transition_select`] images the transition tables. If the
/// live row is gone, a nested write deleted or re-keyed it, and the row
/// staged is a delete of the key, imaging the transition row as its
/// `old_image`. A delete's key is re-read too: a nested write that put the
/// key back stages it as an update to the live row.
///
/// # Every transition row counts once
///
/// `docs/staging-and-claiming/01-capture-by-triggers.md#every-transition-row-counts-once`:
/// a re-read row records the statement's own transition rows in
/// `transition_images` wherever its images aren't them, so a summing reader's
/// deltas telescope ([`transition_images`]). Each transition row is in
/// exactly one ring row: an update's re-read pairs its old and new rows one
/// to one, so a key with two versions on a side (an FK action's rows merged
/// into the update) pairs each once, and a leftover becomes an unpaired row
/// of its own.
///
/// # The re-read stays on this transaction's version
///
/// The re-read never sees another transaction's change. Each row it joins
/// was written (or deleted) by this statement, so this transaction holds its
/// row lock, or for a new key its unique-index entry, until it commits, and
/// the key's live version, if any, is one this transaction wrote. Two more
/// conditions keep the probe on that version:
///
/// - **It was written by this transaction**: `age(t.xmin) <= 0`, nearest
///   first. Under `REPEATABLE READ` and `SERIALIZABLE` the snapshot
///   predates the statement, so a version of the key that another
///   transaction deleted or re-keyed after the snapshot, and that this
///   statement then re-created, is still visible beside this transaction's
///   own. `age` measures against the transaction's own xid, or the next xid
///   as of its first call in the transaction, so it is `<= 0` for every
///   version this transaction or its subtransactions wrote, and positive
///   for one committed before the snapshot. A frozen version more than
///   `2^31` ids old keeps its raw `xmin`, so its `age` wraps negative too;
///   ordering by `age` descending takes the version nearest the writer,
///   which is the writer's own whenever it has one at the id `age` counts
///   from. What that leaves is in `docs/known-correctness-gaps.md`.
/// - **Its key renders the same**: the typed `=` finds the version through
///   the index, but the ring keys by the key's text, and a type's `=` can be
///   looser (`numeric` `1.0 = 1.00`). Without the text check, a key move
///   from `1.0` to `1.00` would find the new row for the old key and never
///   stage the old key's delete.
///
/// `tests/capture/capture_reread.rs` checks this at every isolation level.
///
/// # An update that changed nothing read stages nothing
///
/// A paired update row is dropped when every imaged column is the same
/// before and after, compared by `record_image_ne` over the typed values
/// (`docs/staging-and-claiming/01-capture-by-triggers.md#the-capture-function`).
/// The binary comparison is never looser than the images' text, since a
/// value's output text is a function of its binary form under the pinned
/// settings. A statement trigger can't take a `WHEN` clause when it has
/// transition tables, so the filter is here.
fn ring_select(spec: &CaptureSpec, event: CaptureEvent, render: Render, live: bool) -> String {
    let src = text_expr(&spec.table);
    let (l, ts) = (render.lsn(), render.ts());
    let indent = "        ";
    if !live {
        return transition_select(spec, event, render);
    }
    let live = live_present(spec);
    // `t`, read by the primary key's typed equality. The `limit 1` keeps the
    // lateral subquery from being flattened into a join, so the plan is a
    // probe per captured row whatever the table's size was when PL/pgSQL
    // planned the statement (it plans once per session); see
    // [`PLANNER_SETTINGS`] for the probe's index scan. `of` is the typed
    // key's source per key column.
    // `key` is the row's own ring key, which the live version's must match
    // as text; `age(t.xmin) <= 0`, nearest first, keeps the probe on a
    // version this transaction wrote (see "The re-read stays on this
    // transaction's version" above).
    match event {
        CaptureEvent::Insert => format!(
            "{indent}select {src}, case when {live} then {} else {} end,\n{indent}    \
             case when {live} then 'insert' else 'delete' end,\n{indent}    \
             {l}, case when not ({live}) then {} end, case when {live} then {} end, \
             {l}, {ts},\n{indent}    {}\n{indent}from {NEW_ROWS} n\n{}",
            key_expr(spec, "t"),
            key_expr(spec, "n"),
            render.image(spec, "n"),
            render.image(spec, "t"),
            transition_images(spec, render, None, Some("true"), &live),
            live_probe(spec, &|c| column_ref("n", c), &key_expr(spec, "n")),
        ),
        CaptureEvent::Delete => format!(
            "{indent}select {src}, case when {live} then {} else {} end,\n{indent}    \
             case when {live} then 'update' else 'delete' end,\n{indent}    \
             {l}, {}, case when {live} then {} end, {l}, {ts},\n{indent}    {}\n\
             {indent}from {OLD_ROWS} o\n{}",
            key_expr(spec, "t"),
            key_expr(spec, "o"),
            render.image(spec, "o"),
            render.image(spec, "t"),
            transition_images(spec, render, Some("true"), None, &live),
            live_probe(spec, &|c| column_ref("o", c), &key_expr(spec, "o")),
        ),
        // A statement trigger sees the update's old and new rows as two sets
        // with no pairing, so they are paired on the key text, one to one
        // (see "Every transition row counts once" above): the `p`th old row
        // of a key with its `p`th new row. A row whose key changed has no
        // partner: it becomes a delete of its old key and an insert of its
        // new one. Pairing on the rendered key rather than the key columns'
        // `=` keeps the pairing on the same identity the ring keys by, and
        // `collate "C"` makes that a byte comparison. Each side projects only
        // the imaged columns beside its pair number, so the number's name
        // ([`pair_column`]) can't collide with a column the select reads.
        CaptureEvent::Update => {
            let old = side_present(spec, "o");
            let new = side_present(spec, "n");
            let changed = update_changed_filter(spec, render);
            let pair = pair_column(spec);
            let numbered = |rows: &str, alias: &str| {
                format!(
                    "(select {}{}, row_number() over (partition by {} collate \"C\") as {pair} \
                     from {rows} {alias}) {alias}",
                    present_marker(spec),
                    render.projection(spec, alias),
                    key_expr(spec, alias)
                )
            };
            format!(
                "{indent}select {src},\n{indent}    \
                 case when {live} then {} when {new} then {} else {} end,\n{indent}    \
                 case when not ({live}) then 'delete' when not ({old}) then 'insert' \
                 else 'update' end,\n{indent}    \
                 {l}, case when {old} then {} when not ({live}) then {} end,\n{indent}    \
                 case when {live} then {} end, {l}, {ts},\n{indent}    {}\n\
                 {indent}from {}\n\
                 {indent}full join {}\n{indent}    on {} = {} collate \"C\" and o.{pair} = n.{pair}\n{}{changed}",
                key_expr(spec, "t"),
                key_expr(spec, "n"),
                key_expr(spec, "o"),
                render.image(spec, "o"),
                render.image(spec, "n"),
                render.image(spec, "t"),
                transition_images(spec, render, Some(&old), Some(&new), &live),
                numbered(OLD_ROWS, "o"),
                numbered(NEW_ROWS, "n"),
                key_expr(spec, "o"),
                key_expr(spec, "n"),
                live_probe(
                    spec,
                    &|c| {
                        let (n, o) = (column_ref("n", c), column_ref("o", c));
                        // A NULL key part can't stand for "no new row".
                        if spec.is_nullable(c) {
                            format!("case when {new} then {n} else {o} end")
                        } else {
                            format!("coalesce({n}, {o})")
                        }
                    },
                    &format!(
                        "case when {new} then {} else {} end",
                        key_expr(spec, "n"),
                        key_expr(spec, "o")
                    ),
                ),
            )
        }
        CaptureEvent::Truncate | CaptureEvent::Begin => transition_select(spec, event, render),
    }
}

/// [`ring_select`] without the live re-read: every row imaged from its
/// transition table, which is the live row when no other write to the table
/// ran in the statement's span (see "The live re-read is conditional" on
/// [`function_body`]). The update's pairing and skip-no-op filter are the
/// same as the re-read's.
fn transition_select(spec: &CaptureSpec, event: CaptureEvent, render: Render) -> String {
    let src = text_expr(&spec.table);
    let (l, ts) = (render.lsn(), render.ts());
    let indent = "        ";
    match event {
        CaptureEvent::Insert => format!(
            "{indent}select {src}, {}, 'insert', {l}, null, {}, {l}, {ts}, null\n{indent}from {NEW_ROWS} n",
            key_expr(spec, "n"),
            render.image(spec, "n"),
        ),
        CaptureEvent::Delete => format!(
            "{indent}select {src}, {}, 'delete', {l}, {}, null, {l}, {ts}, null\n{indent}from {OLD_ROWS} o",
            key_expr(spec, "o"),
            render.image(spec, "o"),
        ),
        CaptureEvent::Update => {
            let old = side_present(spec, "o");
            let new = side_present(spec, "n");
            // A key with no NOT NULL column reads presence from a marker
            // each side selects (see [`side_present`]).
            let side = |rows: &str, alias: &str| match present_marker(spec).as_str() {
                "" => format!("{rows} {alias}"),
                marker => format!(
                    "(select {marker}{} from {rows} {alias}) {alias}",
                    render.projection(spec, alias)
                ),
            };
            format!(
                "{indent}select {src}, case when {new} then {} else {} end,\n{indent}    \
                 case when not ({new}) then 'delete' when not ({old}) then 'insert' \
                 else 'update' end,\n{indent}    \
                 {l}, case when {old} then {} end, case when {new} then {} end, {l}, {ts}, null\n\
                 {indent}from {}\n\
                 {indent}full join {} on {} = {} collate \"C\"{}",
                key_expr(spec, "n"),
                key_expr(spec, "o"),
                render.image(spec, "o"),
                render.image(spec, "n"),
                side(OLD_ROWS, "o"),
                side(NEW_ROWS, "n"),
                key_expr(spec, "o"),
                key_expr(spec, "n"),
                update_changed_filter(spec, render),
            )
        }
        CaptureEvent::Truncate if spec.partitioned => format!(
            "{indent}values ({src},\n{indent}    case when node then {} else {} end,\n\
             {indent}    case when node then '{NODE_TRUNCATE_OP}' else 'truncate' end, {l}, null,\n\
             {indent}    case when node then pg_catalog.jsonb_build_object('node',\n\
             {indent}        tg_table_schema || '.' || tg_table_name,\n\
             {indent}        'oid', tg_relid::pg_catalog.oid::bigint) end,\n\
             {indent}    {l}, {ts}, null)",
            text_expr(NODE_TRUNCATE_SENTINEL_KEY),
            text_expr(TRUNCATE_SENTINEL_KEY),
        ),
        CaptureEvent::Truncate => format!(
            "{indent}values ({src}, {}, 'truncate', {l}, null, null, {l}, {ts}, null)",
            text_expr(TRUNCATE_SENTINEL_KEY)
        ),
        CaptureEvent::Begin => unreachable!("the begin function writes no ring row"),
    }
}

/// The update's skip-no-op filter (see "An update that changed nothing read
/// stages nothing" on [`ring_select`]): keep a row that is unpaired or whose
/// imaged columns' binary images differ. [`Render::Dynamic`] has none.
fn update_changed_filter(spec: &CaptureSpec, render: Render) -> String {
    let indent = "        ";
    match render {
        Render::Static => format!(
            "\n{indent}where not ({}) or not ({})\n{indent}    \
             or {}",
            side_present(spec, "o"),
            side_present(spec, "n"),
            images_differ(spec, "o", "n")
        ),
        Render::Dynamic => String::new(),
    }
}

/// Whether `a`'s and `b`'s imaged columns differ, by `record_image_ne` over
/// the typed values (see "An update that changed nothing read stages
/// nothing" on [`ring_select`]).
fn images_differ(spec: &CaptureSpec, a: &str, b: &str) -> String {
    let row = |alias: &str| {
        let cols: Vec<String> = spec.columns.iter().map(|c| column_ref(alias, c)).collect();
        format!("row({})", cols.join(", "))
    };
    format!("pg_catalog.record_image_ne({}, {})", row(a), row(b))
}

/// A re-read row's `transition_images` (see "Every transition row counts
/// once" on [`ring_select`]): `{"old": …, "new": …}`, the statement's own
/// transition rows for the ring row (JSON `null` for a side it has none of:
/// `has_old`/`has_new` say which it has, and `None` means never), written
/// where `old_image`/`new_image` aren't those rows: where the live row `t`
/// is gone, differs from the transition new row, or exists for a row with
/// no transition new row. Otherwise `NULL`. [`Render::Dynamic`] writes it
/// for every row with a transition new row, which means the same.
fn transition_images(
    spec: &CaptureSpec,
    render: Render,
    has_old: Option<&str>,
    has_new: Option<&str>,
    live: &str,
) -> String {
    let side = |has: Option<&str>, alias: &str| match has {
        None => "null::jsonb".to_string(),
        Some("true") => render.image(spec, alias),
        Some(has) => format!("case when {has} then {} end", render.image(spec, alias)),
    };
    let images = format!(
        "jsonb_build_object('old', {}, 'new', {})",
        side(has_old, "o"),
        side(has_new, "n")
    );
    let set = match has_new {
        None => live.to_string(),
        Some(has_new) => {
            let differs = match render {
                Render::Static => format!("not ({live}) or {}", images_differ(spec, "n", "t")),
                Render::Dynamic => "true".to_string(),
            };
            format!("case when {has_new} then {differs} else {live} end")
        }
    };
    format!("case when {set} then {images} end")
}

/// How many of a key's nullable columns [`live_probe`] splits into branches.
/// Beyond these, a nullable column is matched by one `OR`, which the index
/// can't narrow by that column.
const NULL_SAFE_BRANCH_COLUMNS: usize = 3;

/// The order [`live_probe`] takes a key's candidate versions in: the one
/// nearest the writer first, so a frozen version whose `age` has wrapped
/// negative never wins over the writer's own (see "The re-read stays on this
/// transaction's version" on [`ring_select`]). A top-N sort over the few
/// visible versions of one key, after the index probe.
const NEAREST_FIRST: &str = "order by pg_catalog.age(t.xmin) desc";

/// The live re-read of the row whose key columns `of` renders and whose
/// ring key is `key`: a lateral probe of the table `t` by the key's typed
/// equality, kept to a version this transaction wrote whose key renders as
/// `key` (see "The re-read stays on this transaction's version" on
/// [`ring_select`]).
///
/// A `NOT NULL` key column matches with a plain `=`. A nullable one must
/// match `NULL` to `NULL`, which `=` never does and `IS NOT DISTINCT FROM`
/// does without the index. So each nullable column (up to
/// [`NULL_SAFE_BRANCH_COLUMNS`] of them) doubles the probe into a `UNION ALL`
/// of branches, one matching it by `=` and one by `t.c is null and <of c> is
/// null`. The second test reads only the outer row, so the planner makes it
/// the branch's one-time filter: per row, one branch probes the index with
/// the whole key, and an `=` against a `NULL` reads nothing.
///
/// `ctid` rides along when no key column is `NOT NULL`, as the test of
/// whether the probe found a row ([`live_present`]): no user column can have
/// that name.
fn live_probe(spec: &CaptureSpec, of: &dyn Fn(&str) -> String, key: &str) -> String {
    let indent = "        ";
    let table = quoted_table(&spec.table).expect("CaptureSpec::new checked the table name");
    let filter = format!(
        "{} = {key} collate \"C\" and pg_catalog.age(t.xmin) <= 0",
        key_expr(spec, "t")
    );
    let split: Vec<&String> = spec
        .nullable
        .iter()
        .take(NULL_SAFE_BRANCH_COLUMNS)
        .collect();
    if split.is_empty() {
        let on: Vec<String> = spec
            .key
            .iter()
            .map(|c| format!("{} = {}", column_ref("t", c), of(c)))
            .collect();
        return format!(
            "{indent}left join lateral (select * from {table} t where {}\n{indent}    \
             and {filter} {NEAREST_FIRST} limit 1) t on true",
            on.join(" and "),
        );
    }
    let select = if live_present_column(spec).is_some() {
        "*"
    } else {
        "t.ctid, t.*"
    };
    let branches: Vec<String> = (0..1usize << split.len())
        .map(|branch| {
            let on: Vec<String> = spec
                .key
                .iter()
                .map(|c| {
                    let (t, of) = (column_ref("t", c), of(c));
                    match split.iter().position(|s| *s == c) {
                        Some(bit) if branch & (1 << bit) != 0 => {
                            format!("{t} is null and {of} is null")
                        }
                        Some(_) => format!("{t} = {of}"),
                        None if spec.is_nullable(c) => {
                            format!("({t} = {of} or ({t} is null and {of} is null))")
                        }
                        None => format!("{t} = {of}"),
                    }
                })
                .collect();
            format!(
                "(select {select} from {table} t where {}\n{indent}        and {filter} \
                 {NEAREST_FIRST} limit 1)",
                on.join(" and ")
            )
        })
        .collect();
    format!(
        "{indent}left join lateral (select * from (\n{indent}    {}) t limit 1) t on true",
        branches.join(&format!("\n{indent}    union all "))
    )
}

/// The first `NOT NULL` key column, if the key has one: never `NULL` in a
/// row that is there, so the test of whether a row is.
fn live_present_column(spec: &CaptureSpec) -> Option<&String> {
    spec.key.iter().find(|c| !spec.is_nullable(c))
}

/// Whether the live re-read `t` found a row. A key column that can hold
/// `NULL` can't tell: the `NULL`-keyed row is a row. So the test reads a
/// `NOT NULL` key column, or else the `ctid` [`live_probe`] selects.
fn live_present(spec: &CaptureSpec) -> String {
    match live_present_column(spec) {
        Some(c) => format!("{} is not null", column_ref("t", c)),
        None => "t.ctid is not null".to_string(),
    }
}

/// Whether the update's side `alias` (`o` or `n`) has a row. As for
/// [`live_present`], a `NOT NULL` key column, or else the marker
/// [`present_marker`] selects on each side.
fn side_present(spec: &CaptureSpec, alias: &str) -> String {
    match live_present_column(spec) {
        Some(c) => format!("{} is not null", column_ref(alias, c)),
        None => format!("{} is not null", column_ref(alias, &present_column(spec))),
    }
}

/// The select-list prefix that gives an update's side the marker
/// [`side_present`] tests (`true as <name>, `), or nothing for a key with a
/// `NOT NULL` column.
fn present_marker(spec: &CaptureSpec) -> String {
    match live_present_column(spec) {
        Some(_) => String::new(),
        None => format!("true as {}, ", quote_ident(&present_column(spec))),
    }
}

/// The name of [`present_marker`]'s column: `trellis_present`, with
/// underscores added until no imaged column has it. A side's subquery
/// selects only the imaged columns beside it, so it can't collide.
fn present_column(spec: &CaptureSpec) -> String {
    let mut name = "trellis_present".to_string();
    while spec.columns.contains(&name) {
        name.push('_');
    }
    name
}

/// `alias`'s primary-key columns, typed, for the update's repeated-key
/// check ([`function_body`]). Grouping by the typed values rather than the
/// rendered key ([`key_expr`]) costs no output function per row, and never
/// misses a repeat: under the function's pinned output settings, two keys
/// that render the same are equal by their type's `=` (a primary key's type
/// always has a btree `=`, and `extra_float_digits` keeps every `float`
/// distinct in text). A type's `=` that is looser than the text (`numeric`
/// `1.0 = 1.00`, `float8` `-0 = 0`, a nondeterministic collation) only makes
/// the check re-read more often.
fn typed_key(spec: &CaptureSpec, alias: &str) -> String {
    spec.key
        .iter()
        .map(|c| column_ref(alias, c))
        .collect::<Vec<_>>()
        .join(", ")
}

/// `alias`'s ring key, byte for byte the key the build and the 1-1 ledger
/// render for the same row ([`crate::defs::ddl::pk_key_sql_expr`]). Each
/// part is the column's text; a nullable key column's part
/// ([`CaptureSpec::nullable_key`]) also takes the build's `NULL` encoding
/// ([`null_key_escape_sql`]: `NULL` is `chr(1)`, a real `chr(1)` doubled), so
/// a `NULL` part is apart from `''`. A `NOT NULL` column's part is its raw
/// text. A single-column key is its one part; a composite key joins its
/// parts, each with a separator escape, on U+001F in declared order
/// ([`crate::defs::ddl::join_pk_key`]).
fn key_expr(spec: &CaptureSpec, alias: &str) -> String {
    let parts: Vec<String> = spec
        .key
        .iter()
        .map(|c| {
            // Planted bug: a `NULL` key part renders as `''` (#2126). See
            // `crate::plant`.
            #[cfg(any(test, feature = "test-util"))]
            if crate::plant::fires(crate::plant::Plant::NullKeyAsEmpty, spec.is_nullable(c)) {
                return format!("format('%s', {alias}.{})", quote_ident(c));
            }
            if spec.is_nullable(c) {
                #[cfg(any(test, feature = "test-util"))]
                crate::plant::reach(crate::plant::Marker::CaptureNullableKey);
                null_key_escape_sql(&value_text(alias, c))
            } else {
                format!("format('%s', {alias}.{})", quote_ident(c))
            }
        })
        .collect();
    match parts.as_slice() {
        [single] => single.clone(),
        _ => format!(
            "array_to_string(array[{}], chr(31))",
            parts
                .iter()
                .map(|p| composite_key_escape_sql(p))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// One column's value as an image carries it ([`value_text_sql`]).
fn value_text(alias: &str, column: &str) -> String {
    value_text_sql(&format!("{alias}.{}", quote_ident(column)))
}

/// `alias`'s image: a JSON object of every image column's text.
///
/// The calls are joined bare, not parenthesized as
/// [`crate::pool::jsonb_build_object_sql`] does: every place the image goes
/// (a select-list item, a `CASE` arm) is one operand already, and an installed
/// function is current only while its body is byte-identical to this text
/// (`super::install`), so a change here would re-install every capture of a
/// table wider than 50 columns.
fn image_expr(spec: &CaptureSpec, alias: &str) -> String {
    let pairs: Vec<String> = spec
        .columns
        .iter()
        .map(|c| format!("{}, {}", text_expr(c), value_text(alias, c)))
        .collect();
    jsonb_build_object_calls(&pairs).join(" || ")
}

/// `s` as a SQL text expression that means the same under any
/// `standard_conforming_strings`: a quoted literal with `'` doubled, and a
/// control character or backslash spliced in as `chr(n)`.
fn text_expr(s: &str) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut literal = String::new();
    for c in s.chars() {
        if c.is_control() || c == '\\' {
            if !literal.is_empty() {
                parts.push(format!("'{}'", std::mem::take(&mut literal)));
            }
            parts.push(format!("chr({})", c as u32));
        } else if c == '\'' {
            literal.push_str("''");
        } else {
            literal.push(c);
        }
    }
    if !literal.is_empty() || parts.is_empty() {
        parts.push(format!("'{literal}'"));
    }
    match parts.as_slice() {
        [one] => one.clone(),
        _ => format!("({})", parts.join(" || ")),
    }
}

/// `s` as a string constant (where SQL wants a literal, not an expression,
/// such as `COMMENT … IS`). An `E''` literal when `s` holds a backslash, so
/// the meaning doesn't depend on `standard_conforming_strings`.
fn string_constant(s: &str) -> String {
    let quoted = s.replace('\'', "''");
    if s.contains('\\') {
        format!("E'{}'", quoted.replace('\\', "\\\\"))
    } else {
        format!("'{quoted}'")
    }
}

/// A dollar-quote tag that doesn't occur in `body`.
fn dollar_tag(body: &str) -> String {
    let mut n = 0usize;
    loop {
        let tag = if n == 0 {
            "$trellis_capture$".to_string()
        } else {
            format!("$trellis_capture_{n}$")
        };
        if !body.contains(&tag) {
            return tag;
        }
        n += 1;
    }
}

fn split_table(table: &str) -> Result<(&str, &str), CaptureError> {
    match table.split_once('.') {
        Some((schema, name)) if !schema.is_empty() && !name.is_empty() && !name.contains('.') => {
            Ok((schema, name))
        }
        _ => Err(CaptureError::InvalidTableName(table.to_string())),
    }
}

pub(crate) fn quoted_table(table: &str) -> Result<String, CaptureError> {
    let (schema, name) = split_table(table)?;
    Ok(format!("{}.{}", quote_ident(schema), quote_ident(name)))
}

/// The longest prefix of `s` of at most `max` bytes that ends on a character
/// boundary.
pub(crate) fn truncate_to(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// 64-bit FNV-1a: a stable hash for generated names, with no dependency.
pub(crate) fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> CaptureSpec {
        CaptureSpec::new(
            "public.orders",
            vec!["id".to_string()],
            ["amount".to_string(), "customer_id".to_string()],
        )
        .unwrap()
    }

    fn composite() -> CaptureSpec {
        CaptureSpec::new(
            "shop.post_tags",
            vec!["post".to_string(), "tag".to_string()],
            ["weight".to_string()],
        )
        .unwrap()
    }

    fn ddl(spec: &CaptureSpec, event: CaptureEvent) -> String {
        function_ddl("trellis", spec, event).unwrap()
    }

    #[test]
    fn only_a_partitioned_sources_capture_functions_check_the_root() {
        let plain = spec();
        let partitioned = spec().with_partitioned(true);
        for event in CaptureEvent::CAPTURED {
            assert!(
                !function_source("trellis", &plain, event).contains("pg_partition_root"),
                "{event:?}: a plain table's function has no check"
            );
            let source = function_source("trellis", &partitioned, event);
            let guard = source
                .find("pg_catalog.pg_partition_root(tg_relid)")
                .unwrap_or_else(|| panic!("{event:?}: the check is missing"));
            // The check is the first statement: before the transition
            // tables, the span state and any ring write.
            assert!(source[..guard].matches("begin").count() == 1, "{event:?}");
            assert!(!source[..guard].contains("insert into"), "{event:?}");
            assert!(
                source.contains("to_regclass('\"public\".\"orders\"')"),
                "{event:?}: the root is looked up by name, tolerating its absence"
            );
        }
        // Everything else about the function is the plain table's.
        assert_eq!(
            function_source("trellis", &partitioned, CaptureEvent::Begin),
            function_source("trellis", &plain, CaptureEvent::Begin)
        );
    }

    #[test]
    fn replacing_the_functions_touches_no_trigger_and_keeps_the_revoke() {
        let statements = function_statements("trellis", &spec()).unwrap();
        assert_eq!(statements.len(), 15);
        assert!(
            statements
                .iter()
                .all(|s| !s.starts_with("create or replace trigger")
                    && !s.starts_with("alter table"))
        );
        for event in CaptureEvent::ALL {
            let function = function_name("public.orders", event).unwrap();
            let revoke = statements
                .iter()
                .position(|s| s.starts_with("revoke") && s.contains(&function))
                .expect("a revoke per function");
            assert!(statements[revoke - 1].starts_with("create or replace function"));
            assert!(statements[revoke - 1].contains(&function));
        }
    }

    #[test]
    fn the_source_is_what_the_function_ddl_quotes() {
        for event in CaptureEvent::ALL {
            let ddl = ddl(&spec(), event);
            let source = function_source("trellis", &spec(), event);
            let tag = "$trellis_capture$";
            let quoted = &ddl[ddl.find(tag).unwrap() + tag.len()..ddl.rfind(tag).unwrap()];
            assert_eq!(quoted, source);
        }
    }

    #[test]
    fn an_uninstall_drops_triggers_before_functions_and_skips_them_for_a_dropped_table() {
        let statements = uninstall_statements("trellis", "public.orders", true).unwrap();
        assert_eq!(statements.len(), 10);
        assert!(statements[..5].iter().all(|s| {
            s.starts_with("drop trigger if exists \"trellis_capture_")
                && s.ends_with(" on \"public\".\"orders\"")
        }));
        assert!(
            statements[5..]
                .iter()
                .all(|s| s.starts_with("drop function if exists \"trellis\".\"cap_"))
        );
        let gone = uninstall_statements("trellis", "public.orders", false).unwrap();
        assert_eq!(gone, statements[5..]);
    }

    #[test]
    fn ownership_goes_to_the_named_role_quoted() {
        let statements = owner_statements("trellis", "public.orders", "Migrator").unwrap();
        assert_eq!(statements.len(), 5);
        assert!(
            statements
                .iter()
                .all(|s| s.starts_with("alter function \"trellis\".\"cap_")
                    && s.ends_with("() owner to \"Migrator\""))
        );
    }

    #[test]
    fn every_function_is_security_definer_with_a_pinned_search_path_and_output_settings() {
        for event in CaptureEvent::ALL {
            let sql = ddl(&spec(), event);
            assert!(sql.contains("security definer"), "{sql}");
            assert!(
                sql.contains("set search_path = pg_catalog, pg_temp"),
                "{sql}"
            );
            if event == CaptureEvent::Begin {
                // It renders nothing, so it saves no output settings.
                assert!(!sql.contains("set datestyle"), "{sql}");
                continue;
            }
            for clause in [
                "set datestyle to 'ISO, YMD'",
                "set bytea_output to 'hex'",
                "set extra_float_digits to 1",
                "set intervalstyle to 'postgres'",
                "set timezone to 'UTC'",
            ] {
                assert!(sql.contains(clause), "missing {clause:?} in\n{sql}");
            }
        }
    }

    #[test]
    fn the_live_reread_plans_as_an_index_probe_from_the_first_call() {
        for event in CaptureEvent::CAPTURED {
            assert!(
                ddl(&spec(), event).contains("\n    set enable_seqscan to 'off'\n"),
                "{event:?}"
            );
        }
    }

    /// Every function that can re-read pins `row_security = off` for itself,
    /// so a policy that applies to the ring's owner refuses the re-read
    /// rather than filtering it (#2227).
    #[test]
    fn every_capturing_function_runs_with_row_security_off() {
        for event in CaptureEvent::ALL {
            let sql = ddl(&spec(), event);
            let pinned = sql.contains("\n    set row_security to 'off'\n");
            assert_eq!(pinned, event != CaptureEvent::Begin, "{event:?}:\n{sql}");
            assert_eq!(
                function_config(event).contains(&"row_security=off".to_string()),
                pinned,
                "{event:?}"
            );
        }
    }

    /// `function_config` is `proconfig` as Postgres stores it, names aside.
    #[test]
    fn the_function_config_reads_like_proconfig() {
        assert_eq!(
            function_config(CaptureEvent::Begin),
            vec!["search_path=pg_catalog, pg_temp".to_string()]
        );
        let config = function_config(CaptureEvent::Insert);
        for entry in [
            "datestyle=ISO, YMD",
            "extra_float_digits=1",
            "enable_seqscan=off",
        ] {
            assert!(config.contains(&entry.to_string()), "{config:?}");
        }
        assert_eq!(
            normalized_config(&["DateStyle=ISO, YMD".to_string(), "a=b".to_string()]),
            vec!["a=b".to_string(), "datestyle=ISO, YMD".to_string()]
        );
    }

    #[test]
    fn the_set_clauses_come_from_the_pools_pinned_settings() {
        let clauses = pinned_output_settings();
        // At least five; the exact list grows with the pool's, and every
        // clause is checked below, so the count must not pin a merge order.
        assert!(clauses.len() >= 5, "{clauses:?}");
        let sql = ddl(&spec(), CaptureEvent::Insert);
        for clause in clauses {
            assert!(sql.contains(clause), "missing {clause:?}");
        }
    }

    #[test]
    fn every_ring_and_mirror_reference_is_schema_qualified() {
        for event in CaptureEvent::CAPTURED {
            let sql = ddl(&spec(), event);
            for slot in 0..RING_SIZE {
                assert!(
                    sql.contains(&format!("insert into \"trellis\".\"seg_{slot}\" (")),
                    "slot {slot} unqualified in\n{sql}"
                );
            }
            // The schema-changed branch's three dynamic inserts (its marker,
            // its images and their refusal's marker) name the ring as
            // `%s`/`%1$s`, the quoted schema plus the slot's table.
            let dynamic = if event == CaptureEvent::Truncate {
                0
            } else {
                3
            };
            // A trapped re-read, its refusal's marker, a bare re-read and a
            // transition-only insert per slot.
            let per_slot = if event == CaptureEvent::Truncate {
                1
            } else {
                4
            };
            assert_eq!(
                sql.matches("insert into ").count(),
                per_slot * RING_SIZE as usize + dynamic,
                "every ring insert qualified:\n{sql}"
            );
            if dynamic > 0 {
                assert_eq!(
                    sql.matches("'\"trellis\"' || '.' || pg_catalog.quote_ident('seg_' || slot)")
                        .count(),
                    dynamic,
                    "{sql}"
                );
            }
            assert!(
                sql.contains(
                    "pg_sequence_last_value(('\"trellis\".\"ring_slot_mirror\"')::regclass)"
                ),
                "{sql}"
            );
            assert!(!sql.contains("segment_pointer"), "{sql}");
        }
    }

    #[test]
    fn the_mirror_is_read_inside_the_xid_case() {
        let sql = ddl(&spec(), CaptureEvent::Update);
        let case = sql
            .find("case when pg_current_xact_id() is not null")
            .expect("xid case");
        let read = sql.find("pg_sequence_last_value(").expect("mirror read");
        let end = sql[case..].find(" end;").expect("case end") + case;
        assert!(case < read && read < end, "{sql}");
    }

    #[test]
    fn a_statement_that_changed_nothing_returns_before_taking_an_xid() {
        for (event, rows) in [
            (CaptureEvent::Insert, NEW_ROWS),
            (CaptureEvent::Update, NEW_ROWS),
            (CaptureEvent::Delete, OLD_ROWS),
        ] {
            let sql = ddl(&spec(), event);
            let guard = sql
                .find(&format!(
                    "present := case when exists (select 1 from {rows})\n        then "
                ))
                .unwrap_or_else(|| panic!("no empty-statement guard in\n{sql}"));
            let exit = sql
                .find("    if present < 0 then\n        return null;\n    end if;\n")
                .expect("the guard returns");
            assert!(guard < exit && exit < sql.find("pg_current_xact_id").unwrap());
        }
        assert!(!ddl(&spec(), CaptureEvent::Truncate).contains("present"));
    }

    /// The guard's query counts the imaged columns the table still
    /// has, and a miss takes the schema-changed branch before any static
    /// insert: the marker first, then (only with the key intact) the images
    /// over the columns left, by `EXECUTE`. The only `EXCEPTION` blocks are
    /// the re-reads' (see the test below), so the guard and a statement that
    /// doesn't re-read run no subtransaction.
    #[test]
    fn a_missing_column_takes_the_marker_branch_before_the_static_inserts() {
        for (event, rows) in [
            (CaptureEvent::Insert, NEW_ROWS),
            (CaptureEvent::Update, NEW_ROWS),
            (CaptureEvent::Delete, OLD_ROWS),
        ] {
            let sql = ddl(&spec(), event);
            let at = |needle: &str| {
                sql.find(needle)
                    .unwrap_or_else(|| panic!("no {needle:?} in\n{sql}"))
            };
            let probe = at(&format!(
                "present := case when exists (select 1 from {rows})\n        \
                 then (select count(*) from pg_catalog.pg_attribute a\n            \
                 where a.attrelid = tg_relid and a.attnum > 0 and not a.attisdropped\n              \
                 and a.attname = any (array['amount', 'customer_id', 'id']::name[])) \
                 else -1 end;"
            ));
            let miss = at("    if present <> 3 then\n");
            let marker = at("''schema_changed''");
            let key_check =
                at("if not (array['id']::text[] <@ have) then\n            return null;");
            let images = at("execute pg_catalog.format('insert into %1$s (");
            let statics = at("    case slot\n");
            assert!(
                probe < miss
                    && miss < marker
                    && marker < key_check
                    && key_check < images
                    && images < statics,
                "{sql}"
            );
            assert!(at("pg_current_xact_id") < miss, "the xid comes first");
            assert_eq!(
                sql.matches("exception").count(),
                sql.matches("raise exception").count()
                    + sql
                        .matches("exception when insufficient_privilege then")
                        .count(),
                "no EXCEPTION block but the re-reads':\n{sql}"
            );
            // The dynamic template keeps the static select's `format('%s', …)`
            // as a literal `%%s` for `format()` to pass through.
            assert!(sql.contains("format(''%%s'', "), "{sql}");
            assert!(!sql[images..statics].contains(", l, ts"), "{sql}");
        }
    }

    /// Each slot has a re-read insert and a transition-only one,
    /// chosen by `reread`, which is read from the span state before this
    /// call counts itself; the transition insert reads no relation.
    #[test]
    fn the_reread_is_gated_on_the_span_state() {
        let span = span_setting("trellis", "public.orders");
        assert!(span.starts_with("trellis_capture.s_"), "{span}");
        assert_ne!(span, span_setting("other", "public.orders"));
        assert_ne!(span, span_setting("trellis", "public.order"));
        for event in [
            CaptureEvent::Insert,
            CaptureEvent::Update,
            CaptureEvent::Delete,
        ] {
            let sql = ddl(&spec(), event);
            let at = |needle: &str| {
                sql.find(needle)
                    .unwrap_or_else(|| panic!("no {needle:?} in\n{sql}"))
            };
            let read = at("reread := st[3] <> st[1];");
            let counted = at("st[1] := st[1] + 1;");
            let saved = at(&format!(
                "perform pg_catalog.set_config('{span}', cast(st as text), true);"
            ));
            assert!(read < counted && counted < saved && saved < at("if present < 0 then"));
            for slot in 0..RING_SIZE {
                let arm = &sql[at(&format!("\n    when {slot} then\n"))..];
                let reread = arm.find("        elsif reread then\n").expect("the gate");
                let otherwise = arm.find("        else\n").expect("the transition insert");
                let end = arm.find("        end if;\n").expect("end if");
                assert!(reread < otherwise, "{sql}");
                assert!(
                    arm[reread..otherwise].contains("left join lateral"),
                    "{sql}"
                );
                assert!(!arm[otherwise..end].contains("lateral"), "{sql}");
                assert!(
                    !arm[otherwise..end].contains("\"public\".\"orders\""),
                    "{sql}"
                );
            }
        }
        let begin = ddl(&spec(), CaptureEvent::Begin);
        assert!(
            begin.contains(&format!("pg_catalog.current_setting('{span}', true)")),
            "{begin}"
        );
        assert!(begin.contains("st := array[st[1], 1, st[1]];"), "{begin}");
        assert!(!begin.contains("insert into"), "{begin}");
        assert!(!ddl(&spec(), CaptureEvent::Truncate).contains("reread"));

        // An update also re-reads when a key repeats among its old rows or
        // its new rows (an FK action's merged update), checked after
        // the schema-changed branch.
        let update = ddl(&spec(), CaptureEvent::Update);
        let repeated = update
            .find("reread := exists (select 1 from trellis_old o")
            .expect("the repeated-key check");
        assert!(update.find("-- An imaged column").expect("branch") < repeated);
        let case = update.find("    case slot\n").expect("case");
        assert!(repeated < case);
        assert!(
            update[repeated..case].contains("or exists (select 1 from trellis_new n"),
            "{update}"
        );
        assert_eq!(
            update[repeated..case]
                .matches("having count(*) > 1")
                .count(),
            2,
            "{update}"
        );
        for event in [CaptureEvent::Insert, CaptureEvent::Delete] {
            assert!(
                !ddl(&spec(), event).contains("having count(*)"),
                "{event:?}"
            );
        }
    }

    /// Every live re-read, each slot's and the schema-changed branch's,
    /// runs in a block that traps `insufficient_privilege` alone and stages
    /// a refusal marker into the same segment instead of failing the
    /// writer (ADR-0002 I6). The transition-only insert is outside it.
    #[test]
    fn a_refused_reread_stages_a_marker_instead_of_failing_the_writer() {
        let handler = "exception when insufficient_privilege then\n";
        for event in [
            CaptureEvent::Insert,
            CaptureEvent::Update,
            CaptureEvent::Delete,
        ] {
            let sql = ddl(&spec(), event);
            let at = |needle: &str| {
                sql.find(needle)
                    .unwrap_or_else(|| panic!("no {needle:?} in\n{sql}"))
            };
            // The slots' re-reads, the schema-changed branch's and the
            // check's probe.
            assert_eq!(
                sql.matches(handler).count(),
                RING_SIZE as usize + 2,
                "{sql}"
            );
            assert!(!sql.contains("when others"), "{sql}");
            // Only an exposed re-read runs in the block. The check first
            // takes the locks the re-read takes before its privilege check:
            // the slot's segment, and the table by a probe that traps its
            // own refusal and writes nothing.
            let segments: String = (0..RING_SIZE)
                .map(|slot| {
                    format!(
                        "        when {slot} then\n            \
                         lock table \"trellis\".\"seg_{slot}\" in row exclusive mode;\n"
                    )
                })
                .collect();
            let check = at("    if reread then\n        case slot\n");
            assert!(
                sql[check..].starts_with(&format!(
                    "    if reread then\n        case slot\n{segments}        else\n            \
                     null;\n        end case;\n        begin\n            \
                     perform 1 from \"public\".\"orders\" t where false;\n        \
                     {handler}            exposed := true;\n        end;\n        \
                     exposed := exposed or not (pg_catalog.has_table_privilege(tg_relid, 'SELECT')\n            \
                     and pg_catalog.has_schema_privilege(cast('public' as text), 'USAGE')\n            \
                     and not pg_catalog.row_security_active(tg_relid));\n    end if;\n"
                )),
                "{sql}"
            );
            assert!(check < at("\n    case slot\n"), "{sql}");
            for slot in 0..RING_SIZE {
                let arm = &sql[at(&format!("\n    when {slot} then\n"))..];
                let exposed = arm.find("        if exposed then\n").expect("the check");
                let block = arm.find("        begin\n").expect("the block");
                let lateral = arm.find("left join lateral").expect("the re-read");
                let trap = arm.find(handler).expect("the handler");
                let end = arm.find("        end;\n").expect("the block's end");
                let bare = arm
                    .find("        elsif reread then\n")
                    .expect("the bare re-read");
                assert!(
                    exposed < block
                        && block < lateral
                        && lateral < trap
                        && trap < end
                        && end < bare,
                    "{sql}"
                );
                assert!(!arm[bare..].starts_with(handler), "{sql}");
                assert_eq!(
                    arm[trap..end].trim_end(),
                    format!(
                        "{handler}        insert into \"trellis\".\"seg_{slot}\" ({RING_COLUMNS})\n        \
                         values ('public.orders', (chr(31) || 'trellis-schema-changed'), \
                         'schema_changed', l, null, {REFUSED_IMAGE}, l, ts, null);"
                    ),
                    "{sql}"
                );
            }
            // The schema-changed branch's re-read, by `EXECUTE`.
            let images = at("execute pg_catalog.format('insert into %1$s (");
            let trap = at(handler);
            assert!(sql[..images].ends_with("        begin\n        "), "{sql}");
            assert!(images < trap && trap < check, "{sql}");
            assert!(
                sql[trap..].starts_with(&format!(
                    "{handler}        execute pg_catalog.format('insert into %s ("
                )),
                "{sql}"
            );
            assert!(sql[trap..].contains(REFUSED_IMAGE), "{sql}");
        }
        for event in [CaptureEvent::Truncate, CaptureEvent::Begin] {
            assert!(!ddl(&spec(), event).contains(handler), "{event:?}");
        }
        // A partitioned source's re-read reads its root, and locks its
        // partitions.
        let root = ddl(&spec().with_partitioned(true), CaptureEvent::Insert);
        assert!(
            root.contains(
                "        end case;\n        \
                 perform 1 from pg_catalog.pg_partition_tree(\
                 pg_catalog.pg_partition_root(tg_relid)) limit 1;\n        begin\n"
            ) && root.contains(
                "exposed := exposed or not (pg_catalog.has_table_privilege(\
                 pg_catalog.pg_partition_root(tg_relid), 'SELECT')"
            ) && root
                .contains("pg_catalog.row_security_active(pg_catalog.pg_partition_root(tg_relid))"),
            "{root}"
        );
    }

    #[test]
    fn the_body_resolves_a_name_clash_with_a_column_to_the_variable() {
        for event in CaptureEvent::CAPTURED {
            let sql = ddl(&spec(), event);
            let directive = sql
                .find("\n#variable_conflict use_variable\ndeclare\n")
                .unwrap_or_else(|| panic!("no #variable_conflict directive in\n{sql}"));
            assert!(directive < sql.find("begin\n").unwrap(), "{sql}");
        }
    }

    #[test]
    fn lsn_and_origin_lsn_are_the_insert_lsn_and_src_changed_is_clock_time() {
        let sql = ddl(&spec(), CaptureEvent::Insert);
        assert!(sql.contains("l := pg_current_wal_insert_lsn();"), "{sql}");
        assert!(sql.contains("ts := clock_timestamp();"), "{sql}");
        assert!(
            sql.contains(&format!(
                "insert into \"trellis\".\"seg_0\" ({RING_COLUMNS})"
            )),
            "{sql}"
        );
        assert!(
            sql.contains("then 'insert' else 'delete' end,\n            l, case when "),
            "{sql}"
        );
        assert!(sql.contains(", l, ts, "), "{sql}");
    }

    #[test]
    fn values_render_through_format_with_null_kept_null() {
        let sql = ddl(&spec(), CaptureEvent::Insert);
        assert!(
            sql.contains(
                "'amount', case when num_nulls(n.\"amount\") = 1 then null \
                 else format('%s', n.\"amount\") end"
            ),
            "{sql}"
        );
        assert!(
            !sql.contains(" is null then null"),
            "`IS NULL` is true for a composite whose fields are all null:\n{sql}"
        );
        assert!(
            !sql.contains("::text,"),
            "no ::text rendering of a value:\n{sql}"
        );
    }

    #[test]
    fn a_single_column_key_is_the_columns_text_verbatim() {
        let sql = ddl(&spec(), CaptureEvent::Insert);
        assert!(
            sql.contains(
                "select 'public.orders', case when t.\"id\" is not null \
                 then format('%s', t.\"id\") else format('%s', n.\"id\") end,"
            ),
            "{sql}"
        );
    }

    #[test]
    fn a_composite_key_joins_escaped_parts_in_declared_order() {
        let sql = ddl(&composite(), CaptureEvent::Delete);
        let expected = format!(
            "array_to_string(array[{}, {}], chr(31))",
            composite_key_escape_sql("format('%s', o.\"post\")"),
            composite_key_escape_sql("format('%s', o.\"tag\")"),
        );
        assert!(sql.contains(&expected), "{sql}");
    }

    #[test]
    fn an_update_full_joins_old_and_new_on_the_key() {
        let sql = ddl(&spec(), CaptureEvent::Update);
        assert!(sql.contains("from trellis_old o\n"), "{sql}");
        assert!(
            sql.contains(
                "full join trellis_new n on format('%s', o.\"id\") = format('%s', n.\"id\") \
                 collate \"C\""
            ),
            "{sql}"
        );
        assert!(
            sql.contains(
                "case when not (t.\"id\" is not null) then 'delete' \
                 when not (o.\"id\" is not null) then 'insert' else 'update' end"
            ),
            "a key move is a delete plus an insert, and a key gone from the live \
             table is a delete:\n{sql}"
        );
    }

    /// Every event re-reads the rows it wrote from the live table
    /// by the primary key's typed equality, keeps only a version this
    /// transaction wrote whose key renders as the row's own, and images the
    /// live row.
    #[test]
    fn every_event_images_the_live_row_read_by_primary_key() {
        for (event, on, key) in [
            (
                CaptureEvent::Insert,
                "t.\"id\" = n.\"id\"",
                "format('%s', n.\"id\")",
            ),
            (
                CaptureEvent::Delete,
                "t.\"id\" = o.\"id\"",
                "format('%s', o.\"id\")",
            ),
            (
                CaptureEvent::Update,
                "t.\"id\" = coalesce(n.\"id\", o.\"id\")",
                "case when n.\"id\" is not null then format('%s', n.\"id\") \
                 else format('%s', o.\"id\") end",
            ),
        ] {
            let sql = ddl(&spec(), event);
            assert!(
                sql.contains(&format!(
                    "left join lateral (select * from \"public\".\"orders\" t \
                     where {on}\n            and format('%s', t.\"id\") = {key} collate \"C\" \
                     and pg_catalog.age(t.xmin) <= 0 \
                     order by pg_catalog.age(t.xmin) desc limit 1) t on true"
                )),
                "a probe per row, never a join the planner could hash:\n{sql}"
            );
            assert!(
                sql.contains(
                    "case when t.\"id\" is not null then jsonb_build_object('amount', \
                     case when num_nulls(t.\"amount\") = 1"
                ),
                "the new image is the live row's:\n{sql}"
            );
        }
        let composite = ddl(&composite(), CaptureEvent::Insert);
        assert!(
            composite.contains("where t.\"post\" = n.\"post\" and t.\"tag\" = n.\"tag\"\n"),
            "{composite}"
        );
    }

    fn nullable() -> CaptureSpec {
        CaptureSpec::new("public.nk", vec!["code".to_string()], ["v".to_string()])
            .unwrap()
            .with_nullable_key(["code".to_string()])
    }

    /// A nullable key column's part takes the build's `NULL` encoding over
    /// the column's output text, so a `NULL` key is `chr(1)`, apart from
    /// `''`; a `NOT NULL` column's part stays its raw text (#2126).
    #[test]
    fn a_nullable_key_columns_part_takes_the_builds_null_encoding() {
        let sql = ddl(&nullable(), CaptureEvent::Delete);
        let part = null_key_escape_sql(
            "case when num_nulls(o.\"code\") = 1 then null else format('%s', o.\"code\") end",
        );
        assert!(
            sql.contains(&format!("select 'public.nk', {part}, 'delete'")),
            "{sql}"
        );
        let mixed = composite().with_nullable_key(["tag".to_string()]);
        let sql = ddl(&mixed, CaptureEvent::Delete);
        let expected = format!(
            "array_to_string(array[{}, {}], chr(31))",
            composite_key_escape_sql("format('%s', o.\"post\")"),
            composite_key_escape_sql(&null_key_escape_sql(
                "case when num_nulls(o.\"tag\") = 1 then null else format('%s', o.\"tag\") end"
            )),
        );
        assert!(sql.contains(&expected), "{sql}");
        assert_eq!(
            mixed.nullable_key(),
            ["tag".to_string()],
            "only key columns, in key order"
        );
    }

    /// A row's presence is never read from a nullable key column: the
    /// `NULL`-keyed row is a row. A key with a `NOT NULL` column reads that
    /// one; one without reads a marker each update side selects and the live
    /// re-read's `ctid` (#2126).
    #[test]
    fn presence_is_never_read_from_a_nullable_key_column() {
        for event in CaptureEvent::CAPTURED {
            let sql = ddl(&nullable(), event);
            assert!(!sql.contains("\"code\" is not null"), "{event:?}:\n{sql}");
        }
        let update = ddl(&nullable(), CaptureEvent::Update);
        assert!(
            update.contains(
                "from (select true as \"trellis_present\", o.\"code\", o.\"v\" \
                 from trellis_old o) o\n"
            ),
            "{update}"
        );
        assert!(
            update.contains(
                "case when not (t.ctid is not null) then 'delete' \
                 when not (o.\"trellis_present\" is not null) then 'insert' else 'update' end"
            ),
            "{update}"
        );
        assert!(
            update.contains(
                "where not (o.\"trellis_present\" is not null) \
                 or not (n.\"trellis_present\" is not null)"
            ),
            "{update}"
        );
        // A NOT NULL key column beside a nullable one is the test.
        let mixed = ddl(
            &composite().with_nullable_key(["post".to_string()]),
            CaptureEvent::Update,
        );
        assert!(
            mixed.contains("when not (o.\"tag\" is not null) then 'insert'"),
            "{mixed}"
        );
        assert!(!mixed.contains("trellis_present"), "{mixed}");
    }

    /// The live re-read matches a nullable key column `NULL` to `NULL` and
    /// keeps an index probe on the whole key: one `UNION ALL` branch per
    /// `NULL` pattern, the outer row's `NULL` test a one-time filter (#2126).
    #[test]
    fn the_live_reread_matches_a_null_key_part_in_its_own_branch() {
        let sql = ddl(&nullable(), CaptureEvent::Insert);
        assert!(
            sql.contains(
                "left join lateral (select * from (\n            \
                 (select t.ctid, t.* from \"public\".\"nk\" t where t.\"code\" = n.\"code\"\n"
            ),
            "{sql}"
        );
        assert!(
            sql.contains(
                "union all (select t.ctid, t.* from \"public\".\"nk\" t \
                 where t.\"code\" is null and n.\"code\" is null\n"
            ),
            "{sql}"
        );
        // Each branch takes its nearest version itself (#2205): at most one
        // branch reads rows for a given outer row.
        assert!(
            sql.contains(
                "and pg_catalog.age(t.xmin) <= 0 order by pg_catalog.age(t.xmin) desc limit 1)\n"
            ),
            "{sql}"
        );
        assert!(!sql.contains(" is not distinct from "), "{sql}");
        // An update's side with no new row reads the old row's key, NULL or
        // not.
        let update = ddl(&nullable(), CaptureEvent::Update);
        assert!(
            update.contains(
                "t.\"code\" = case when n.\"trellis_present\" is not null \
                 then n.\"code\" else o.\"code\" end"
            ),
            "{update}"
        );
        // Past three nullable columns, the rest match by one `OR`.
        let wide = CaptureSpec::new(
            "public.w",
            ["a", "b", "c", "d"].map(String::from).to_vec(),
            [],
        )
        .unwrap()
        .with_nullable_key(["a", "b", "c", "d"].map(String::from));
        let sql = ddl(&wide, CaptureEvent::Insert);
        // 2^3 branches, so 7 `union all`s, in each static re-read (trapped
        // and bare) and the schema-changed branch's template.
        assert_eq!(
            sql.matches("union all (select").count(),
            (2 * RING_SIZE as usize + 1) * 7
        );
        assert!(
            sql.contains("(t.\"d\" = n.\"d\" or (t.\"d\" is null and n.\"d\" is null))"),
            "{sql}"
        );
    }

    /// The comment records a nullable key's columns, so an install that
    /// encoded them otherwise reads back as another spec; a `NOT NULL`
    /// key's comment is unchanged.
    #[test]
    fn the_comment_records_a_nullable_keys_columns() {
        assert!(
            comment_text("trellis", &nullable(), CaptureEvent::Insert)
                .contains("\"key\":[\"code\"],\"nullable\":[\"code\"],\"columns\""),
        );
        assert!(!comment_text("trellis", &spec(), CaptureEvent::Insert).contains("nullable"));
    }

    /// An update row whose imaged columns are all unchanged,
    /// compared by binary image over the typed values, stages nothing. A key
    /// move always stages.
    #[test]
    fn an_update_that_changed_no_imaged_column_stages_nothing() {
        let sql = ddl(&spec(), CaptureEvent::Update);
        assert!(
            sql.contains(
                "where not (o.\"id\" is not null) or not (n.\"id\" is not null)\n            \
                 or pg_catalog.record_image_ne(row(o.\"amount\", o.\"customer_id\", o.\"id\"), \
                 row(n.\"amount\", n.\"customer_id\", n.\"id\"));"
            ),
            "{sql}"
        );
        assert!(!sql.contains(" is distinct from "), "{sql}");
    }

    #[test]
    fn truncate_stages_one_sentinel_row() {
        let sql = ddl(&spec(), CaptureEvent::Truncate);
        assert!(
            sql.contains(
                "values ('public.orders', (chr(31) || 'trellis-truncate-sentinel'), 'truncate', \
                 l, null, null, l, ts, null)"
            ),
            "{sql}"
        );
        assert!(!sql.contains(NODE_TRUNCATE_OP), "a plain table has no node");
        assert!(!sql.contains("trellis_capture.t_"), "{sql}");
    }

    #[test]
    fn a_partitioned_sources_truncate_names_the_node_unless_it_is_the_root() {
        let sql = function_source(
            "trellis",
            &spec().with_partitioned(true),
            CaptureEvent::Truncate,
        );
        let setting = truncate_setting("trellis", "public.orders");
        assert_eq!(
            setting,
            span_setting("trellis", "public.orders").replace(".s_", ".t_")
        );
        // The list is read and written under its own setting, and checked
        // against the node and its ancestors before anything is staged.
        let skip = sql
            .find("pg_catalog.pg_partition_ancestors(tg_relid)")
            .expect("the ancestor check");
        assert!(sql.contains(&format!("current_setting('{setting}', true)")));
        assert!(sql.contains(&format!("set_config('{setting}',")));
        assert!(skip < sql.find("insert into").expect("an insert"), "{sql}");
        assert!(
            sql.contains("node := tg_relid <> pg_catalog.to_regclass('\"public\".\"orders\"');"),
            "{sql}"
        );
        // One row per call: the root's sentinel, or the node's marker with
        // its name and oid.
        assert!(
            sql.contains(
                "case when node then (chr(31) || 'trellis-node-truncate') \
                 else (chr(31) || 'trellis-truncate-sentinel') end"
            ),
            "{sql}"
        );
        assert!(
            sql.contains("case when node then 'node_truncate' else 'truncate' end"),
            "{sql}"
        );
        assert!(
            sql.contains("'oid', tg_relid::pg_catalog.oid::bigint) end"),
            "{sql}"
        );
        // Only the truncate function changes.
        for event in [
            CaptureEvent::Insert,
            CaptureEvent::Update,
            CaptureEvent::Delete,
        ] {
            let source = function_source("trellis", &spec().with_partitioned(true), event);
            assert!(!source.contains("trellis_capture.t_"), "{event:?}");
        }
    }

    #[test]
    fn a_wide_image_is_split_across_build_calls() {
        let columns: Vec<String> = (0..120).map(|i| format!("c{i:03}")).collect();
        let wide = CaptureSpec::new("public.wide", vec!["c000".to_string()], columns).unwrap();
        let image = image_expr(&wide, "n");
        assert_eq!(image.matches("jsonb_build_object(").count(), 3);
        assert_eq!(image.matches(" || jsonb_build_object(").count(), 2);
        // Bare calls of 50 pairs, byte for byte what installed functions'
        // bodies hold (see `image_expr`).
        let expected = wide
            .columns
            .chunks(50)
            .map(|chunk| {
                let pairs: Vec<String> = chunk
                    .iter()
                    .map(|c| format!("{}, {}", text_expr(c), value_text("n", c)))
                    .collect();
                format!("jsonb_build_object({})", pairs.join(", "))
            })
            .collect::<Vec<_>>()
            .join(" || ");
        assert_eq!(image, expected);
    }

    #[test]
    fn literals_never_depend_on_standard_conforming_strings() {
        assert_eq!(text_expr("plain"), "'plain'");
        assert_eq!(text_expr("it's"), "'it''s'");
        assert_eq!(text_expr(""), "''");
        assert_eq!(text_expr("a\\b"), "('a' || chr(92) || 'b')");
        assert_eq!(text_expr("\u{1}"), "chr(1)");
        assert_eq!(string_constant("a'b"), "'a''b'");
        assert_eq!(string_constant("a\\b"), "E'a\\\\b'");
    }

    #[test]
    fn identifiers_are_quoted() {
        let spec = CaptureSpec::new(
            "My Schema.Odd\"Table",
            vec!["Id".to_string()],
            ["select".to_string()],
        )
        .unwrap();
        let sql = ddl(&spec, CaptureEvent::Insert);
        assert!(sql.contains("n.\"select\""), "{sql}");
        assert!(sql.contains("format('%s', n.\"Id\")"), "{sql}");
        assert!(sql.contains("select 'My Schema.Odd\"Table',"), "{sql}");
        let trigger = trigger_ddl("trellis", &spec, CaptureEvent::Insert).unwrap();
        assert!(
            trigger[0].contains(" on \"My Schema\".\"Odd\"\"Table\" "),
            "{trigger:?}"
        );
    }

    #[test]
    fn the_dollar_tag_avoids_the_body() {
        assert_eq!(dollar_tag("begin end"), "$trellis_capture$");
        assert_eq!(
            dollar_tag("a \"$trellis_capture$\" b"),
            "$trellis_capture_1$"
        );
    }

    #[test]
    fn triggers_carry_transition_tables_and_are_enabled_always() {
        let spec = spec();
        let insert = trigger_ddl("trellis", &spec, CaptureEvent::Insert).unwrap();
        assert_eq!(
            insert[0],
            format!(
                "create or replace trigger \"trellis_capture_insert\" after insert on \
                 \"public\".\"orders\" referencing new table as trellis_new for each statement \
                 execute function \"trellis\".\"{}\"()",
                function_name("public.orders", CaptureEvent::Insert).unwrap()
            )
        );
        assert_eq!(
            insert[1],
            "alter table \"public\".\"orders\" enable always trigger \"trellis_capture_insert\""
        );
        let update = trigger_ddl("trellis", &spec, CaptureEvent::Update).unwrap();
        assert!(update[0].contains(
            "after update on \"public\".\"orders\" referencing old table as trellis_old \
             new table as trellis_new for each statement"
        ));
        let delete = trigger_ddl("trellis", &spec, CaptureEvent::Delete).unwrap();
        assert!(delete[0].contains("referencing old table as trellis_old for each statement"));
        let truncate = trigger_ddl("trellis", &spec, CaptureEvent::Truncate).unwrap();
        assert!(truncate[0].contains("after truncate on \"public\".\"orders\" for each statement"));
        let begin = trigger_ddl("trellis", &spec, CaptureEvent::Begin).unwrap();
        assert!(begin[0].contains(
            "\"trellis_capture_begin\" before insert or update or delete on \"public\".\"orders\" \
             for each statement"
        ));
        assert!(begin[1].ends_with("enable always trigger \"trellis_capture_begin\""));
        assert_eq!(install_statements("trellis", &spec).unwrap().len(), 25);
    }

    #[test]
    fn public_cannot_execute_a_capture_function() {
        let spec = spec();
        let statements = install_statements("trellis", &spec).unwrap();
        for event in CaptureEvent::ALL {
            let function = format!(
                "\"trellis\".\"{}\"()",
                function_name("public.orders", event).unwrap()
            );
            let create = statements
                .iter()
                .position(|s| s.starts_with(&format!("create or replace function {function}")))
                .unwrap_or_else(|| panic!("no create for {event:?}"));
            assert_eq!(
                statements[create + 1],
                format!("revoke all on function {function} from public"),
                "the revoke follows the create, in the same transaction"
            );
        }
    }

    #[test]
    fn names_fit_postgres_and_tell_tables_and_instances_apart() {
        let a = function_name("a_b.c", CaptureEvent::Insert).unwrap();
        let b = function_name("a.b_c", CaptureEvent::Insert).unwrap();
        assert_ne!(a, b);
        assert!(a.starts_with("cap_insert_c_"), "{a}");
        let long = format!("public.{}", "é".repeat(60));
        for event in CaptureEvent::ALL {
            let name = function_name(&long, event).unwrap();
            assert!(name.len() <= MAX_IDENT_BYTES, "{name}");
        }
        assert_eq!(
            trigger_name("trellis", CaptureEvent::Truncate),
            "trellis_capture_truncate"
        );
        assert_ne!(
            trigger_name("trellis", CaptureEvent::Insert),
            trigger_name("tenant_b", CaptureEvent::Insert)
        );
        let x = "x".repeat(70);
        let y = format!("{}y", "x".repeat(69));
        let (tx, ty) = (
            trigger_name(&x, CaptureEvent::Truncate),
            trigger_name(&y, CaptureEvent::Truncate),
        );
        assert!(tx.len() <= MAX_IDENT_BYTES && ty.len() <= MAX_IDENT_BYTES);
        assert_ne!(tx, ty);
    }

    #[test]
    fn the_comment_records_the_column_set() {
        let spec = spec();
        assert_eq!(
            comment_text("trellis", &spec, CaptureEvent::Update),
            format!(
                "{{\"trellis_capture\":1,\"table\":\"public.orders\",\"event\":\"update\",\
                 \"key\":[\"id\"],\"columns\":[\"amount\",\"customer_id\",\"id\"],\
                 \"body\":\"{}\"}}",
                body_hash(&function_source("trellis", &spec, CaptureEvent::Update))
            )
        );
        let sql = comment_ddl("trellis", &spec, CaptureEvent::Update).unwrap();
        assert!(
            sql.starts_with("comment on function \"trellis\".\"cap_update_orders_"),
            "{sql}"
        );
    }

    #[test]
    fn a_spec_needs_a_key_and_a_qualified_table() {
        assert!(matches!(
            CaptureSpec::new("public.t", vec![], ["a".to_string()]),
            Err(CaptureError::NoPrimaryKey { .. })
        ));
        assert!(matches!(
            CaptureSpec::new("t", vec!["id".to_string()], []),
            Err(CaptureError::InvalidTableName(_))
        ));
        let spec = CaptureSpec::new("public.t", vec!["id".to_string()], []).unwrap();
        assert_eq!(spec.columns(), ["id".to_string()]);
    }
}

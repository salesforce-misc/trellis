//! Postgres-backed catalog for transform definitions.
//!
//! Entry points: [`install_definition`] (define; `create_definition` is the
//! test fixture), [`alter_transform`] (`ALTER TRANSFORM`), `revalidate` (a
//! resume's re-check of define's rules), and the reads
//! [`definition_by_target`], `dependents_of` and [`transforms_for_source`].
//! Pause and drop are in `super::lifecycle`. Every failure is a
//! [`CatalogError`]; `docs/errors.md` owns each condition and its remedy.
//!
//! **Storage.** A definition is stored as its source text
//! (`transform_definitions.definition_text`), not a serialized AST: a read
//! re-parses it via [`super::parse`], so there is no second format to drift
//! from the grammar.
//!
//! Every source table has one monotonically increasing version, in
//! `source_table_versions`, that definition creation bumps in the same
//! transaction as the insert. It is a real, lockable row (not a computed
//! value) so the version fence can `FOR SHARE`/`FOR UPDATE` it.
//!
//! **Names are qualified (ADR-0011).** `transform_definitions.source_table`/
//! `target_table`, `source_table_versions.source_table` and
//! `schema_nodes`/`schema_edges` hold `schema.table`, resolved once at
//! definition-acceptance time. Every later read treats the value as already
//! qualified and must not re-resolve it: see
//! [`resolve_source_schema_in_txn`] for why that fails, and
//! [`resolve_graph_identity_in_txn`] for how a bare `def.source` is
//! qualified before the graph sees it.
//!
//! **Bare target names are unique across schemas.** `transform.column`
//! addressing (ADR-0003) and the reads behind it (`definition_by_target`,
//! `column_dependents`) take a bare target name and match
//! `split_part(target_table, '.', 2)`. `create_definition_inner` refuses a
//! second target with the same bare name
//! ([`CatalogError::TargetTableSuffixCollision`]), and the unique index
//! `transform_definitions_target_suffix_idx` backs that check against two
//! concurrent defines, which can't see each other's uncommitted inserts.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;

use crate::error_code::{self, ErrorCode, ErrorId, SharedCondition};
use crate::float::FloatWidth;
use crate::integer::IntWidth;
use crate::pool::{Pool, quote_ident};
use crate::staging::pause_message::PauseReason;
use tokio_postgres::GenericClient;
use tokio_postgres::types::Type;

use super::adopt::TargetTableDdl;
use super::ast::{AlterClause, AlterTransform, Expr, FieldDef, KeySpace, TransformDef, ValueType};
use super::backfill::BackfillError;
use super::ddl::{self, DdlError};
use super::error::ParseError;
use super::floor::Floors;
use super::grammar;
use super::live_table::LiveTable;
#[cfg(any(test, feature = "internals"))]
use super::model::SchemaEdge;
use super::model::{Definition, EdgeKind, NodeKind, SchemaNode, StoredStatus, TransformStatus};
use super::parser::parse;
use super::pg_type::PgType;
use super::validate::{
    JoinColumnInfo, ValidationError, check_collation_reads, check_key_collations,
    infer_field_types, reject_primary_key_named_fields, validate, validate_qualified_columns,
};

/// Why creating or reading a definition failed. [`CatalogError::code`]
/// reports a stable, coarse [`ErrorCode`] category for this error alongside
/// its `Display` message — see `docs/decisions/0008-public-api-design.md`, decision 3.
#[derive(Debug)]
#[non_exhaustive]
pub enum CatalogError {
    /// The source text failed to parse.
    Parse(ParseError),
    /// The parsed definition failed validation.
    Validate(ValidationError),
    /// Acquiring a connection or running a query against Postgres failed.
    Db(tokio_postgres::Error),
    /// Acquiring a connection from the pool failed.
    Pool(crate::error::Error),
    /// A definition's persisted `source_columns` jsonb held a type token
    /// this binary doesn't decode: the row was written by something other
    /// than this module, the only writer.
    UnknownValueType { column: String, text: String },
    /// An intake step failed: resolving a qualified table name, rebuilding
    /// the readers of a table, or checking that a source is change-keyed.
    Backfill(crate::intake::IntakeError),
    /// `def.source` doesn't resolve to any schema on this connection's
    /// search path (see `resolve_source_schema_in_txn`) — the table was
    /// dropped, renamed, or never existed under that bare name. Also a table
    /// dropped between resolving it and a later check that reads it.
    SourceTableNotFound(String),
    /// A `REGEXP_COUNT` pattern literal that Postgres's own `regexp_count`
    /// rejects with `2201B` (`invalid_regular_expression`): it would define
    /// and then fail every non-`NULL` row. `error` is the server's message.
    InvalidRegexPattern {
        field: String,
        pattern: String,
        error: String,
    },
    /// A table a definition names exists, but the role
    /// Trellis connects as can't use it: it lacks `USAGE` on the
    /// table's schema, holds no privilege on the table itself (it neither
    /// owns it nor inherits a role that does), or both. Postgres's name
    /// resolution and `information_schema` hide such a table, so without this
    /// check define reports it as missing, or blames its shape.
    TableNotAccessible {
        /// `schema.table`.
        table: String,
        /// The role the session runs as (`current_user`).
        role: String,
        /// The table's owner, the role to grant membership in.
        owner: String,
        lacks_schema_usage: bool,
        lacks_table_privilege: bool,
    },
    /// A resume's re-keying of a 1-1 target to its source's key now
    /// (`defs::recorded_keys::repair_target_key`) would drop `column`, a
    /// former key column the definition doesn't create, and `dependents` (a
    /// user's view, index, ...) depend on it.
    KeyRepairBlocked {
        table: String,
        column: String,
        dependents: Vec<String>,
    },
    /// A resume's re-keying of a 1-1 target to its source's key now would
    /// replace its key constraint `constraint`, and `dependents` (a user's
    /// foreign key or view) depend on it.
    KeyConstraintBlocked {
        table: String,
        constraint: String,
        dependents: Vec<String>,
    },
    /// A resume's re-keying of a 1-1 target would add `column`, a column of
    /// `source_table`'s key now, as a key column, and the target has a column
    /// of that name that isn't a copy of it: the definition's field of that
    /// name (`field`), or a column the user added.
    KeyColumnTaken {
        table: String,
        column: String,
        source_table: String,
        field: bool,
    },
    /// A 1-1 definition's target is keyed by another key than its source's,
    /// and a resume found no key constraint over the target's recorded key
    /// to re-key in place (`defs::recorded_keys::target_repair`).
    SourceKeyChanged {
        source_table: String,
        /// The target's key columns: the source key define found.
        target_key: Vec<String>,
        /// The source's key columns now.
        source_key: Vec<String>,
    },
    /// A definition reads a virtual generated column (`GENERATED ALWAYS AS
    /// (...) VIRTUAL`, PostgreSQL 18), which Trellis can't capture: a
    /// statement trigger's transition table has no value for it, so a
    /// capture function imaging it fails the inserts and deletes on the
    /// table, and images it as `NULL` in an update. Refused by define,
    /// `ALTER TRANSFORM` and a resume (`revalidate`), for every column the
    /// definition's capture would image from either table it reads.
    VirtualGeneratedColumn {
        /// `schema.table`.
        table: String,
        column: String,
        /// The column's generation expression, as `pg_get_expr` prints it
        /// in its pretty form (no outer parentheses: `img * 2`).
        expression: String,
    },
    /// A `GROUP BY` or `JOIN` target's source lacks the index its `self_check`
    /// walk pages by (`super::source_index`). Refused by define and by
    /// a whole-transform resume, unless the definition says `WITHOUT SOURCE
    /// INDEX`; `self_check` refuses it later too.
    SourceIndexMissing {
        target: String,
        missing: Vec<super::source_index::SourceIndex>,
    },
    /// A `MIN`/`MAX` aggregate's source lacks the index its probe reads
    /// (`super::source_index::extreme_indexes`): one on the `GROUP BY`
    /// columns then each argument. Refused by define and by a whole-transform
    /// resume, whether or not the definition says `WITHOUT SOURCE INDEX`
    /// (which a `MIN`/`MAX` definition can't). Once running, a dropped one is
    /// `status`'s `extreme_index_gaps`, and pauses the definition once it has
    /// been missing for a grace
    /// (`staging::schema_change::pause_readers_of_missing_probe_index`).
    ExtremeIndexMissing {
        target: String,
        missing: Vec<super::source_index::SourceIndex>,
    },
    /// The role a drain reads a `MIN`/`MAX` aggregate's source as (the ring's
    /// owner, which drains log in as or as a member of) lacks `SELECT` on
    /// it: the probe that re-reads a group's extreme reads the source.
    ExtremeSourceNotReadable { table: String, role: String },
    /// A definition's ledger table doesn't exist, though define creates one
    /// for every 1-1 definition. The build's `start` reads it and the apply
    /// writes into it; Trellis doesn't re-create it (`check_ledger_table`).
    LedgerTableMissing {
        target: String,
        /// The table, schema-qualified.
        ledger_table: String,
    },
    /// A definition's target table doesn't exist, though define creates it.
    /// The rebuild a resume starts writes into it, so a whole-transform
    /// resume refuses (`check_target_table`); Trellis doesn't re-create it.
    TargetTableMissing { target: String },
    /// A definition's target schema is a Trellis catalog schema: this
    /// instance's own (`own`), which target tables stay out of so they can't
    /// collide with Trellis's tables, or a schema holding another instance's
    /// `trellis_instance` table. The target and a 1-1 target's ledger would
    /// live there, so the other instance's uninstall (`drop
    /// schema ... cascade`) would drop them, and a dump of one instance's
    /// schema would carry the other's data. Refused by define, and by a
    /// resume (`revalidate`) of a definition whose target schema has since
    /// become one.
    TargetInCatalogSchema {
        /// The definition's target, `schema.table`.
        target: String,
        /// The target's schema.
        schema: String,
        /// Whether `schema` is this instance's catalog schema, rather than
        /// another instance's.
        own: bool,
    },
    /// This definition's qualified target shares its bare table name with
    /// another definition's target in a different schema (`public.foo`
    /// alongside `custom.foo`). Every bare-name read
    /// (`split_part(target_table, '.', 2)`: `definition_by_target`, the
    /// status and quarantine addressing) assumes a bare target name is
    /// unique, so define refuses the second one, however its schema was
    /// spelled.
    ///
    /// Raised by `create_definition_inner`'s pre-check (`existing: Some(_)`)
    /// and, for two concurrent defines that can't see each other's
    /// uncommitted rows, from the insert's violation of the unique index
    /// `transform_definitions_target_suffix_idx` (`existing: None`).
    TargetTableSuffixCollision {
        /// The bare table-name suffix both spellings share.
        target: String,
        /// The qualified spelling this rejected definition resolved to.
        requested: String,
        /// The qualified spelling already persisted by another definition
        /// under the same bare name. `None` on the insert-time race path:
        /// the aborted transaction can't look it up.
        existing: Option<String>,
    },
    /// Registering this definition would create its target table, but a
    /// relation with that qualified name already exists: a user
    /// table, view, materialized view, foreign table, or another Trellis
    /// definition's target. Trellis adopts a table it didn't create only
    /// when the definition asks for it (`ADOPT EXISTING TABLE`, see
    /// [`CatalogError::TargetNotAdoptable`]): `DROP` drops a definition's
    /// target (ADR-0014), so adopting a user table would otherwise hand that
    /// table to a later `DROP`.
    TargetTableExists {
        /// The qualified `schema.table` spelling that already exists.
        table: String,
    },
    /// Registering this definition would give its target the name of a
    /// table other definitions read, as their `FROM` or joined table: one
    /// dropped or renamed away since they were defined, or one `ADOPT
    /// EXISTING TABLE` would adopt. Those readers would go on reading the
    /// new target, through the target-mutation seam, keeping the rows they
    /// derived from the table that had the name. Refused whatever the
    /// readers' status, the way [`CatalogError::DependentsBlockDrop`]
    /// refuses a drop: the readers are dropped first.
    TargetNameHasReaders {
        /// The qualified `schema.table` the target would take.
        target: String,
        /// The bare target names of the definitions that read that name.
        readers: Vec<String>,
    },
    /// A define with `ADOPT EXISTING TABLE` found its target missing, or a
    /// table Trellis can't maintain as its target: one with rows, one the
    /// defining role can't write or alter, or one whose shape differs from
    /// what define would create (`super::adopt::check_shape`).
    TargetNotAdoptable {
        /// The qualified `schema.table`.
        table: String,
        /// What refused it; its `code()` names the property.
        refusal: super::adopt::NotAdoptable,
    },
    /// The definition's source would be captured by triggers, but they
    /// can't key that table's changes (see `change_keyed`): it has no
    /// primary key, or isn't a plain table (a partitioned table, say). This
    /// instance's own targets are exempt: their writes reach their readers
    /// in the writing transaction, not through capture.
    SourceNotChangeKeyed { source_table: String },
    /// ADR-0017: a partitioned root can't be read as the definition asks
    /// (`super::partition_tree::PartitionRefusal`; every message names the
    /// column or the limit).
    PartitionedSource(super::partition_tree::PartitionRefusal),
    /// Row-level security on a table the definition reads
    /// (its source, or a `JOIN`'s joined table) applies to a role Trellis
    /// reads the table as, so its policies would filter Trellis's reads
    /// (see `super::row_security`). Or row-level security on
    /// its newly created target applies to the session's role, which would
    /// filter Trellis's writes (`super::row_security::RowSecurity::target`).
    /// Not supported.
    RowSecurityApplies(super::row_security::RowSecurity),
    /// A logical-replication subscription replicates into a
    /// table the definition reads. The subscription's apply worker fires only row-level
    /// triggers, so Trellis's capture never sees its changes (see
    /// `super::subscription`). Not supported.
    Subscribed(super::subscription::Subscribed),
    /// `install_definition`'s target-table DDL failed.
    Ddl(DdlError),
    /// A build step failed with something other than
    /// `BackfillError::Unsupported`: an `ALTER TRANSFORM`'s added-column
    /// build.
    DirectBackfill(BackfillError),
    /// `super::lifecycle::pause_transform` was asked to pause a target with
    /// no `transform_definitions` row. `super::lifecycle::drop_transform`
    /// treats the same situation as an idempotent success instead.
    TransformNotFound { transform: String },
    /// A name that found nothing (a transform an addressing statement
    /// named, or a table, schema or column a definition reads) while a name
    /// differing from it only in case exists. An unquoted name folds
    /// to lower case, so the other one is written quoted. `error` is the
    /// miss as it would otherwise be reported, with its `code`, and `found`
    /// the quoted spelling of the match.
    NameCaseMismatch {
        error: String,
        code: ErrorCode,
        found: String,
    },
    /// `super::lifecycle::drop_transform` was asked to drop a definition
    /// that is not frozen (ADR-0014): there is no direct live-to-gone edge,
    /// so the removal never has to reason about a claim-time fold still
    /// dispatching to the target. Carries the status it found, so the
    /// caller knows whether to pause first or to wait out a backfill.
    TransformNotPaused {
        transform: String,
        status: TransformStatus,
    },
    /// `super::lifecycle::drop_transform` was asked to drop a definition
    /// whose floor, the oldest Trellis release that can run it, is above
    /// the running release (ADR-0024 rule 5). Only a release that meets the
    /// floor knows everything the definition owns, so the drop changes
    /// nothing.
    AboveRunningRelease {
        transform: String,
        /// The definition's stored floor.
        floor: String,
        /// The release this binary runs as, `major.minor.patch`.
        running: String,
    },
    /// A statement that needs a definition this binary can't run (ADR-0024
    /// rule 3): its floor is above the running release, or its text was
    /// written under a grammar newer than this binary reads. Such a
    /// definition is paused and never parsed, so `RESUME` and `ALTER
    /// TRANSFORM` of it refuse, and so does a statement whose check would
    /// have to read it. Nothing changes.
    CannotRun {
        /// What the statement would have done.
        action: String,
        /// Why this binary can't run the definition, with the remedy: the
        /// reason its pause records.
        reason: String,
    },
    /// A still-live definition depends on the definition being dropped.
    /// Trellis refuses rather than cascading (ADR-0014), and names the
    /// blockers so the order to retire them in is explicit.
    DependentsBlockDrop {
        /// What the caller asked to drop: a bare transform name, or
        /// `target.column` for an `ALTER TRANSFORM ... DROP <field>`.
        subject: String,
        /// The bare target names of the live definitions standing in the way.
        dependents: Vec<String>,
        /// For every blocker whose reference resolved to one column of the
        /// subject (`column_dependents`), a
        /// `"<dependent>.<field> reads <subject>.<column>"` detail line.
        /// Adds to `dependents`, never replaces it; empty when no reference
        /// resolved this precisely.
        column_detail: Vec<String>,
    },
    /// A statement's DDL on a target, or a `RESUME`'s emptying of it, failed
    /// because objects outside Trellis depend on it: another table's foreign
    /// key, or a view over the table or a column. Trellis never cascades
    /// (ADR-0014; what a user adds to a target is the user's), so the
    /// statement rolls back whole.
    OutsideDependentsBlock {
        /// What the statement acts on: the target, or `target.column`.
        subject: String,
        /// Postgres's own list of the dependents, one per line, from the
        /// dependency failure's DETAIL.
        dependents: Vec<String>,
    },
    /// `alter_transform` was asked to edit a target that doesn't apply
    /// (`staging::build::takes_field_build`): one still
    /// `waiting_to_backfill`, `backfilling` behind an old-path build, or
    /// frozen (`paused`/`quarantined`). Retry once it applies.
    ///
    /// Also returned when a new definition reads another definition's
    /// target whose build is running, or that is paused or quarantined
    /// (`reject_upstream_mid_build`).
    TransformNotLive {
        transform: String,
        status: TransformStatus,
    },
    /// `alter_transform` was asked to `ALTER <field> AS <expr>` a field
    /// that isn't one of the target's declared calculated fields. Unlike
    /// `DROP`ping an absent field or `ADD`ing an existing one with the same
    /// formula (both idempotent successes), there is nothing to replace.
    AlterFieldNotFound {
        transform: String,
        field: String,
        declared: Vec<String>,
    },
    /// `alter_transform` was asked to `ADD <expr> AS <field>` a field name
    /// that already exists with a *different* formula than `<expr>` (the
    /// same formula is a no-op success). Re-adding a name under a new
    /// formula is ambiguous with `ALTER`, so it is refused rather than
    /// reinterpreted as one.
    AlterFieldAlreadyExists { transform: String, field: String },
    /// `ALTER TRANSFORM` was asked for an edit outside what `alter_transform`
    /// covers. Not a rejection of the definition's shape the way
    /// [`CatalogError::Validate`] is: `define` would very likely accept the
    /// edited definition.
    UnsupportedAlter(String),
    /// A define, `ALTER TRANSFORM` or `DROP TRANSFORM` waited for the
    /// column-pause lock (`crate::locks::lock_column_pauses`) past its
    /// transaction's `lock_timeout`. Nothing changed: retry the call.
    ColumnPauseLockTimeout(crate::locks::ColumnPauseLockTimeout),
}

impl CatalogError {
    /// Whether this is a database failure (a query, the connection, the pool)
    /// rather than a verdict on the definition, however deep it is wrapped
    /// (`Ddl(DdlError::Db)`, `Backfill(IntakeError::Db)`, ...). A caller that
    /// revalidates inside a transaction must propagate such an error: the
    /// transaction is aborted, and reading it as a refusal would go on using it.
    pub(crate) fn is_database_failure(&self) -> bool {
        use crate::intake::IntakeError;
        fn intake(err: &IntakeError) -> bool {
            match err {
                IntakeError::Db(_) => true,
                IntakeError::Staging(err) => matches!(err, crate::staging::StagingError::Db(_)),
                IntakeError::Catalog(err) => err.is_database_failure(),
                _ => false,
            }
        }
        fn ddl(err: &DdlError) -> bool {
            matches!(err, DdlError::Db(_) | DdlError::Pool(_))
        }
        match self {
            CatalogError::Db(_) | CatalogError::Pool(_) => true,
            CatalogError::Ddl(err) => ddl(err),
            CatalogError::Backfill(err) => intake(err),
            CatalogError::DirectBackfill(err) => match err {
                BackfillError::Db(_) | BackfillError::Pool(_) => true,
                BackfillError::Ddl(err) => ddl(err),
                _ => false,
            },
            _ => false,
        }
    }

    /// The underlying `tokio_postgres` error of a database failure, if it has
    /// one (a pool failure has none).
    pub(crate) fn db_error(&self) -> Option<&tokio_postgres::Error> {
        use crate::intake::IntakeError;
        match self {
            CatalogError::Db(err)
            | CatalogError::Ddl(DdlError::Db(err))
            | CatalogError::Backfill(IntakeError::Db(err))
            | CatalogError::Backfill(IntakeError::Staging(crate::staging::StagingError::Db(err)))
            | CatalogError::DirectBackfill(BackfillError::Db(err))
            | CatalogError::DirectBackfill(BackfillError::Ddl(DdlError::Db(err))) => Some(err),
            CatalogError::Backfill(IntakeError::Catalog(inner)) => inner.db_error(),
            _ => None,
        }
    }

    /// [`CatalogError::db_error`] by value, or the error back when it holds none (a refusal, or a pool failure).
    pub(crate) fn into_db_error(self) -> Result<tokio_postgres::Error, CatalogError> {
        use crate::intake::IntakeError;
        match self {
            CatalogError::Db(err)
            | CatalogError::Ddl(DdlError::Db(err))
            | CatalogError::Backfill(IntakeError::Db(err))
            | CatalogError::Backfill(IntakeError::Staging(crate::staging::StagingError::Db(err)))
            | CatalogError::DirectBackfill(BackfillError::Db(err))
            | CatalogError::DirectBackfill(BackfillError::Ddl(DdlError::Db(err))) => Ok(err),
            CatalogError::Backfill(IntakeError::Catalog(inner)) => inner.into_db_error(),
            other => Err(other),
        }
    }

    /// This error's stable, coarse [`ErrorCode`] category (`docs/decisions/0008-public-api-design.md`,
    /// decision 3). A variant that wraps another error reports that error's
    /// category.
    pub fn code(&self) -> ErrorCode {
        match self {
            CatalogError::Parse(err) => err.code(),
            CatalogError::Validate(err) => err.code(),
            CatalogError::Db(err) => error_code::classify_pg_error(err),
            CatalogError::Pool(err) => err.code(),
            // Persisted data corruption — written by something other than
            // this module's own writer.
            CatalogError::UnknownValueType { .. } => ErrorCode::Internal,
            CatalogError::Backfill(err) => err.code(),
            CatalogError::SourceTableNotFound(_) => ErrorCode::NotFound,
            CatalogError::InvalidRegexPattern { .. } => ErrorCode::Validation,
            // A setup the definition can't run under, like
            // `RowSecurityApplies`: the fix is a grant.
            CatalogError::TableNotAccessible { .. } => ErrorCode::Validation,
            CatalogError::SourceKeyChanged { .. } => ErrorCode::Validation,
            CatalogError::KeyRepairBlocked { .. } => ErrorCode::Validation,
            CatalogError::KeyConstraintBlocked { .. } => ErrorCode::Validation,
            CatalogError::KeyColumnTaken { .. } => ErrorCode::Validation,
            CatalogError::VirtualGeneratedColumn { .. } => ErrorCode::Validation,
            CatalogError::SourceIndexMissing { .. } => ErrorCode::Validation,
            CatalogError::ExtremeIndexMissing { .. } => ErrorCode::Validation,
            CatalogError::ExtremeSourceNotReadable { .. } => ErrorCode::Validation,
            CatalogError::LedgerTableMissing { .. } => ErrorCode::Validation,
            CatalogError::TargetTableMissing { .. } => ErrorCode::Validation,
            // A target the definition may not have, like a row-security
            // table: the fix is a different schema in the definition.
            CatalogError::TargetInCatalogSchema { .. } => ErrorCode::Validation,
            // Collides with existing state (another live definition's
            // persisted target), not a structural/semantic rejection of this
            // definition's own text.
            CatalogError::TargetTableSuffixCollision { .. } => ErrorCode::Conflict,
            CatalogError::TargetTableExists { .. } => ErrorCode::Conflict,
            CatalogError::TargetNameHasReaders { .. } => ErrorCode::Conflict,
            CatalogError::TargetNotAdoptable { refusal, .. } => match refusal {
                super::adopt::NotAdoptable::Missing => ErrorCode::NotFound,
                _ => ErrorCode::Validation,
            },
            CatalogError::SourceNotChangeKeyed { .. } => ErrorCode::Validation,
            CatalogError::PartitionedSource(_) => ErrorCode::Validation,
            CatalogError::RowSecurityApplies(_) => ErrorCode::Validation,
            CatalogError::Subscribed(_) => ErrorCode::Validation,
            CatalogError::Ddl(err) => err.code(),
            CatalogError::DirectBackfill(err) => err.code(),
            CatalogError::TransformNotFound { .. } => ErrorCode::NotFound,
            CatalogError::NameCaseMismatch { code, .. } => *code,
            // "The world isn't in the state this operation needs", not a
            // rejection of the request's own shape: the category
            // `ApplyError::TransformNotPaused` reports too.
            CatalogError::TransformNotPaused { .. } => ErrorCode::Conflict,
            CatalogError::DependentsBlockDrop { .. } => ErrorCode::Conflict,
            CatalogError::OutsideDependentsBlock { .. } => ErrorCode::Conflict,
            // Only another version gets past it, like a catalog floor.
            CatalogError::AboveRunningRelease { .. } => ErrorCode::VersionFloor,
            CatalogError::CannotRun { .. } => ErrorCode::VersionFloor,
            // The same category as `TransformNotPaused` above.
            CatalogError::TransformNotLive { .. } => ErrorCode::Conflict,
            CatalogError::AlterFieldNotFound { .. } => ErrorCode::NotFound,
            CatalogError::AlterFieldAlreadyExists { .. } => ErrorCode::Conflict,
            CatalogError::UnsupportedAlter(_) => ErrorCode::Validation,
            // A wait that ran out, not a fault: the call changed nothing.
            CatalogError::ColumnPauseLockTimeout(_) => ErrorCode::Timeout,
        }
    }

    /// This error's stable per-error code, the one its message starts with
    /// ([`ErrorId`]). A variant that wraps another error reports that
    /// error's code.
    pub fn error_id(&self) -> ErrorId {
        match self {
            CatalogError::Parse(err) => err.error_id(),
            CatalogError::Validate(err) => err.error_id(),
            CatalogError::Db(..) => ErrorId(124),
            CatalogError::Pool(err) => err.error_id(),
            CatalogError::UnknownValueType { .. } => ErrorId(125),
            CatalogError::Backfill(err) => err.error_id(),
            CatalogError::SourceTableNotFound(..) => {
                SharedCondition::SourceTableNotFound.error_id()
            }
            CatalogError::InvalidRegexPattern { .. } => ErrorId(127),
            CatalogError::TableNotAccessible { .. } => ErrorId(128),
            CatalogError::KeyRepairBlocked { .. } => ErrorId(129),
            CatalogError::KeyConstraintBlocked { .. } => ErrorId(130),
            CatalogError::KeyColumnTaken { .. } => ErrorId(131),
            CatalogError::SourceKeyChanged { .. } => ErrorId(132),
            CatalogError::VirtualGeneratedColumn { .. } => ErrorId(133),
            CatalogError::SourceIndexMissing { .. } => ErrorId(134),
            CatalogError::ExtremeIndexMissing { .. } => ErrorId(135),
            CatalogError::ExtremeSourceNotReadable { .. } => ErrorId(136),
            CatalogError::LedgerTableMissing { .. } => ErrorId(137),
            CatalogError::TargetTableMissing { .. } => ErrorId(138),
            CatalogError::TargetInCatalogSchema { .. } => ErrorId(139),
            CatalogError::TargetTableSuffixCollision { .. } => ErrorId(140),
            CatalogError::TargetTableExists { .. } => ErrorId(141),
            CatalogError::TargetNameHasReaders { .. } => ErrorId(142),
            CatalogError::TargetNotAdoptable { .. } => ErrorId(143),
            CatalogError::SourceNotChangeKeyed { .. } => ErrorId(144),
            CatalogError::PartitionedSource(..) => ErrorId(145),
            CatalogError::RowSecurityApplies(..) => ErrorId(146),
            CatalogError::Subscribed(..) => ErrorId(147),
            CatalogError::Ddl(err) => err.error_id(),
            CatalogError::DirectBackfill(err) => err.error_id(),
            CatalogError::TransformNotFound { .. } => SharedCondition::TransformNotFound.error_id(),
            CatalogError::NameCaseMismatch { .. } => ErrorId(149),
            CatalogError::TransformNotPaused { .. } => ErrorId(150),
            CatalogError::AboveRunningRelease { .. } => ErrorId(151),
            CatalogError::CannotRun { .. } => ErrorId(152),
            CatalogError::DependentsBlockDrop { .. } => ErrorId(153),
            CatalogError::OutsideDependentsBlock { .. } => ErrorId(242),
            CatalogError::TransformNotLive { .. } => ErrorId(154),
            CatalogError::AlterFieldNotFound { .. } => ErrorId(155),
            CatalogError::AlterFieldAlreadyExists { .. } => ErrorId(156),
            CatalogError::UnsupportedAlter(..) => ErrorId(157),
            CatalogError::ColumnPauseLockTimeout(err) => err.error_id(),
        }
    }
}

impl CatalogError {
    /// Whether this is define's own refusal of the schema as it stands, as
    /// opposed to a refusal only a resume makes ([`CatalogError::SourceKeyChanged`],
    /// [`CatalogError::LedgerTableMissing`],
    /// [`CatalogError::TargetTableMissing`]), where define would
    /// accept the definition and the repair is to drop it and define it again.
    /// A resume's message says which it is: a define refusal's says to fix the
    /// schema and resume. [`CatalogError::TargetInCatalogSchema`] is define's
    /// refusal too, but counts as a resume's own here, because fixing the
    /// schema would mean removing another instance's catalog from the
    /// schema that holds the target, whose uninstall drops the target with
    /// it: its repair is also to drop the definition and define it again,
    /// in an ordinary schema, and its own message says so.
    /// [`CatalogError::OutsideDependentsBlock`] is no define refusal either:
    /// define never sees the user's objects on a target.
    pub(crate) fn is_define_refusal(&self) -> bool {
        !matches!(
            self,
            CatalogError::SourceKeyChanged { .. }
                | CatalogError::KeyRepairBlocked { .. }
                | CatalogError::KeyConstraintBlocked { .. }
                | CatalogError::KeyColumnTaken { .. }
                | CatalogError::Ddl(DdlError::RecordedKeyMissing { .. })
                | CatalogError::Ddl(DdlError::NoPrimaryKeyToRecord { .. })
                | CatalogError::LedgerTableMissing { .. }
                | CatalogError::TargetTableMissing { .. }
                | CatalogError::TargetInCatalogSchema { .. }
                | CatalogError::OutsideDependentsBlock { .. }
        )
    }
}

crate::error_code::coded_display!(CatalogError);

impl crate::error_code::Message for CatalogError {
    fn fmt_message(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CatalogError::Parse(err) => {
                write!(f, "failed to parse transform definition: {}", err.message())
            }
            CatalogError::Validate(err) => {
                write!(f, "definition failed validation: {}", err.message())
            }
            CatalogError::Db(err) => {
                write!(f, "transform catalog database error: ")?;
                crate::error::write_pg_error(f, err)
            }
            // `err` already says what failed (a pool checkout reads
            // "failed to acquire a connection: ...").
            CatalogError::Pool(err) => err.fmt_message(f),
            CatalogError::UnknownValueType { column, text } => write!(
                f,
                "column '{column}' has an unrecognized persisted value type '{text}'"
            ),
            CatalogError::Backfill(err) => {
                write!(
                    f,
                    "failed to backfill the definition's source table: {}",
                    err.message()
                )
            }
            CatalogError::SourceTableNotFound(table) => {
                write!(f, "source table \"{table}\" not found on the search path")
            }
            CatalogError::InvalidRegexPattern {
                field,
                pattern,
                error,
            } => write!(
                f,
                "calculated field '{field}': regexp_count's pattern '{pattern}' is rejected by \
                 Postgres: {error}"
            ),
            CatalogError::TableNotAccessible {
                table,
                role,
                owner,
                lacks_schema_usage,
                lacks_table_privilege,
            } => {
                let schema = schema_of(table).unwrap_or(table);
                write!(
                    f,
                    "table \"{table}\" exists, but role \"{role}\", which Trellis runs as, "
                )?;
                match (lacks_schema_usage, lacks_table_privilege) {
                    (true, true) => write!(
                        f,
                        "lacks USAGE on schema \"{schema}\", and isn't a member of \"{owner}\", \
                         the table's owner, or granted any privilege on the table"
                    )?,
                    (true, false) => write!(f, "lacks USAGE on schema \"{schema}\"")?,
                    _ => write!(
                        f,
                        "isn't a member of \"{owner}\", the table's owner, or granted any \
                         privilege on the table"
                    )?,
                }
                write!(
                    f,
                    ". Trellis needs USAGE on the schema of every source, and must own each \
                     source table or be a member of the role that owns it, with INHERIT: see \
                     \"One Trellis role\" in docs/recommendations.md"
                )
            }
            CatalogError::KeyRepairBlocked {
                table,
                column,
                dependents,
            } => write!(
                f,
                "re-keying {table} to its source's key drops its former key column {column:?}, \
                 which the transform doesn't create, and {} depend on it. Drop them and resume \
                 again, or `DROP TRANSFORM` and define it again",
                dependents.join(", ")
            ),
            CatalogError::KeyConstraintBlocked {
                table,
                constraint,
                dependents,
            } => write!(
                f,
                "re-keying {table} to its source's key replaces its key constraint \
                 {constraint:?}, and {} depend on it. Drop them and resume again, or \
                 `DROP TRANSFORM` and define it again",
                dependents.join(", ")
            ),
            CatalogError::KeyColumnTaken {
                table,
                column,
                source_table,
                field: true,
            } => write!(
                f,
                "re-keying {table} to the key of {source_table} adds its key column {column:?}, \
                 and the transform's field {column:?} has that name. Restore the key and \
                 resume, then give the field another name (`ALTER TRANSFORM`), or \
                 `DROP TRANSFORM` and define it again"
            ),
            CatalogError::KeyColumnTaken {
                table,
                column,
                source_table,
                field: false,
            } => write!(
                f,
                "re-keying {table} to the key of {source_table} adds its key column {column:?}, \
                 and {table} has a column of that name Trellis didn't create. Drop or rename \
                 that column, then resume, or `DROP TRANSFORM` and define it again"
            ),
            CatalogError::SourceKeyChanged {
                source_table,
                target_key,
                source_key,
            } => write!(
                f,
                "the primary key of {source_table} is now ({}), but this definition's target \
                 is keyed by ({}). Restore the key, or `DROP TRANSFORM` and define it again",
                source_key.join(", "),
                target_key.join(", ")
            ),
            CatalogError::VirtualGeneratedColumn {
                table,
                column,
                expression,
            } => write!(
                f,
                "{}. Write the expression in the definition in place of the column, where \
                 Trellis's grammar covers it (in a 1-1 transform, under a field name no source \
                 column has), or make the column STORED",
                virtual_column_text(table, column, expression)
            ),
            CatalogError::SourceIndexMissing { target, missing } => {
                write!(f, "{}", super::source_index::refusal_text(target, missing))
            }
            CatalogError::ExtremeIndexMissing { target, missing } => write!(
                f,
                "{}",
                super::source_index::extreme_refusal_text(target, missing, false)
            ),
            CatalogError::ExtremeSourceNotReadable { table, role } => write!(
                f,
                "role \"{role}\", which Trellis's drains read sources as, lacks SELECT on \
                 \"{table}\": a MIN/MAX re-reads a group's extreme from the source when its \
                 row is deleted. GRANT SELECT ON {table} TO \"{role}\""
            ),
            CatalogError::LedgerTableMissing {
                target,
                ledger_table,
            } => write!(
                f,
                "the ledger table of {target}, {ledger_table}, doesn't exist, but define \
                 creates one for every definition. Trellis doesn't re-create it: `DROP \
                 TRANSFORM` and define it again"
            ),
            CatalogError::TargetTableMissing { target } => write!(
                f,
                "the target table {target} doesn't exist, but define creates it. Trellis \
                 doesn't re-create it: `DROP TRANSFORM` and define it again"
            ),
            CatalogError::TargetInCatalogSchema {
                target,
                schema,
                own,
            } => {
                if *own {
                    write!(
                        f,
                        "target {target} is in schema \"{schema}\", this instance's catalog \
                         schema, which holds Trellis's own tables and no target"
                    )?;
                } else {
                    write!(
                        f,
                        "target {target} is in schema \"{schema}\", which holds another Trellis \
                         instance's catalog (it has a `trellis_instance` table): that \
                         instance's uninstall would drop the target and its ledger"
                    )?;
                }
                write!(
                    f,
                    ". Put the target in an ordinary schema with `TRANSFORM <schema>.<target>` \
                     (or `TRELLIS_TARGET_SCHEMA`, for an unqualified one)"
                )?;
                // Only another instance's catalog can appear under a
                // definition after define (see `is_define_refusal`).
                if !*own {
                    write!(
                        f,
                        "; a transform already defined in \"{schema}\" can't resume there: \
                         `DROP TRANSFORM` it and define it again in an ordinary schema"
                    )?;
                }
                Ok(())
            }
            CatalogError::TargetTableSuffixCollision {
                target,
                requested,
                existing: Some(existing),
            } => write!(
                f,
                "target table \"{target}\" is ambiguous: this definition would persist \
                 \"{requested}\", but \"{existing}\" already exists under the same bare \
                 table name — two definitions cannot share a bare target-table name under \
                 different schemas"
            ),
            CatalogError::TargetTableSuffixCollision {
                target,
                requested,
                existing: None,
            } => write!(
                f,
                "target table \"{target}\" is ambiguous: this definition would persist \
                 \"{requested}\", but another definition was concurrently created under the \
                 same bare table name — two definitions cannot share a bare target-table \
                 name under different schemas"
            ),
            CatalogError::TargetNameHasReaders { target, readers } => write!(
                f,
                "target table \"{target}\" would take the name of a table the {} {} \
                 read{}: {} would go on reading the new target and keep the rows derived \
                 from the table that had the name. DROP TRANSFORM {} first, paused or not, \
                 or give the target another name",
                if readers.len() == 1 {
                    "transform"
                } else {
                    "transforms"
                },
                readers.join(", "),
                if readers.len() == 1 { "s" } else { "" },
                if readers.len() == 1 { "it" } else { "they" },
                if readers.len() == 1 {
                    "it"
                } else {
                    "each of them"
                },
            ),
            CatalogError::TargetTableExists { table } => write!(
                f,
                "target table \"{table}\" already exists; Trellis only writes to target tables \
                 it creates, so choose a different target name or drop or rename the existing \
                 relation"
            ),
            CatalogError::TargetNotAdoptable { table, refusal } => write!(
                f,
                "can't adopt target table \"{table}\" ({}): {refusal}. Trellis adopts only an \
                 empty plain table shaped exactly as define would create it, which the \
                 defining role owns and can write",
                refusal.code()
            ),
            CatalogError::SourceNotChangeKeyed { source_table } => write!(
                f,
                "Trellis can't capture source table \"{source_table}\"'s changes: it must be a \
                 plain table (not partitioned, and not a partition or in an inheritance \
                 hierarchy) with a primary key. If it is another Trellis instance's aggregate \
                 target, define this transform in that instance instead: \
                 an instance propagates writes to its own targets without capturing them"
            ),
            CatalogError::PartitionedSource(refusal) => write!(f, "{refusal}"),
            CatalogError::RowSecurityApplies(rls) => write!(f, "{rls}"),
            CatalogError::Subscribed(sub) => write!(f, "{sub}"),
            // A key a table lost is no failure to create anything.
            CatalogError::Ddl(
                err @ (DdlError::RecordedKeyMissing { .. } | DdlError::NoPrimaryKeyToRecord { .. }),
            ) => err.fmt_message(f),
            CatalogError::Ddl(err) => {
                write!(f, "failed to create target table: {}", err.message())
            }
            CatalogError::DirectBackfill(err) => {
                write!(f, "direct backfill failed: {}", err.message())
            }
            CatalogError::TransformNotFound { transform } => {
                write!(f, "no transform named '{transform}' is registered")
            }
            CatalogError::NameCaseMismatch { error, found, .. } => write!(
                f,
                "{error}; did you mean {found}? An unquoted name folds to lower case, so a \
                 name with upper-case letters is written quoted, as {found}"
            ),
            CatalogError::TransformNotPaused { transform, status } => write!(
                f,
                "'{transform}' is {}, not paused; a definition must be paused before it can \
                 be dropped, so the apply path is quiesced before its target goes away",
                status.as_str()
            ),
            CatalogError::AboveRunningRelease {
                transform,
                floor,
                running,
            } => write!(
                f,
                "cannot drop '{transform}': its floor is {floor}, the oldest Trellis release \
                 that can run it, and this binary runs release {running}; only a release at \
                 or above the floor knows everything the definition owns, so roll forward to \
                 Trellis {floor} or later and drop it there"
            ),
            CatalogError::CannotRun { action, reason } => {
                write!(f, "cannot {action}: {reason}")
            }
            CatalogError::DependentsBlockDrop {
                subject,
                dependents,
                column_detail,
            } => {
                write!(
                    f,
                    "cannot drop '{subject}': {} still derive{} from it — retire {} first \
                     (Trellis refuses rather than cascading)",
                    dependents.join(", "),
                    if dependents.len() == 1 { "s" } else { "" },
                    if dependents.len() == 1 { "it" } else { "them" },
                )?;
                if !column_detail.is_empty() {
                    write!(f, " ({})", column_detail.join("; "))?;
                }
                Ok(())
            }
            CatalogError::OutsideDependentsBlock {
                subject,
                dependents,
            } => write!(
                f,
                "objects outside Trellis depend on '{subject}': {} (Trellis refuses rather \
                 than cascading)",
                dependents.join("; ")
            ),
            CatalogError::TransformNotLive { transform, status } => write!(
                f,
                "'{transform}' is {}: ALTER TRANSFORM edits only a live definition, and \
                 another transform can't read one whose build is running or that is paused \
                 or quarantined",
                status.as_str()
            ),
            CatalogError::AlterFieldNotFound {
                transform,
                field,
                declared,
            } => write!(
                f,
                "transform '{transform}' declares no field '{field}' to ALTER; it declares: {}",
                if declared.is_empty() {
                    "(none)".to_string()
                } else {
                    declared.join(", ")
                }
            ),
            CatalogError::AlterFieldAlreadyExists { transform, field } => write!(
                f,
                "transform '{transform}' already has a field '{field}' with a different \
                 formula; use ALTER '{field}' AS <expr> to change it, not ADD"
            ),
            CatalogError::UnsupportedAlter(detail) => {
                write!(f, "unsupported ALTER TRANSFORM: {detail}")
            }
            CatalogError::ColumnPauseLockTimeout(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for CatalogError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CatalogError::Parse(err) => Some(err),
            CatalogError::Validate(err) => Some(err),
            CatalogError::Db(err) => Some(err),
            CatalogError::Pool(err) => Some(err),
            CatalogError::UnknownValueType { .. } => None,
            CatalogError::Backfill(err) => Some(err),
            CatalogError::SourceTableNotFound(_) => None,
            CatalogError::InvalidRegexPattern { .. } => None,
            CatalogError::TableNotAccessible { .. } => None,
            CatalogError::SourceKeyChanged { .. } => None,
            CatalogError::KeyRepairBlocked { .. } => None,
            CatalogError::KeyConstraintBlocked { .. } => None,
            CatalogError::KeyColumnTaken { .. } => None,
            CatalogError::VirtualGeneratedColumn { .. } => None,
            CatalogError::SourceIndexMissing { .. } => None,
            CatalogError::ExtremeIndexMissing { .. } => None,
            CatalogError::ExtremeSourceNotReadable { .. } => None,
            CatalogError::LedgerTableMissing { .. } => None,
            CatalogError::TargetTableMissing { .. } => None,
            CatalogError::TargetInCatalogSchema { .. } => None,
            CatalogError::TargetTableSuffixCollision { .. } => None,
            CatalogError::TargetTableExists { .. } => None,
            CatalogError::TargetNameHasReaders { .. } => None,
            CatalogError::TargetNotAdoptable { .. } => None,
            CatalogError::SourceNotChangeKeyed { .. } => None,
            CatalogError::PartitionedSource(_) => None,
            CatalogError::RowSecurityApplies(_) => None,
            CatalogError::Subscribed(_) => None,
            CatalogError::Ddl(err) => Some(err),
            CatalogError::DirectBackfill(err) => Some(err),
            CatalogError::TransformNotFound { .. } => None,
            CatalogError::NameCaseMismatch { .. } => None,
            CatalogError::TransformNotPaused { .. } => None,
            CatalogError::AboveRunningRelease { .. } => None,
            CatalogError::CannotRun { .. } => None,
            CatalogError::DependentsBlockDrop { .. } => None,
            CatalogError::OutsideDependentsBlock { .. } => None,
            CatalogError::TransformNotLive { .. } => None,
            CatalogError::AlterFieldNotFound { .. } => None,
            CatalogError::AlterFieldAlreadyExists { .. } => None,
            CatalogError::UnsupportedAlter(_) => None,
            CatalogError::ColumnPauseLockTimeout(err) => Some(err),
        }
    }
}

impl From<ParseError> for CatalogError {
    fn from(err: ParseError) -> Self {
        CatalogError::Parse(err)
    }
}

impl From<ValidationError> for CatalogError {
    fn from(err: ValidationError) -> Self {
        CatalogError::Validate(err)
    }
}

impl From<crate::locks::ColumnPauseLockError> for CatalogError {
    fn from(err: crate::locks::ColumnPauseLockError) -> Self {
        match err {
            crate::locks::ColumnPauseLockError::Timeout(err) => {
                CatalogError::ColumnPauseLockTimeout(err)
            }
            crate::locks::ColumnPauseLockError::Db(err) => CatalogError::Db(err),
        }
    }
}

impl CatalogError {
    /// Lifts a dependency failure (`2BP01`, or `23503` on a delete a foreign
    /// key refuses) of Trellis's own DDL on `subject` into
    /// [`CatalogError::OutsideDependentsBlock`], naming the dependents from
    /// Postgres's DETAIL. Any other error stays a database error.
    pub(crate) fn from_dependency_failure(err: tokio_postgres::Error, subject: &str) -> Self {
        Self::lift_dependency_failure(err, subject, false)
    }

    /// [`CatalogError::from_dependency_failure`] for a `TRUNCATE` of
    /// `subject`, which a foreign key into it refuses with `0A000`, naming
    /// the referencing table in its DETAIL. Only a `TRUNCATE` site lifts
    /// `0A000`: elsewhere it means an unsupported statement, not dependents.
    pub(crate) fn from_truncate_failure(err: tokio_postgres::Error, subject: &str) -> Self {
        Self::lift_dependency_failure(err, subject, true)
    }

    fn lift_dependency_failure(err: tokio_postgres::Error, subject: &str, truncate: bool) -> Self {
        use tokio_postgres::error::SqlState;
        let lines: Option<Vec<String>> = err.as_db_error().and_then(|db| {
            // A dependency failure's DETAIL lists the dependents; a foreign
            // key's refusal of a delete or a truncate names it in its
            // message, and its DETAIL names the referenced row or table.
            let head = if db.code() == &SqlState::FOREIGN_KEY_VIOLATION
                || (truncate && db.code() == &SqlState::FEATURE_NOT_SUPPORTED)
            {
                Some(db.message())
            } else if db.code() == &SqlState::DEPENDENT_OBJECTS_STILL_EXIST {
                None
            } else {
                return None;
            };
            Some(
                head.into_iter()
                    .chain(db.detail().unwrap_or_default().lines())
                    .map(str::trim)
                    .filter(|line| !line.is_empty())
                    .map(str::to_string)
                    .collect(),
            )
        });
        match lines.filter(|lines| !lines.is_empty()) {
            Some(dependents) => CatalogError::OutsideDependentsBlock {
                subject: subject.to_string(),
                dependents,
            },
            None => CatalogError::Db(err),
        }
    }
}

impl From<tokio_postgres::Error> for CatalogError {
    fn from(err: tokio_postgres::Error) -> Self {
        CatalogError::Db(err)
    }
}

impl From<crate::error::Error> for CatalogError {
    fn from(err: crate::error::Error) -> Self {
        CatalogError::Pool(err)
    }
}

impl From<crate::intake::IntakeError> for CatalogError {
    fn from(err: crate::intake::IntakeError) -> Self {
        CatalogError::Backfill(err)
    }
}

/// Test fixture: registers a definition exactly as [`install_definition`]
/// registers every one (`waiting_to_backfill`, no source read), then stands
/// in for its build in-call: it enumerates the source into the ring as
/// image-less `Recompute` rows and flips the definition `live` in one
/// transaction. `source_columns` maps the source table's known columns to
/// their [`ValueType`] (see [`super::validate::validate`]).
///
/// No production path calls this: registration never reads the source. It
/// waits for no writer, so the caller must be the only writer of the source.
/// The target table must already exist: this entry point runs no
/// target-table DDL, and takes its target schema from
/// [`crate::pool::Pool::target_schema`].
#[cfg(any(test, feature = "internals"))]
pub async fn create_definition(
    pool: &Pool,
    source_text: &str,
    source_columns: &HashMap<String, ValueType>,
) -> Result<Definition, CatalogError> {
    refuse_join_fixture(source_text);
    let mut definition = create_definition_inner(
        pool,
        source_text,
        source_columns,
        StoredStatus::WaitingToBackfill,
        pool.target_schema(),
        None,
        None,
    )
    .await?;
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    crate::intake::harness::enumerate_and_append(&txn, &definition.source_table).await?;
    txn.execute(
        "update transform_definitions set status = $1 where id = $2",
        &[&TransformStatus::Live.as_str(), &definition.id],
    )
    .await?;
    txn.commit().await?;
    definition.status = StoredStatus::Live;
    Ok(definition)
}

/// Test fixture: like [`create_definition`], but reads nothing. The
/// definition and its version bump are persisted `live` with no backfill of
/// any kind, for a test or benchmark that builds the target itself or
/// needs none. No production path calls this: every real definition is
/// built by a Re-derive build (ADR-0002).
#[cfg(any(test, feature = "test-util"))]
pub async fn create_definition_without_backfill(
    pool: &Pool,
    source_text: &str,
    source_columns: &HashMap<String, ValueType>,
) -> Result<Definition, CatalogError> {
    refuse_join_fixture(source_text);
    create_definition_inner(
        pool,
        source_text,
        source_columns,
        StoredStatus::Live,
        pool.target_schema(),
        None,
        None,
    )
    .await
}

/// The test fixtures above flip what they register `live` without a build,
/// and a `JOIN` reaches `live` only through its build, so they refuse
/// one. Text that doesn't parse is left to the fixture's own error.
#[cfg(any(test, feature = "test-util"))]
fn refuse_join_fixture(source_text: &str) {
    if let Ok(def) = parse(source_text) {
        assert!(
            !matches!(def.key_space, KeySpace::Join(_) | KeySpace::JoinOneToOne(_)),
            "a JOIN definition can't be registered `live`: only its build makes one live"
        );
    }
}

/// The front door real callers use to stand up a new definition:
/// validates it, creates the target table, and records the definition.
///
/// **The target table is created in the same transaction that records the
/// definition,** so a registration that fails anywhere leaves
/// neither a catalog row nor a table behind and can simply be retried. A
/// relation that already exists under the target's qualified name, of any
/// kind, is refused with [`CatalogError::TargetTableExists`] and left
/// untouched, since `DROP` would later drop it (ADR-0014). The one exception
/// is a definition that asks for it with `ADOPT EXISTING TABLE`: an empty
/// table shaped exactly as define would create it is adopted, and anything
/// else refused with [`CatalogError::TargetNotAdoptable`]
/// ([`super::adopt`]). No build path creates the target itself.
///
/// **Registration reads no source rows (ADR-0002).** Every
/// definition is persisted [`TransformStatus::WaitingToBackfill`] and this
/// returns, so its latency doesn't depend on the size of any table the
/// definition reads. Its build runs in the background: the staging worker's
/// reconcile pass starts a Re-derive build once the source's capture is
/// installed or widened (see [`crate::capture::reconcile`] and
/// `staging::build::start_ready_builds`), and drain threads execute it. A
/// caller polls [`crate::Trellis::status`] until it reads `live`.
///
/// **Why nothing is folded into a target still being built.**
/// [`dependents_of`]/[`transforms_for_source`] filter to applying
/// definitions ([`StoredStatus::is_applying`]), so no build path can have
/// a live CDC delta folded into it before its build has started. From the
/// start the definition applies, and the build's chunks and the pages agree
/// through the ledger entry's `basis`: a delta for a commit a chunk's
/// snapshot already saw is skipped rather than counted a second time (I2).
pub async fn install_definition(
    pool: &Pool,
    source_text: &str,
    source_columns: &HashMap<String, ValueType>,
    target_schema: &str,
) -> Result<Definition, CatalogError> {
    install_definition_restoring(pool, source_text, source_columns, target_schema, None).await
}

/// How a define restores a definition a schema dump queued
/// (`crate::dump::restore_queued`), against a plain define:
///
/// * its text is read at the grammar version the dump recorded and stored at
///   that version, as written: never rewritten into the current grammar
///   (ADR-0018);
/// * the target the dump created is adopted, as `ADOPT EXISTING TABLE`
///   would, without the clause being in the text ([`super::adopt`]);
/// * a source that is another definition's unbuilt target is accepted, as
///   the restore defines every definition unbuilt, in an order that defines
///   each upstream first;
/// * the queue row is deleted in the define's own transaction, so a restore
///   that stops part way goes on from the first row it didn't restore.
pub(crate) struct Restoring<'a> {
    /// The grammar version the dump recorded for the text.
    pub(crate) grammar_version: i32,
    /// The quoted, qualified restore queue table.
    pub(crate) queue: &'a str,
    /// The queue row's `ordinal`.
    pub(crate) ordinal: i32,
}

/// The definition `source_text` reads as: under the current grammar for a
/// define, under the recorded one, and adopting its target, for a restore.
fn parse_for_define(
    source_text: &str,
    restoring: Option<&Restoring<'_>>,
) -> Result<TransformDef, ParseError> {
    let Some(restoring) = restoring else {
        return parse(source_text);
    };
    let mut def = grammar::load_in(
        source_text,
        restoring.grammar_version,
        grammar::OLDEST_SUPPORTED_GRAMMAR_VERSION,
        grammar::CURRENT_GRAMMAR_VERSION,
    )?;
    def.adopt_target = true;
    Ok(def)
}

/// A queued definition this release can't run, as the dump recorded it
/// (`crate::dump::restore_queued`).
pub(crate) struct Unparsed<'a> {
    pub(crate) source_table: &'a str,
    pub(crate) target_table: &'a str,
    /// Its joined tables, by position: empty for a definition that isn't a
    /// `JOIN`.
    pub(crate) joined: Vec<&'a str>,
    pub(crate) definition_text: &'a str,
    pub(crate) grammar_version: i32,
    pub(crate) floor_version: &'a str,
}

/// Why the restore stores a queued definition paused without parsing it
/// ([`store_unrunnable`]), with the pause's reason.
pub(crate) enum Held {
    /// This release can't run it: an [`super::floor::Unrunnable::reason`],
    /// recorded as the attach records one ([`super::lifecycle::pause_for_unrunnable`]).
    Unrunnable(String),
    /// This release refuses its text, or it reads a definition the restore
    /// stored paused.
    Other(String),
}

impl Held {
    /// The pause's reason.
    pub(crate) fn reason(&self) -> &str {
        match self {
            Held::Unrunnable(reason) | Held::Other(reason) => reason,
        }
    }
}

/// Stores `unparsed`, a queued definition this release can't run, paused
/// for `held` and without parsing it (ADR-0024 rule 3, ADR-0018), and
/// deletes its queue row, in one transaction. It gets its catalog row at the
/// grammar version and floor the dump recorded, its source fences and its
/// edges in the schema graph, which its recorded identities decide, and
/// nothing a parse would decide: no target table check, hidden tables or
/// ledger. A release that meets its floor rebuilds it on `RESUME`, but for
/// a 1-1 definition, whose `RESUME` refuses without its ledger
/// ([`CatalogError::LedgerTableMissing`]): it is dropped and defined again.
pub(crate) async fn store_unrunnable(
    pool: &Pool,
    unparsed: &Unparsed<'_>,
    held: &Held,
    restoring: &Restoring<'_>,
) -> Result<(), CatalogError> {
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    let fenced: Vec<&str> = std::iter::once(unparsed.source_table)
        .chain(unparsed.joined.iter().copied())
        .collect();
    let version = crate::staging::build::bump_version_fences(&*txn, &fenced)
        .await?
        .get(unparsed.source_table)
        .copied()
        .unwrap_or(1);
    let source_node = resolve_node_in_txn(&txn, unparsed.source_table, NodeKind::Source).await?;
    let target_node = resolve_node_in_txn(&txn, unparsed.target_table, NodeKind::Target).await?;
    persist_edge_in_txn(&txn, source_node.id, target_node.id, EdgeKind::Source).await?;
    for joined in &unparsed.joined {
        let joined_node = resolve_node_in_txn(&txn, joined, NodeKind::Source).await?;
        persist_edge_in_txn(&txn, joined_node.id, target_node.id, EdgeKind::Join).await?;
    }
    let id: i64 = txn
        .query_one(
            "insert into transform_definitions \
                (target_table, source_table, source_version, definition_text, status, \
                 grammar_version, join_table, join_columns, floor_version) \
             values ($1, $2, $3, $4, $5, $6, $7::text, \
                     case when $7::text is null then null else '{}'::jsonb end, $8) \
             returning id",
            &[
                &unparsed.target_table,
                &unparsed.source_table,
                &version,
                &unparsed.definition_text,
                &StoredStatus::WaitingToBackfill.as_str(),
                &unparsed.grammar_version,
                &unparsed.joined.first().copied(),
                &unparsed.floor_version,
            ],
        )
        .await?
        .get(0);
    // Its later joined tables, with no column types, as position 1 has none.
    let further: Vec<(&str, HashMap<String, ValueType>)> = unparsed
        .joined
        .iter()
        .skip(1)
        .map(|table| (*table, HashMap::new()))
        .collect();
    insert_further_joined(&*txn, id, &further).await?;
    match held {
        Held::Unrunnable(reason) => {
            super::lifecycle::pause_for_unrunnable(&txn, id, unparsed.source_table, reason).await?
        }
        Held::Other(reason) => {
            let reason = PauseReason::capture(unparsed.source_table, reason);
            super::lifecycle::pause(&txn, id, &reason).await?
        }
    };
    txn.execute(
        &format!("delete from {} where ordinal = $1", restoring.queue),
        &[&restoring.ordinal],
    )
    .await?;
    txn.commit().await?;
    Ok(())
}

/// [`install_definition`], restoring a queued definition when `restoring`
/// is given ([`Restoring`]).
pub(crate) async fn install_definition_restoring(
    pool: &Pool,
    source_text: &str,
    source_columns: &HashMap<String, ValueType>,
    target_schema: &str,
    restoring: Option<&Restoring<'_>>,
) -> Result<Definition, CatalogError> {
    let def: TransformDef = parse_for_define(source_text, restoring)?;

    // ADR-0011: an explicit schema is trusted, not resolved. Checked here,
    // before any DDL, so a bogus spelling fails fast with a
    // `ValidationError` rather than as a DDL failure, or as the key read
    // below reporting the missing table as one with no primary key.
    // `create_definition_inner` repeats the check inside its transaction;
    // that repeat is the authoritative one, and the only one the
    // test-fixture entry points run.
    if let Some(schema) = &def.explicit_source_schema {
        confirm_qualified_source(&**pool.get().await?, schema, &def.source).await?;
    }

    // Validate before any DDL is generated or executed, for every key-space.
    // DDL generation type-infers each target column from the expressions
    // the validator checks, so an invalid definition reaching DDL first
    // surfaces whatever error inference happens to hit, masking the real
    // one. This pass renders that DDL outside the transaction, so it can't
    // fold into `create_definition_inner`: its refusals come in their own
    // order (an unkeyed source before a table cycle), which that
    // transaction's authoritative repeats keep.
    //
    // A 1-1 field named after a source primary key column is refused ahead
    // of `validate`, so it gets that error rather than
    // `CalculatedFieldShadowsSourceColumn`'s "make it a bare passthrough".
    // The helper's own gate is checked first, so a definition with no field
    // named like a source column doesn't resolve its source here at all.
    if let KeySpace::OneToOne = def.key_space
        && def
            .fields
            .iter()
            .any(|f| source_columns.contains_key(&f.name))
    {
        let qualified_source = resolve_source_to_define(pool, &def).await?;
        let client = pool.get().await?;
        reject_fields_named_after_primary_key(
            &**client,
            &qualified_source,
            def.source_key.as_deref(),
            &def.fields,
            source_columns,
        )
        .await?;
    }
    let join_sides = validate_for_define(pool, &def, source_columns).await?;

    // An explicit `TRANSFORM <schema>.<target>` overrides `target_schema`
    // for the rest of this call: the DDL below and
    // `create_definition_inner`'s persistence both take this binding, so
    // the table created and the identity persisted can't name different
    // schemas.
    //
    // No existence check on the target here: `create_definition_inner`
    // refuses one that already exists inside the transaction that creates
    // it.
    let target_schema = effective_target_schema(&def, target_schema);

    // ADR-0011: resolved once, here, for the DDL below. See
    // [`resolve_source_for_install`] for why this pass resolves its own
    // rather than waiting for `create_definition_inner`'s authoritative one.
    let qualified_source = resolve_source_to_define(pool, &def).await?;
    // Fail fast, before any DDL, on a source that is another
    // definition's target mid-build (see `reject_upstream_mid_build`).
    reject_upstream_mid_build(&**pool.get().await?, &[&qualified_source], false).await?;

    // `reject_unkeyed_source` fails fast in both arms, before the
    // target's DDL is rendered. `create_definition_inner` repeats it as the
    // authoritative check.
    //
    // Only *rendered* here: rendering reads source column types through
    // `pool`, but the statement runs inside `create_definition_inner`'s
    // transaction, so the table commits or rolls back with the catalog row.
    // ADR-0014: what define creates for the target, and all an adopting
    // define (`ADOPT EXISTING TABLE`) lets the table it adopts be
    // (`super::adopt`).
    let qualified_target_ident = ddl::qualified_target_table(target_schema, &def);
    let mut ledger_ddl = None;
    let target_ddl = match &def.key_space {
        KeySpace::Join(_) => {
            // Each side is held to the source rules (a primary key,
            // another definition's target, or a partitioned root whose
            // partial key holds its partition key). The target holds only
            // the declared columns; its hidden tables are created with the
            // definition row, named by its id.
            let sides = join_sides
                .as_ref()
                .expect("resolved by validate_for_define");
            for joined in sides.joined_tables() {
                reject_upstream_mid_build(&**pool.get().await?, &[joined], false).await?;
            }
            for side in sides.tables() {
                reject_unkeyed_source(&**pool.get().await?, side, &def).await?;
            }
            super::join::target_ddl(
                &def,
                &qualified_target_ident,
                &sides.from_columns,
                &sides.first_joined().columns,
            )?
        }
        KeySpace::JoinOneToOne(_) => {
            // The target is keyed by `a`'s primary key, as a 1-1 target is;
            // `b` is held to the source rules too. Hidden tables are created
            // with the definition row, as an aggregate JOIN's are.
            let sides = join_sides
                .as_ref()
                .expect("resolved by validate_for_define");
            for joined in sides.joined_tables() {
                reject_upstream_mid_build(&**pool.get().await?, &[joined], false).await?;
            }
            for side in sides.tables() {
                reject_unkeyed_source(&**pool.get().await?, side, &def).await?;
            }
            let pk = super::source_key::admitted_key(
                &**pool.get().await?,
                &sides.from,
                super::source_key::declared_on(&def, Some(super::join::Side::From)),
            )
            .await
            .map_err(CatalogError::Ddl)?
            .0;
            let pk_names: Vec<&str> = pk.iter().map(|c| c.name.as_str()).collect();
            reject_primary_key_named_fields(&def.fields, &pk_names)?;
            check_one_to_one_target_width(pk.len(), def.fields.len())?;
            super::join_one_to_one::target_ddl(
                &def,
                &qualified_target_ident,
                &pk,
                &sides.from_columns,
                &sides.joined_column_maps(),
            )?
        }
        KeySpace::OneToOne => {
            // The 1-1 target's primary key mirrors the source's in full, at
            // whatever arity the source declares it.
            let pk = super::source_key::admitted_key(
                &**pool.get().await?,
                &qualified_source,
                def.source_key.as_deref(),
            )
            .await
            .map_err(CatalogError::Ddl)?
            .0;
            reject_unkeyed_source(&**pool.get().await?, &qualified_source, &def).await?;
            check_one_to_one_target_width(pk.len(), def.fields.len())?;
            ledger_ddl = Some(ddl::one_to_one_ledger_ddl(target_schema, &def));
            ddl::target_table_ddl(
                pool,
                &def,
                target_schema,
                &pk,
                source_columns,
                &qualified_source,
            )
            .await
            .map_err(CatalogError::Ddl)?
        }
        KeySpace::Aggregate { .. } => {
            // Live apply reads the source's primary key through
            // `ddl::source_primary_key` for an aggregate too, and a key type
            // it refuses halts its readers there. Refuse it here instead,
            // before any DDL, exactly as the 1-1 arm above does.
            super::source_key::admitted_key(
                &**pool.get().await?,
                &qualified_source,
                def.source_key.as_deref(),
            )
            .await
            .map_err(CatalogError::Ddl)?;
            reject_unkeyed_source(&**pool.get().await?, &qualified_source, &def).await?;
            // An aggregate outside the admitted set is
            // refused by family, before the DDL (which only renders what the
            // group basis keeps).
            check_aggregate_admitted(&**pool.get().await?, &def, &qualified_source).await?;
            ddl::aggregate_target_table_ddl(&def, target_schema, source_columns)
                .map_err(CatalogError::Ddl)?
        }
    };
    let target_ddl = TargetTableDdl::new(&qualified_target_ident, &target_ddl, ledger_ddl);

    // ADR-0002: registration reads no source rows. The
    // definition waits for the staging worker's pass, which starts its build.
    //
    // `target_schema` is the value the DDL above was rendered under, not
    // re-derived from `pool`: the persisted qualification must never drift
    // from what the DDL builds.
    create_definition_inner(
        pool,
        source_text,
        source_columns,
        StoredStatus::WaitingToBackfill,
        target_schema,
        Some(&target_ddl),
        restoring,
    )
    .await
}

/// Every applying definition (stored `live`, whatever it reports) that
/// reads `table` ([`tables_read_by`]), in id order: the readers a rewrite of `table`
/// outside the target-mutation seam has to rebuild
/// (`intake::catch_up::park_target_catchup_if_read`).
pub(crate) async fn applying_readers(
    client: &impl GenericClient,
    table: &str,
) -> Result<Vec<i64>, CatalogError> {
    let rows = client
        .query(
            &format!(
                "select d.id, d.source_table, {} \
                 from transform_definitions d where d.status = any($1) order by d.id",
                joined_tables_array_sql("d")
            ),
            &[&StoredStatus::applying()],
        )
        .await?;
    let mut readers = Vec::new();
    for row in rows {
        if tables_read_by(row.get(1), row.get(2))
            .iter()
            .any(|t| t == table)
        {
            readers.push(row.get::<_, i64>(0));
        }
    }
    Ok(readers)
}

/// Whether any definition that isn't frozen reads `table`
/// ([`tables_read_by`]):
/// every status in [`StoredStatus::dispatchable`], so one still waiting
/// for its build, or under any build, counts as well as one that applies.
///
/// The drain asks this only when `table`'s primary key can't be used
/// (`staging::apply::compute`), to tell a table whose rows no
/// reader needs, which it skips, from one a reader still needs, which halts
/// the page and pauses its readers (`staging::halt`). A definition
/// waiting for its build, or under a chunked or direct one, doesn't apply
/// the rows yet, but its build will read them. Only a frozen definition
/// gives them up, and its resume rebuilds it
/// (`staging::quarantine::resume_transform`).
pub(crate) async fn has_unfrozen_reader(
    client: &impl GenericClient,
    table: &str,
) -> Result<bool, CatalogError> {
    let rows = client
        .query(
            &format!(
                "select d.source_table, {} \
                 from transform_definitions d where d.status = any($1) order by d.id",
                joined_tables_array_sql("d")
            ),
            &[&StoredStatus::dispatchable()],
        )
        .await?;
    for row in rows {
        if tables_read_by(row.get(0), row.get(1))
            .iter()
            .any(|t| t == table)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Every table a definition reads, fully qualified, sorted and
/// deduplicated: its source (`qualified_source`, the persisted
/// `transform_definitions.source_table`) and a `JOIN`'s joined table
/// (`joined`, the persisted `join_table`).
fn tables_read_by(qualified_source: String, joined: Vec<String>) -> Vec<String> {
    let mut tables = vec![qualified_source];
    tables.extend(joined);
    tables.sort_unstable();
    tables.dedup();
    tables
}

/// Every definition's status as an operator reads it (`Trellis::status`,
/// `Trellis::definitions`), by id (ADR-0002's "What `live`
/// promises"): its persisted status, except that a `live` definition reading
/// an upstream that isn't `live` reports [`TransformStatus::CatchingUp`].
///
/// An upstream is the definition whose target is a table this one reads
/// ([`tables_read_by`]'s set). While that upstream is paused,
/// quarantined, rebuilding or catching up, its target doesn't reflect its
/// own source, so neither does anything derived from it, and a watermark
/// token wouldn't wait for what's missing. The rule is transitive: an
/// upstream that only *reports* `catching_up` because of its own upstream
/// counts as not `live` too.
///
/// Derived when read, not stored. A stored transition would have to follow
/// every status change of every upstream (pause, resume, quarantine, drop,
/// each build's completion) down the chain, under locks. The derivation
/// needs one read of the definitions, and changes nothing else: the
/// definition keeps applying, as `catching_up` always does.
pub(crate) async fn reported_statuses(
    client: &impl GenericClient,
    floors: &Floors,
) -> Result<HashMap<i64, TransformStatus>, CatalogError> {
    Ok(reported_statuses_with_causes(client, floors).await?.0)
}

/// [`reported_statuses`] plus, per definition, the paused upstream columns
/// that make it report `catching_up`, each `target.column`, sorted:
/// the columns it reads directly and those its upstream readers do. The map
/// holds only definitions with a cause.
///
/// A column of a 1-1 target is paused when it has a `column_status` row
/// (its fuse tripped, or `PAUSE TRANSFORM t.col`). Its 1-1 readers' fields
/// are paused with it by the cascade, but any other reader (an aggregate, a
/// `JOIN`, a `WHERE` of any kind of transform) keeps applying over the
/// column's frozen values and stays `live`,
/// exact against the upstream target and stale against the source. A `live`
/// definition reading such a column therefore reports `catching_up` too,
/// until the column's resume writes through to it. Nothing is paused or
/// rebuilt. A reader whose reading field the cascade paused already shows
/// that pause, so it isn't a cause here: the column the cascade paused is.
///
/// `floors` decides which readers are read: one this release can't run is
/// paused, never parsed, and causes nothing (ADR-0024 rule 3).
pub(crate) async fn reported_statuses_with_causes(
    client: &impl GenericClient,
    floors: &Floors,
) -> Result<(HashMap<i64, TransformStatus>, HashMap<i64, Vec<String>>), CatalogError> {
    let mut nodes = status_nodes(client).await?;
    add_paused_column_causes(client, floors, &mut nodes).await?;
    Ok(derive_reported(&nodes))
}

/// [`reported_statuses`] with paused upstream columns left out: `catching_up`
/// only for a definition with an upstream that isn't stored `live`, down the
/// chain. What a resume waits on: an upstream that is rebuilding or
/// paused can still rewrite its target, but one that only reads a paused
/// column applies as usual, so a reader rebuilt over it is exactly as current
/// as a `live` reader of it, and a column paused for good mustn't
/// hold the resume.
pub(crate) async fn reported_statuses_ignoring_column_pauses(
    client: &impl GenericClient,
) -> Result<HashMap<i64, TransformStatus>, CatalogError> {
    Ok(derive_reported(&status_nodes(client).await?).0)
}

/// Every definition as [`derive_reported`] sees it, without paused columns.
async fn status_nodes(client: &impl GenericClient) -> Result<Vec<StatusNode>, CatalogError> {
    let rows = client
        .query(
            &format!(
                "select d.id, d.target_table, d.source_table, d.status, {} \
                 from transform_definitions d order by d.id",
                joined_tables_array_sql("d")
            ),
            &[],
        )
        .await?;
    let mut nodes = Vec::with_capacity(rows.len());
    for row in rows {
        let status_text: String = row.get(3);
        // A status a newer release wrote: every dispatch gate is an allowlist
        // of the statuses this release knows, so it doesn't maintain the
        // definition, and it and its readers are derived as a frozen one's:
        // `definitions()` lists it `paused`, which is what this release does
        // with it, and attaching records that pause with the value's reason
        // (`super::floor::unknown_value_sql`). `status()` of it refuses
        // instead (`StoredStatus::from_row`).
        let status = StoredStatus::from_persisted(&status_text).unwrap_or(StoredStatus::Paused);
        let source: String = row.get(2);
        // Only a `live` definition's reported status can differ from its
        // persisted one, so only its reads are needed.
        let mut reads = Vec::new();
        if status == StoredStatus::Live {
            reads = tables_read_by(source, row.get(4));
        }
        nodes.push(StatusNode {
            id: row.get(0),
            target: row.get(1),
            status,
            reads,
            paused_columns: Vec::new(),
        });
    }
    Ok(nodes)
}

/// Records on each `live` node the paused upstream columns it reads
/// ([`reported_statuses_with_causes`]), each once.
async fn add_paused_column_causes(
    client: &impl GenericClient,
    floors: &Floors,
    nodes: &mut [StatusNode],
) -> Result<(), CatalogError> {
    let paused: Vec<(String, String)> = client
        .query(
            "select transform_table, column_name from column_status \
             order by transform_table, column_name",
            &[],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    if !paused.is_empty() {
        let paused_set: HashSet<&(String, String)> = paused.iter().collect();
        let by_bare: HashMap<String, usize> = nodes
            .iter()
            .enumerate()
            .map(|(i, n)| {
                (
                    n.target
                        .split_once('.')
                        .map_or(n.target.clone(), |(_, t)| t.to_string()),
                    i,
                )
            })
            .collect();
        for (table, column) in &paused {
            for dep in column_dependents_any_keyspace(client, floors, table, column).await? {
                if paused_set.contains(&dep) {
                    continue;
                }
                let cause = format!("{table}.{column}");
                // A reader with several fields (or a `GROUP BY` key) reading
                // the column is listed once per field.
                if let Some(&i) = by_bare.get(&dep.0)
                    && nodes[i].status == StoredStatus::Live
                    && !nodes[i].paused_columns.contains(&cause)
                {
                    nodes[i].paused_columns.push(cause);
                }
            }
        }
    }
    Ok(())
}

/// One definition as [`derive_reported_statuses`] sees it.
struct StatusNode {
    id: i64,
    /// Its qualified target table.
    target: String,
    /// Its persisted status.
    status: StoredStatus,
    /// Every table it reads, qualified (needed only when `status` is `live`).
    reads: Vec<String>,
    /// The paused columns (`target.column`) of upstream 1-1 targets it
    /// reads, only for a `live` definition.
    paused_columns: Vec<String>,
}

/// [`reported_statuses`]' rule over the loaded catalog: starting from every
/// persisted status, moves a `live` definition to `catching_up` while any
/// table it reads is the target of a definition not reported `live`, until
/// nothing moves. Each round only ever moves `live` to `catching_up`, so it
/// ends within one round per definition, and a cycle (which the catalog
/// can't hold anyway) can't make it loop.
#[cfg(test)]
fn derive_reported_statuses(nodes: &[StatusNode]) -> HashMap<i64, TransformStatus> {
    derive_reported(nodes).0
}

/// [`derive_reported_statuses`], and the paused upstream columns behind each
/// `catching_up` it reports: a `live` definition reading a paused
/// column of an upstream target reports `catching_up`, and so does its
/// reader in turn. A definition's causes are its own paused columns and
/// those of every upstream that isn't reported `live`.
fn derive_reported(
    nodes: &[StatusNode],
) -> (HashMap<i64, TransformStatus>, HashMap<i64, Vec<String>>) {
    let owner: HashMap<&str, i64> = nodes.iter().map(|n| (n.target.as_str(), n.id)).collect();
    let mut reported: HashMap<i64, TransformStatus> =
        nodes.iter().map(|n| (n.id, n.status.into())).collect();
    loop {
        let mut moved = false;
        for node in nodes {
            if reported[&node.id] != TransformStatus::Live {
                continue;
            }
            let upstream_not_live = node.reads.iter().any(|table| {
                owner
                    .get(table.as_str())
                    .is_some_and(|up| *up != node.id && reported[up] != TransformStatus::Live)
            });
            if upstream_not_live || !node.paused_columns.is_empty() {
                reported.insert(node.id, node.status.reported(true));
                moved = true;
            }
        }
        if !moved {
            break;
        }
    }
    let mut causes: HashMap<i64, Vec<String>> = nodes
        .iter()
        .filter(|n| !n.paused_columns.is_empty())
        .map(|n| (n.id, n.paused_columns.clone()))
        .collect();
    loop {
        let mut grew = false;
        for node in nodes {
            for table in &node.reads {
                let Some(&up) = owner.get(table.as_str()) else {
                    continue;
                };
                if up == node.id || reported[&up] == TransformStatus::Live {
                    continue;
                }
                let inherited = causes.get(&up).cloned().unwrap_or_default();
                let mine = causes.entry(node.id).or_default();
                for cause in inherited {
                    if !mine.contains(&cause) {
                        mine.push(cause);
                        grew = true;
                    }
                }
            }
        }
        if !grew {
            break;
        }
    }
    causes.retain(|_, v| !v.is_empty());
    for v in causes.values_mut() {
        v.sort_unstable();
    }
    (reported, causes)
}

/// Refuses (with [`CatalogError::TransformNotLive`]) a new definition that
/// reads one of `tables` (its source, or a `JOIN`'s joined table) when that
/// table is the target of another definition whose build is running
/// (`backfilling`), or that is frozen (`paused`, `quarantined`).
///
/// An upstream that is `live`, or still `waiting_to_backfill`, is accepted:
/// one rule for every caller, a define where no worker runs (a test
/// database, a fresh `ecto.setup`), a define beside a running worker and a
/// restore. A reader registered before its upstream's build starts applies
/// from its own build's start, so the upstream's build stages its writes for
/// it through the target-mutation seam (`staging::target_mutations`), and a
/// group-basis upstream that needs it rebuilds its readers at the end
/// (`intake::catch_up::park_target_catchup_if_read`).
///
/// `lock` takes the upstreams' definition rows `FOR SHARE`, in id order, in
/// one statement, before reading their status: anything that moves an
/// upstream out of `waiting_to_backfill` under its row `FOR UPDATE` (a
/// build's start, a pause) then waits for the define to commit, so the
/// reader is registered first, or sees the new status and is refused. The
/// authoritative check in [`create_definition_inner`] locks, after the
/// column-pause lock
/// (`docs/staging-and-claiming/05-apply-and-exactly-once-deltas.md#lock-ordering-because-parallel-workers-will-overlap`),
/// which already orders a build's start; the row lock covers a pause that
/// takes no column-pause lock (`lifecycle::pause_many`).
/// [`install_definition`]'s fail-fast doesn't lock.
async fn reject_upstream_mid_build(
    client: &impl GenericClient,
    tables: &[&str],
    lock: bool,
) -> Result<(), CatalogError> {
    let rows = client
        .query(
            &format!(
                "select split_part(target_table, '.', 2), status from transform_definitions \
                 where target_table = any($1) order by id{}",
                if lock { " for share" } else { "" }
            ),
            &[&tables],
        )
        .await?;
    for row in rows {
        let status_text: String = row.get(1);
        let status = StoredStatus::from_row(&status_text)?;
        if status.is_applying() || status == StoredStatus::WaitingToBackfill {
            continue;
        }
        return Err(CatalogError::TransformNotLive {
            transform: row.get(0),
            status: status.into(),
        });
    }
    Ok(())
}

/// The name of the first aggregate call in `expr`, in walk order.
fn first_aggregate_call(expr: &Expr) -> Option<String> {
    let mut found = None;
    expr.walk(&mut |e| {
        if let Expr::FunctionCall { name, .. } = e
            && found.is_none()
            && super::registry::is_aggregate_name(name)
        {
            found = Some(name.clone());
        }
    });
    found
}

/// Edits an already-registered 1-1 transform's calculated fields in place:
/// `ALTER TRANSFORM`'s catalog side (ADR-0015), reached through
/// [`crate::Trellis::apply`] like every other definition-changing statement.
///
/// **Scope.** Only a [`KeySpace::OneToOne`] target: any edit of an aggregate
/// or `JOIN` target, a `DROP` included, is refused with
/// [`CatalogError::UnsupportedAlter`].
///
/// **Idempotency** (ADR-0015, "Edits are idempotent"). The clauses are
/// netted against each other first ([`plan_alter`]): a field added and
/// dropped in the same edit, or altered and altered back, changes nothing,
/// and the refusals below judge that net change, not each clause. An empty
/// net change is a no-op success: no version bump, no DDL, nothing written.
///
/// **The field build.** The call only registers the edit: the DDL, the
/// catalog row, the version fence and, when it adds or alters a field, a
/// field build of every such field, in the same transaction
/// (`staging::build::start_field_build`). It moves the definition `live ->
/// backfilling` (one already under a Re-derive build keeps building) and
/// enqueues one plan job for all the fields, so the source is read once.
/// `apply` returns once that commits; the definition reads `backfilling`
/// until the build's last chunk is done. The changed fields apply from the
/// commit: every page after it writes them, and each chunk rewrites them
/// under the keys' entry lock, so no catch-up is needed. Only a definition
/// that applies takes the edit (`staging::build::takes_field_build`). An
/// edit that only drops fields builds nothing.
///
/// **The version fence.** The call bumps `transform_definitions
/// .definition_version` (an audit counter on the edited row) and
/// `source_table_versions.version` for the definition's source table. The
/// second is the fence: `staging::apply::ApplyPlan` captures it and
/// `apply_and_mark_drained_many` re-checks it under `FOR SHARE`, so a drain
/// worker whose batch loaded the old field list before this transaction
/// commits hits `ApplyError::VersionFenceMiss` and reloads the catalog,
/// landing on the new field list with any `awaiting_capture` pause already
/// visible. A define bumps the same fence for the same reason.
///
/// **Cycle detection.** The merged field list runs through [`validate`], as
/// a define's does, before anything is written. The table-level check
/// ([`reject_if_table_cycle`]) is not re-run: an edit changes neither
/// `def.source` nor `def.target`, so the table graph is unchanged.
///
/// **The live schema.** The merged definition is validated against the
/// source's columns as they are when the edit commits ([`validate_edit`]),
/// read in the edit's transaction under the version fence and the
/// definition's row lock, not against the columns recorded at define
/// (ADR-0015, "Column edits validate against the dependency graph like any
/// definition change"). A field the edit builds can't read a column whose
/// type the host changed since the definition recorded it, even one it
/// validates over: its build would compute it over the live type and its
/// applies over the recorded one, and the edit can't move the recorded type
/// under the unedited fields that read the column too. A resume re-types
/// the definition first. The edit records the live type of each column it
/// reads that the host added since ([`record_added_source_columns`]), since
/// a field's builds and applies infer and cast through the recorded types.
///
/// **The `DROP <field>` refusal.** [`column_dependents_any_keyspace`] is the
/// whole correctness check here, not only the naming detail it is for
/// [`super::lifecycle::drop_transform`]: a dropped field refuses, naming
/// the reader, iff some other definition's field or `GROUP BY` key resolves
/// to exactly this `(target, field)` pair.
///
/// **The capture widen.** An edited field can read a source column the old
/// formula didn't, which the source's capture triggers may not image yet.
/// The staging worker widens them in the background, once it can take the
/// table's lock, and a row the old capture function staged lacks the
/// column: evaluating the field over it fails with `MissingColumn` and
/// quarantines the key. So such an edit holds its fields out of Apply with
/// `column_status` rows marked `awaiting_capture`, and the field build's
/// plan job releases them before it plans a chunk, once the installed
/// capture images every column the definition reads and the source's
/// capture gate is clear, so every row the old function staged has drained
/// without the fields. An edit that reads only columns the definition
/// already read applies at once.
pub async fn alter_transform(
    pool: &Pool,
    alter: &AlterTransform,
) -> Result<AlterOutcome, CatalogError> {
    refuse_unrunnable(&**pool.get().await?, pool.floors(), &alter.target, "alter").await?;
    let Some(current) = definition_by_target(pool, &alter.target).await? else {
        return Err(CatalogError::TransformNotFound {
            transform: alter.target.clone(),
        });
    };
    // The edit is keyed by the bare name throughout, whichever spelling the
    // statement used.
    let normalized = AlterTransform {
        target: current.def.target.clone(),
        clauses: alter.clauses.clone(),
    };
    let alter = &normalized;
    // Re-checked under the row lock below, with the definition's build.
    if !current.status.is_applying() && current.status != StoredStatus::Backfilling {
        return Err(CatalogError::TransformNotLive {
            transform: alter.target.clone(),
            status: current.status.into(),
        });
    }
    if !matches!(current.def.key_space, KeySpace::OneToOne) {
        let kind = match current.def.key_space {
            KeySpace::JoinOneToOne(_) => "a 1-1 JOIN",
            _ => "an aggregate (GROUP BY) transform",
        };
        return Err(CatalogError::UnsupportedAlter(format!(
            "'{}' is {kind}; ALTER TRANSFORM only supports 1-1 transforms of one table \
             in this release",
            alter.target
        )));
    }

    // The statement parses its expressions without knowing the target's
    // key-space, so a 1-1 target refuses an aggregate call here.
    if let Some(name) = alter.clauses.iter().find_map(|clause| match clause {
        AlterClause::Add(f) | AlterClause::Alter(f) => first_aggregate_call(&f.expr),
        AlterClause::Drop(_) => None,
    }) {
        return Err(CatalogError::Parse(ParseError::UnsupportedKeySpace {
            construct: format!("{name}(...)"),
            detail: "aggregate functions require an aggregate key-space (GROUP BY)".to_string(),
        }));
    }

    let AlterPlan {
        fields,
        real_adds,
        real_alters,
        real_drops,
    } = plan_alter(&alter.target, &current.def.fields, &alter.clauses)?;
    let names = |fields: &[FieldDef]| fields.iter().map(|f| f.name.clone()).collect::<Vec<_>>();
    let added = names(&real_adds);
    let altered = names(&real_alters);
    let dropped = real_drops.clone();

    if real_adds.is_empty() && real_alters.is_empty() && real_drops.is_empty() {
        // Every clause was an idempotent no-op, or the clauses cancelled
        // (an `ADD` and a `DROP` of one name): no version bump, no DDL,
        // nothing written.
        return Ok(AlterOutcome {
            definition: current,
            added,
            dropped,
            altered,
        });
    }

    let merged = TransformDef {
        fields,
        ..current.def.clone()
    };

    // The fields the edit's field build rewrites: each added or altered one,
    // and every field that reads one of them by alias, directly
    // or through others, since its value moves with theirs.
    //
    // An added field an existing one already named, or a dropped one a
    // remaining field still names, moves no reader's value: such a name is
    // a source column, and a field named after a source column must pass
    // that column through (`ValidationError::CalculatedFieldShadowsSourceColumn`).
    let build_fields: Vec<String> = {
        let mut edited: HashSet<String> = real_adds
            .iter()
            .chain(&real_alters)
            .map(|f| f.name.clone())
            .collect();
        super::alias_readers::AliasReaders::of(&merged).close(&mut edited);
        merged
            .fields
            .iter()
            .filter(|f| edited.contains(&f.name))
            .map(|f| f.name.clone())
            .collect()
    };

    // Fail fast, before the transaction's fence waits on any drain: the
    // edited definition against the source as it is now, as a define would
    // read it. Authoritative only after the locks below, which
    // read it again.
    let (field_types, pre_source_columns) = {
        let client = pool.get().await?;
        let edited = validate_edit(
            &**client,
            &current.source_table,
            &merged,
            &real_adds,
            &build_fields,
            &current.source_columns,
        )
        .await?;
        (edited.field_types, edited.source_columns)
    };

    // Pre-transaction column-granularity dependency check for every real
    // `DROP`. Best-effort: a definition can register a new dependent before
    // the transaction commits, so it is re-checked under the row lock below.
    for field in &real_drops {
        check_no_column_dependents(pool, &alter.target, field).await?;
    }

    // Pre-transaction type check for every real `ALTER`
    // ([`check_alter_column_types`]): a type change that would rewrite the
    // target is refused (ADR-0015). Best-effort, like the `DROP` check
    // above, and re-checked under the row lock below.
    {
        let pre_client = pool.get().await?;
        check_alter_column_types(
            &**pre_client,
            &AlterTypeContext {
                merged: &merged,
                source_table: &current.source_table,
                source_columns: &pre_source_columns,
                field_types: &field_types,
                qualified_target: &current.target_table,
                display_target: &alter.target,
            },
            &real_alters,
        )
        .await?;
    }

    let target_ident = ddl::qualified_target_table_ident(&current.target_table);

    let mut client = pool.get().await?;
    let txn = client.transaction().await?;

    // The version-fence bump a define makes too, and this transaction's
    // first lock after the call's fence. The bump waits for every drain in
    // flight that holds the row `for share` (a drain's Phase 3 takes it
    // first and holds it to its commit), so it must hold nothing such a
    // drain could be waiting on, directly or through a third transaction.
    // Taking the target's `ACCESS EXCLUSIVE` lock first deadlocks against
    // the drain itself, which row-locks the target; taking the definition
    // row first deadlocks against a drain queued on a transaction that
    // wants that row, such as a build's completion. A drain that already
    // holds the row finishes first, and one that arrives later waits for
    // this commit and then misses the fence. A refusal below rolls the bump
    // back with everything else.
    txn.query_one(
        "insert into source_table_versions (source_table, version) \
         values ($1, 1) \
         on conflict (source_table) \
         do update set version = source_table_versions.version + 1 \
         returning version",
        &[&current.source_table],
    )
    .await?;

    // The column-pause lock, exclusive, after the fence and before the
    // definition row: an edit that builds a field can pause it at birth
    // (`pause_readers_of_paused_columns` below) and one that drops a field
    // deletes its pause rows and edges, so both write pause state, and what
    // it reads of its upstreams' pauses must not change under it. See
    // `crate::locks::lock_column_pauses` for the order. A no-op edit takes
    // nothing.
    if !build_fields.is_empty() || !real_drops.is_empty() {
        crate::locks::lock_column_pauses(
            &*txn,
            pool.schema(),
            crate::locks::ColumnPauseLock::Exclusive,
            crate::locks::ColumnPauseOp::Alter,
        )
        .await?;
    }

    // Row-lock the definition and recheck its status: a pause, a drop, or
    // another concurrent alter must not interleave between the checks above
    // and this commit (as `lifecycle::drop_transform` does for its own
    // precondition).
    let row = txn
        .query_opt(
            "select status, definition_version, build from transform_definitions \
             where id = $1 for update",
            &[&current.id],
        )
        .await?;
    let Some(row) = row else {
        return Err(CatalogError::TransformNotFound {
            transform: alter.target.clone(),
        });
    };
    let status_text: String = row.get(0);
    let status = StoredStatus::from_row(&status_text)?;
    // A field build needs a definition that applies
    // (`staging::build::takes_field_build`): `live`, or
    // already under a Re-derive build, which it joins. An edit that only
    // drops fields builds nothing; it takes the same definitions.
    let build: Option<String> = row.get(2);
    let builds_fields = !build_fields.is_empty();
    if !crate::staging::build::takes_field_build(status, build.as_deref()) {
        return Err(CatalogError::TransformNotLive {
            transform: alter.target.clone(),
            status: status.into(),
        });
    }
    let old_version: i64 = row.get(1);
    let new_version = old_version + 1;

    // The edited definition against the source's live columns, read under
    // the fence and the row lock: the same read and rules a define makes, so
    // an edit never commits a definition define would refuse.
    // The columns recorded for the definition are consulted only for a
    // column whose type the host changed since, which a field this edit
    // builds can't read.
    let recorded = source_columns_in(&*txn, current.id).await?;
    let EditedSchema {
        source_columns,
        field_types,
    } = validate_edit(
        &*txn,
        &current.source_table,
        &merged,
        &real_adds,
        &build_fields,
        &recorded,
    )
    .await?;
    record_added_source_columns(&*txn, current.id, &merged, &recorded, &source_columns).await?;

    // Re-check every real `DROP`'s dependents inside the transaction, as
    // `lifecycle::drop_transform` does with `dependency_blockers`.
    for field in &real_drops {
        check_no_column_dependents_in_txn(&txn, pool.floors(), &alter.target, field).await?;
    }

    // Re-check every real `ALTER`'s type-change refusal under the row lock.
    // It runs before every DDL loop below, drops and adds included, so a
    // refusal here means nothing of this edit has touched the target table.
    check_alter_column_types(
        &*txn,
        &AlterTypeContext {
            merged: &merged,
            source_table: &current.source_table,
            source_columns: &source_columns,
            field_types: &field_types,
            qualified_target: &current.target_table,
            display_target: &alter.target,
        },
        &real_alters,
    )
    .await?;

    // The edited target must still fit Postgres's column limit, counting the
    // columns earlier edits dropped. Before any DDL, like the rechecks above.
    check_alter_target_width(&*txn, &target_ident, &real_adds, &real_drops).await?;

    // An edited field's `STRPOS`/`REGEXP_COUNT` can't read a
    // nondeterministic-collation column, exactly as at install. The edited
    // fields are the ones the build rewrites: a field reading an altered one
    // by alias reads its new column, as a define of the merged text would.
    // Before any DDL, like the rechecks above.
    let edited: Vec<FieldDef> = merged
        .fields
        .iter()
        .filter(|f| build_fields.contains(&f.name))
        .cloned()
        .collect();
    let live = LiveTable::read(&*txn, &current.source_table).await?;
    check_collation_reads(&merged, Some(&edited), |read| {
        Some((current.source_table.clone(), live.info(&read.column)?))
    })?;
    assert_regexp_patterns_accepted(&txn, &merged, Some(&edited)).await?;

    for field in &real_drops {
        txn.batch_execute(&format!(
            "alter table {target_ident} drop column if exists {}",
            quote_ident(field)
        ))
        .await
        .map_err(|err| {
            CatalogError::from_dependency_failure(err, &format!("{}.{field}", alter.target))
        })?;
    }
    // An added bare passthrough takes its source column's type, as at
    // `DEFINE`: the same rule, not a second copy of it.
    let add_pg_types = ddl::field_column_pg_types(
        &*txn,
        &merged,
        &real_adds,
        &source_columns,
        &field_types,
        &current.source_table,
    )
    .await
    .map_err(|err| match err {
        DdlError::Db(err) => CatalogError::Db(err),
        DdlError::Pool(err) => CatalogError::Pool(err),
        err => CatalogError::Ddl(err),
    })?;
    for field in &real_adds {
        let pg_type = &add_pg_types[&field.name];
        txn.batch_execute(&format!(
            "alter table {target_ident} add column if not exists {} {pg_type}",
            quote_ident(&field.name)
        ))
        .await?;
    }
    // An altered field never re-types its column: anything that would
    // rewrite the target was refused above, before any DDL ran, and a
    // same-type `ALTER` needs no physical change at all; only its data is
    // stale, which the field build recomputes, as for an `ADD`.

    // An edit that builds fields can pause one at birth that
    // already has readers (see `pause_readers_of_paused_columns` below). The
    // column-pause lock it holds since its fence covers that and its
    // upstreams' pauses it reads.
    let upstreams = if builds_fields {
        definition_targets_read(&*txn, &current.source_table).await?
    } else {
        Vec::new()
    };

    for field in &real_drops {
        // ADR-0014's "quarantine state follows its owner", at column
        // granularity, as `lifecycle::drop_transform` clears it for a whole
        // target. A pause left behind would outlive its column and apply to
        // a later `ADD` of the same name, since that `ADD`'s own pause only
        // undoes a pause it created itself. Edges *into* the column are
        // cleared so resuming the upstream column never tries to recompute
        // a column that is gone. Edges *out of* it are cleared too. The
        // dependents check above passed, so no live reader reads it (an
        // `ALTER` that stops a reader reading a column deletes the reader's
        // edge and releases it); this only makes sure no edge from a
        // dropped column remains.
        for table in ["column_status", "column_deaths", "column_failures"] {
            txn.execute(
                &format!("delete from {table} where transform_table = $1 and column_name = $2"),
                &[&alter.target, field],
            )
            .await?;
        }
        txn.execute(
            "delete from column_pause_cascades \
             where (downstream_transform = $1 and downstream_column = $2) \
                or (upstream_transform = $1 and upstream_column = $2)",
            &[&alter.target, field],
        )
        .await?;
    }

    // An altered field that stopped reading an upstream column
    // it was paused through is no longer held by it. The edges go here; the
    // fields left with no reason are released below, once the edit's own
    // pauses are written.
    let edge_losers = if real_alters.is_empty() {
        Vec::new()
    } else {
        delete_stale_cascade_edges(
            &*txn,
            &alter.target,
            &merged,
            &real_alters,
            &current.source_table,
            &upstreams,
        )
        .await?
    };

    // The capture widen (see this function's doc comment): a field reading
    // a source column the old formula didn't is held out of Apply, marked
    // `awaiting_capture`, until the field build's plan job releases it.
    // `on conflict do nothing`: a field already paused for another reason
    // (an operator pause, a tripped column fuse, a cascade from a paused
    // upstream column) stays paused through this edit, and its own resume
    // rebuilds it.
    let holds_for_capture = builds_fields
        && reads_new_source_columns(&current.def, &merged)
        && !super::source_key::is_trellis_target(&*txn, &current.source_table).await?;
    if holds_for_capture {
        // Every field the build rewrites, so a sibling reading an edited
        // field by alias is held out (and listed as paused) with it, rather
        // than evaluated over its absence and written NULL.
        for field in &build_fields {
            txn.execute(
                "insert into column_status \
                     (transform_table, column_name, paused_at, local_fuse, awaiting_capture) \
                 values ($1, $2, now(), false, true) \
                 on conflict (transform_table, column_name) do nothing",
                &[&alter.target, field],
            )
            .await?;
        }
    }

    // An edited field that now reads another definition's
    // paused column is paused at birth, as the cascade pauses a reader that
    // was there when the pause ran. One that now reads a paused
    // field by alias, directly or through others, is paused with it. A
    // field awaiting its capture gets no edges: the build that releases it
    // writes its readers, whenever they were added
    // (`staging::build::FieldPlan::for_chunk`). An edited field,
    // or a sibling paused with it, may already have readers, so each row
    // this writes owes the cascade to them, which this call walks once this
    // commits.
    if builds_fields {
        pause_readers_of_paused_columns(
            &*txn,
            &alter.target,
            &merged,
            &build_fields,
            &current.source_table,
            &upstreams,
            true,
        )
        .await?;
    }

    // The altered fields that lost an edge and have no reason
    // left to be paused are released into the edit's own field build, and
    // their readers in other definitions are resumed once this commits.
    let released_readers = if edge_losers.is_empty() {
        Vec::new()
    } else {
        release_readers_left_without_a_pause(&*txn, &alter.target, edge_losers, holds_for_capture)
            .await?
    };

    // The text the edit stores, refused (rolling the edit back) if the
    // current grammar can't read it back: a field kept from grammar-1 text
    // can carry a label over 63 bytes (ADR-0018, ADR-0022).
    let (new_text, new_grammar_version) = grammar::rewrite(&merged)?;
    txn.execute(
        "update transform_definitions \
         set definition_text = $1, definition_version = $2, grammar_version = $4 \
         where id = $3",
        &[&new_text, &new_version, &current.id, &new_grammar_version],
    )
    .await?;
    // ADR-0024: the edited tree's floor, which can be lower than before.
    super::floor::stamp(&*txn, pool.floors(), current.id, &merged).await?;

    // The recompute is a field build: registered here, run by the drain
    // workers.
    if builds_fields {
        crate::staging::build::start_field_build(&*txn, current.id, status, &build_fields).await?;
    }

    txn.commit().await?;

    // The readers in other definitions that the released fields
    // left with no reason, resumed now that the edit's lock is gone.
    crate::staging::build::resume_released_dependents(pool, &alter.target, released_readers).await;

    // Walk the cascade each field this paused owes, now that
    // nothing is held. See `staging::quarantine::cascade_edit_pauses`.
    if builds_fields
        && let Err(err) = crate::staging::quarantine::cascade_edit_pauses(pool, &alter.target).await
    {
        crate::instance_log::warn!(
            transform = %alter.target,
            error = %err,
            "couldn't read the column pauses this edit owes a cascade; the capture pass walks them"
        );
    }

    let definition = definition_by_target(pool, &alter.target)
        .await?
        .expect("the definition this call just edited must still exist");
    Ok(AlterOutcome {
        definition,
        added,
        dropped,
        altered,
    })
}

/// What [`validate_edit`] read from the live schema.
struct EditedSchema {
    /// The source's columns and their value types ([`LiveTable::value_types`]).
    source_columns: HashMap<String, ValueType>,
    /// The result type of each of the edited definition's fields.
    field_types: HashMap<String, ValueType>,
}

/// Validates `merged`, the definition an `ALTER TRANSFORM` would leave,
/// against `source_table`'s live columns, with the rules a
/// define applies: the source still exists, no added field takes a key
/// column's name, and the definition passes [`validate`] over the
/// live columns. A source column added, dropped or
/// retyped since define is judged as it is now, for every field, edited or
/// not: an edit that leaves a field reading a dropped column is refused
/// until the same edit drops or changes that field.
///
/// It also refuses an edit that builds a field (`build_fields`) reading a
/// column whose live type differs from the one `recorded` for the definition
/// ([`field_over_retyped_column`]): the field's build would compute it over
/// the live type and its applies over the recorded one. The edit can't record
/// the live type instead, since every unedited field reading the column
/// applies through that record too, and moving it would change how they
/// evaluate into columns created for the old type: a `3.5` that fails to
/// parse as the recorded `integer`, and holds its key, would round silently
/// into the field's `integer` column. A resume re-types the whole definition.
///
/// Reads through `client`, so the transaction that commits the edit reads
/// the schema it commits against.
async fn validate_edit(
    client: &impl GenericClient,
    source_table: &str,
    merged: &TransformDef,
    real_adds: &[FieldDef],
    build_fields: &[String],
    recorded: &HashMap<String, ValueType>,
) -> Result<EditedSchema, CatalogError> {
    let live = LiveTable::read(client, source_table).await?;
    let source_columns = live.value_types();
    if source_columns.is_empty() {
        return Err(CatalogError::SourceTableNotFound(source_table.to_string()));
    }
    // An added field can't take a key column's name, exactly as
    // at install. Ahead of `validate` for the same reason as there.
    reject_fields_named_after_primary_key(client, source_table, None, real_adds, &source_columns)
        .await?;
    // The validator a define runs. The table-level cycle check is not
    // re-run (see `alter_transform`).
    validate_with_source(merged, &source_columns, source_table)?;
    // Nor read a virtual generated column, as define refuses.
    reject_virtual_generated_reads(merged, None, source_table, &live.virtual_columns)?;
    if let Some(read) = field_over_retyped_column(merged, build_fields, recorded, &source_columns) {
        let target = &merged.target;
        return Err(CatalogError::UnsupportedAlter(format!(
            "field '{}' would read source column '{}', which '{target}' recorded as {} and the \
             source has as {} now; PAUSE TRANSFORM {target} and RESUME TRANSFORM {target} to \
             re-type it over the source as it is now, then edit it",
            read.field,
            read.column,
            ddl::pg_type_name(read.recorded),
            ddl::pg_type_name(read.live),
        )));
    }
    let field_types = infer_field_types(merged, &source_columns)?;
    Ok(EditedSchema {
        source_columns,
        field_types,
    })
}

/// A field an edit builds that reads a source column whose live type differs
/// from its recorded one: [`field_over_retyped_column`]'s result.
#[derive(Debug, PartialEq)]
struct RetypedRead {
    field: String,
    column: String,
    recorded: ValueType,
    live: ValueType,
}

/// The first of `build_fields` that reads, itself or through the fields it
/// reads by alias, a source column whose `live` type differs from the one
/// `recorded` for it. A column missing from either map is not one: an edit
/// records a column the host added since ([`record_added_source_columns`]),
/// and a dropped one fails validation.
///
/// A field's own reads are taken from it alone, so a name it reads by alias
/// counts as a source column of that name. That adds no column the field
/// doesn't read: a field named after a source column passes that column
/// through (`ValidationError::CalculatedFieldShadowsSourceColumn`).
fn field_over_retyped_column(
    merged: &TransformDef,
    build_fields: &[String],
    recorded: &HashMap<String, ValueType>,
    live: &HashMap<String, ValueType>,
) -> Option<RetypedRead> {
    let mut over: HashMap<String, (String, ValueType, ValueType)> = HashMap::new();
    for field in &merged.fields {
        let alone = TransformDef {
            fields: vec![field.clone()],
            ..merged.clone()
        };
        let mut reads: Vec<String> = super::oracle::referenced_source_columns(&alone)
            .into_iter()
            .collect();
        reads.sort();
        let retyped =
            reads
                .into_iter()
                .find_map(|column| match (recorded.get(&column), live.get(&column)) {
                    (Some(&was), Some(&now)) if was != now => Some((column, was, now)),
                    _ => None,
                });
        if let Some(retyped) = retyped {
            over.insert(field.name.clone(), retyped);
        }
    }
    let readers = super::alias_readers::AliasReaders::of(merged);
    let mut queue: Vec<String> = over.keys().cloned().collect();
    while let Some(field) = queue.pop() {
        let retyped = over[&field].clone();
        for reader in readers.direct(&field) {
            if !over.contains_key(reader) {
                over.insert(reader.clone(), retyped.clone());
                queue.push(reader.clone());
            }
        }
    }
    build_fields.iter().find_map(|field| {
        let (column, recorded, live) = over.get(field)?.clone();
        Some(RetypedRead {
            field: field.clone(),
            column,
            recorded,
            live,
        })
    })
}

/// Records, as definition `id`'s persisted source column types, the live type
/// of each source column `edited` reads that has none `recorded`:
/// a column the host added since the definition last recorded its
/// types. The builds and applies of an edit's fields infer and cast through
/// the persisted types, so a field reading such a column couldn't apply
/// without it, and no other field reads it, since none could have validated
/// over it. A recorded column keeps its type, even one the host has changed
/// since: no field the edit builds reads one ([`field_over_retyped_column`]),
/// and the unedited ones keep applying as they did. An edit that reads no
/// added column writes nothing. Under the definition's row lock: a resume's
/// own record ([`record_source_columns`]) can't interleave.
async fn record_added_source_columns(
    client: &impl GenericClient,
    id: i64,
    edited: &TransformDef,
    recorded: &HashMap<String, ValueType>,
    live: &HashMap<String, ValueType>,
) -> Result<(), CatalogError> {
    let added: HashMap<String, ValueType> = super::oracle::referenced_source_columns(edited)
        .into_iter()
        .filter(|column| !recorded.contains_key(column))
        .filter_map(|column| {
            let value_type = *live.get(&column)?;
            Some((column, value_type))
        })
        .collect();
    if added.is_empty() {
        return Ok(());
    }
    let (keys, vals) = encode_type_map(&added);
    client
        .execute(
            "update transform_definitions \
             set source_columns = source_columns || jsonb_object($2::text[], $3::text[]) \
             where id = $1",
            &[&id, &keys, &vals],
        )
        .await?;
    // The OID of an added column's type, beside the name its token
    // gives (`definition_types`). A type already recorded keeps its row.
    super::key_types::record_types(client, id, false).await?;
    Ok(())
}

/// What an edit's clauses change, net of each other: [`plan_alter`]'s result.
#[derive(Debug, PartialEq)]
struct AlterPlan {
    /// The definition's fields once every clause is applied, in order.
    fields: Vec<FieldDef>,
    /// Fields the edit adds, as they end up: each needs a new column.
    real_adds: Vec<FieldDef>,
    /// Fields the definition had, kept, whose formula ends up different.
    real_alters: Vec<FieldDef>,
    /// Fields the definition had that a `DROP` removed, in clause order:
    /// each loses its column, even if an `ADD` then brings the name back.
    real_drops: Vec<String>,
}

/// Applies an edit's `clauses`, in order, to the fields `current` the
/// definition `target` has, and works out what the edit changes as a whole
/// rather than clause by clause: a field added and then dropped
/// in the same edit never had a column, so it is neither added nor dropped,
/// and an `ALTER` of a field the edit added just changes what is added.
///
/// A field the definition had and the edit drops is a real drop, even when
/// a later `ADD` brings the name back: `DROP z, ADD z` replaces the column,
/// the supported path for a change of result type (see
/// [`check_no_type_changing_alter`]).
///
/// Refuses, as [`alter_transform`] does, an `ADD` of a name already
/// present with a different formula and an `ALTER` of a name not present,
/// each as of its own clause. An `ADD` with a present field's formula, an
/// `ALTER` to it, or a `DROP` of an absent name is an idempotent no-op.
fn plan_alter(
    target: &str,
    current: &[FieldDef],
    clauses: &[AlterClause],
) -> Result<AlterPlan, CatalogError> {
    let mut fields = current.to_vec();
    // The names whose field in `fields` this edit added. Every other name
    // in `fields` is one of `current`'s, not dropped.
    let mut fresh: HashSet<String> = HashSet::new();
    let mut real_drops: Vec<String> = Vec::new();

    for clause in clauses {
        match clause {
            AlterClause::Add(new_field) => match fields.iter().find(|f| f.name == new_field.name) {
                Some(existing) if existing.expr == new_field.expr => {}
                Some(_) => {
                    return Err(CatalogError::AlterFieldAlreadyExists {
                        transform: target.to_string(),
                        field: new_field.name.clone(),
                    });
                }
                None => {
                    fields.push(new_field.clone());
                    fresh.insert(new_field.name.clone());
                }
            },
            AlterClause::Alter(new_field) => {
                match fields.iter().position(|f| f.name == new_field.name) {
                    None => {
                        return Err(CatalogError::AlterFieldNotFound {
                            transform: target.to_string(),
                            field: new_field.name.clone(),
                            declared: fields.iter().map(|f| f.name.clone()).collect(),
                        });
                    }
                    Some(idx) => fields[idx] = new_field.clone(),
                }
            }
            AlterClause::Drop(name) => {
                if let Some(idx) = fields.iter().position(|f| &f.name == name) {
                    fields.remove(idx);
                    // A field this edit added cancels; one the definition
                    // had loses its column.
                    if !fresh.remove(name) {
                        real_drops.push(name.clone());
                    }
                }
            }
        }
    }

    let (real_adds, kept): (Vec<FieldDef>, Vec<FieldDef>) = fields
        .iter()
        .cloned()
        .partition(|f| fresh.contains(&f.name));
    let real_alters = kept
        .into_iter()
        .filter(|f| {
            current
                .iter()
                .find(|old| old.name == f.name)
                .is_some_and(|old| old.expr != f.expr)
        })
        .collect();
    Ok(AlterPlan {
        fields,
        real_adds,
        real_alters,
        real_drops,
    })
}

/// The definition target a 1-1 definition with source `qualified_source`
/// reads, if its source is one, as `(bare, qualified)`: bare as
/// `column_status` keys it, qualified as a field's reads resolve.
async fn definition_targets_read(
    txn: &impl GenericClient,
    qualified_source: &str,
) -> Result<Vec<(String, String)>, CatalogError> {
    Ok(txn
        .query(
            "select split_part(target_table, '.', 2), target_table \
             from transform_definitions where target_table = $1",
            &[&qualified_source],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect())
}

/// Pauses each of `fields`, of the 1-1 definition `def` targeting `target`
/// (bare), that reads a paused column as it is defined or edited,
/// as `staging::quarantine`'s cascade pauses a reader that
/// was already there when the pause ran (ADR-0003 decision #5): a
/// `column_status` row, which `status` lists, and a cascade edge, which the
/// paused column's resume walks to release it into that resume's field
/// build. Apply and every build leave a paused field out, so the reader
/// holds no value until then rather than the paused column's frozen one.
///
/// Two kinds of read pause a field:
///
/// - **Another definition's paused column** ([`column_dependents`]'s match,
///   inverted): one of `upstreams` ([`definition_targets_read`]), the
///   tables `def` reads that are a definition's target, has a column paused
///   (by its fuse, an operator, or a cascade), and the field's expression
///   reads that column. A column awaiting its capture widen
///   (`awaiting_capture`) pauses no reader, as it cascades to none.
/// - **A paused field of `def` itself**, read by alias, directly or through
///   other fields: the same closure the cascade walks for a
///   sibling, from every field of `target` paused, including those paused
///   just above.
///
/// **An edited field's readers** (`owes_cascade`). A field an
/// edit pauses may already have readers: definitions reading it, and
/// fields of `def` reading it by alias that the edit didn't touch. Each row
/// this writes then owes the cascade a pause writes
/// (`column_status.cascade_pending`), and [`alter_transform`] walks it
/// right after this commits (`staging::quarantine`'s
/// `cascade_edit_pauses`), leaving a walk that fails to the staging worker's
/// capture pass (`complete_pause_cascades`). The walk isn't run here: each
/// reader's pause bumps its own definition's source fence, and this
/// transaction holds `def`'s already. A define's fields have no readers yet,
/// so it owes none.
///
/// Runs in the define or edit's own transaction, whose first lock bumped
/// the version fence of `def`'s source: the fence `staging::quarantine`'s
/// pause of one of `def`'s fields bumps, so this takes no fence of its own.
/// The caller holds the column-pause lock ([`crate::locks::lock_column_pauses`]):
/// shared for a define, exclusive for an edit. Every pause and resume of an
/// upstream column writes its rows under it exclusive, so:
///
/// - A pause of an upstream column that commits first is read here. One
///   that comes later waits for this commit, and its cascade then reads the
///   definition as it stands and finds this reader paused already.
/// - A resume of an upstream column that commits first leaves nothing to
///   read. One that comes later waits for this commit and then deletes the
///   edge with the rest, releasing the reader.
#[allow(clippy::too_many_arguments)]
async fn pause_readers_of_paused_columns(
    txn: &impl GenericClient,
    target: &str,
    def: &TransformDef,
    fields: &[String],
    qualified_source: &str,
    upstreams: &[(String, String)],
    owes_cascade: bool,
) -> Result<(), CatalogError> {
    let mut paused: Vec<(&str, &str, String)> = Vec::new();
    for (upstream, qualified_upstream) in upstreams {
        paused.extend(
            txn.query(
                "select column_name from column_status \
                 where transform_table = $1 and not awaiting_capture \
                 order by column_name",
                &[upstream],
            )
            .await?
            .into_iter()
            .map(|row| (upstream.as_str(), qualified_upstream.as_str(), row.get(0))),
        );
    }
    // Test-only pause point. See `staging::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    crate::staging::interleave::pause_at(
        txn,
        crate::staging::interleave::PausePoint::AfterUpstreamPausesRead,
        target,
    )
    .await?;
    for (upstream, qualified_upstream, column) in &paused {
        for field in def.fields.iter().filter(|f| fields.contains(&f.name)) {
            if !expr_references_column(&field.expr, qualified_source, qualified_upstream, column) {
                continue;
            }
            pause_reader_in_txn(txn, (target, &field.name), (upstream, column), owes_cascade)
                .await?;
            crate::instance_log::warn!(
                transform = %target,
                column = %field.name,
                upstream_transform = %upstream,
                upstream_column = %column,
                "column paused at birth: it reads a paused upstream column"
            );
        }
    }

    let readers = super::alias_readers::AliasReaders::of(def);
    let mut frontier: Vec<String> = txn
        .query(
            "select column_name from column_status \
             where transform_table = $1 and not awaiting_capture",
            &[&target],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    while let Some(upstream) = frontier.pop() {
        for reader in readers.direct(&upstream) {
            if !fields.contains(reader) {
                continue;
            }
            if pause_reader_in_txn(txn, (target, reader), (target, &upstream), owes_cascade).await?
            {
                frontier.push(reader.clone());
            }
        }
    }
    Ok(())
}

/// Deletes the cascade edges into each of `altered` (fields of the 1-1
/// definition `def` targeting `target`, bare, whose formula this edit
/// changed) from an upstream column the new formula doesn't read. An edge
/// records that its reader is paused because the upstream
/// column is; a reader edited to stop reading the column is no longer held
/// by it, and left in place the edge would keep the reader paused until
/// that column's resume (or leave it with no reason at all once a `DROP`
/// deleted the column's edges). The edges the new formula still has, and
/// those [`pause_readers_of_paused_columns`] writes for a paused column it
/// now reads, are untouched or written afterwards.
///
/// Returns the fields that lost an edge: the candidates for
/// [`release_readers_left_without_a_pause`], which runs once the edit's
/// own pauses are written. The caller holds the column-pause lock.
async fn delete_stale_cascade_edges(
    txn: &impl GenericClient,
    target: &str,
    def: &TransformDef,
    altered: &[FieldDef],
    qualified_source: &str,
    upstreams: &[(String, String)],
) -> Result<Vec<String>, CatalogError> {
    let alias_readers = super::alias_readers::AliasReaders::of(def);
    let mut stale: Vec<String> = Vec::new();
    for field in altered {
        let edges = txn
            .query(
                "select upstream_transform, upstream_column from column_pause_cascades \
                 where downstream_transform = $1 and downstream_column = $2",
                &[&target, &field.name],
            )
            .await?;
        for edge in edges {
            let upstream_transform: String = edge.get(0);
            let upstream_column: String = edge.get(1);
            let still_read = if upstream_transform == target {
                alias_readers.direct(&upstream_column).contains(&field.name)
            } else {
                upstreams
                    .iter()
                    .filter(|(bare, _)| *bare == upstream_transform)
                    .any(|(_, qualified)| {
                        expr_references_column(
                            &field.expr,
                            qualified_source,
                            qualified,
                            &upstream_column,
                        )
                    })
            };
            if still_read {
                continue;
            }
            txn.execute(
                "delete from column_pause_cascades \
                 where downstream_transform = $1 and downstream_column = $2 \
                   and upstream_transform = $3 and upstream_column = $4",
                &[&target, &field.name, &upstream_transform, &upstream_column],
            )
            .await?;
            crate::instance_log::info!(
                transform = %target,
                column = %field.name,
                upstream_transform = %upstream_transform,
                upstream_column = %upstream_column,
                "edit stopped a paused field reading an upstream column; its cascade edge is gone"
            );
            if !stale.contains(&field.name) {
                stale.push(field.name.clone());
            }
        }
    }
    Ok(stale)
}

/// Releases each of `candidates`, fields of `target` that
/// [`delete_stale_cascade_edges`] took an edge from, that is left with no
/// reason to stay paused: no `local_fuse`, no edge into it
/// (including those the edit's own pauses just wrote) and not awaiting its
/// capture. The edit's field build rewrites it (a candidate is an altered
/// field), as a resume's would. Its readers are un-cascaded as a resume's
/// ([`crate::staging::quarantine::uncascade`]): those in `target` go with
/// it, into the same build (the edit's build lists every field reading an
/// edited one by alias), and those in other definitions come back for the
/// caller to resume once this commits
/// ([`crate::staging::build::resume_released_dependents`]).
///
/// With `holds_for_capture`, the edit's new formula reads a source column
/// the capture may not image yet, and the field, paused for
/// another reason when the edit's capture widen skipped it, is held with
/// `awaiting_capture` instead: the build's plan job releases it, and its
/// readers, once capture is ready.
///
/// A candidate that stays paused through another edge gets its reason
/// restated ([`crate::staging::quarantine::restate_cascade_reason`]), so
/// `status` doesn't name the upstream column it stopped reading.
async fn release_readers_left_without_a_pause(
    txn: &impl GenericClient,
    target: &str,
    candidates: Vec<String>,
    holds_for_capture: bool,
) -> Result<Vec<(String, String)>, CatalogError> {
    let free: Vec<String> = txn
        .query(
            "select s.column_name from column_status s \
             where s.transform_table = $1 and s.column_name = any($2) \
               and not s.local_fuse and not s.awaiting_capture \
               and not exists ( \
                   select 1 from column_pause_cascades c \
                   where c.downstream_transform = s.transform_table \
                     and c.downstream_column = s.column_name) \
             order by s.column_name",
            &[&target, &candidates],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    // A candidate that stays paused through an edge left, old or just
    // written, names that edge's upstream rather than the one it lost.
    for field in candidates.iter().filter(|field| !free.contains(field)) {
        crate::staging::quarantine::restate_cascade_reason(txn, target, field).await?;
    }
    if free.is_empty() {
        return Ok(Vec::new());
    }
    if holds_for_capture {
        // Its reason is now its capture's wait, which gives none, as the
        // edit's capture widen's own rows give none.
        txn.execute(
            "update column_status set awaiting_capture = true, last_error = null \
             where transform_table = $1 and column_name = any($2)",
            &[&target, &free],
        )
        .await?;
        return Ok(Vec::new());
    }
    txn.execute(
        "delete from column_status where transform_table = $1 and column_name = any($2)",
        &[&target, &free],
    )
    .await?;
    Ok(crate::staging::quarantine::uncascade(txn, target, free)
        .await?
        .dependents)
}

/// Records the cascade edge from `upstream` to `reader` and pauses
/// `reader`, as the cascade's pause of one reader does
/// (`staging::quarantine`'s `pause_dependent`): the edge and a
/// `column_status` row with no reason of its own (`local_fuse = false`),
/// each left as it is when there already. With `owes_cascade`, the row is
/// marked as owing the walk to `reader`'s own readers (`cascade_pending`),
/// whether it is new or there already: one that was only awaiting its
/// capture widen cascaded to none, and a walk of one paused for another
/// reason only finds its readers paused already. Whether the edge is new.
async fn pause_reader_in_txn(
    txn: &impl GenericClient,
    (reader_transform, reader_column): (&str, &str),
    (upstream_transform, upstream_column): (&str, &str),
    owes_cascade: bool,
) -> Result<bool, CatalogError> {
    let edged = txn
        .execute(
            "insert into column_pause_cascades \
                 (downstream_transform, downstream_column, upstream_transform, upstream_column) \
             values ($1, $2, $3, $4) \
             on conflict do nothing",
            &[
                &reader_transform,
                &reader_column,
                &upstream_transform,
                &upstream_column,
            ],
        )
        .await?;
    let insert = if owes_cascade {
        "insert into column_status \
             (transform_table, column_name, paused_at, last_error, local_fuse, cascade_pending) \
         values ($1, $2, now(), $3, false, true) \
         on conflict (transform_table, column_name) do update set cascade_pending = true"
    } else {
        "insert into column_status \
             (transform_table, column_name, paused_at, last_error, local_fuse) \
         values ($1, $2, now(), $3, false) \
         on conflict (transform_table, column_name) do nothing"
    };
    txn.execute(
        insert,
        &[
            &reader_transform,
            &reader_column,
            &crate::staging::quarantine::cascade_reason(upstream_transform, upstream_column),
        ],
    )
    .await?;
    Ok(edged > 0)
}

/// Whether `edited` reads a source column `original` doesn't:
/// one the source's capture triggers may not image yet. A column `original`
/// already read has been imaged since the definition was dispatched, since no
/// capture narrows away a column a registered definition reads.
fn reads_new_source_columns(original: &TransformDef, edited: &TransformDef) -> bool {
    let before = super::oracle::referenced_source_columns(original);
    super::oracle::referenced_source_columns(edited)
        .iter()
        .any(|column| !before.contains(column))
}

/// [`alter_transform`]'s output: the edited definition's new state, plus
/// the fields really added, dropped and altered (no idempotent no-op
/// clause), as [`super::lifecycle::PauseOutcome`] and
/// [`super::lifecycle::DropOutcome`] report what really happened.
#[derive(Debug, Clone)]
pub struct AlterOutcome {
    pub definition: Definition,
    pub added: Vec<String>,
    pub dropped: Vec<String>,
    pub altered: Vec<String>,
}

/// [`alter_transform`]'s pre-transaction, best-effort half of the `DROP
/// <field>` refusal ([`column_dependents_any_keyspace`]).
async fn check_no_column_dependents(
    pool: &Pool,
    target: &str,
    field: &str,
) -> Result<(), CatalogError> {
    let client = pool.get().await?;
    check_no_column_dependents_via(&**client, pool.floors(), target, field).await
}

/// [`check_no_column_dependents`] re-run under the target's row lock, so a
/// dependent registered since the pre-check can't slip through.
async fn check_no_column_dependents_in_txn(
    txn: &tokio_postgres::Transaction<'_>,
    floors: &Floors,
    target: &str,
    field: &str,
) -> Result<(), CatalogError> {
    check_no_column_dependents_via(txn, floors, target, field).await
}

async fn check_no_column_dependents_via(
    client: &impl GenericClient,
    floors: &Floors,
    target: &str,
    field: &str,
) -> Result<(), CatalogError> {
    let deps = column_dependents_via(client, floors, target, field, Lineage::DropCheck).await?;
    if deps.is_empty() {
        return Ok(());
    }
    let mut dependents: Vec<String> = deps.iter().map(|(t, _)| t.clone()).collect();
    dependents.sort();
    dependents.dedup();
    let column_detail: Vec<String> = deps
        .iter()
        .map(|(t, f)| format!("{t}.{f} reads {target}.{field}"))
        .collect();
    Err(CatalogError::DependentsBlockDrop {
        subject: format!("{target}.{field}"),
        dependents,
        column_detail,
    })
}

/// What [`check_alter_column_types`] needs to compare an altered field's
/// column with the type `DEFINE` would give it.
struct AlterTypeContext<'a> {
    /// The definition the edit leaves.
    merged: &'a TransformDef,
    source_table: &'a str,
    source_columns: &'a HashMap<String, ValueType>,
    field_types: &'a HashMap<String, ValueType>,
    qualified_target: &'a str,
    display_target: &'a str,
}

/// The refusal of a type-changing `ALTER <field> AS <expr>`: `field`'s
/// column as it is now against the type `DEFINE` would give the altered
/// field (a bare passthrough's source column's type, anything else its value
/// family's, [`ddl::field_column_pg_types`]'s rule).
///
/// ADR-0015 promises "An edit never rewrites the whole target table to
/// change one column", so:
///
/// - the same type needs no change, and neither does a string column
///   (`text`, `varchar(n)` or `varchar`) altered to another: Trellis's
///   copies of a string are unbounded, and no copy has a modifier
///   (ADR-0020), so a change of one never changes a column;
/// - anything else (another width or value family) would rewrite the
///   target under an `ACCESS EXCLUSIVE` lock, so it is refused. `DROP` and
///   `ADD` of the field pays that backfill cost explicitly.
///
/// `client` is a pooled connection for the best-effort pre-check before the
/// transaction opens, and the transaction itself for the authoritative
/// re-check under the row lock.
async fn check_alter_column_types(
    client: &impl GenericClient,
    ctx: &AlterTypeContext<'_>,
    fields: &[FieldDef],
) -> Result<(), CatalogError> {
    for field in fields {
        let Some(current) =
            target_column_type_via(client, ctx.qualified_target, &field.name).await?
        else {
            // Defensive: every real `ALTER` field is, by construction, a
            // physical column already.
            continue;
        };
        let wanted = match ddl::passthrough_source_column(field, ctx.merged, ctx.source_columns) {
            Some(source_column) => {
                // A copy has the source column's type and no modifier.
                match target_column_type_via(client, ctx.source_table, source_column).await? {
                    Some((oid, _)) => (oid, -1),
                    None => continue,
                }
            }
            None => {
                let family = ctx
                    .field_types
                    .get(&field.name)
                    .copied()
                    .unwrap_or(ValueType::Numeric);
                let oid: Option<u32> = client
                    .query_one(
                        "select pg_catalog.to_regtype($1)::oid",
                        &[&ddl::pg_type_name(family)],
                    )
                    .await?
                    .get(0);
                match oid {
                    Some(oid) => (oid, -1),
                    None => continue,
                }
            }
        };
        if current == wanted {
            continue;
        }
        let mut described = std::collections::BTreeMap::new();
        let current = super::copies::describe(client, &mut described, current).await?;
        let wanted = super::copies::describe(client, &mut described, wanted).await?;
        // `text` and `varchar(n)` are one family, and a copy of either is an
        // unbounded `varchar` or `text`: nothing to change.
        if current.ty.is_string() && wanted.ty.is_string() {
            continue;
        }
        return Err(CatalogError::UnsupportedAlter(format!(
            "ALTER '{field}' on '{display_target}' would change its column type from \
             '{current}' to '{wanted}'; Trellis never re-types a column in an edit, because Postgres \
             would rewrite '{display_target}''s entire physical table under an ACCESS EXCLUSIVE \
             lock, blocking reads and writes to every \
             other column too, not just this one. Use DROP '{field}' followed by ADD <expr> AS \
             '{field}' instead — it already pays this same backfill cost explicitly, rather \
             than paying it as a surprise.",
            field = field.name,
            display_target = ctx.display_target,
            current = current.display,
            wanted = wanted.display,
        )));
    }
    Ok(())
}

/// The `(atttypid, atttypmod)` of `qualified_table.column`: `None` if the
/// column somehow doesn't exist (defensive; see this function's callers). A
/// mixed-case name resolves through [`ddl::regclass_arg`].
async fn target_column_type_via(
    client: &impl GenericClient,
    qualified_table: &str,
    column: &str,
) -> Result<Option<(u32, i32)>, CatalogError> {
    let row = client
        .query_opt(
            "select a.atttypid, a.atttypmod \
             from pg_attribute a \
             where a.attrelid = pg_catalog.to_regclass($1) \
               and a.attname = $2 \
               and a.attnum > 0 \
               and not a.attisdropped",
            &[&ddl::regclass_arg(qualified_table), &column],
        )
        .await?;
    Ok(row.map(|row| (row.get(0), row.get(1))))
}

/// Validates `source_text` and persists it as a definition in `status`, with
/// its schema-graph nodes and edge and a `source_table_versions` bump, in one
/// transaction. Reads the source's catalog shape (its key), never its rows
/// (ADR-0002): whoever builds the target does that later.
///
/// `target_ddl` is [`install_definition`]'s rendered `create table` for the
/// target, run in this same transaction after refusing a target name that
/// already exists (see [`create_target_in_txn`]). `None` is the test-fixture
/// entry points' contract: their caller already created the target.
async fn create_definition_inner(
    pool: &Pool,
    source_text: &str,
    source_columns: &HashMap<String, ValueType>,
    status: StoredStatus,
    target_schema: &str,
    target_ddl: Option<&TargetTableDdl>,
    restoring: Option<&Restoring<'_>>,
) -> Result<Definition, CatalogError> {
    let def: TransformDef = parse_for_define(source_text, restoring)?;
    // The test fixtures' validation. `install_definition` ran the same call
    // before it rendered `target_ddl`; the transaction's checks of the live
    // tables below are the authoritative ones either way.
    if target_ddl.is_none() {
        validate_for_define(pool, &def, source_columns).await?;
    }

    let bare_schemas = bare_name_schemas(pool);
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;

    // ADR-0011: resolve `def.source`, always a bare table name, to its
    // `schema.table` identity exactly once, here:
    //
    // * `Some(schema)`: `FROM <schema>.<source>` is trusted outright.
    //   [`confirm_qualified_source`] checks that exact relation exists and
    //   never walks `search_path`.
    // * `None`: [`resolve_graph_identity_in_txn`], a `search_path` walk with
    //   a chained-target fallback.
    //
    // From here on `qualified_source`, never `def.source`, is what is
    // persisted and threaded into every side effect, `schema_nodes` and
    // `schema_edges` included. For the test fixtures, which skip
    // [`install_definition`]'s fail-fast, this is the only place a bogus
    // explicit source schema is caught.
    let qualified_source = match &def.explicit_source_schema {
        Some(schema) => {
            confirm_qualified_source(&*txn, schema, &def.source).await?;
            crate::intake::qualify(schema, &def.source)?
        }
        None => match resolve_graph_identity_in_txn(&txn, &bare_schemas, &def.source).await {
            // A source the role can't see doesn't resolve.
            Err(err @ CatalogError::SourceTableNotFound(_)) => {
                reject_inaccessible_table(&*txn, &bare_schemas, &def.source).await?;
                return Err(err);
            }
            result => result?,
        },
    };
    // A JOIN's joined table resolves the way its `FROM` does, and is
    // held to the same checks. Its columns are read here, in this
    // transaction, for the catalog row and the hidden tables.
    let join_sides = match super::join::spec(&def) {
        Some(join) => {
            let mut joined = Vec::with_capacity(join.joins.len());
            for table in &join.joins {
                let qualified = match &table.explicit_right_schema {
                    Some(schema) => {
                        confirm_qualified_source(&*txn, schema, &table.right).await?;
                        crate::intake::qualify(schema, &table.right)?
                    }
                    None => {
                        match resolve_graph_identity_in_txn(&txn, &bare_schemas, &table.right).await
                        {
                            Err(err @ CatalogError::SourceTableNotFound(_)) => {
                                reject_inaccessible_table(&*txn, &bare_schemas, &table.right)
                                    .await?;
                                return Err(err);
                            }
                            result => result?,
                        }
                    }
                };
                joined.push(qualified);
            }
            let sides = JoinSides::read(&*txn, qualified_source.clone(), joined).await?;
            super::validate::validate_join(&def, &sides.from_columns, &sides.joined_column_maps())?;
            reject_virtual_join_reads(&def, &sides)?;
            if super::join::is_one_to_one(&def) {
                super::join_one_to_one::check_define(
                    &*txn,
                    pool.floors(),
                    &def,
                    &sides.joined_tables().collect::<Vec<_>>(),
                )
                .await?;
            }
            Some(sides)
        }
        None => {
            // A three-part qualified column names the source's
            // schema, which a bare `FROM` only now resolved. A JOIN's
            // qualified columns are `validate_join`'s.
            validate_qualified_columns(&def, source_columns, schema_of(&qualified_source))?;
            None
        }
    };
    // The index each `MIN`/`MAX` probe reads, which also serves the walk's
    // pages, and the drain role's read of the source the probe makes.
    check_extremes_readable(
        &*txn,
        pool.schema(),
        &def,
        source_columns,
        &qualified_source,
    )
    .await?;
    // The index a `self_check` walk of the target pages its source by.
    if !def.without_source_index {
        let missing = super::source_index::unmet_for(
            &*txn,
            &def,
            source_columns,
            &qualified_source,
            join_sides
                .as_ref()
                .map(|sides| sides.first_joined().table.as_str()),
        )
        .await?;
        if !missing.is_empty() {
            return Err(CatalogError::SourceIndexMissing {
                target: def.target.clone(),
                missing,
            });
        }
    }

    // The source's version fence, bumped as this transaction's first lock.
    // The bump waits for every page holding the
    // fence `for share`. Everything above only reads. A failure below rolls
    // the bump back.
    //
    // A JOIN bumps both tables' fences, in table-name order, the
    // order every taker of two fences takes them in; it records the `FROM`
    // table's version.
    let fenced: Vec<&str> = match &join_sides {
        Some(sides) => sides.tables().collect(),
        None => vec![qualified_source.as_str()],
    };
    let version = crate::staging::build::bump_version_fences(&*txn, &fenced)
        .await?
        .get(qualified_source.as_str())
        .copied()
        .unwrap_or(0);
    // The column-pause lock, shared, right after the fence and before
    // the definition row or any DDL: the pause state a field reading a
    // paused column is born under (below) is read under it, so a pause
    // either commits before this define reads it or waits for this commit
    // and finds the define in the graph its cascade walks. Held to the
    // commit of this catalog transaction only: the build and backfill a
    // define starts run after it, in transactions of their own.
    crate::locks::lock_column_pauses(
        &*txn,
        pool.schema(),
        crate::locks::ColumnPauseLock::Shared,
        crate::locks::ColumnPauseOp::Define,
    )
    .await?;
    // The authoritative upstream check (`install_definition` runs it
    // earlier, unlocked, as a fail-fast), under the upstreams' definition
    // rows `FOR SHARE`: after the column-pause lock, which a build's start
    // takes before the row it locks `FOR UPDATE` (the lock order
    // [`reject_upstream_mid_build`] cites).
    let mut read_by_define: Vec<&str> = vec![qualified_source.as_str()];
    read_by_define.extend(join_sides.iter().flat_map(JoinSides::joined_tables));
    reject_upstream_mid_build(&*txn, &read_by_define, true).await?;

    // ADR-0011: resolve `def.target`, also bare, to its qualified identity
    // once, here. A target's schema is never search-path-resolved: it is a
    // config-time decision, `target_schema`, or the definition's explicit
    // one. `effective_target_schema` is re-derived from `def` here rather
    // than trusting the parameter, since the test-fixture entry points pass
    // `pool.target_schema()` unmodified.
    //
    // Built with `intake::qualify`, as `qualified_source` is, not
    // `ddl::qualified_target_table`: `qualify` returns the unquoted
    // `schema.table` this module persists and compares (what a chained
    // definition's `resolve_graph_identity_in_txn` reproduces when it names
    // this target), while `qualified_target_table` returns a quoted
    // `"schema"."table"` for DDL text, never equal to it byte for byte.
    let resolved_target_schema = effective_target_schema(&def, target_schema);
    let qualified_target = crate::intake::qualify(resolved_target_schema, &def.target)?;
    // Not in a catalog schema, this instance's or another's. Before
    // any DDL, so nothing is created there.
    reject_target_in_catalog_schema(&*txn, pool.schema(), &qualified_target).await?;
    // The test-fixture entry points (`target_ddl` is `None`) register against
    // a target their caller already created; `install_definition` creates it
    // below, after every check on the definition itself.
    if target_ddl.is_none()
        && let Some(schema) = &def.explicit_target_schema
        && !qualified_table_exists(&*txn, schema, &def.target).await?
    {
        return Err(ValidationError::QualifiedTargetTableNotFound {
            schema: schema.clone(),
            table: def.target.clone(),
        }
        .into());
    }

    // Trellis reads the source (and a `JOIN`'s joined table) as
    // its own role, so row-level security that applies to that role would
    // filter the reads. A table another definition targets is checked for
    // the session's role alone: the target-mutation seam feeds it, no
    // capture function reads it, so the ring's owner never does (see
    // [`super::row_security::Readers::Session`]).
    //
    // Every Trellis session runs with `row_security = off`, so
    // a read fails outright when the policies apply, and this check is what
    // names the table, the role and the fix. It reads only the catalog, so a
    // source that's another definition's not-yet-built target passes here
    // (`to_regclass` finds no table) and is reported by the checks below.
    let mut read_tables = vec![side_read_table(&*txn, &qualified_source).await?];
    for joined in join_sides.iter().flat_map(JoinSides::joined_tables) {
        read_tables.push(side_read_table(&*txn, joined).await?);
    }
    reject_row_security(&*txn, pool.schema(), &read_tables).await?;

    // Every definition's source and target resolve to a `SchemaNode`,
    // created on first reference and keyed on the qualified name
    // (ADR-0011): `public.posts` and `archive.posts` are never one node.
    let source_node = resolve_node_in_txn(&txn, &qualified_source, NodeKind::Source).await?;
    let target_node = resolve_node_in_txn(&txn, &qualified_target, NodeKind::Target).await?;

    // Reject the definition if its `Source` edge would close a cycle in the
    // table-level dependency graph, transitively through the edges already
    // persisted, as this transaction sees `schema_edges`. Concurrent defines
    // can't close one between them: the node upserts above hold both
    // tables' `schema_nodes` rows until commit, so two defines that share a
    // table run one after the other or deadlock, and a target a committed
    // definition reads is refused (`reject_target_name_with_readers`).
    reject_if_table_cycle(&txn, &qualified_source, &qualified_target).await?;

    // A transform's `FROM` is a `Source` edge from its source node to its
    // target node, so `dependents_of` walks the graph rather than matching
    // `transform_definitions.source_table` strings.
    persist_edge_in_txn(&txn, source_node.id, target_node.id, EdgeKind::Source).await?;

    // Each of a JOIN's joined tables is a `Join` edge into the target,
    // checked for a cycle on its own. Self-joins are refused, so none
    // collides with the `Source` edge.
    for joined in join_sides.iter().flat_map(JoinSides::joined_tables) {
        let joined_node = resolve_node_in_txn(&txn, joined, NodeKind::Source).await?;
        reject_if_table_cycle(&txn, joined, &qualified_target).await?;
        persist_edge_in_txn(&txn, joined_node.id, target_node.id, EdgeKind::Join).await?;
    }

    // Reject a target whose bare table name another definition's target
    // already has under a different schema. `target_table`'s own `unique`
    // constraint only covers the qualified spelling, and every
    // `split_part(target_table, '.', 2)`-keyed read
    // ([`definition_by_target`], `status` and quarantine addressing) assumes
    // the bare name is unique: `definition_by_target` would splice two
    // colliding definitions' rows into one `TransformDef` rather than
    // error. The check has no branch on `def.explicit_target_schema`: an
    // explicitly qualified target collides the same way, since ADR-0003's
    // `transform.column` addressing parses on the first `.` and can't name
    // a schema.
    if let Some(row) = txn
        .query_opt(
            "select target_table from transform_definitions \
             where split_part(target_table, '.', 2) = $1 and target_table <> $2 \
             limit 1",
            &[&def.target, &qualified_target],
        )
        .await?
    {
        let existing: String = row.get(0);
        return Err(CatalogError::TargetTableSuffixCollision {
            target: def.target.clone(),
            requested: qualified_target,
            existing: Some(existing),
        });
    }

    // Fail fast on a source with no usable key, before the definition is
    // persisted.
    //
    // Placed after node/edge resolution and the cycle and collision checks,
    // though it doesn't depend on `qualified_target`: a chained definition's
    // source can name another definition's target that isn't built yet
    // (`resolve_graph_identity_in_txn`'s fallback), and every check above
    // reads only this transaction's catalog rows. This is the first read of
    // the live relation; any earlier, it would turn a
    // [`ValidationError::TableCycle`] or
    // [`CatalogError::TargetTableSuffixCollision`] into a confusing
    // `DdlError::NoPrimaryKey`.
    //
    // Run against `txn`, not a second pooled connection: mid-transaction,
    // taking another connection risks a pool-exhaustion deadlock and would
    // read the source's shape on a different snapshot than the checks
    // around it.
    //
    // Every key-space, not just `OneToOne`: live apply reads an aggregate's
    // source key too, and `quarantine::classify` halts the table's readers
    // on a key type it refuses. The same checks every resume runs again
    // ([`validate_live_schema`]).
    let tables = match &join_sides {
        Some(sides) => sides.read_tables(),
        None => vec![(qualified_source.as_str(), None)],
    };
    validate_live_schema(&txn, pool.schema(), &def, &tables, None).await?;

    // Registration creates the target here, in the transaction
    // that records the definition, so a failure anywhere after this rolls the
    // table back with the catalog row. Placed after every check on the
    // definition itself, so a definition that's wrong in its own right (a
    // table cycle, a target-suffix collision, an unkeyed source) reports
    // that, not the incidental fact that its target name is taken: a
    // cycle-closing target always already exists as a table.
    if let Some(ddl) = target_ddl {
        create_target_in_txn(
            &txn,
            resolved_target_schema,
            &def.target,
            &qualified_target,
            ddl,
            def.adopt_target,
        )
        .await?;
    }
    // Trellis writes the target as the role each worker connects
    // as, and policies that apply to it would filter those writes. The table
    // was just created, as the session's role with RLS off, so this only
    // fires when DDL around the creation (an event trigger) forced RLS on it
    // or handed it to another owner. The session's role stands in for the
    // workers' (see [`super::row_security`]).
    reject_row_security(
        &*txn,
        pool.schema(),
        &[(
            qualified_target.clone(),
            super::row_security::Readers::Target,
        )],
    )
    .await?;

    let (type_keys, type_vals) = encode_type_map(source_columns);

    let status_text = status.as_str();

    // `transform_definitions_target_suffix_idx` backs the pre-check above
    // against two concurrent defines of one bare target name in different
    // schemas: the pre-check's `select` can't see the other transaction's
    // uncommitted insert. A unique violation of that index on the insert
    // below means the other transaction committed first, and is translated
    // into the same [`CatalogError::TargetTableSuffixCollision`], with
    // `existing: None`: the failed insert aborted this transaction, so it
    // can't look up what it lost to.
    //
    // A JOIN's joined table at position 1 and its column types beside the
    // source's; each later position is a row of `definition_join_tables`.
    let joined_types = join_sides
        .as_ref()
        .map(JoinSides::joined_value_types)
        .unwrap_or_default();
    let (join_keys, join_vals) = joined_types
        .first()
        .map(encode_type_map)
        .unwrap_or_default();
    let joined_tables: Vec<&str> = join_sides
        .iter()
        .flat_map(JoinSides::joined_tables)
        .collect();
    let join_table = joined_tables.first().copied();
    // The key of each table it keys by, which every later read of their
    // identities keeps to: first, so the floor's key types, the
    // recorded key types and everything after read a declared `KEY`
    // (ADR-0026), not the table's primary key.
    super::recorded_keys::record(
        &*txn,
        &def,
        &qualified_source,
        &joined_tables,
        &qualified_target,
    )
    .await?;
    // ADR-0024: the oldest release that can run what this define writes,
    // over the column types it was just validated against.
    let floor = super::floor::of_live(
        &*txn,
        pool.floors(),
        &def,
        &qualified_source,
        &joined_tables,
    )
    .await?
    .to_string();
    let id: i64 = match txn
        .query_one(
            "insert into transform_definitions
                (target_table, source_table, source_version, definition_text, source_columns, status,
                 grammar_version, join_table, join_columns, floor_version)
             values ($1, $2, $3, $4, jsonb_object($5::text[], $6::text[]), $7, $8, $9,
                     case when $9::text is null then null
                          else jsonb_object($10::text[], $11::text[]) end, $12)
             returning id",
            &[
                &qualified_target,
                &qualified_source,
                &version,
                &source_text,
                &type_keys,
                &type_vals,
                &status_text,
                &restoring.map_or_else(|| grammar::stamp(source_text), |r| r.grammar_version),
                &join_table,
                &join_keys,
                &join_vals,
                &floor,
            ],
        )
        .await
    {
        Ok(row) => row.get(0),
        Err(err) if is_target_suffix_index_violation(&err) => {
            return Err(CatalogError::TargetTableSuffixCollision {
                target: def.target.clone(),
                requested: qualified_target,
                existing: None,
            });
        }
        Err(err) => return Err(err.into()),
    };
    // The type of each key column now, the one the target and
    // ledger are built from, for the staging worker's
    // capture pass to compare against (`super::key_types`).
    let further: Vec<(&str, HashMap<String, ValueType>)> = joined_tables
        .iter()
        .copied()
        .zip(joined_types.iter().cloned())
        .skip(1)
        .collect();
    insert_further_joined(&*txn, id, &further).await?;
    super::key_types::record_definition(&*txn, id, &def, &qualified_source, &joined_tables, false)
        .await?;
    // An aggregate outside the admitted set is refused by
    // family, whatever its arguments' types were when `validate` ran.
    check_aggregate_admitted(&*txn, &def, &qualified_source).await?;
    // A JOIN's or a group-basis aggregate's hidden tables, created empty
    // with its row.
    let (schema, join) = (pool.schema(), join_sides.as_ref());
    create_hidden_tables(
        &txn,
        schema,
        id,
        &def,
        &qualified_source,
        source_columns,
        join,
        false,
    )
    .await?;

    // A field reading a column paused now is paused at birth, so
    // the build this registration starts leaves it out rather than writing
    // the column's frozen value. The source's fence above is the one a pause
    // of this definition's fields bumps, so this takes no second one. Only a
    // 1-1 plan holds a paused column out; an aggregate or `JOIN` reading one
    // reports `catching_up` instead (`reported_statuses_with_causes`).
    if matches!(def.key_space, KeySpace::OneToOne) {
        let upstreams = definition_targets_read(&*txn, &qualified_source).await?;
        let all_fields: Vec<String> = def.fields.iter().map(|f| f.name.clone()).collect();
        pause_readers_of_paused_columns(
            &*txn,
            &def.target,
            &def,
            &all_fields,
            &qualified_source,
            &upstreams,
            false,
        )
        .await?;
    }

    if let Some(restoring) = restoring {
        txn.execute(
            &format!("delete from {} where ordinal = $1", restoring.queue),
            &[&restoring.ordinal],
        )
        .await?;
    }

    txn.commit().await?;

    Ok(Definition {
        id,
        source_version: version,
        def,
        source_columns: source_columns.clone(),
        status,
        source_table: qualified_source,
        target_table: qualified_target,
    })
}

/// Creates a definition's target table inside the registration transaction
/// `txn`, running `ddl` ([`install_definition`]'s rendered `create table`) —
/// unless a relation named `schema.table` already exists, which is refused
/// with [`CatalogError::TargetTableExists`] and left untouched.
///
/// Any relation kind counts (table, view, materialized view, foreign table,
/// and also an index or sequence, which would collide just the same), and so
/// does another definition's target: that one is Trellis's own, but it
/// belongs to that definition, not this one. The check is a clean error for
/// the common case; a concurrent registration that creates the same name
/// between the check and the `create table` fails the DDL instead, which
/// [`is_relation_name_taken`] maps to the same error.
///
/// With `adopt` (`ADOPT EXISTING TABLE`), the target's own name is expected
/// to be taken instead: [`super::adopt::adopt_in_txn`] adopts the table
/// there or refuses it, and only the ledger's name has to be free.
async fn create_target_in_txn(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    table: &str,
    qualified_target: &str,
    ddl: &TargetTableDdl,
    adopt: bool,
) -> Result<(), CatalogError> {
    let already_exists = |taken: &str| CatalogError::TargetTableExists {
        table: if taken == table {
            qualified_target.to_string()
        } else {
            format!("{schema}.{taken}")
        },
    };
    // `ddl` also creates a 1-1 target's ledger, which Trellis owns
    // just the same, so its name has to be free too.
    let ledger = super::ledger::ledger_table_name(table);
    let names: &[&str] = if adopt {
        &[ledger.as_str()]
    } else {
        &[table, ledger.as_str()]
    };
    let taken: Option<String> = txn
        .query_opt(
            "select c.relname::text from pg_catalog.pg_class c \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where n.nspname = $1 and c.relname = any($2) \
             order by c.relname = $3 desc limit 1",
            &[&schema, &names, &table],
        )
        .await?
        .map(|row| row.get(0));
    if let Some(taken) = taken {
        return Err(already_exists(&taken));
    }
    // Not a name another definition reads: that reader would read
    // the new target and keep what it derived from the table that had it.
    // After the check above, so a table still at the name is reported as
    // taken; an adopted one is refused here.
    reject_target_name_with_readers(txn, qualified_target).await?;
    if adopt {
        // Another definition's target is Trellis's already: two definitions
        // can't share one (its ledger, for a 1-1 target, is refused above).
        let defined: bool = txn
            .query_one(
                "select exists (select from transform_definitions where target_table = $1)",
                &[&qualified_target],
            )
            .await?
            .get(0);
        if defined {
            return Err(already_exists(table));
        }
        return match super::adopt::adopt_in_txn(txn, schema, table, ddl).await {
            Ok(()) => Ok(()),
            Err(super::adopt::AdoptError::Refused(refusal)) => {
                Err(CatalogError::TargetNotAdoptable {
                    table: qualified_target.to_string(),
                    refusal,
                })
            }
            Err(super::adopt::AdoptError::Db(err)) if is_relation_name_taken(&err) => {
                Err(already_exists(&ledger))
            }
            Err(super::adopt::AdoptError::Db(err)) => Err(err.into()),
        };
    }
    match txn.batch_execute(&ddl.create_sql()).await {
        Ok(()) => Ok(()),
        Err(err) if is_relation_name_taken(&err) => Err(already_exists(table)),
        Err(err) => Err(CatalogError::Ddl(err.into())),
    }
}

/// Whether a failed `create table` failed because its name was taken.
/// `duplicate_table` covers a relation that was already visible; a
/// concurrent creator that committed while this `create table` waited on it
/// instead trips the unique index on `pg_type` (or `pg_class`) directly, as a
/// plain `unique_violation` naming that system index.
fn is_relation_name_taken(err: &tokio_postgres::Error) -> bool {
    let Some(db_err) = err.as_db_error() else {
        return false;
    };
    *db_err.code() == tokio_postgres::error::SqlState::DUPLICATE_TABLE
        || (*db_err.code() == tokio_postgres::error::SqlState::UNIQUE_VIOLATION
            && matches!(
                db_err.constraint(),
                Some("pg_type_typname_nsp_index" | "pg_class_relname_nsp_index")
            ))
}

/// Whether `err` is a unique violation of
/// `transform_definitions_target_suffix_idx` specifically: how
/// [`create_definition_inner`]'s insert tells a concurrent define winning
/// the bare-target-name race from any other violation the insert can raise
/// (`transform_definitions_target_table_key`, an exact duplicate, stays a
/// raw [`CatalogError::Db`]). Matched by constraint name, since the
/// SQLSTATE alone can't distinguish the two.
fn is_target_suffix_index_violation(err: &tokio_postgres::Error) -> bool {
    let Some(db_err) = err.as_db_error() else {
        return false;
    };
    *db_err.code() == tokio_postgres::error::SqlState::UNIQUE_VIOLATION
        && db_err.constraint() == Some("transform_definitions_target_suffix_idx")
}

/// One registered definition, as [`capture_readers`] reads it.
#[derive(Debug)]
pub(crate) struct CaptureReaderRow {
    pub id: i64,
    /// The qualified `source_table`.
    pub source: String,
    pub def: TransformDef,
    /// A `schema_changed` marker paused it (`staging::schema_change`,
    /// `capture_failures`).
    pub capture_failed: bool,
    /// The stamp its paused message was written at
    /// (`capture_failures.refresh_stamp`, `staging::pause_message`).
    pub refresh_stamp: Option<String>,
    /// It is paused or quarantined ([`StoredStatus::is_frozen`]).
    pub frozen: bool,
    /// The qualified `target_table`.
    pub target: String,
    /// A `JOIN`'s qualified joined tables, by position; empty for any
    /// other definition.
    pub joined: Vec<String>,
}

/// Every registered definition ([`CaptureReaderRow`]).
/// This is the whole input `crate::capture::columns`
/// needs to decide which columns a table's capture trigger images.
///
/// Definitions in every status count. A table is captured from the moment
/// something registers a reader of it, before that reader builds, and a
/// paused or quarantined reader still needs its columns when it resumes.
/// The exceptions read nothing and are left out: a definition this binary
/// can't run (ADR-0024 rule 3: its floor or its grammar is newer), which is
/// never parsed and resumes only under a release that runs it, whose capture
/// it then widens; and one older than the grammar window (ADR-0018), or
/// whose stored text this release refuses, which attaching paused for good,
/// its fix a drop and a fresh define.
pub(crate) async fn capture_readers(
    client: &impl GenericClient,
    floors: &Floors,
) -> Result<Vec<CaptureReaderRow>, CatalogError> {
    client
        .query_typed(
            &format!(
                "select d.id, d.source_table, d.definition_text, \
                    exists (select 1 from capture_failures f where f.transform_id = d.id), \
                    d.target_table, d.grammar_version, {}, d.floor_version, \
                    (select f.refresh_stamp from capture_failures f where f.transform_id = d.id), \
                    d.status <> all($1) \
             from transform_definitions d order by d.id",
                joined_tables_array_sql("d")
            ),
            &[(&StoredStatus::dispatchable(), Type::TEXT_ARRAY)],
        )
        .await?
        .into_iter()
        .filter_map(
            |row| match grammar::load_stored(floors, row.get(2), row.get(5), row.get(7)) {
                Ok(Some(def)) => Some(Ok(CaptureReaderRow {
                    id: row.get(0),
                    source: row.get(1),
                    def,
                    capture_failed: row.get(3),
                    refresh_stamp: row.get(8),
                    frozen: row.get(9),
                    target: row.get(4),
                    joined: row.get(6),
                })),
                Ok(None) | Err(ParseError::GrammarVersionTooOld { .. }) => None,
                // Stored text this release refuses: attaching paused it with a
                // capture failure (`grammar::pause_unloadable_in`), and like
                // a too-old definition its fix is a drop and a fresh define.
                Err(_) if row.get::<_, bool>(3) => None,
                Err(e) => Some(Err(e.into())),
            },
        )
        .collect::<Result<Vec<_>, CatalogError>>()
}

/// The schemas a bare source name in a definition resolves through, in order
/// (ADR-0011): Trellis's own schema, the configured target schema, then
/// `public`, as `pool`'s configuration names them.
///
/// This is an explicit list rather than the session's `search_path`, which
/// holds Trellis's schema alone ([`crate::pool::search_path_sql`]), so that
/// narrowing the path to keep user objects out of Trellis's SQL doesn't
/// change which table a bare `FROM orders` finds.
pub(crate) fn bare_name_schemas(pool: &Pool) -> Vec<String> {
    vec![
        pool.schema().to_string(),
        pool.target_schema().to_string(),
        "public".to_string(),
    ]
}

/// The bare-name lookup [`resolve_source_schema_in_txn`] and
/// [`resolve_source_schema`] run, with the name as `$1` and
/// [`bare_name_schemas`] as `$2`: the first of those schemas, in order, that
/// the role has `USAGE` on and that holds a table by that name the role can
/// see in `information_schema.tables`. The `USAGE` filter is the one
/// `current_schemas(false)` applies to a session's path.
const BARE_NAME_LOOKUP_SQL: &str = "select table_schema::text from information_schema.tables \
     where table_name = $1 and table_schema::text = any($2::text[]) \
       and pg_catalog.has_schema_privilege(table_schema::text, 'USAGE') \
     order by pg_catalog.array_position($2::text[], table_schema::text) \
     limit 1";

/// Resolves `source_table`'s schema the way Postgres would resolve the bare
/// name on a path of `schemas` ([`bare_name_schemas`]): the first of them
/// that has a table by that name.
///
/// **Only call this on a bare name freshly parsed from a definition's
/// text** (ADR-0011): `def.source`, never a value read back from
/// `transform_definitions.source_table` or
/// `source_table_versions.source_table`. Those hold the qualified result,
/// and a qualified `schema.table` never matches the lookup's bare
/// `table_name` filter, so the call would always return
/// [`CatalogError::SourceTableNotFound`].
async fn resolve_source_schema_in_txn(
    txn: &tokio_postgres::Transaction<'_>,
    schemas: &[String],
    source_table: &str,
) -> Result<String, CatalogError> {
    let row = txn
        .query_opt(BARE_NAME_LOOKUP_SQL, &[&source_table, &schemas])
        .await?;
    row.map(|row| row.get(0))
        .ok_or_else(|| CatalogError::SourceTableNotFound(source_table.to_string()))
}

/// Resolves a *bare* table name to its `schema.table` identity for the
/// `schema_nodes`/`schema_edges` graph (ADR-0011).
/// [`create_definition_inner`] calls it once, before touching the graph:
/// the node resolutions, [`reject_if_table_cycle`] and the persisted
/// `source_table` all share its result.
///
/// 1. `table` physically exists: [`resolve_source_schema_in_txn`]'s walk of
///    [`bare_name_schemas`] finds it.
/// 2. Otherwise `table` may be another definition's persisted target that
///    has no physical table (the test-fixture entry points
///    [`create_definition`]/[`create_definition_without_backfill`] expect
///    their caller to create it, and some tests don't). It is found by
///    `split_part(target_table, '.', 2) = table`, never ambiguous since
///    [`CatalogError::TargetTableSuffixCollision`] keeps bare target names
///    unique.
///
/// Step 2 is what lets resolution run before [`reject_if_table_cycle`],
/// which needs qualified names: a definition that closes a cycle and names
/// an unbuilt chained source still resolves, reaches the cycle check, and
/// reports [`ValidationError::TableCycle`] rather than not-found.
///
/// Only call this on a bare name freshly parsed from a definition's text,
/// as for [`resolve_source_schema_in_txn`].
async fn resolve_graph_identity_in_txn(
    txn: &tokio_postgres::Transaction<'_>,
    schemas: &[String],
    table: &str,
) -> Result<String, CatalogError> {
    match resolve_source_schema_in_txn(txn, schemas, table).await {
        Ok(schema) => Ok(crate::intake::qualify(&schema, table)?),
        Err(CatalogError::SourceTableNotFound(_)) => {
            let row = txn
                .query_opt(
                    "select target_table from transform_definitions \
                     where split_part(target_table, '.', 2) = $1 \
                     limit 1",
                    &[&table],
                )
                .await?;
            match row {
                Some(row) => Ok(row.get(0)),
                None => Err(CatalogError::SourceTableNotFound(table.to_string())),
            }
        }
        Err(err) => Err(err),
    }
}

/// Pooled (non-transaction) counterpart to [`resolve_graph_identity_in_txn`]
/// — same two-step resolution (physical [`bare_name_schemas`] lookup, falling back
/// to a definition's own bare target-suffix), for callers outside a
/// catalog-owned transaction. Step 2 matters to a bare name that is another
/// definition's target outside the bare-name schemas — a `FROM <target>`
/// written bare. A caller that already holds a definition's qualified
/// `target_table` must use it directly rather than resolve its bare suffix
/// here: step 1 returns the first match on the schema list, which can be an
/// unrelated table of the same name. (`staging::apply::compute`'s
/// `qualified_schema_node_key` also routes a bare ring `src_table` through
/// here; the ring itself holds qualified names.)
pub(crate) async fn resolve_graph_identity(
    pool: &Pool,
    table: &str,
) -> Result<String, CatalogError> {
    match resolve_source_schema(pool, table).await {
        Ok(schema) => Ok(crate::intake::qualify(&schema, table)?),
        Err(CatalogError::SourceTableNotFound(_)) => {
            let client = pool.get().await?;
            let row = client
                .query_opt(
                    "select target_table from transform_definitions \
                     where split_part(target_table, '.', 2) = $1 \
                     limit 1",
                    &[&table],
                )
                .await?;
            match row {
                Some(row) => Ok(row.get(0)),
                None => Err(CatalogError::SourceTableNotFound(table.to_string())),
            }
        }
        Err(err) => Err(err),
    }
}

/// The target schema `def` resolves against (ADR-0011): an explicit
/// `TRANSFORM <schema>.<target>` ([`TransformDef::explicit_target_schema`])
/// overrides `target_schema` (`Config::target_schema`, or the caller's
/// override); a bare target uses `target_schema`.
pub(crate) fn effective_target_schema<'a>(
    def: &'a TransformDef,
    target_schema: &'a str,
) -> &'a str {
    def.explicit_target_schema
        .as_deref()
        .unwrap_or(target_schema)
}

/// Pooled counterpart to [`resolve_source_schema_in_txn`], the
/// physical-lookup step of [`resolve_graph_identity`]: the same walk of
/// [`bare_name_schemas`], the same [`CatalogError::SourceTableNotFound`] on
/// no match.
async fn resolve_source_schema(pool: &Pool, source_table: &str) -> Result<String, CatalogError> {
    let client = pool.get().await?;
    let row = client
        .query_opt(
            BARE_NAME_LOOKUP_SQL,
            &[&source_table, &bare_name_schemas(pool)],
        )
        .await?;
    row.map(|row| row.get(0))
        .ok_or_else(|| CatalogError::SourceTableNotFound(source_table.to_string()))
}

/// Refuses `table` with [`CatalogError::TableNotAccessible`] when it exists
/// but the role this session runs as can't use it. `schemas` is where to
/// look, in order: the one schema a qualified reference spelled, or, for a
/// bare name, [`bare_name_schemas`], whether or not the role has `USAGE` on
/// them.
///
/// The lookup reads `pg_class` and `pg_namespace`, which show every relation
/// whatever the role's privileges, because the two places a name resolves
/// through hide exactly the tables this is for: `current_schemas` leaves out
/// a schema the role lacks `USAGE` on, and `information_schema.tables` a
/// table it holds no privilege on. "Holds a privilege" is
/// `information_schema.tables`' own test, so a table this passes is one that
/// view shows.
///
/// `Ok(())` when nothing by that name exists in those schemas, or the first
/// one the path reaches is usable: the caller's own not-found (or whatever
/// else it found) stands. Define paths call this only once a name failed to
/// resolve, or on a qualified name before reading it, so a name that
/// resolves never costs the lookup; and the runtime's own resolution
/// ([`resolve_graph_identity`]) never calls it.
pub(crate) async fn reject_inaccessible_table(
    client: &impl GenericClient,
    schemas: &[String],
    table: &str,
) -> Result<(), CatalogError> {
    let Some(row) = client
        .query_opt(
            "select n.nspname::text, current_user::text, pg_get_userbyid(c.relowner)::text, \
                    has_schema_privilege(n.oid, 'USAGE'), \
                    pg_has_role(c.relowner, 'USAGE') \
                      or has_table_privilege(c.oid, \
                           'SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER') \
                      or has_any_column_privilege(c.oid, 'SELECT, INSERT, UPDATE, REFERENCES') \
             from pg_catalog.pg_class c \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where c.relname::text = $1 and n.nspname::text = any($2) \
               and c.relkind in ('r', 'p', 'v', 'f') \
             order by array_position($2, n.nspname::text) \
             limit 1",
            &[&table, &schemas],
        )
        .await?
    else {
        return Ok(());
    };
    // The privilege functions return null for a table or schema dropped
    // since the scan above read it: the caller's not-found stands.
    let (Some(has_schema_usage), Some(has_table_privilege)) =
        (row.get::<_, Option<bool>>(3), row.get::<_, Option<bool>>(4))
    else {
        return Ok(());
    };
    if has_schema_usage && has_table_privilege {
        return Ok(());
    }
    let schema: String = row.get(0);
    Err(CatalogError::TableNotAccessible {
        table: format!("{schema}.{table}"),
        role: row.get(1),
        owner: row.get(2),
        lacks_schema_usage: !has_schema_usage,
        lacks_table_privilege: !has_table_privilege,
    })
}

/// [`resolve_source_for_install`] for a definition being defined: a bare
/// source that doesn't resolve because the role can't see it is refused as
/// [`CatalogError::TableNotAccessible`] rather than not found.
async fn resolve_source_to_define(pool: &Pool, def: &TransformDef) -> Result<String, CatalogError> {
    match resolve_source_for_install(pool, def).await {
        Err(err @ CatalogError::SourceTableNotFound(_)) => {
            reject_inaccessible_table(&**pool.get().await?, &bare_name_schemas(pool), &def.source)
                .await?;
            Err(err)
        }
        result => result,
    }
}

/// Confirms an explicitly qualified `FROM <schema>.<table>` names a table the
/// role can use and that exists, refusing it as
/// [`CatalogError::TableNotAccessible`] or
/// [`ValidationError::QualifiedSourceTableNotFound`]. The privilege check
/// runs first: a role without `USAGE` on the schema still finds the table in
/// `information_schema.tables`, and one without any privilege on the table
/// doesn't.
async fn confirm_qualified_source(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
) -> Result<(), CatalogError> {
    reject_inaccessible_table(client, &[schema.to_string()], table).await?;
    if !qualified_table_exists(client, schema, table).await? {
        return Err(ValidationError::QualifiedSourceTableNotFound {
            schema: schema.to_string(),
            table: table.to_string(),
        }
        .into());
    }
    Ok(())
}

/// Refuses a 1-1 field named after one of `qualified_source`'s primary key
/// columns — see [`reject_primary_key_named_fields`]. Every key
/// column is a source column, so the key is only introspected when some field
/// shares a name with one of `source_columns`: a definition with none costs
/// no query.
async fn reject_fields_named_after_primary_key(
    client: &impl GenericClient,
    qualified_source: &str,
    declared: Option<&[String]>,
    fields: &[FieldDef],
    source_columns: &HashMap<String, ValueType>,
) -> Result<(), CatalogError> {
    if !fields.iter().any(|f| source_columns.contains_key(&f.name)) {
        return Ok(());
    }
    // A declared `KEY` names the key's columns itself; whether an index
    // backs it is the define's check (`source_key::admitted_key`).
    let pk = match declared {
        Some(key) => key.to_vec(),
        None => ddl::source_primary_key_in_txn(client, qualified_source)
            .await
            .map_err(CatalogError::Ddl)?
            .into_iter()
            .map(|c| c.name)
            .collect(),
    };
    let pk_names: Vec<&str> = pk.iter().map(String::as_str).collect();
    reject_primary_key_named_fields(fields, &pk_names)?;
    Ok(())
}

/// Refuses a 1-1 target (of a plain transform or a 1-1 `JOIN`) that would
/// hold more columns than Postgres allows in a table: the source's primary
/// key of `key_columns` columns, then one column per field. The key's width is
/// the source's, which validation doesn't see.
fn check_one_to_one_target_width(key_columns: usize, fields: usize) -> Result<(), ValidationError> {
    super::validate::check_table_width(|| "the target table".to_string(), key_columns + fields)
}

/// How many columns a target of `relnatts` attributes (dropped ones
/// included) would hold once an `ALTER TRANSFORM` drops `drops` and adds
/// `adds` fields, when that is more than Postgres allows in a table: the
/// width and how many of those columns are dropped ones. `live` is the
/// target's columns now, by name.
///
/// A column that is dropped keeps its attribute number (`relnatts` never
/// shrinks), so it counts against the limit until the table is created again,
/// and a column an edit drops counts the same from then on. The edit drops
/// its columns before it adds any, so an `ADD` creates a column unless the
/// target still has one of that name once the drops are made (`add column if
/// not exists`): `DROP z, ADD ... AS z` creates a new `z`.
fn alter_target_overflow(
    relnatts: usize,
    live: &HashSet<String>,
    drops: &[String],
    adds: &[FieldDef],
) -> Option<(usize, usize)> {
    let kept = live.iter().filter(|c| !drops.contains(*c)).count();
    let new = adds
        .iter()
        .filter(|f| !live.contains(&f.name) || drops.contains(&f.name))
        .count();
    let after_edit = kept + new;
    if after_edit > super::validate::TABLE_MAX_COLUMNS {
        return Some((after_edit, 0));
    }
    let attributes = relnatts + new;
    (attributes > super::validate::TABLE_MAX_COLUMNS)
        .then_some((attributes, attributes - after_edit))
}

/// [`alter_target_overflow`] for the target `target_ident` (quoted and
/// qualified), as it is now: refuses an edit that would give it more columns
/// than Postgres allows, before the edit changes anything.
async fn check_alter_target_width(
    client: &impl GenericClient,
    target_ident: &str,
    adds: &[FieldDef],
    drops: &[String],
) -> Result<(), CatalogError> {
    if adds.is_empty() {
        return Ok(());
    }
    let relnatts: i16 = client
        .query_one(
            "select relnatts from pg_catalog.pg_class where oid = $1::text::regclass",
            &[&target_ident],
        )
        .await?
        .get(0);
    let live: HashSet<String> = client
        .query(
            "select attname::text from pg_catalog.pg_attribute \
             where attrelid = $1::text::regclass and attnum > 0 and not attisdropped",
            &[&target_ident],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    if let Some((columns, dropped)) =
        alter_target_overflow(usize::try_from(relnatts).unwrap_or(0), &live, drops, adds)
    {
        return Err(ValidationError::TableTooWide {
            table: "the target table".to_string(),
            columns,
            limit: super::validate::TABLE_MAX_COLUMNS,
            dropped,
        }
        .into());
    }
    Ok(())
}

/// The schema half of a qualified `schema.table` name.
fn schema_of(qualified: &str) -> Option<&str> {
    qualified.split_once('.').map(|(schema, _)| schema)
}

/// [`validate`] for a definition whose source resolved to `qualified_source`:
/// a three-part qualified column must name that schema, and an
/// ambiguous-name refusal spells it in the qualified names it suggests.
fn validate_with_source(
    def: &TransformDef,
    source_columns: &HashMap<String, ValueType>,
    qualified_source: &str,
) -> Result<(), ValidationError> {
    let schema = schema_of(qualified_source);
    validate(def, source_columns).map_err(|err| match schema {
        Some(schema) => err.with_source_schema(schema),
        None => err,
    })?;
    validate_qualified_columns(def, source_columns, schema)
}

/// [`validate`] for a definition being defined, before its source is
/// resolved. Resolves the source only to spell its schema in an
/// ambiguous-name refusal; a definition that fails some other
/// way, or passes, never resolves it here.
///
/// A `JOIN` definition is checked against its tables' live columns instead
/// ([`JoinSides::resolve`], [`super::validate::validate_join`]), and its
/// tables are returned as resolved.
async fn validate_for_define(
    pool: &Pool,
    def: &TransformDef,
    source_columns: &HashMap<String, ValueType>,
) -> Result<Option<JoinSides>, CatalogError> {
    if let KeySpace::Join(_) | KeySpace::JoinOneToOne(_) = &def.key_space {
        let sides = JoinSides::resolve(pool, def).await?;
        super::validate::validate_join(def, &sides.from_columns, &sides.joined_column_maps())?;
        reject_virtual_join_reads(def, &sides)?;
        if super::join::is_one_to_one(def) {
            let client = pool.get().await?;
            super::join_one_to_one::check_define(
                &**client,
                pool.floors(),
                def,
                &sides.joined_tables().collect::<Vec<_>>(),
            )
            .await?;
        }
        return Ok(Some(sides));
    }
    match validate(def, source_columns) {
        Err(err @ ValidationError::AmbiguousColumnReference(_)) => {
            let err = match resolve_source_for_install(pool, def).await {
                Ok(qualified) => match schema_of(&qualified) {
                    Some(schema) => err.with_source_schema(schema),
                    None => err,
                },
                Err(_) => err,
            };
            Err(err.into())
        }
        Err(err @ ValidationError::ExtremesWithoutSourceIndex { .. }) => {
            let err = match resolve_source_for_install(pool, def).await {
                Ok(qualified) => {
                    // A `MIN`/`MAX` of another transform's target is refused
                    // as that, never with an index to create on the target.
                    check_aggregate_admitted(&**pool.get().await?, def, &qualified).await?;
                    match schema_of(&qualified) {
                        Some(schema) => err.with_source_schema(schema),
                        None => err,
                    }
                }
                Err(_) => err,
            };
            Err(err.into())
        }
        result => Ok(result.map(|()| None)?),
    }
}

/// The tables of a `JOIN` definition, resolved to their qualified
/// identities, with their live columns as
/// [`super::validate::validate_join`] reads them.
#[derive(Debug, Clone)]
pub(crate) struct JoinSides {
    /// The `FROM` table.
    pub from: String,
    pub from_columns: HashMap<String, JoinColumnInfo>,
    /// The `FROM` table's virtual generated columns, from the same read.
    pub from_virtual: VirtualColumns,
    /// Every joined table, by position: index 0 is position 1. Never empty.
    pub joined: Vec<JoinedSide>,
}

/// One joined table of a [`JoinSides`].
#[derive(Debug, Clone)]
pub(crate) struct JoinedSide {
    /// The qualified table.
    pub table: String,
    pub columns: HashMap<String, JoinColumnInfo>,
    /// Its virtual generated columns, from the same read.
    pub virtual_columns: VirtualColumns,
}

impl JoinedSide {
    /// Its column types, as `transform_definitions.join_columns` (position
    /// 1) and `definition_join_tables.columns` record them.
    pub(crate) fn value_types(&self) -> HashMap<String, ValueType> {
        self.columns
            .iter()
            .map(|(name, info)| (name.clone(), info.value_type))
            .collect()
    }
}

impl JoinSides {
    /// Resolves every table of `def` the way a `FROM` resolves (an explicit
    /// schema is confirmed, a bare name walks `search_path`) and reads their
    /// columns.
    async fn resolve(pool: &Pool, def: &TransformDef) -> Result<JoinSides, CatalogError> {
        let Some(join) = super::join::spec(def) else {
            panic!("JoinSides::resolve called on a definition that isn't a JOIN");
        };
        let from = resolve_source_for_install(pool, def).await?;
        let mut joined = Vec::with_capacity(join.joins.len());
        for table in &join.joins {
            joined.push(match &table.explicit_right_schema {
                Some(schema) => {
                    confirm_qualified_source(&**pool.get().await?, schema, &table.right).await?;
                    crate::intake::qualify(schema, &table.right)?
                }
                None => resolve_graph_identity(pool, &table.right).await?,
            });
        }
        let client = pool.get().await?;
        JoinSides::read(&**client, from, joined).await
    }

    /// Reads the live columns of the already-qualified `from` and each of
    /// `joined`, by position.
    pub(crate) async fn read(
        client: &impl GenericClient,
        from: String,
        joined: Vec<String>,
    ) -> Result<JoinSides, CatalogError> {
        assert!(!joined.is_empty(), "a JOIN joins at least one table");
        let from_live = LiveTable::read(client, &from).await?;
        let (from_columns, from_virtual) = (from_live.typed(), from_live.virtual_columns);
        let mut sides = Vec::with_capacity(joined.len());
        for table in joined {
            let live = LiveTable::read(client, &table).await?;
            sides.push(JoinedSide {
                table,
                columns: live.typed(),
                virtual_columns: live.virtual_columns,
            });
        }
        Ok(JoinSides {
            from,
            from_columns,
            from_virtual,
            joined: sides,
        })
    }

    /// The joined table at position 1. A two-table marker, like
    /// [`super::join::first_joined`]: a caller that handles every joined
    /// table iterates [`JoinSides::joined`].
    pub(crate) fn first_joined(&self) -> &JoinedSide {
        &self.joined[0]
    }

    /// The live columns of `side`'s table.
    pub(crate) fn columns(&self, side: super::join::Side) -> &HashMap<String, JoinColumnInfo> {
        match side {
            super::join::Side::From => &self.from_columns,
            super::join::Side::Joined(position) => &self.joined[position.index()].columns,
        }
    }

    /// Each joined table's live columns, by position.
    pub(crate) fn joined_column_maps(&self) -> Vec<&HashMap<String, JoinColumnInfo>> {
        self.joined.iter().map(|side| &side.columns).collect()
    }

    /// Every joined table's qualified name, by position.
    pub(crate) fn joined_tables(&self) -> impl Iterator<Item = &str> {
        self.joined.iter().map(|side| side.table.as_str())
    }

    /// Every table, the `FROM` table first, then each joined table by
    /// position.
    pub(crate) fn tables(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.from.as_str()).chain(self.joined_tables())
    }

    /// [`JoinSides::tables`], each with its side, as
    /// [`validate_live_schema`] reads them.
    fn read_tables(&self) -> Vec<(&str, Option<super::join::Side>)> {
        self.tables()
            .enumerate()
            .map(|(index, table)| {
                let side = match index {
                    0 => super::join::Side::From,
                    _ => super::join::Side::Joined(super::join::Position::of_index(index - 1)),
                };
                (table, Some(side))
            })
            .collect()
    }

    /// Each joined table's column types by position, as
    /// [`record_join_columns`] records them.
    pub(crate) fn joined_value_types(&self) -> Vec<HashMap<String, ValueType>> {
        self.joined.iter().map(JoinedSide::value_types).collect()
    }
}

/// Refuses a plain aggregate over `qualified_source` that calls an aggregate
/// outside the admitted set, by family
/// ([`super::validate::validate_aggregate_admitted`]), against the source's
/// live columns. Define makes it in its transaction, and a resume's
/// [`revalidate`] again, so a summed column re-typed since (to an
/// unconstrained `numeric`, or a float) refuses the resume.
async fn check_aggregate_admitted(
    client: &impl GenericClient,
    def: &TransformDef,
    qualified_source: &str,
) -> Result<(), CatalogError> {
    if !matches!(def.key_space, KeySpace::Aggregate { .. }) {
        return Ok(());
    }
    let columns = LiveTable::read(client, qualified_source).await?.typed();
    Ok(super::validate::validate_aggregate_admitted(def, &columns)?)
}

/// The qualified source [`install_definition`]'s DDL steps read from
/// (ADR-0011): computed once and threaded through each of them, so every
/// SQL builder emits the qualified name, which the executing connection's
/// `search_path` (Trellis's schema alone) needs.
///
/// `create_definition_inner` resolves its own copy inside its transaction:
/// it is the authoritative resolution, and the only one the test-fixture
/// entry points get. The two agree unless DDL moves `def.source` between
/// them.
///
/// A bare source uses [`resolve_graph_identity`], with its fallback to
/// another definition's target: the DDL steps run before
/// `create_definition_inner`, so a bare `FROM <name>` chained off a target
/// in a non-default schema must resolve here too.
pub(crate) async fn resolve_source_for_install(
    pool: &Pool,
    def: &TransformDef,
) -> Result<String, CatalogError> {
    match &def.explicit_source_schema {
        Some(schema) => Ok(crate::intake::qualify(schema, &def.source)?),
        None => resolve_graph_identity(pool, &def.source).await,
    }
}

/// Whether `schema.table` exists (ADR-0011): the check an explicitly
/// qualified `FROM`/`TRANSFORM` reference gets instead of
/// [`resolve_source_schema_in_txn`]'s walk, over the same
/// `information_schema.tables`. A qualified source goes through
/// [`confirm_qualified_source`], which checks the role can use it first.
async fn qualified_table_exists(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
) -> Result<bool, CatalogError> {
    let exists: bool = client
        .query_one(
            "select exists (select 1 from information_schema.tables \
             where table_schema = $1 and table_name = $2)",
            &[&schema, &table],
        )
        .await?
        .get(0);
    Ok(exists)
}

/// Every check of definition `def` that reads the live schema of the tables
/// it reads, in the order define runs them once those tables resolve.
/// `tables` is the source alone (side `None`), or a `JOIN`'s tables, the
/// `FROM` table first, each with its side. Define runs it before it creates
/// the target; every resume runs it again ([`revalidate`]), so a definition
/// the schema has drifted from is refused, by the same rule and with the same
/// error, on either path. Returns the first table's row-identity key.
///
/// - **Each table's key** ([`super::source_key::admitted_key`]): every
///   key-space's, since live apply keys an aggregate's changes by it too,
///   and a type off the key allowlist would halt its readers. Its
///   columns, and any `GROUP BY` key, need a deterministic collation. A
///   table that capture can't key is refused.
/// - **A plain definition's text functions**: any column a field's
///   `STRPOS`/`REGEXP_COUNT` reads needs a deterministic collation, and
///   `OCTET_LENGTH` can't read a `char(n)` `GROUP BY` key
///   ([`super::validate::check_char_key_padding_reads`]). A `JOIN`'s are
///   [`super::validate::validate_join`]'s.
/// - **Row-level security and subscriptions**: row-level
///   security that applies to a role reading a table
///   ([`side_read_table`]) would refuse the reads (every Trellis session runs
///   with `row_security = off`), and a table a logical-replication
///   subscription writes is one whose changes capture never sees. Define
///   checks row-level security once already; the second check here is the
///   resume's.
pub(crate) async fn validate_live_schema(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    def: &TransformDef,
    tables: &[(&str, Option<super::join::Side>)],
    this: Option<&str>,
) -> Result<Vec<ddl::PrimaryKeyColumn>, CatalogError> {
    let plain = matches!(tables, [(_, None)]);
    let mut first_key = None;
    for &(table, side) in tables {
        let declared = super::source_key::declared_on(def, side);
        let key = super::source_key::admitted_key(txn, table, declared)
            .await
            .map_err(CatalogError::Ddl)?
            .0;
        super::source_key::check_one_key(txn, table, declared, this)
            .await
            .map_err(CatalogError::Ddl)?;
        let live = LiveTable::read(txn, table).await?;
        let source_key: Vec<&str> = key.iter().map(|column| column.name.as_str()).collect();
        check_key_collations(def, table, &source_key, |name| live.info(name))?;
        if plain {
            super::validate::check_char_key_padding_reads(def, |name| live.info(name))?;
            super::validate::check_enum_literals(def, &live.typed())?;
            check_collation_reads(def, None, |read| {
                Some((table.to_string(), live.info(&read.column)?))
            })?;
            assert_regexp_patterns_accepted(txn, def, None).await?;
        }
        reject_unkeyed_source(txn, table, def).await?;
        first_key.get_or_insert(key);
    }
    let mut read_tables = Vec::with_capacity(tables.len());
    for &(table, _) in tables {
        read_tables.push(side_read_table(txn, table).await?);
    }
    // A `JOIN` probes its patterns once, after every table's key; a plain
    // definition did above, ahead of its unkeyed-source refusal. The order
    // decides which refusal a definition with both gets.
    if !plain {
        assert_regexp_patterns_accepted(txn, def, None).await?;
    }
    reject_row_security(txn, schema, &read_tables).await?;
    let read_tables: Vec<&str> = tables.iter().map(|&(table, _)| table).collect();
    reject_subscribed(txn, &read_tables).await?;
    Ok(first_key.unwrap_or_default())
}

/// A table a definition reads (its source, or a side of a `JOIN`) with the
/// roles that read it as row-level security sees them: the ring's
/// owner, or the session's role alone when it is another definition's
/// target, which the target-mutation seam feeds and no capture function
/// reads ([`super::row_security::Readers::Session`]).
async fn side_read_table(
    client: &impl GenericClient,
    table: &str,
) -> Result<(String, super::row_security::Readers), CatalogError> {
    let readers = if super::source_key::is_trellis_target(client, table).await? {
        super::row_security::Readers::Session
    } else {
        super::row_security::Readers::Ring
    };
    Ok((table.to_string(), readers))
}

/// Refuses `target` (`schema.table`) with
/// [`CatalogError::TargetNameHasReaders`] when another definition, of any
/// status, reads a table of that name as its `FROM` or joined table.
/// While that table is still there define refuses the target anyway
/// ([`CatalogError::TargetTableExists`], checked first), unless it is
/// adopted; once it is
/// dropped or renamed away, the reader's next reconcile pass would find the
/// name a target's, which the target-mutation seam feeds and the capture
/// audit skips, so nothing would pause the reader for the table that went.
/// Matched on the stored names, so a rename is caught as a drop is.
async fn reject_target_name_with_readers(
    client: &impl GenericClient,
    target: &str,
) -> Result<(), CatalogError> {
    let readers: Vec<String> = client
        .query(
            &format!(
                "select split_part(target_table, '.', 2) from transform_definitions \
                 where {} order by id",
                reads_table_sql("transform_definitions", "$1")
            ),
            &[&target],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    if readers.is_empty() {
        return Ok(());
    }
    Err(CatalogError::TargetNameHasReaders {
        target: target.to_string(),
        readers,
    })
}

/// Refuses `target` (`schema.table`) with
/// [`CatalogError::TargetInCatalogSchema`] when its schema is
/// `catalog_schema`, this instance's catalog schema, or holds a
/// `trellis_instance` table, another instance's. A 1-1 target's
/// ledger lives in the target's schema, so this covers it too.
/// `pg_class`, not `information_schema`, which hides a table the role has no
/// privilege on, as [`crate::identity`]'s scan does.
async fn reject_target_in_catalog_schema(
    client: &impl GenericClient,
    catalog_schema: &str,
    target: &str,
) -> Result<(), CatalogError> {
    let Some(schema) = schema_of(target) else {
        return Ok(());
    };
    let own = schema == catalog_schema;
    if !own {
        let holds_catalog: bool = client
            .query_one(
                "select exists (select 1 from pg_catalog.pg_class c \
                 join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
                 where n.nspname = $1 and c.relname = 'trellis_instance' \
                   and c.relkind in ('r', 'p'))",
                &[&schema],
            )
            .await?
            .get(0);
        if !holds_catalog {
            return Ok(());
        }
    }
    Err(CatalogError::TargetInCatalogSchema {
        target: target.to_string(),
        schema: schema.to_string(),
        own,
    })
}

/// What [`revalidate`] read from the live schema, for the resume to build
/// from.
#[derive(Debug, Clone)]
pub(crate) struct Revalidated {
    /// The source's columns and their value types, as define reads them
    /// ([`LiveTable::value_types`]).
    pub source_columns: HashMap<String, ValueType>,
    /// A `JOIN` definition's two tables and their live columns.
    pub join: Option<JoinSides>,
}

/// Re-runs define-time validation for `definition` against the live schema:
/// the definition's own rules ([`validate`]) over the
/// source's live columns, [`validate_live_schema`], and
/// the checks on the target define makes once it exists. A resume calls it
/// before it changes anything, and refuses while it fails; a definition the
/// schema has drifted from is then refused for what define would refuse
/// it for, naming the column and what to change.
///
/// One check is a resume's own: a 1-1 target is keyed by its source's key,
/// which a resume re-keys it to first
/// ([`super::recorded_keys::rekey_for_resume`]), so a target still keyed by
/// another one fails with [`CatalogError::SourceKeyChanged`].
pub(crate) async fn revalidate(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    floors: &Floors,
    definition: &Definition,
) -> Result<Revalidated, CatalogError> {
    revalidate_keyed(txn, schema, floors, definition, true).await
}

/// [`revalidate`] after a resume's re-keying has been decided: without
/// `check_keys`, the tables' keys aren't checked again
/// ([`super::recorded_keys::check`]). A resume's outcome
/// (`staging::pause_message`) decides the re-keying itself
/// ([`super::recorded_keys::rekey`]), which refuses as the check would
/// after it, and reports a target's re-keying it hasn't made.
pub(crate) async fn revalidate_keyed(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    floors: &Floors,
    definition: &Definition,
    check_keys: bool,
) -> Result<Revalidated, CatalogError> {
    let source = definition.source_table.as_str();
    reject_target_in_catalog_schema(txn, schema, &definition.target_table).await?;
    // Every table the definition keys by has a key it can key by: an index
    // over the recorded key, or a key a resume takes. It is never
    // keyed by a guess.
    if check_keys {
        super::recorded_keys::check(txn, definition).await?;
    }
    let joined = joined_tables_of(txn, definition.id).await?;
    if !joined.is_empty() {
        return revalidate_join(txn, schema, floors, definition, joined).await;
    }
    let live = LiveTable::read(txn, source).await?;
    let source_columns = live.value_types();
    if source_columns.is_empty() {
        return Err(CatalogError::SourceTableNotFound(source.to_string()));
    }
    if let Err(err) = validate_with_source(&definition.def, &source_columns, source) {
        // A `MIN`/`MAX` of another transform's target is refused as that,
        // never with an index to create on the target.
        if let ValidationError::ExtremesWithoutSourceIndex { .. } = err {
            check_aggregate_admitted(txn, &definition.def, source).await?;
        }
        return Err(err.into());
    }
    reject_virtual_generated_reads(&definition.def, None, source, &live.virtual_columns)?;
    let source_key = validate_live_schema(
        txn,
        schema,
        &definition.def,
        &[(source, None)],
        Some(&definition.target_table),
    )
    .await?;
    if let KeySpace::OneToOne = definition.def.key_space {
        reject_target_rekeyed(txn, &definition.target_table, source, source_key).await?;
    }
    // The aggregates define refuses by family (a `SUM`/`AVG` over a column
    // re-typed to a float), which define makes once the table exists.
    check_aggregate_admitted(txn, &definition.def, source).await?;
    reject_row_security(
        txn,
        schema,
        &[(
            definition.target_table.clone(),
            super::row_security::Readers::Target,
        )],
    )
    .await?;
    Ok(Revalidated {
        source_columns,
        join: None,
    })
}

/// Refuses a resume of a definition whose target is keyed by `target_table`'s
/// own key columns ([`ddl::identity_key_columns`]) when they are no longer
/// `source_key`, the key of `source_table` it mirrors: a changed key's only
/// repair is to drop and define again. A target with no key passes.
async fn reject_target_rekeyed(
    txn: &tokio_postgres::Transaction<'_>,
    target_table: &str,
    source_table: &str,
    source_key: Vec<ddl::PrimaryKeyColumn>,
) -> Result<(), CatalogError> {
    let target_key: Vec<String> = ddl::identity_key_columns(txn, target_table)
        .await?
        .into_iter()
        .map(|c| c.name)
        .collect();
    let source_key: Vec<String> = source_key.into_iter().map(|c| c.name).collect();
    if !target_key.is_empty() && target_key != source_key {
        return Err(CatalogError::SourceKeyChanged {
            source_table: source_table.to_string(),
            target_key,
            source_key,
        });
    }
    Ok(())
}

/// [`revalidate`] for a `JOIN` definition: both tables, and every
/// check define makes on each, so a failure on either side refuses the
/// resume, naming that side's table.
async fn revalidate_join(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    floors: &Floors,
    definition: &Definition,
    joined: Vec<String>,
) -> Result<Revalidated, CatalogError> {
    let sides = JoinSides::read(txn, definition.source_table.clone(), joined).await?;
    let columns = std::iter::once((&sides.from, &sides.from_columns))
        .chain(sides.joined.iter().map(|side| (&side.table, &side.columns)));
    for (table, columns) in columns {
        if columns.is_empty() {
            return Err(CatalogError::SourceTableNotFound(table.clone()));
        }
    }
    super::validate::validate_join(
        &definition.def,
        &sides.from_columns,
        &sides.joined_column_maps(),
    )?;
    reject_virtual_join_reads(&definition.def, &sides)?;
    validate_live_schema(
        txn,
        schema,
        &definition.def,
        &sides.read_tables(),
        Some(&definition.target_table),
    )
    .await?;
    if super::join::is_one_to_one(&definition.def) {
        // The joined table's `ON` columns are still unique, and the target
        // is still keyed by `a`'s key; a changed key's only repair is to
        // drop and define again, as for a 1-1 target.
        super::join_one_to_one::check_define(
            txn,
            floors,
            &definition.def,
            &sides.joined_tables().collect::<Vec<_>>(),
        )
        .await?;
        // The `FROM` table's recorded key, where a plain 1-1 compares the
        // key `validate_live_schema` admits, which honours a declared `KEY`.
        let source_key = ddl::source_primary_key_in_txn(txn, &sides.from)
            .await
            .map_err(CatalogError::Ddl)?;
        reject_target_rekeyed(txn, &definition.target_table, &sides.from, source_key).await?;
    }
    reject_row_security(
        txn,
        schema,
        &[(
            definition.target_table.clone(),
            super::row_security::Readers::Target,
        )],
    )
    .await?;
    Ok(Revalidated {
        source_columns: sides
            .from_columns
            .iter()
            .map(|(name, info)| (name.clone(), info.value_type))
            .collect(),
        join: Some(sides),
    })
}

/// Creates definition `id`'s hidden tables in `schema`, the catalog
/// schema, empty, named by its id, at the shape define gives them now: a
/// `JOIN`'s from `join`, its sides; a group-basis aggregate's from its
/// route over `source_columns`, each `numeric` sum's reference scale the one
/// its column of `source_table` declares now. Returns whether it has any:
/// no other definition does.
///
/// `replace` drops them first: a resume's or a rebuild afresh, since they
/// are fully derived. So a column re-typed while the definition was paused
/// resumes over correctly typed tables.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn create_hidden_tables(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    id: i64,
    def: &TransformDef,
    source_table: &str,
    source_columns: &HashMap<String, ValueType>,
    join: Option<&JoinSides>,
    replace: bool,
) -> Result<bool, CatalogError> {
    use crate::staging::group_basis;
    let (drop, create) = if let Some(sides) = join {
        let from = &sides.from_columns;
        if super::join::is_one_to_one(def) {
            let joined = sides.joined_column_maps();
            let create = super::join_one_to_one::hidden_tables_ddl(schema, id, def, from, &joined);
            (
                super::join_one_to_one::drop_hidden_tables_sql(schema, id),
                create,
            )
        } else {
            let joined = &sides.first_joined().columns;
            let create = super::join::hidden_tables_ddl(schema, id, def, from, joined);
            (super::join::drop_hidden_tables_sql(schema, id), create)
        }
    } else if let Some(mut shape) = group_basis::route(def, source_columns) {
        shape.declare_scales(txn, source_table).await?;
        let create = group_basis::hidden_table_ddl(schema, id, &shape);
        (group_basis::drop_hidden_table_sql(schema, id), create)
    } else {
        // Define's refusals and the routing agree: every aggregate define
        // accepts is on the group basis.
        debug_assert!(
            replace || !matches!(def.key_space, KeySpace::Aggregate { .. }),
            "an admitted aggregate the group basis doesn't route: {}",
            def.target
        );
        return Ok(false);
    };
    let sql = if replace {
        format!("{drop};\n{create}")
    } else {
        create
    };
    txn.batch_execute(&sql).await?;
    Ok(true)
}

/// Every joined table of every `JOIN` definition, by position, as one
/// relation (`transform_id`, `position`, `table_name`, `columns`): position
/// 1 is `transform_definitions.join_table` and `join_columns`, and each
/// later position a row of `definition_join_tables` (migration V20).
pub(crate) const JOINED_TABLES_SQL: &str = "(select id as transform_id, 1::smallint as position, \
     join_table as table_name, join_columns as columns from transform_definitions \
     where join_table is not null \
     union all select transform_id, position, table_name, columns from definition_join_tables)";

/// SQL that is true when the definition row `d` (an alias, or
/// `transform_definitions`) joins `table`, an SQL expression, at a position
/// past the first. With `{d}.join_table = {table}`, it covers every joined
/// table: [`reads_table_sql`].
pub(crate) fn joins_further_sql(d: &str, table: &str) -> String {
    format!(
        "exists (select from definition_join_tables j \
         where j.transform_id = {d}.id and j.table_name = {table})"
    )
}

/// SQL that is true when the definition row `d` (an alias, or
/// `transform_definitions`) reads `table`, an SQL expression: as its source,
/// or as a joined table at any position.
pub(crate) fn reads_table_sql(d: &str, table: &str) -> String {
    format!(
        "({d}.source_table = {table} or {d}.join_table = {table} or {})",
        joins_further_sql(d, table)
    )
}

/// A `text[]` of the definition row `d`'s joined tables, by position:
/// empty for a definition that isn't a `JOIN`.
pub(crate) fn joined_tables_array_sql(d: &str) -> String {
    format!(
        "array(select j.table_name from \
         (select 1 as position, {d}.join_table as table_name where {d}.join_table is not null \
          union all select f.position, f.table_name from definition_join_tables f \
          where f.transform_id = {d}.id) j order by j.position)"
    )
}

/// The qualified joined table at position 1 of definition `id`, a `JOIN`;
/// `None` for any other definition, or an id with no row. A two-table
/// marker: a caller that handles every joined table reads
/// [`joined_tables_of`].
pub(crate) async fn join_table_of(
    client: &impl GenericClient,
    id: i64,
) -> Result<Option<String>, CatalogError> {
    Ok(client
        .query_opt(
            "select join_table from transform_definitions where id = $1",
            &[&id],
        )
        .await?
        .and_then(|row| row.get(0)))
}

/// Every qualified joined table of definition `id`, by position (index 0
/// is position 1); empty for a definition that isn't a `JOIN`, or an id
/// with no row.
pub(crate) async fn joined_tables_of(
    client: &impl GenericClient,
    id: i64,
) -> Result<Vec<String>, CatalogError> {
    Ok(client
        .query(
            &format!(
                "select j.table_name from {JOINED_TABLES_SQL} j \
                 where j.transform_id = $1 order by j.position"
            ),
            &[&id],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect())
}

/// The qualified joined table at position 1 of `JOIN` definition `id` and
/// its column types as define or the last resume recorded them; `None` for
/// any other definition, or an id with no row. A two-table marker: a
/// caller that handles every joined table reads [`join_sides_of`].
pub(crate) async fn join_side_of(
    client: &impl GenericClient,
    id: i64,
) -> Result<Option<(String, HashMap<String, ValueType>)>, CatalogError> {
    Ok(join_sides_of(client, id).await?.into_iter().next())
}

/// Every joined table of `JOIN` definition `id`, by position, with its
/// column types as define or the last resume recorded them; empty for any
/// other definition, or an id with no row.
pub(crate) async fn join_sides_of(
    client: &impl GenericClient,
    id: i64,
) -> Result<Vec<(String, HashMap<String, ValueType>)>, CatalogError> {
    let rows = client
        .query(
            &format!(
                "select j.position, j.table_name, e.key, e.value from {JOINED_TABLES_SQL} j \
                 left join lateral jsonb_each_text(j.columns) e on true \
                 where j.transform_id = $1 order by j.position"
            ),
            &[&id],
        )
        .await?;
    let mut sides: Vec<(i16, String, HashMap<String, ValueType>)> = Vec::new();
    for row in &rows {
        let position: i16 = row.get(0);
        if sides.last().is_none_or(|(last, _, _)| *last != position) {
            sides.push((position, row.get(1), HashMap::new()));
        }
        let (Some(key), Some(value)) = (
            row.get::<_, Option<String>>(2),
            row.get::<_, Option<String>>(3),
        ) else {
            continue;
        };
        let Some(value_type) = decode_value_type(&value) else {
            return Err(CatalogError::UnknownValueType {
                column: key,
                text: value,
            });
        };
        if let Some((_, _, columns)) = sides.last_mut() {
            columns.insert(key, value_type);
        }
    }
    Ok(sides
        .into_iter()
        .map(|(_, table, columns)| (table, columns))
        .collect())
}

/// Writes the joined tables of `JOIN` definition `id` past the first, by
/// position from 2, with their column types: `joined[0]` is position 2.
/// Position 1 is the definition row's own `join_table` and `join_columns`.
pub(crate) async fn insert_further_joined(
    client: &impl GenericClient,
    id: i64,
    joined: &[(&str, HashMap<String, ValueType>)],
) -> Result<(), CatalogError> {
    for (index, (table, columns)) in joined.iter().enumerate() {
        let position = i16::try_from(index + 2).expect("a JOIN joins few tables");
        let (keys, vals) = encode_type_map(columns);
        client
            .execute(
                "insert into definition_join_tables (transform_id, position, table_name, columns) \
                 values ($1, $2, $3, jsonb_object($4::text[], $5::text[]))",
                &[&id, &position, table, &keys, &vals],
            )
            .await?;
    }
    Ok(())
}

/// Persists `columns` as `JOIN` definition `id`'s joined-table column types
/// by position (`columns[0]` is position 1), as a resume reads them, beside
/// [`record_source_columns`].
pub(crate) async fn record_join_columns(
    client: &impl GenericClient,
    id: i64,
    columns: &[HashMap<String, ValueType>],
) -> Result<(), CatalogError> {
    for (index, columns) in columns.iter().enumerate() {
        let (keys, vals) = encode_type_map(columns);
        if index == 0 {
            client
                .execute(
                    "update transform_definitions \
                     set join_columns = jsonb_object($2::text[], $3::text[]) where id = $1",
                    &[&id, &keys, &vals],
                )
                .await?;
        } else {
            let position = i16::try_from(index + 1).expect("a JOIN joins few tables");
            client
                .execute(
                    "update definition_join_tables \
                     set columns = jsonb_object($3::text[], $4::text[]) \
                     where transform_id = $1 and position = $2",
                    &[&id, &position, &keys, &vals],
                )
                .await?;
        }
    }
    Ok(())
}

/// Refuses a whole-transform resume of a 1-1 definition whose ledger table
/// doesn't exist. Define creates one for every 1-1 definition
/// ([`ddl::target_table_ddl`]), and the build's `start` reads it, so a resume that passed would leave
/// every staging-worker pass failing on it until the definition was paused
/// or dropped. Refusing before the resume changes anything leaves the
/// definition paused with its target as it was
/// ([`CatalogError::LedgerTableMissing`]).
///
/// Only a whole-transform resume calls it, through [`check_owned_tables`]: a
/// column resume builds nothing and never reads the ledger.
pub(crate) async fn check_ledger_table(
    txn: &tokio_postgres::Transaction<'_>,
    definition: &Definition,
) -> Result<(), CatalogError> {
    let (target_schema, target_bare) = definition
        .target_table
        .split_once('.')
        .unwrap_or(("", definition.target_table.as_str()));
    let ledger = format!(
        "{target_schema}.{}",
        super::ledger::ledger_table_name(target_bare)
    );
    let present: bool = txn
        .query_one(
            "select pg_catalog.to_regclass($1) is not null",
            &[&ddl::regclass_arg(&ledger)],
        )
        .await?
        .get(0);
    if present {
        return Ok(());
    }
    Err(CatalogError::LedgerTableMissing {
        target: definition.target_table.clone(),
        ledger_table: ledger,
    })
}

/// Refuses a whole-transform resume while a source index the definition
/// needs is missing (`super::source_index`), as define would, unless
/// it was defined `WITHOUT SOURCE INDEX`.
async fn check_source_index(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    definition: &Definition,
    revalidated: &Revalidated,
) -> Result<(), CatalogError> {
    check_extremes_readable(
        txn,
        schema,
        &definition.def,
        &revalidated.source_columns,
        &definition.source_table,
    )
    .await?;
    if definition.def.without_source_index {
        return Ok(());
    }
    let missing = super::source_index::unmet_for(
        txn,
        &definition.def,
        &revalidated.source_columns,
        &definition.source_table,
        revalidated
            .join
            .as_ref()
            .map(|sides| sides.first_joined().table.as_str()),
    )
    .await?;
    if missing.is_empty() {
        return Ok(());
    }
    Err(CatalogError::SourceIndexMissing {
        target: definition.def.target.clone(),
        missing,
    })
}

/// Refuses a `MIN`/`MAX` aggregate whose source lacks a probe index
/// ([`CatalogError::ExtremeIndexMissing`]), or which the ring's owner can't
/// `SELECT` from ([`CatalogError::ExtremeSourceNotReadable`]): define's
/// check, and a whole-transform resume's. Any other definition costs no
/// catalog read.
async fn check_extremes_readable(
    client: &impl GenericClient,
    schema: &str,
    def: &TransformDef,
    source_columns: &HashMap<String, ValueType>,
    source_table: &str,
) -> Result<(), CatalogError> {
    let needs = super::source_index::extreme_indexes(def, source_columns, source_table);
    if needs.is_empty() {
        return Ok(());
    }
    // An argument define refuses (a column of another transform's target)
    // is refused as that, ahead of the index it would lack.
    check_aggregate_admitted(client, def, source_table).await?;
    let missing = super::source_index::unmet(client, needs).await?;
    if !missing.is_empty() {
        return Err(CatalogError::ExtremeIndexMissing {
            target: def.target.clone(),
            missing,
        });
    }
    let row = client
        .query_one(
            &format!(
                "select pg_catalog.pg_get_userbyid(o.oid)::text, \
                        pg_catalog.has_table_privilege(o.oid, pg_catalog.to_regclass($2), \
                                                       'SELECT') \
                 from (select {} as oid) o",
                crate::capture::install::RING_OWNER
            ),
            &[&schema, &ddl::regclass_arg(source_table)],
        )
        .await?;
    // No ring (no owner) or no such table: reported elsewhere.
    if let (Some(role), Some(false)) = (
        row.get::<_, Option<String>>(0),
        row.get::<_, Option<bool>>(1),
    ) {
        return Err(CatalogError::ExtremeSourceNotReadable {
            table: source_table.to_string(),
            role,
        });
    }
    Ok(())
}

/// Refuses a whole-transform resume of a definition whose target table
/// doesn't exist ([`CatalogError::TargetTableMissing`]). Define creates the
/// target, and the rebuild writes into it, so a resume that passed would
/// leave the definition failing its build. Refusing before the resume changes
/// anything leaves the definition paused. Trellis doesn't re-create it.
pub(crate) async fn check_target_table(
    txn: &tokio_postgres::Transaction<'_>,
    definition: &Definition,
) -> Result<(), CatalogError> {
    let present: bool = txn
        .query_one(
            "select pg_catalog.to_regclass($1) is not null",
            &[&ddl::regclass_arg(&definition.target_table)],
        )
        .await?
        .get(0);
    if present {
        return Ok(());
    }
    Err(CatalogError::TargetTableMissing {
        target: definition.target_table.clone(),
    })
}

/// A whole-transform resume's checks that the target exists
/// ([`check_target_table`]), that the source indexes the definition needs
/// exist, a `MIN`/`MAX` aggregate's probe indexes included
/// ([`check_source_index`]), and that the tables Trellis keeps beside
/// it are what define would create now: a 1-1 target's ledger exists
/// ([`check_ledger_table`]). An aggregate or a `JOIN` keeps only hidden
/// tables that are fully derived: the resume drops and recreates them
/// ([`create_hidden_tables`]), so there's nothing to check.
pub(crate) async fn check_owned_tables(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    definition: &Definition,
    revalidated: &Revalidated,
) -> Result<(), CatalogError> {
    check_target_table(txn, definition).await?;
    check_source_index(txn, schema, definition, revalidated).await?;
    if !matches!(definition.def.key_space, KeySpace::OneToOne) {
        return Ok(());
    }
    check_ledger_table(txn, definition).await
}

/// Persists `source_columns` as definition `id`'s source column types, the
/// ones its builds and applies cast through. A resume records the live ones
/// ([`revalidate`]), so a source column widened since define is cast to its
/// new type.
pub(crate) async fn record_source_columns(
    client: &impl GenericClient,
    id: i64,
    source_columns: &HashMap<String, ValueType>,
) -> Result<(), CatalogError> {
    let (keys, vals) = encode_type_map(source_columns);
    client
        .execute(
            "update transform_definitions \
             set source_columns = jsonb_object($2::text[], $3::text[]) where id = $1",
            &[&id, &keys, &vals],
        )
        .await?;
    Ok(())
}

/// A table's virtual generated columns (`pg_attribute.attgenerated = 'v'`,
/// PostgreSQL 18 and later; never present before), each with its
/// generation expression as `pg_get_expr` pretty-prints it (`img * 2`, with
/// no outer parentheses, which the refusal's text adds).
pub(crate) type VirtualColumns = BTreeMap<String, String>;

/// A select-list item over `pg_attribute a`: the column's generation
/// expression when it is a virtual generated column, otherwise `NULL`.
/// `attgenerated` exists on every supported version; only PostgreSQL 18
/// sets it to `'v'`.
pub(crate) const VIRTUAL_EXPRESSION_SQL: &str = "case when a.attgenerated = 'v' then \
     (select pg_catalog.pg_get_expr(d.adbin, d.adrelid, true) from pg_catalog.pg_attrdef d \
      where d.adrelid = a.attrelid and d.adnum = a.attnum) end";

/// Refuses `def` with [`CatalogError::VirtualGeneratedColumn`] when a column
/// it reads from `table` is one of `virtual_columns`, naming the first by
/// name. "Reads" is what its capture would image there
/// ([`crate::capture::columns::columns_read`]): a 1-1 field's column, a
/// `GROUP BY` key, an aggregate's argument, and from either table of a `JOIN`
/// (`side`) its `ON` columns and every column its fields read. `side` is
/// `None` for a definition that isn't a `JOIN`.
///
/// Every column read is checked, not only the ones a capture function
/// would fail on: a transition table holds no value for a virtual column, so
/// any capture of it is wrong.
pub(crate) fn reject_virtual_generated_reads(
    def: &TransformDef,
    side: Option<super::join::Side>,
    table: &str,
    virtual_columns: &VirtualColumns,
) -> Result<(), CatalogError> {
    if virtual_columns.is_empty() {
        return Ok(());
    }
    let read = crate::capture::columns::columns_read(def, side);
    match virtual_columns
        .iter()
        .find(|(column, _)| read.contains(*column))
    {
        Some((column, expression)) => Err(CatalogError::VirtualGeneratedColumn {
            table: table.to_string(),
            column: column.clone(),
            expression: expression.clone(),
        }),
        None => Ok(()),
    }
}

/// [`reject_virtual_generated_reads`] over every table of a `JOIN`
/// definition, `FROM` first, then each joined table by position.
fn reject_virtual_join_reads(def: &TransformDef, sides: &JoinSides) -> Result<(), CatalogError> {
    reject_virtual_generated_reads(
        def,
        Some(super::join::Side::From),
        &sides.from,
        &sides.from_virtual,
    )?;
    for (index, side) in sides.joined.iter().enumerate() {
        reject_virtual_generated_reads(
            def,
            Some(super::join::Side::Joined(super::join::Position::of_index(
                index,
            ))),
            &side.table,
            &side.virtual_columns,
        )?;
    }
    Ok(())
}

/// The first sentence of both define's refusal of a virtual generated
/// column ([`CatalogError::VirtualGeneratedColumn`]) and the capture pass's
/// pause of a definition reading one
/// (`staging::schema_change::pause_readers_of_uncapturable`).
pub(crate) fn virtual_column_text(table: &str, column: &str, expression: &str) -> String {
    format!(
        "column \"{column}\" of {table} is a virtual generated column (GENERATED ALWAYS AS \
         ({expression}) VIRTUAL), which Trellis can't capture: a capture trigger can't read a \
         value PostgreSQL computes only when a query reads the row"
    )
}

/// Refuses a definition with a `REGEXP_COUNT` pattern literal Postgres
/// rejects: Postgres alone judges the pattern, since it alone runs it. Each
/// literal is bound to `select regexp_count('', $1::text)`, under a
/// savepoint so a refused probe leaves `txn` usable; only SQLSTATE `2201B`
/// is a refusal, any other error propagates. `only_fields`, if given, limits
/// the check to those fields (`ALTER TRANSFORM`'s added and altered ones).
pub async fn assert_regexp_patterns_accepted(
    txn: &tokio_postgres::Transaction<'_>,
    def: &TransformDef,
    only_fields: Option<&[FieldDef]>,
) -> Result<(), CatalogError> {
    for (field, pattern) in super::validate::regexp_pattern_literals(def) {
        if let Some(only) = only_fields
            && !only.iter().any(|f| f.name == field)
        {
            continue;
        }
        txn.batch_execute("savepoint trellis_regexp_probe").await?;
        match txn
            .query_one("select regexp_count('', $1::text)", &[&pattern])
            .await
        {
            Ok(_) => {
                txn.batch_execute("release savepoint trellis_regexp_probe")
                    .await?
            }
            Err(err) => {
                txn.batch_execute(
                    "rollback to savepoint trellis_regexp_probe; \
                     release savepoint trellis_regexp_probe",
                )
                .await?;
                return Err(
                    if err.code()
                        == Some(&tokio_postgres::error::SqlState::INVALID_REGULAR_EXPRESSION)
                    {
                        let error = err
                            .as_db_error()
                            .map_or_else(|| err.to_string(), |db| db.message().to_string());
                        CatalogError::InvalidRegexPattern {
                            field,
                            pattern,
                            error,
                        }
                    } else {
                        err.into()
                    },
                );
            }
        }
    }
    Ok(())
}

/// Whether trigger capture can key `schema.table`'s changes:
/// it is a plain table (`relkind = 'r'`) with a primary key, or one the
/// definition names a `KEY (...)` for (`declared`, ADR-0026), whose backing
/// index define checks. Every ring row a capture trigger writes is keyed by
/// the table's key, so a table with neither can't be captured, whatever
/// unique index it has: Trellis never picks one as the key itself.
///
/// A table in a partition or inheritance hierarchy (a partitioned table, a
/// partition, an inheritance parent or an inheritance child) is refused as
/// well, by the check the staging worker's capture pass and `self_check`'s
/// capture audit share ([`super::hierarchy::hierarchy`], whose module doc
/// says why). A view, foreign table or anything else that isn't a plain
/// table is refused too. `false` for a table that doesn't exist.
pub(crate) async fn change_keyed(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
    declared: bool,
) -> Result<bool, tokio_postgres::Error> {
    let regclass = format!("{}.{}", quote_ident(schema), quote_ident(table));
    let keyed: Option<bool> = client
        .query_opt(
            "select c.relkind = 'r' \
                 and ($2 or exists ( \
                     select 1 from pg_catalog.pg_index i \
                     where i.indrelid = c.oid and i.indisprimary)) \
             from pg_catalog.pg_class c where c.oid = pg_catalog.to_regclass($1)",
            &[&regclass, &declared],
        )
        .await?
        .map(|row| row.get(0));
    if keyed != Some(true) {
        return Ok(false);
    }
    Ok(
        super::hierarchy::hierarchy(client, &format!("{schema}.{table}"))
            .await?
            .is_empty(),
    )
}

/// Rejects a definition whose source this instance would capture
/// by triggers when the triggers can't key its changes ([`change_keyed`]: a
/// plain table with a primary key) —
/// [`CatalogError::SourceNotChangeKeyed`].
///
/// This instance's own targets are exempt. Every write to one goes through
/// the target-mutation seam (`staging::target_mutations`), which
/// stages each changed key for the target's readers in the writing
/// transaction, keyed by the same code that wrote the row, so an aggregate
/// target's missing primary key never matters to its own instance.
///
/// Another instance's target gets no such exemption, because nothing in this
/// catalog names it: that instance's seam stages downstream rows only into
/// its own ring, so this instance's only view of the table is its own
/// capture triggers. For a 1-1 target that works, since it mirrors its
/// source's primary key. An aggregate target has none.
///
/// The rule is about the table, not about who owns it, so a plain source
/// table without a primary key is rejected too, as is a partitioned one.
async fn reject_unkeyed_source(
    client: &impl GenericClient,
    qualified_source: &str,
    def: &TransformDef,
) -> Result<(), CatalogError> {
    if super::source_key::is_trellis_target(client, qualified_source).await? {
        return Ok(());
    }
    let Some((schema, table)) = qualified_source.split_once('.') else {
        return Err(CatalogError::SourceTableNotFound(
            qualified_source.to_string(),
        ));
    };
    if let Some(tree) = super::partition_tree::read_partition_tree(client, qualified_source).await?
    {
        // A partitioned root is keyed as a plain table is: by its primary
        // key or a `KEY (...)`, never by a unique index Trellis picks
        // (ADR-0026).
        if super::source_key::declared_for(def, qualified_source).is_none()
            && super::source_key::primary_key_names(client, qualified_source)
                .await?
                .is_empty()
        {
            return Err(CatalogError::Ddl(DdlError::NoPrimaryKey {
                source_table: qualified_source.to_string(),
            }));
        }
        let refusal = match &def.key_space {
            // ADR-0019: a side's partials are a single-table aggregate keyed
            // by its `GROUP BY` columns and join key, so ADR-0017's group-key
            // rule applies to that key.
            KeySpace::Join(_) => match super::join::side_of_table(def, qualified_source) {
                Some(side) => tree.refusal(
                    super::partition_tree::server_version_num(client).await?,
                    &super::join::side_key_columns(def, side),
                ),
                None => None,
            },
            KeySpace::JoinOneToOne(_) => {
                Some(super::partition_tree::PartitionRefusal::OneToOneJoinSide {
                    table: qualified_source.to_string(),
                })
            }
            KeySpace::OneToOne => Some(super::partition_tree::PartitionRefusal::OneToOneFrom {
                table: qualified_source.to_string(),
            }),
            KeySpace::Aggregate { group_by } => {
                let columns: Vec<String> = group_by.to_vec();
                tree.refusal(
                    super::partition_tree::server_version_num(client).await?,
                    &columns,
                )
            }
        };
        if let Some(refusal) = refusal {
            return Err(CatalogError::PartitionedSource(refusal));
        }
        return Ok(());
    }
    let declared = super::source_key::declared_for(def, qualified_source).is_some();
    if change_keyed(client, schema, table, declared).await? {
        return Ok(());
    }
    // A plain table outside any hierarchy is refused only for its key, with
    // the remedies (ADR-0026).
    if !declared
        && super::hierarchy::hierarchy(client, qualified_source)
            .await?
            .is_empty()
        && client
            .query_one(
                "select exists (select 1 from pg_catalog.pg_class \
                     where oid = pg_catalog.to_regclass($1) and relkind = 'r')",
                &[&ddl::regclass_arg(qualified_source)],
            )
            .await?
            .get::<_, bool>(0)
    {
        return Err(CatalogError::Ddl(DdlError::NoPrimaryKey {
            source_table: qualified_source.to_string(),
        }));
    }
    Err(CatalogError::SourceNotChangeKeyed {
        source_table: qualified_source.to_string(),
    })
}

/// Rejects the first of `tables` (unquoted `schema.table`
/// identities) whose row-level security applies to a role that reads it
/// ([`super::row_security::applying`]): the ring's owner, and the session's
/// role for a table registration itself reads ([`super::row_security::Readers`];
/// not otherwise, since the session may belong to a process that never reads
/// the table), or only the session's role for a table another definition
/// targets, which no capture function reads, and for the target it creates
/// — [`CatalogError::RowSecurityApplies`]. A table that doesn't
/// exist passes: the checks that need it report that.
async fn reject_row_security(
    client: &impl GenericClient,
    schema: &str,
    tables: &[(String, super::row_security::Readers)],
) -> Result<(), CatalogError> {
    for (table, readers) in tables {
        if let Some(rls) = super::row_security::applying(client, schema, table, *readers).await? {
            return Err(CatalogError::RowSecurityApplies(rls));
        }
    }
    Ok(())
}

/// Rejects the first of `tables` (unquoted `schema.table`
/// identities) that a logical-replication subscription replicates into
/// ([`super::subscription::subscribed`]) — [`CatalogError::Subscribed`]. A
/// table that doesn't exist passes: the checks that need it report that.
async fn reject_subscribed(
    client: &impl GenericClient,
    tables: &[&str],
) -> Result<(), CatalogError> {
    for table in tables {
        if let Some(sub) = super::subscription::subscribed(client, table).await? {
            return Err(CatalogError::Subscribed(sub));
        }
    }
    Ok(())
}

/// Resolves `table_name` to its [`SchemaNode`], creating one if this is the
/// first time Trellis has seen the table and setting its `kind` role flag
/// (`is_source`/`is_target`) to `true`. Idempotent, and additive across
/// roles: resolving the same table under both [`NodeKind::Source`] and
/// [`NodeKind::Target`] over separate calls (chained/multi-hop transforms —
/// see [`super::model::NodeKind`]'s doc comment) merges into one node with
/// both flags set, rather than erroring.
///
/// **`table_name` must already be fully-qualified (ADR-0011)** —
/// `public.posts` and `archive.posts` resolve to distinct nodes; this
/// function never resolves a bare name itself (see
/// [`resolve_graph_identity_in_txn`] for the one place that does, ahead of
/// every caller here).
///
/// Runs in its own transaction; [`create_definition`] instead calls
/// [`resolve_node_in_txn`] directly so both of a definition's node
/// resolutions land in the same transaction as the definition write.
#[cfg(any(test, feature = "internals"))]
pub async fn resolve_node(
    pool: &Pool,
    table_name: &str,
    kind: NodeKind,
) -> Result<SchemaNode, CatalogError> {
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    let node = resolve_node_in_txn(&txn, table_name, kind).await?;
    txn.commit().await?;
    Ok(node)
}

/// The transactional core of [`resolve_node`] — see its doc comment,
/// including the fully-qualified-`table_name` requirement. Upserts
/// `table_name`, OR-ing `kind`'s role flag into whatever the row already
/// has (or defaulting the other flag `false` if the row is new).
async fn resolve_node_in_txn(
    txn: &tokio_postgres::Transaction<'_>,
    table_name: &str,
    kind: NodeKind,
) -> Result<SchemaNode, CatalogError> {
    let (is_source, is_target) = match kind {
        NodeKind::Source => (true, false),
        NodeKind::Target => (false, true),
    };

    let row = txn
        .query_one(
            "insert into schema_nodes (table_name, is_source, is_target)
             values ($1, $2, $3)
             on conflict (table_name) do update
                set is_source = schema_nodes.is_source or excluded.is_source,
                    is_target = schema_nodes.is_target or excluded.is_target
             returning id, is_source, is_target",
            &[&table_name, &is_source, &is_target],
        )
        .await?;

    Ok(SchemaNode {
        id: row.get(0),
        table_name: table_name.to_string(),
        is_source: row.get(1),
        is_target: row.get(2),
    })
}

/// Pool-level wrapper over [`persist_edge_in_txn`], as [`resolve_node`]
/// wraps [`resolve_node_in_txn`], so the `on conflict do nothing` path on
/// `schema_edges`'s `(from_node_id, to_node_id, kind)` constraint can be
/// tested: [`create_definition`] never hits it, since `target_table` is
/// unique.
#[cfg(any(test, feature = "internals"))]
pub async fn persist_edge(
    pool: &Pool,
    from_node_id: i64,
    to_node_id: i64,
    kind: EdgeKind,
) -> Result<(), CatalogError> {
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    persist_edge_in_txn(&txn, from_node_id, to_node_id, kind).await?;
    txn.commit().await?;
    Ok(())
}

/// Records that `to_node_id` depends on `from_node_id` via `kind`. `on
/// conflict do nothing` on `schema_edges`'s `(from_node_id, to_node_id,
/// kind)` constraint makes recording the same edge again idempotent.
async fn persist_edge_in_txn(
    txn: &tokio_postgres::Transaction<'_>,
    from_node_id: i64,
    to_node_id: i64,
    kind: EdgeKind,
) -> Result<(), CatalogError> {
    txn.execute(
        "insert into schema_edges (from_node_id, to_node_id, kind)
         values ($1, $2, $3)
         on conflict (from_node_id, to_node_id, kind) do nothing",
        &[&from_node_id, &to_node_id, &kind.as_str()],
    )
    .await?;
    Ok(())
}

/// Rejects a definition whose `Source` edge, `source_table -> target_table`,
/// would close a cycle in the table-level dependency graph: `target_table`
/// can already reach `source_table` through existing
/// [`super::model::SchemaEdge`]s of any kind. Walks the transaction's
/// `schema_edges`/`schema_nodes` as an in-memory adjacency map.
///
/// **`source_table`/`target_table` must already be fully-qualified**
/// (ADR-0011): `schema_nodes.table_name` is, so a bare name would match
/// nothing and silently defeat cycle detection
/// ([`resolve_graph_identity_in_txn`]).
async fn reject_if_table_cycle(
    txn: &tokio_postgres::Transaction<'_>,
    source_table: &str,
    target_table: &str,
) -> Result<(), CatalogError> {
    let rows = txn
        .query(
            "select from_node.table_name, to_node.table_name
             from schema_edges se
             join schema_nodes from_node on from_node.id = se.from_node_id
             join schema_nodes to_node on to_node.id = se.to_node_id",
            &[],
        )
        .await?;

    let mut adjacency: HashMap<String, Vec<String>> = HashMap::new();
    for row in rows {
        let from: String = row.get(0);
        let to: String = row.get(1);
        adjacency.entry(from).or_default().push(to);
    }

    if let Some(mut path) = find_table_path(&adjacency, target_table, source_table) {
        // `path` is target_table -> ... -> source_table; appending
        // target_table closes the loop the new source_table -> target_table
        // edge would create, for a message naming the whole cycle.
        path.push(target_table.to_string());
        return Err(ValidationError::TableCycle { cycle: path }.into());
    }
    Ok(())
}

/// DFS from `from` to `to` over `adjacency`, returning the path (inclusive
/// of both ends) if one exists.
fn find_table_path(
    adjacency: &HashMap<String, Vec<String>>,
    from: &str,
    to: &str,
) -> Option<Vec<String>> {
    let mut visited: HashSet<String> = HashSet::new();
    let mut path: Vec<String> = Vec::new();
    if find_table_path_from(adjacency, from, to, &mut visited, &mut path) {
        Some(path)
    } else {
        None
    }
}

fn find_table_path_from(
    adjacency: &HashMap<String, Vec<String>>,
    node: &str,
    to: &str,
    visited: &mut HashSet<String>,
    path: &mut Vec<String>,
) -> bool {
    path.push(node.to_string());
    if node == to {
        return true;
    }
    visited.insert(node.to_string());
    if let Some(neighbors) = adjacency.get(node) {
        for neighbor in neighbors {
            if !visited.contains(neighbor)
                && find_table_path_from(adjacency, neighbor, to, visited, path)
            {
                return true;
            }
        }
    }
    path.pop();
    false
}

/// The [`SchemaNode`] already resolved for `table_name`, or `None` if
/// nothing has ever referenced it as a source or a target. `table_name`
/// must already be fully-qualified (ADR-0011).
#[cfg(any(test, feature = "internals"))]
pub async fn node_for_table(
    pool: &Pool,
    table_name: &str,
) -> Result<Option<SchemaNode>, CatalogError> {
    let client = pool.get().await?;
    let row = client
        .query_opt(
            "select id, is_source, is_target from schema_nodes where table_name = $1",
            &[&table_name],
        )
        .await?;
    let Some(row) = row else { return Ok(None) };

    Ok(Some(SchemaNode {
        id: row.get(0),
        table_name: table_name.to_string(),
        is_source: row.get(1),
        is_target: row.get(2),
    }))
}

/// The [`SchemaEdge`]s of `kind` directed away from `node_table` — a
/// generalized, `transform_definitions`-agnostic sibling of
/// [`dependents_of`] that returns raw edges rather than joining onto any
/// definition table, so it works for any [`EdgeKind`] without needing a
/// kind-specific query. `node_table` must already be fully-qualified
/// (ADR-0011) — matched exactly against `schema_nodes.table_name`.
#[cfg(any(test, feature = "internals"))]
pub async fn edges_from(
    pool: &Pool,
    node_table: &str,
    kind: EdgeKind,
) -> Result<Vec<SchemaEdge>, CatalogError> {
    let client = pool.get().await?;
    let rows = client
        .query(
            "select se.id, se.from_node_id, se.to_node_id
             from schema_edges se
             join schema_nodes from_node on from_node.id = se.from_node_id
             where from_node.table_name = $1 and se.kind = $2
             order by se.id",
            &[&node_table, &kind.as_str()],
        )
        .await?;

    Ok(rows
        .into_iter()
        .map(|row| SchemaEdge {
            id: row.get(0),
            from_node_id: row.get(1),
            to_node_id: row.get(2),
            kind,
        })
        .collect())
}

/// The stable token a [`ValueType`] persists as in
/// `transform_definitions.source_columns`: the write side of
/// [`decode_value_type`].
fn encode_value_type(value_type: &ValueType) -> &'static str {
    match value_type {
        ValueType::Numeric => "numeric",
        // An exact integer persists under its Postgres spelling
        // (`smallint`/`integer`/`bigint`), distinct from every other token
        // here and from every `PgType::name`, so all three namespaces share
        // one column unambiguously
        // (`every_value_type_round_trips_through_the_persisted_token`).
        ValueType::Integer(width) => width.pg_name(),
        // `real`/`double precision`, distinct in the same way.
        ValueType::Float(width) => width.pg_name(),
        ValueType::Text => "text",
        ValueType::Boolean => "boolean",
        ValueType::Uuid => "uuid",
        // `PgType::name` doubles as the persisted token: each name is
        // stable and disjoint from the ones above.
        ValueType::Other(pg_type) => pg_type.name(),
    }
}

/// The inverse of [`encode_value_type`]. `None` for a token this build
/// doesn't recognize, which every call site turns into
/// [`CatalogError::UnknownValueType`].
fn decode_value_type(text: &str) -> Option<ValueType> {
    Some(match text {
        "numeric" => ValueType::Numeric,
        "text" => ValueType::Text,
        "boolean" => ValueType::Boolean,
        "uuid" => ValueType::Uuid,
        other => match (
            IntWidth::from_pg_name(other),
            FloatWidth::from_pg_name(other),
        ) {
            (Some(width), _) => ValueType::Integer(width),
            (_, Some(width)) => ValueType::Float(width),
            _ => ValueType::Other(PgType::from_name(other)?),
        },
    })
}

/// Splits `source_columns` into the parallel key/value text arrays
/// `jsonb_object`'s two-array form wants (see `create_definition`'s insert
/// and [`transforms_for_source`]'s matching read side).
fn encode_type_map(source_columns: &HashMap<String, ValueType>) -> (Vec<&str>, Vec<&'static str>) {
    let mut keys = Vec::with_capacity(source_columns.len());
    let mut vals = Vec::with_capacity(source_columns.len());
    for (name, value_type) in source_columns {
        keys.push(name.as_str());
        vals.push(encode_value_type(value_type));
    }
    (keys, vals)
}

/// One definition row's non-`source_columns` fields, accumulated while
/// [`transforms_for_source`] walks its single, lateral-joined query — see
/// that function's doc comment.
struct PendingDefinition {
    source_version: i64,
    text: String,
    grammar_version: i32,
    floor: String,
    /// `None` for a status a newer release wrote.
    status: Option<StoredStatus>,
    source_columns: HashMap<String, ValueType>,
    source_table: String,
    target_table: String,
}

/// The transform definitions that depend on `node_table` via a `kind` edge
/// in the persisted dependency graph: `EdgeKind::Source` answers "what reads
/// `node_table` as its `FROM`". A multi-hop chain resolves by calling this
/// again with a dependent's target table.
///
/// One query: a `left join lateral jsonb_each_text(...)` unnests each
/// definition's persisted `source_columns` inline. The `left join` matters:
/// a definition whose `source_columns` is `{}` must still come back, with
/// zero entries.
///
/// **Applying definitions only** ([`super::model::APPLYING_SQL`]: `live`,
/// which may report `catching_up`, or `backfilling` under a Re-derive
/// build, which applies from its start; ADR-0002). A `waiting_to_backfill`,
/// paused or quarantined definition's target may not reflect every source
/// row, so a delta folded into it now, via [`transforms_for_source`], the
/// apply path's read, could corrupt a value an incremental accumulator
/// (`AVG`) computes against a baseline. What a skipped delta changed is
/// recovered when the definition is built or resumed: its build re-derives
/// every key the source has and sweeps the ones it no longer backs.
///
/// `node_table` must already be fully-qualified (ADR-0011): it is matched
/// exactly against `schema_nodes.table_name`, and `to_node` joins
/// `transform_definitions` by equality on the qualified `target_table`.
#[cfg(any(test, feature = "internals"))]
pub async fn dependents_of(
    pool: &Pool,
    node_table: &str,
    kind: EdgeKind,
) -> Result<Vec<Definition>, CatalogError> {
    dependents_via(pool, node_table, &[kind]).await
}

/// [`dependents_of`] over an edge of any of `kinds`.
async fn dependents_via(
    pool: &Pool,
    node_table: &str,
    kinds: &[EdgeKind],
) -> Result<Vec<Definition>, CatalogError> {
    let kinds: Vec<&str> = kinds.iter().map(|kind| kind.as_str()).collect();
    let client = pool.get().await?;
    let rows = client
        .query(
            &format!(
                "select t.id, t.source_version, t.definition_text, t.status, t.source_table, \
                        t.target_table, e.key, e.value, t.grammar_version, t.floor_version
                 from schema_nodes from_node
                 join schema_edges se on se.from_node_id = from_node.id and se.kind = any($2)
                 join schema_nodes to_node on to_node.id = se.to_node_id
                 join transform_definitions t on t.target_table = to_node.table_name
                 left join lateral jsonb_each_text(t.source_columns) e on true
                 where from_node.table_name = $1 and {}
                 order by t.id",
                super::model::applying_sql("t")
            ),
            &[&node_table, &kinds],
        )
        .await?;

    // `order` preserves the query's `order by t.id` across the group-by
    // done in Rust below (a plain `HashMap` has no ordering of its own).
    let mut order: Vec<i64> = Vec::new();
    let mut by_id: HashMap<i64, PendingDefinition> = HashMap::new();

    for row in rows {
        let id: i64 = row.get(0);
        let key: Option<String> = row.get(6);
        let value: Option<String> = row.get(7);

        let pending = by_id.entry(id).or_insert_with(|| {
            order.push(id);
            let status_text: String = row.get(3);
            let status = StoredStatus::from_persisted(&status_text);
            PendingDefinition {
                source_version: row.get(1),
                text: row.get(2),
                grammar_version: row.get(8),
                floor: row.get(9),
                status,
                source_columns: HashMap::new(),
                source_table: row.get(4),
                target_table: row.get(5),
            }
        });

        if let (Some(key), Some(value)) = (key, value) {
            let Some(value_type) = decode_value_type(&value) else {
                return Err(CatalogError::UnknownValueType {
                    column: key,
                    text: value,
                });
            };
            pending.source_columns.insert(key, value_type);
        }
    }

    let mut result = Vec::with_capacity(order.len());
    for id in order {
        let pending = by_id.remove(&id).expect("id was just pushed to order");
        // A status a newer release wrote: this release doesn't maintain the
        // definition, and attaching pauses it
        // (`super::floor::unknown_value_sql`). Skipped, as one it can't run
        // is below.
        let Some(status) = pending.status else {
            continue;
        };
        // A definition this release can't run is paused, so the applying
        // filter has already left it out once attaching paused it; skipped
        // here too, unparsed, for a read before that.
        let Some(def) = grammar::load_stored(
            pool.floors(),
            &pending.text,
            pending.grammar_version,
            &pending.floor,
        )?
        else {
            continue;
        };
        result.push(Definition {
            id,
            source_version: pending.source_version,
            def,
            source_columns: pending.source_columns,
            status,
            source_table: pending.source_table,
            target_table: pending.target_table,
        });
    }
    Ok(result)
}

/// The transform definitions currently subscribed to `source_table`: a thin
/// wrapper over [`dependents_of`] following the edges a definition reads a
/// table by, its `FROM` ([`EdgeKind::Source`]) and a `JOIN`'s joined table
/// ([`EdgeKind::Join`]). A self-join is refused at define, so a
/// definition is reached through at most one of them. `source_table` must
/// already be fully-qualified (ADR-0011), as for [`dependents_of`].
pub async fn transforms_for_source(
    pool: &Pool,
    source_table: &str,
) -> Result<Vec<Definition>, CatalogError> {
    dependents_via(pool, source_table, &[EdgeKind::Source, EdgeKind::Join]).await
}

/// Every table that needs CDC capture for at least one registered transform:
/// every distinct `source_table` and `JOIN` `join_table`
/// ([`reachable_tables_cte`]), fully qualified (ADR-0011).
///
/// A running [`crate::Client`]'s maintenance loop polls this to
/// notice a transform registered against a table it hasn't seen before, so it
/// can install that table's capture and start its build without
/// waiting for a restart.
pub async fn all_source_tables(pool: &Pool) -> Result<Vec<String>, CatalogError> {
    let client = pool.get().await?;
    let rows = client
        .query_typed(
            &format!(
                "{} select table_name from reachable",
                reachable_tables_cte("true")
            ),
            &[],
        )
        .await?;
    Ok(rows.into_iter().map(|r| r.get(0)).collect())
}

/// Forgets the capture records of every table no definition reads:
/// the trigger, baseline and partition-tree records and the queued partition
/// corrections. A definition counts as reading a table whatever its status
/// (paused and quarantined included), as its source or a `JOIN`'s joined
/// table ([`reachable_tables_cte`]); a table read
/// only as another definition's target never has a record to keep.
///
/// Run in the transaction that removes a reader, so a definition defined
/// afterwards is never judged against the record of a table it did not read:
/// its table may have been dropped and created again since, and the capture
/// pass that would have forgotten the record had not run. Deletes by table
/// name, so it covers a record kept per node as well. Uninstalling the
/// triggers stays the capture pass's job; the pass's own sweeps stay as the
/// backstop.
pub(crate) async fn forget_unread_capture_records(
    client: &impl GenericClient,
) -> Result<(), CatalogError> {
    let cte = reachable_tables_cte("true");
    for table in [
        "capture_triggers",
        "capture_baselines",
        "capture_gates",
        "partition_corrections",
        "partition_sources",
    ] {
        client
            .execute(
                &format!(
                    "{cte} delete from {table} \
                     where table_name not in (select table_name from reachable)"
                ),
                &[],
            )
            .await?;
    }
    Ok(())
}

/// A CTE, `reachable`, of every table a definition `anchor_filter` (a
/// predicate over `transform_definitions`) keeps reads: its `source_table`
/// and each of a `JOIN`'s joined tables. Shared by [`all_source_tables`] and
/// [`forget_unread_capture_records`] so the two can't disagree about which
/// tables a definition reads.
fn reachable_tables_cte(anchor_filter: &str) -> String {
    format!(
        "with reachable(table_name) as (
            select distinct source_table from transform_definitions where {anchor_filter}
            union
            select distinct join_table from transform_definitions
            where join_table is not null and {anchor_filter}
            union
            select distinct j.table_name from definition_join_tables j
            join transform_definitions on transform_definitions.id = j.transform_id
            where {anchor_filter}
         )"
    )
}

/// The tables this instance's capture triggers should cover:
/// every table [`all_source_tables`] reaches, minus the targets of this
/// instance's own definitions.
///
/// A chained definition reads another definition's target, but that target
/// never needs capturing: every write to it goes through the target-mutation
/// seam (`staging::target_mutations`), which stages each changed key for its
/// readers in the writing transaction. Capturing it as well would stage each
/// change twice, and an aggregate target has no primary key to key its
/// captured changes by.
///
/// A reader that needs image-bearing, ordered changes gets them from the seam's
/// image feed (`staging::target_mutations`, "The image feed"), so the seam is
/// the one change feed for every target this instance owns. Another instance's
/// target is just a table here, and is captured like one.
pub async fn tables_to_capture(pool: &Pool) -> Result<Vec<String>, CatalogError> {
    let tables = all_source_tables(pool).await?;
    let client = pool.get().await?;
    let own = own_targets(&**client, &tables).await?;
    Ok(tables.into_iter().filter(|t| !own.contains(t)).collect())
}

/// Which of `tables` are the target of some definition in this instance:
/// tables whose changes reach their readers only through the
/// target-mutation seam, never CDC. See [`tables_to_capture`].
async fn own_targets(
    client: &impl GenericClient,
    tables: &[String],
) -> Result<std::collections::HashSet<String>, CatalogError> {
    let rows = client
        .query_typed(
            "select r.table_name from unnest($1::text[]) as r(table_name) \
             where exists ( \
                 select 1 from transform_definitions d where d.target_table = r.table_name \
             )",
            &[(&tables, Type::TEXT_ARRAY)],
        )
        .await?;
    Ok(rows.into_iter().map(|r| r.get(0)).collect())
}

/// The current version of `source_table`, or `None` if no definition has
/// ever been created against it.
///
/// `source_table` is the qualified identity `source_table_versions` persists,
/// matched exactly, so two schemas that each have a source table of the same
/// name stay distinct. The apply's version fence re-reads the same row by
/// the same key.
pub async fn source_table_version(
    pool: &Pool,
    source_table: &str,
) -> Result<Option<i64>, CatalogError> {
    let client = pool.get().await?;
    let row = client
        .query_opt(
            "select version from source_table_versions where source_table = $1",
            &[&source_table],
        )
        .await?;
    Ok(row.map(|row| row.get(0)))
}

/// Definition `id`'s persisted source column types, on `client` (an edit's
/// and a re-type's reads of what was recorded). Empty for an id with none.
pub(crate) async fn source_columns_in(
    client: &impl GenericClient,
    id: i64,
) -> Result<HashMap<String, ValueType>, CatalogError> {
    let rows = client
        .query(
            "select e.key, e.value from transform_definitions t \
             cross join lateral jsonb_each_text(t.source_columns) e where t.id = $1",
            &[&id],
        )
        .await?;
    let mut source_columns = HashMap::new();
    for row in rows {
        let key: String = row.get(0);
        let value: String = row.get(1);
        let Some(value_type) = decode_value_type(&value) else {
            return Err(CatalogError::UnknownValueType {
                column: key,
                text: value,
            });
        };
        source_columns.insert(key, value_type);
    }
    Ok(source_columns)
}

/// Reads back one definition by its catalog id, re-parsing
/// `definition_text`. `None` for an id with no row: a stale claim of a
/// `backfill_chunks` row can name a definition dropped since.
///
/// `None` too for a definition this release can't run (ADR-0024 rule 3),
/// whose text is never parsed: attaching paused it, so nothing acts on it
/// until a release that runs it resumes it.
pub(crate) async fn definition_by_id(
    pool: &Pool,
    id: i64,
) -> Result<Option<Definition>, CatalogError> {
    let client = pool.get().await?;
    definition_by_id_in(&**client, pool.floors(), id).await
}

/// [`definition_by_id`] on `client`, for a binary running as `floors` says.
pub(crate) async fn definition_by_id_in(
    client: &impl GenericClient,
    floors: &Floors,
    id: i64,
) -> Result<Option<Definition>, CatalogError> {
    // `left join lateral jsonb_each_text(...)`, as in `dependents_of`, for
    // one row.
    let rows = client
        .query(
            "select t.source_version, t.definition_text, t.status, t.source_table, \
                    t.target_table, e.key, e.value, t.grammar_version, t.floor_version \
             from transform_definitions t \
             left join lateral jsonb_each_text(t.source_columns) e on true \
             where t.id = $1",
            &[&id],
        )
        .await?;
    if rows.is_empty() {
        return Ok(None);
    }

    let source_version: i64 = rows[0].get(0);
    let text: String = rows[0].get(1);
    let status_text: String = rows[0].get(2);
    let source_table: String = rows[0].get(3);
    let target_table: String = rows[0].get(4);
    let status = StoredStatus::from_row(&status_text)?;
    let Some(def) = grammar::load_stored(floors, &text, rows[0].get(7), rows[0].get(8))? else {
        return Ok(None);
    };

    let mut source_columns = HashMap::new();
    for row in &rows {
        let key: Option<String> = row.get(5);
        let value: Option<String> = row.get(6);
        if let (Some(key), Some(value)) = (key, value) {
            let Some(value_type) = decode_value_type(&value) else {
                return Err(CatalogError::UnknownValueType {
                    column: key,
                    text: value,
                });
            };
            source_columns.insert(key, value_type);
        }
    }

    Ok(Some(Definition {
        id,
        source_version,
        def,
        source_columns,
        status,
        source_table,
        target_table,
    }))
}

/// Refuses a statement that would act on the transform `name` names (either
/// spelling, [`target_match_sql`]) when this release can't run it (ADR-0024
/// rule 3), its floor or grammar newer than this release's, an enum-like
/// value stored for it one a newer release wrote (rule 6,
/// [`super::floor::unknown_value_sql`]), or a source's recorded partition
/// tree in a shape a newer release wrote: [`CatalogError::CannotRun`], with
/// `verb` and the transform's name as what it would have done, and the
/// reason its pause records. `Ok` when
/// it can, or when no transform has that name. Read before the statement's
/// own lookups, which would skip such a definition as if it weren't there.
pub(crate) async fn refuse_unrunnable(
    client: &impl GenericClient,
    floors: &Floors,
    name: &str,
    verb: &str,
) -> Result<(), CatalogError> {
    let Some(row) = client
        .query_opt(
            &format!(
                "select d.target_table, d.grammar_version, d.floor_version, {}, \
                        d.source_table, {} \
                 from transform_definitions d where {}",
                super::floor::unknown_value_sql("d"),
                joined_tables_array_sql("d"),
                target_match_sql("d.target_table", 1)
            ),
            &[&name],
        )
        .await?
    else {
        return Ok(());
    };
    let target: String = row.get(0);
    let mut unrunnable = floors.unrunnable(row.get(2), row.get(1)).or_else(|| {
        row.get::<_, Option<String>>(3)
            .map(|value| super::floor::Unrunnable::UnknownValue { value })
    });
    if unrunnable.is_none() {
        // A partitioned source whose recorded tree a newer release wrote in
        // a shape this one can't read (the capture pass pauses its readers
        // for it, `capture::partitions`).
        let source: String = row.get(4);
        let joined: Vec<String> = row.get(5);
        let tables: Vec<&str> = std::iter::once(source.as_str())
            .chain(joined.iter().map(String::as_str))
            .collect();
        unrunnable = crate::capture::partitions::unreadable_record(client, &tables).await?;
    }
    match unrunnable {
        Some(unrunnable) => Err(CatalogError::CannotRun {
            action: format!("{verb} '{name}'"),
            reason: unrunnable.reason(&target),
        }),
        None => Ok(()),
    }
}

/// The one predicate every caller-facing transform name goes through: SQL
/// over `column` (a `transform_definitions.target_table` expression) true
/// when it is the transform the text parameter `$param` names. A name
/// containing a `.` is the schema-qualified spelling `define`/`apply` return
/// and matches `target_table` exactly (so a wrong schema matches nothing); a
/// name without one is the bare spelling and matches the table-name suffix.
/// The suffix is globally unique (`transform_definitions_target_suffix_idx`),
/// so neither form is ever ambiguous.
pub(crate) fn target_match_sql(column: &str, param: usize) -> String {
    format!(
        "(case when position('.' in ${param}::text) > 0 then {column} = ${param}::text \
         else split_part({column}, '.', 2) = ${param}::text end)"
    )
}

/// The bare table-name suffix of the transform `name` (qualified or bare, see
/// [`target_match_sql`]) names, or `None` when no transform matches. Entry
/// points that hand a name on to code keyed by the bare suffix
/// (`column_status`, the quarantine tables) normalize through this once.
pub(crate) async fn bare_target_name(
    client: &impl GenericClient,
    name: &str,
) -> Result<Option<String>, CatalogError> {
    let row = client
        .query_opt(
            &format!(
                "select split_part(target_table, '.', 2) from transform_definitions where {}",
                target_match_sql("target_table", 1)
            ),
            &[&name],
        )
        .await?;
    Ok(row.map(|row| row.get(0)))
}

/// Reads back one definition by its target table name: [`definition_by_id`]
/// keyed by the address a `Trellis` caller uses (ADR-0003: a quarantine
/// target is `transform` or `transform.column`, where `transform` is the
/// `target_table`).
///
/// `target_table` is the name a caller has of the transform: the qualified
/// `schema.table` that `define`/`apply` return, or the bare table name its
/// `TRANSFORM <name> FROM ...` text declared ([`target_match_sql`]). A
/// `transform.column` address is not a transform name; callers split that on
/// its first `.` before they get here.
///
/// `None` too for a definition this release can't run, as
/// [`definition_by_id`] says.
pub async fn definition_by_target(
    pool: &Pool,
    target_table: &str,
) -> Result<Option<Definition>, CatalogError> {
    let client = pool.get().await?;
    let rows = client
        .query(
            &format!(
                "select t.id, t.source_version, t.definition_text, t.status, t.source_table, \
                        t.target_table, e.key, e.value, t.grammar_version, t.floor_version \
                 from transform_definitions t \
                 left join lateral jsonb_each_text(t.source_columns) e on true \
                 where {}",
                target_match_sql("t.target_table", 1)
            ),
            &[&target_table],
        )
        .await?;
    if rows.is_empty() {
        return Ok(None);
    }

    let id: i64 = rows[0].get(0);
    let source_version: i64 = rows[0].get(1);
    let text: String = rows[0].get(2);
    let status_text: String = rows[0].get(3);
    let source_table: String = rows[0].get(4);
    let qualified_target_table: String = rows[0].get(5);
    let status = StoredStatus::from_row(&status_text)?;
    let Some(def) = grammar::load_stored(pool.floors(), &text, rows[0].get(8), rows[0].get(9))?
    else {
        return Ok(None);
    };

    let mut source_columns = HashMap::new();
    for row in &rows {
        let key: Option<String> = row.get(6);
        let value: Option<String> = row.get(7);
        if let (Some(key), Some(value)) = (key, value) {
            let Some(value_type) = decode_value_type(&value) else {
                return Err(CatalogError::UnknownValueType {
                    column: key,
                    text: value,
                });
            };
            source_columns.insert(key, value_type);
        }
    }

    Ok(Some(Definition {
        id,
        source_version,
        def,
        source_columns,
        status,
        source_table,
        target_table: qualified_target_table,
    }))
}

/// Every `(downstream_target_table, downstream_field_name)` pair whose
/// calculated-field expression reads `(upstream_table, upstream_column)`: a
/// chained transform whose `FROM` (or `JOIN` table) is `upstream_table`,
/// referencing the column by name. Column-level lineage, not
/// [`dependents_of`]'s table-level walk: cascading a paused column must not
/// pause a downstream transform's other fields (ADR-0003), so this scans
/// each definition's field expressions.
///
/// The bare `upstream_table` is resolved to its target's qualified
/// identity and matched against each definition's qualified `source_table`,
/// so a same-named table in another schema is never a match. The names
/// returned stay bare, as `column_status` keys them.
///
/// Direct (one-hop) dependents only; `staging::quarantine`'s cascade walks
/// this transitively, relying on the cycle-freedom
/// `docs/transforms.md#chaining-and-cycle-detection` gives the table-level
/// graph (a column-level reference exists only where a table-level edge
/// does).
///
/// [`KeySpace::OneToOne`] downstream definitions only: column pause,
/// cascade and resume are scoped to the 1-1 tier, and the group basis has
/// no `column_status`. A `column_status` row cascaded onto an aggregate's
/// field would be consulted and cleared by nothing, and `resume_column`'s
/// cascade walk would fail to recompute it through a 1-1 field build.
///
/// **Sibling readers first**. A 1-1 definition's own fields
/// that read `upstream_column` by alias ([`super::alias_readers::AliasReaders`])
/// come first, under `upstream_table` itself: a field reading a paused
/// field is paused too (ADR-0003 freezes it rather than evaluating it over
/// the paused field's absence), so the cascade gives it a `column_status`
/// row, which `status` lists, and an edge, which keeps it paused until every
/// field it reads is resumed. They are one hop, like the rest; the cascade's
/// walk reaches a sibling's own readers, and its downstream ones, from it.
pub(crate) async fn column_dependents(
    pool: &Pool,
    upstream_table: &str,
    upstream_column: &str,
) -> Result<Vec<(String, String)>, CatalogError> {
    let mut deps: Vec<(String, String)> = match definition_by_target(pool, upstream_table).await? {
        Some(definition) if matches!(definition.def.key_space, KeySpace::OneToOne) => {
            super::alias_readers::AliasReaders::of(&definition.def)
                .direct(upstream_column)
                .iter()
                .map(|reader| (upstream_table.to_string(), reader.clone()))
                .collect()
        }
        _ => Vec::new(),
    };
    let client = pool.get().await?;
    deps.extend(
        column_dependents_via(
            &**client,
            pool.floors(),
            upstream_table,
            upstream_column,
            Lineage::OneToOne,
        )
        .await?,
    );
    Ok(deps)
}

/// Whether `reader` (a `(transform, field)` pair) is, as the committed
/// catalog stands, a dependent [`column_dependents`] would list for
/// `upstream`: its definition still has the field, is 1-1, and the field
/// still reads the upstream column, directly or by alias. The cascade walk lists a column's readers outside any lock
/// and re-asks this for each pair under the column-pause lock, which every
/// edit of a definition holds exclusive, so the answer can't change before
/// the pair commits.
///
/// A definition this release can't run (ADR-0024 rule 3) reads nothing: it
/// is never parsed, and its pause keeps it out of every cascade.
pub(crate) async fn reads_column(
    client: &impl GenericClient,
    floors: &Floors,
    (reader_transform, reader_field): (&str, &str),
    (upstream_table, upstream_column): (&str, &str),
) -> Result<bool, CatalogError> {
    if reader_transform == upstream_table {
        let stored = client
            .query_opt(
                "select definition_text, grammar_version, floor_version \
                 from transform_definitions \
                 where split_part(target_table, '.', 2) = $1",
                &[&upstream_table],
            )
            .await?;
        let def = match &stored {
            Some(row) => grammar::load_stored(floors, row.get(0), row.get(1), row.get(2))?,
            None => None,
        };
        if let Some(def) = def
            && matches!(def.key_space, KeySpace::OneToOne)
            && super::alias_readers::AliasReaders::of(&def)
                .direct(upstream_column)
                .iter()
                .any(|reader| reader == reader_field)
        {
            return Ok(true);
        }
    }
    Ok(column_dependents_via(
        client,
        floors,
        upstream_table,
        upstream_column,
        Lineage::OneToOne,
    )
    .await?
    .iter()
    .any(|(transform, field)| transform == reader_transform && field == reader_field))
}

/// [`column_dependents`] over every downstream key-space, on any
/// `impl GenericClient`: the column-granularity dependency edges a *drop*
/// refusal needs.
///
/// The 1-1-only filter is right for the pause cascade and wrong for a
/// drop: an aggregate's `GROUP BY` can key on a chained source column, and
/// dropping it is as destructive as dropping one a 1-1 field reads. So this
/// also walks every [`KeySpace::Aggregate`]'s `group_by` keys, named by the
/// key's column.
///
/// For [`super::lifecycle::drop_transform`] it only adds naming precision
/// (its table-level checks already catch every blocker); for
/// [`alter_transform`]'s `DROP <field>` it is the whole refusal check.
pub(crate) async fn column_dependents_any_keyspace(
    client: &impl GenericClient,
    floors: &Floors,
    upstream_table: &str,
    upstream_column: &str,
) -> Result<Vec<(String, String)>, CatalogError> {
    column_dependents_via(
        client,
        floors,
        upstream_table,
        upstream_column,
        Lineage::Any,
    )
    .await
}

/// Which readers [`column_dependents_via`] lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lineage {
    /// 1-1 readers only ([`column_dependents`]).
    OneToOne,
    /// Readers of every key space ([`column_dependents_any_keyspace`]).
    Any,
    /// Readers of every key space, for an `ALTER TRANSFORM ... DROP
    /// <field>`, for which the scan is the whole refusal: a definition this
    /// release can't run that reads the table refuses the drop, since which
    /// columns it reads can't be known.
    DropCheck,
}

/// A definition that reads a re-typed column of another's target and that
/// define would now refuse ([`refused_readers`]).
#[derive(Debug)]
pub(crate) struct RefusedReader {
    pub id: i64,
    /// What define's validation of it refuses.
    pub reason: CatalogError,
}

/// Every definition that reads one of `columns` of the target `upstream`
/// (bare name) and that define's whole validation ([`revalidate`]) now
/// refuses, as the schema stands in `txn`. The caller has re-typed
/// the columns in `txn`, so the validation sees the new types. A reader
/// that stays valid isn't returned; a database error propagates.
pub(crate) async fn refused_readers(
    txn: &tokio_postgres::Transaction<'_>,
    floors: &Floors,
    schema: &str,
    upstream: &str,
    columns: &[String],
) -> Result<Vec<RefusedReader>, tokio_postgres::Error> {
    let mut refused = Vec::new();
    for (id, _) in column_readers(txn, floors, upstream, columns).await? {
        let checked = match definition_by_id_in(txn, floors, id).await {
            Ok(Some(definition)) => revalidate(txn, schema, floors, &definition)
                .await
                .map(|_| ()),
            Ok(None) => continue,
            Err(err) => Err(err),
        };
        match checked {
            Ok(()) => {}
            Err(err) if err.is_database_failure() => match err.into_db_error() {
                Ok(err) => return Err(err),
                // A pool failure can't happen on an open transaction.
                Err(reason) => refused.push(RefusedReader { id, reason }),
            },
            Err(reason) => refused.push(RefusedReader { id, reason }),
        }
    }
    Ok(refused)
}

/// The id and bare target of every definition that reads one of `columns`
/// of the target `upstream` (bare name), in id order: the definitions
/// [`refused_readers`] validates. Which definitions read a column doesn't
/// depend on its type, so a caller can read them before it re-types it.
pub(crate) async fn column_readers(
    client: &impl GenericClient,
    floors: &Floors,
    upstream: &str,
    columns: &[String],
) -> Result<Vec<(i64, String)>, tokio_postgres::Error> {
    let mut targets: Vec<String> = Vec::new();
    for column in columns {
        match column_dependents_any_keyspace(client, floors, upstream, column).await {
            Ok(deps) => targets.extend(deps.into_iter().map(|(target, _)| target)),
            Err(err) if err.is_database_failure() => {
                if let Ok(err) = err.into_db_error() {
                    return Err(err);
                }
            }
            Err(_) => {}
        }
    }
    targets.sort();
    targets.dedup();
    let mut readers = Vec::new();
    for target in targets {
        if let Some(row) = client
            .query_opt(
                "select id from transform_definitions where split_part(target_table, '.', 2) = $1",
                &[&target],
            )
            .await?
        {
            readers.push((row.get(0), target));
        }
    }
    readers.sort();
    Ok(readers)
}

async fn column_dependents_via(
    client: &impl GenericClient,
    floors: &Floors,
    upstream_table: &str,
    upstream_column: &str,
    lineage: Lineage,
) -> Result<Vec<(String, String)>, CatalogError> {
    let only_one_to_one = lineage == Lineage::OneToOne;
    let def_rows = client
        .query(
            // `split_part(target_table, '.', 2)`, not the qualified column:
            // the name returned identifies a downstream transform in
            // `staging::quarantine`'s `column_status` and cascade
            // bookkeeping, which is keyed by the bare name a caller passes
            // to `pause_column`/`resume_column`. A qualified spelling here
            // would split that bookkeeping across two spellings of one
            // transform.
            &format!(
                "select split_part(d.target_table, '.', 2), d.definition_text, d.source_table, \
                        d.target_table, d.grammar_version, {}, d.floor_version \
                 from transform_definitions d",
                joined_tables_array_sql("d")
            ),
            &[],
        )
        .await?;

    // `upstream_table` is a bare target name, but a reader is
    // matched against it by qualified identity: a definition over
    // `other.t` doesn't read the target `public.t`. Bare target suffixes are
    // unique ([`CatalogError::TargetTableSuffixCollision`]), so the bare name
    // picks out at most one qualified target. A name that is no definition's
    // target has no chained readers to find.
    let Some(qualified_upstream) = def_rows.iter().find_map(|row| {
        (row.get::<_, String>(0) == upstream_table).then(|| row.get::<_, String>(3))
    }) else {
        return Ok(Vec::new());
    };

    let mut deps = Vec::new();
    for row in def_rows {
        let target: String = row.get(0);
        let text: String = row.get(1);
        // The definition's qualified source, which it reads directly.
        let qualified_source: String = row.get(2);
        // A `JOIN`'s joined tables, which it reads directly too.
        let joined: Vec<String> = row.get(5);
        let reads_upstream =
            qualified_source == qualified_upstream || joined.contains(&qualified_upstream);
        // A definition this release can't run (ADR-0024 rule 3) is never
        // parsed, so which columns it reads can't be known here. It is
        // paused, so no cascade reaches it, and it is no cause of another's
        // status. For a field drop this scan is the whole check, so a drop of
        // a column of a table it reads is refused rather than allowed past
        // it.
        let floor: String = row.get(6);
        if let Some(unrunnable) = floors.unrunnable(&floor, row.get(4)) {
            if lineage == Lineage::DropCheck && reads_upstream {
                return Err(CatalogError::CannotRun {
                    action: format!(
                        "drop column {upstream_column} of {upstream_table}, which transform \
                         {target} reads"
                    ),
                    reason: unrunnable.reason(&row.get::<_, String>(3)),
                });
            }
            continue;
        }
        // Only a reader of the upstream table can read its column: the others
        // aren't parsed, which a large catalog would pay for on every scan.
        if !reads_upstream {
            continue;
        }
        // A persisted definition is expected to re-parse; one that doesn't
        // is skipped rather than failing this scan, so one bad row doesn't
        // stop a pause cascading to every healthy dependent. A definition
        // older than the window is paused for good and redefined from
        // scratch, so it doesn't hold a drop up.
        let Ok(Some(def)) = grammar::load_stored(floors, &text, row.get(4), &floor) else {
            continue;
        };
        if only_one_to_one && !matches!(def.key_space, KeySpace::OneToOne) {
            continue;
        }
        // A `JOIN` names every column by its table. It reads the upstream column through
        // whichever side is the upstream table: in a field, or in its `ON` or `GROUP BY`
        // (named by that column, which a `GROUP BY` key's target column is).
        if super::join::spec(&def).is_some() {
            let joined = joined.iter().enumerate().map(|(index, table)| {
                (
                    super::join::Side::Joined(super::join::Position::of_index(index)),
                    table,
                )
            });
            for (side, table) in
                std::iter::once((super::join::Side::From, &qualified_source)).chain(joined)
            {
                if table != &qualified_upstream {
                    continue;
                }
                let mut named = false;
                for field in &def.fields {
                    if super::join::expr_reads(&def, &field.expr, side, upstream_column) {
                        deps.push((target.clone(), field.name.clone()));
                        named = true;
                    }
                }
                if !named && super::join::side_columns(&def, side).contains(upstream_column) {
                    deps.push((target.clone(), upstream_column.to_string()));
                }
            }
            continue;
        }
        for field in &def.fields {
            if expr_references_column(
                &field.expr,
                &qualified_source,
                &qualified_upstream,
                upstream_column,
            ) {
                deps.push((target.clone(), field.name.clone()));
            }
        }
        // A downstream `WHERE` reads the column too, named `WHERE`: a drop
        // of the column is refused, and `status` names the paused column as
        // the reader's cause. Not for the 1-1 field-pause cascade, which
        // pauses fields: pausing every field would still let the frozen
        // column decide membership.
        if !only_one_to_one
            && qualified_source == qualified_upstream
            && super::oracle::predicate_columns(&def).contains(upstream_column)
        {
            deps.push((target.clone(), "WHERE".to_string()));
        }
        // A `GROUP BY` key is not a `FieldDef` in `def.fields`, so the loop
        // above never sees it. Not for the pause cascade (see
        // [`column_dependents_any_keyspace`]).
        if !only_one_to_one && let KeySpace::Aggregate { group_by } = &def.key_space {
            for key in group_by {
                if expr_references_column(
                    &Expr::Column(key.clone()),
                    &qualified_source,
                    &qualified_upstream,
                    upstream_column,
                ) {
                    deps.push((target.clone(), key.clone()));
                }
            }
        }
    }
    Ok(deps)
}

/// Whether `expr` (one calculated field's expression, belonging to a
/// definition whose qualified `FROM` is `def_source`) reads
/// `(upstream_table, upstream_column)`, `upstream_table` also qualified — see
/// [`column_dependents`].
fn expr_references_column(
    expr: &Expr,
    def_source: &str,
    upstream_table: &str,
    upstream_column: &str,
) -> bool {
    let mut reads = false;
    expr.walk(&mut |e| {
        reads |= matches!(e, Expr::Column(name) | Expr::SourceColumn { column: name, .. }
            if def_source == upstream_table && name == upstream_column);
    });
    reads
}

#[cfg(test)]
mod live_fixture_tests {
    use super::*;

    /// The fixtures that flip a definition `live` without a build
    /// refuse a `JOIN`, which only its build makes `live`; any other shape
    /// passes.
    #[test]
    #[should_panic(expected = "a JOIN definition can't be registered `live`")]
    fn the_live_fixtures_refuse_a_join() {
        refuse_join_fixture("TRANSFORM t FROM orders SELECT id AS id");
        refuse_join_fixture(
            "TRANSFORM t FROM orders JOIN items ON orders.id = items.order_id \
             GROUP BY orders.region SELECT COUNT(*) AS n",
        );
    }
}

/// A database failure while a reader is revalidated is not that reader's
/// refusal, however deeply the error is wrapped (#2315).
#[cfg(test)]
mod refused_readers_tests {
    use super::*;

    /// A database failure (a `55P03` lock timeout in the re-type transaction
    /// is retryable) aborts the transaction, so it must surface as the error
    /// and not end as a refused reader, which a resume would pause for good.
    /// Here it comes wrapped, from the key read of the reader's source.
    #[tokio::test]
    async fn a_wrapped_database_failure_revalidating_a_reader_is_an_error_not_a_refusal() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut client = db.pool.get().await.expect("acquire connection");
        client
            .batch_execute(
                "create table public.s_2315 (id bigint primary key, a bigint); \
                 create table public.t_2315 (id bigint primary key, a bigint); \
                 insert into source_table_versions (source_table, version) \
                 values ('public.s_2315', 1), ('public.t_2315', 1); \
                 insert into transform_definitions \
                 (target_table, source_table, source_version, definition_text, status) \
                 values \
                 ('public.t_2315', 'public.s_2315', 1, 'TRANSFORM t_2315 FROM s_2315 SELECT a AS a', 'live'), \
                 ('public.reader_2315', 'public.t_2315', 1, \
                  'TRANSFORM reader_2315 FROM t_2315 SELECT a AS a_copy', 'live')",
            )
            .await
            .expect("seed definitions");
        let floors = Floors::of_this_binary();

        // Without the hook the reader revalidates cleanly.
        let txn = client.transaction().await.expect("begin");
        let refused = refused_readers(&txn, &floors, "other", "t_2315", &["a".to_string()])
            .await
            .expect("no database failure without the hook");
        assert!(refused.is_empty(), "{refused:?}");
        txn.rollback().await.expect("rollback");

        // The hook is process-global: a table name no other test reads.
        // The key read of the reader's source (`t_2315`, another definition's
        // target) fails after its first statement: the error comes back
        // wrapped, as `Ddl(DdlError::Db)`.
        crate::defs::ddl::test_hooks::once_failing_between_key_reads(
            "public.t_2315",
            "do $$ begin raise exception 'lock timeout' using errcode = '55P03'; end $$",
        );
        let txn = client.transaction().await.expect("begin");
        let err = refused_readers(&txn, &floors, "other", "t_2315", &["a".to_string()])
            .await
            .expect_err("a database failure is not a refusal");
        // The hook's failure aborted the transaction; the read's next
        // statement reports that.
        assert_eq!(err.code().map(|c| c.code()), Some("25P02"), "{err:?}");
    }

    #[tokio::test]
    async fn a_wrapped_database_failure_is_a_database_failure() {
        use crate::intake::IntakeError;
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = db.pool.get().await.expect("acquire connection");
        let pg = || async { client.batch_execute("select 1/0").await.unwrap_err() };
        // Refusals, bare and wrapped, are not database failures.
        let refusals = [
            CatalogError::SourceTableNotFound("t".into()),
            CatalogError::Ddl(DdlError::NoPrimaryKey {
                source_table: "t".into(),
            }),
            CatalogError::Backfill(IntakeError::NoIdentityKey { table: "t".into() }),
            CatalogError::Backfill(IntakeError::Catalog(Box::new(
                CatalogError::SourceTableNotFound("t".into()),
            ))),
            CatalogError::DirectBackfill(BackfillError::Unsupported("x".into())),
        ];
        for err in refusals {
            assert!(!err.is_database_failure(), "{err:?}");
            assert!(err.db_error().is_none(), "{err:?}");
            err.into_db_error()
                .expect_err("a refusal holds no Postgres error");
        }
        let wrapped = [
            CatalogError::Db(pg().await),
            CatalogError::Ddl(DdlError::Db(pg().await)),
            CatalogError::Backfill(IntakeError::Db(pg().await)),
            CatalogError::Backfill(IntakeError::Catalog(Box::new(CatalogError::Ddl(
                DdlError::Db(pg().await),
            )))),
            CatalogError::Backfill(IntakeError::Staging(crate::staging::StagingError::Db(
                pg().await,
            ))),
            CatalogError::DirectBackfill(BackfillError::Db(pg().await)),
            CatalogError::DirectBackfill(BackfillError::Ddl(DdlError::Db(pg().await))),
        ];
        for err in wrapped {
            assert!(err.is_database_failure(), "{err:?}");
            assert_eq!(
                err.db_error().and_then(|e| e.code()).map(|c| c.code()),
                Some("22012"),
                "{err:?}"
            );
            let pg = err.into_db_error().expect("the Postgres error");
            assert_eq!(pg.code().map(|c| c.code()), Some("22012"));
        }
    }
}

/// A column's dependents are the definitions that actually read
/// its target, matched on qualified identity, not on a bare name another
/// schema's table can share.
#[cfg(test)]
mod column_dependents_tests {
    use super::*;

    #[tokio::test]
    async fn a_same_named_table_in_another_schema_is_not_a_dependent() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = db.pool.get().await.expect("acquire connection");
        client
            .batch_execute(
                "insert into source_table_versions (source_table, version) \
                 values ('public.s', 1), ('public.t', 1), ('other.t', 1); \
                 insert into transform_definitions \
                 (target_table, source_table, source_version, definition_text, status) \
                 values \
                 ('public.t', 'public.s', 1, 'TRANSFORM t FROM s SELECT a AS a', 'live'), \
                 ('public.chained', 'public.t', 1, \
                  'TRANSFORM chained FROM t SELECT a AS a_copy', 'live'), \
                 ('public.reader', 'other.t', 1, \
                  'TRANSFORM reader FROM other.t SELECT a AS a_copy', 'live')",
            )
            .await
            .expect("seed definitions");

        let mut deps =
            column_dependents_any_keyspace(&**client, &Floors::of_this_binary(), "t", "a")
                .await
                .expect("column dependents");
        deps.sort();
        // `reader` reads `other.t.a`: a different table that only shares the
        // bare name `t` with the target `public.t`.
        assert_eq!(deps, vec![("chained".to_string(), "a_copy".to_string())]);
    }

    /// A `JOIN` reads an upstream target's column through whichever
    /// of its tables the target is, in a field or in its `ON` or `GROUP BY`,
    /// so dropping that field is refused. A column of the other table that
    /// only shares the name isn't a read of the target's.
    #[tokio::test]
    async fn a_join_reads_a_target_column_through_either_of_its_tables() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = db.pool.get().await.expect("acquire connection");
        client
            .batch_execute(
                "insert into source_table_versions (source_table, version) \
                 values ('public.s', 1), ('public.t', 1), ('public.orders', 1), \
                        ('public.items', 1); \
                 insert into transform_definitions \
                 (target_table, source_table, source_version, definition_text, status, \
                  join_table, join_columns) \
                 values \
                 ('public.t', 'public.s', 1, \
                  'TRANSFORM t FROM s SELECT a AS a, b AS b, k AS k', 'live', null, null), \
                 ('public.j_joined', 'public.orders', 1, \
                  'TRANSFORM j_joined FROM orders JOIN t ON orders.id = t.k \
                   GROUP BY t.b SELECT t.b AS b, SUM(t.a) AS total', \
                  'waiting_to_backfill', 'public.t', '{}'), \
                 ('public.j_from', 'public.t', 1, \
                  'TRANSFORM j_from FROM t JOIN items ON t.k = items.id \
                   GROUP BY items.sku SELECT items.sku AS sku, SUM(items.a) AS a_sum', \
                  'waiting_to_backfill', 'public.items', '{}')",
            )
            .await
            .expect("seed definitions");

        for (column, expected) in [
            ("a", vec![("j_joined", "total")]),
            ("b", vec![("j_joined", "b")]),
            ("k", vec![("j_from", "k"), ("j_joined", "k")]),
        ] {
            let mut deps =
                column_dependents_any_keyspace(&**client, &Floors::of_this_binary(), "t", column)
                    .await
                    .expect("column dependents");
            deps.sort();
            let expected: Vec<(String, String)> = expected
                .into_iter()
                .map(|(t, f)| (t.to_string(), f.to_string()))
                .collect();
            assert_eq!(deps, expected, "t.{column}");
        }
    }

    /// A `WHERE` is not a field (ADR-0003): a paused upstream column a
    /// definition reads only in its `WHERE` is its cause of `catching_up`
    /// in every key space (plain 1-1, aggregate, 1-1 `JOIN` at a later star
    /// position, `JOIN` aggregate), and the column-pause cascade, which
    /// pauses fields, lists none of them.
    #[tokio::test]
    async fn a_where_read_of_a_paused_column_is_a_cause_in_every_key_space() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = db.pool.get().await.expect("acquire connection");
        client
            .batch_execute(
                "insert into source_table_versions (source_table, version) \
                 values ('public.s', 1), ('public.t', 1), ('public.orders', 1), \
                        ('public.items', 1); \
                 insert into transform_definitions \
                 (target_table, source_table, source_version, definition_text, status, \
                  join_table, join_columns) \
                 values \
                 ('public.t', 'public.s', 1, \
                  'TRANSFORM t FROM s SELECT a AS a, c AS c, k AS k', 'live', null, null), \
                 ('public.plain', 'public.t', 1, \
                  'TRANSFORM plain FROM t SELECT a AS a WHERE c > 0', 'live', null, null), \
                 ('public.agg', 'public.t', 1, \
                  'TRANSFORM agg FROM t GROUP BY a SELECT a AS a, COUNT(*) AS n WHERE c > 0', \
                  'live', null, null), \
                 ('public.star', 'public.orders', 1, \
                  'TRANSFORM star FROM orders LEFT JOIN items ON orders.id = items.oid \
                   LEFT JOIN t ON orders.id = t.k SELECT items.sku AS sku WHERE t.c > 0', \
                  'live', 'public.items', '{}'), \
                 ('public.jagg', 'public.orders', 1, \
                  'TRANSFORM jagg FROM orders JOIN t ON orders.id = t.k \
                   GROUP BY orders.region SELECT orders.region AS region, COUNT(*) AS n \
                   WHERE t.c > 0', \
                  'live', 'public.t', '{}'); \
                 insert into definition_join_tables (transform_id, position, table_name, columns) \
                 select id, 2, 'public.t', '{}' from transform_definitions \
                 where target_table = 'public.star'; \
                 insert into column_status (transform_table, column_name, paused_at, local_fuse) \
                 values ('t', 'c', now(), true)",
            )
            .await
            .expect("seed definitions");
        // A `WHERE` needs a grammar and a floor that read it.
        client
            .execute(
                "update transform_definitions set grammar_version = $1, floor_version = $2",
                &[
                    &super::grammar::CURRENT_GRAMMAR_VERSION,
                    &env!("CARGO_PKG_VERSION"),
                ],
            )
            .await
            .expect("stamp the grammar and floor");

        let (statuses, causes) =
            reported_statuses_with_causes(&**client, &Floors::of_this_binary())
                .await
                .expect("reported statuses");
        let ids: HashMap<String, i64> = client
            .query(
                "select split_part(target_table, '.', 2), id from transform_definitions",
                &[],
            )
            .await
            .expect("ids")
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        for reader in ["plain", "agg", "star", "jagg"] {
            let id = ids[reader];
            assert_eq!(statuses[&id], TransformStatus::CatchingUp, "{reader}");
            assert_eq!(causes.get(&id), Some(&vec!["t.c".to_string()]), "{reader}");
        }
        assert_eq!(statuses[&ids["t"]], TransformStatus::Live);
        assert!(
            column_dependents_via(
                &**client,
                &Floors::of_this_binary(),
                "t",
                "c",
                Lineage::OneToOne
            )
            .await
            .expect("cascade dependents")
            .is_empty(),
            "the cascade pauses no field of a predicate reader"
        );
    }

    /// The cascade's per-pair re-check, [`reads_column`], says
    /// yes for exactly the pairs [`column_dependents`] lists, in every shape
    /// a reader can take: a sibling reading by alias, a chained field (bare,
    /// qualified, inside a function call, two reads in one field), and an
    /// aggregate reader (which neither lists).
    /// A pair it said no to that the walk lists would leave a genuine reader
    /// unpaused.
    #[tokio::test]
    async fn reads_column_agrees_with_column_dependents_for_every_pair() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = db.pool.get().await.expect("acquire connection");
        let definitions = [
            (
                "public.t",
                "public.s",
                "TRANSFORM t FROM s SELECT a + 1 AS x, x + 2 AS y, COALESCE(b, x) AS z, \
                 s.b AS sb",
            ),
            (
                "public.chained",
                "public.t",
                "TRANSFORM chained FROM t SELECT x AS cx, t.y AS cy, COALESCE(z, 0) AS cz, \
                 x + t.y AS both_ways, public.t.z AS qz, 1 AS lit",
            ),
            (
                "public.agg",
                "public.t",
                "TRANSFORM agg FROM t GROUP BY z SELECT SUM(x) AS total",
            ),
        ];
        client
            .batch_execute(
                "insert into source_table_versions (source_table, version) \
                 values ('public.s', 1), ('public.t', 1)",
            )
            .await
            .expect("seed versions");
        let mut readers: Vec<(String, String)> = vec![("chained".into(), "no_such".into())];
        let mut columns: Vec<(String, String)> = vec![
            ("s".into(), "a".into()),
            ("t".into(), "a".into()),
            ("t".into(), "no_such".into()),
        ];
        for (target, source, text) in definitions {
            let def = parse(text).unwrap_or_else(|e| panic!("{text}: {e:?}"));
            let bare = target.split_once('.').expect("qualified").1;
            for field in &def.fields {
                readers.push((bare.into(), field.name.clone()));
                columns.push((bare.into(), field.name.clone()));
            }
            client
                .execute(
                    "insert into transform_definitions \
                     (target_table, source_table, source_version, definition_text, status) \
                     values ($1, $2, 1, $3, 'live')",
                    &[&target, &source, &text],
                )
                .await
                .expect("seed a definition");
        }

        let pool = crate::pool::Pool::new(
            &crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid dsn"),
        )
        .expect("pool");
        let mut listed = HashSet::new();
        for (table, column) in &columns {
            let deps = column_dependents(&pool, table, column)
                .await
                .expect("column dependents");
            for reader in &readers {
                let reads = reads_column(
                    &**client,
                    &Floors::of_this_binary(),
                    (&reader.0, &reader.1),
                    (table.as_str(), column.as_str()),
                )
                .await
                .expect("reads column");
                assert_eq!(
                    reads,
                    deps.contains(reader),
                    "{reader:?} reading {table}.{column}: column_dependents lists {deps:?}"
                );
                if reads {
                    listed.insert((
                        reader.0.clone(),
                        reader.1.clone(),
                        table.clone(),
                        column.clone(),
                    ));
                }
            }
        }
        // The shapes the comparison is meant to cover are really there.
        for (transform, field, table, column) in [
            ("t", "y", "t", "x"),
            ("t", "z", "t", "x"),
            ("chained", "cx", "t", "x"),
            ("chained", "cy", "t", "y"),
            ("chained", "cz", "t", "z"),
            ("chained", "qz", "t", "z"),
            ("chained", "both_ways", "t", "x"),
            ("chained", "both_ways", "t", "y"),
        ] {
            let expected = (transform.into(), field.into(), table.into(), column.into());
            assert!(
                listed.contains(&expected),
                "{expected:?} not listed: {listed:?}"
            );
        }
        assert!(
            !listed.iter().any(|(transform, ..)| transform == "agg"),
            "an aggregate reader is never a cascade dependent: {listed:?}"
        );
    }
}

/// The `ALTER` type-change guard reads a mixed-case target's
/// column, not the nonexistent lower-case table an unquoted `to_regclass`
/// folds its name to (which read as "no such column" and let the type change
/// through).
#[cfg(test)]
mod type_changing_alter_tests {
    use super::*;

    #[tokio::test]
    async fn a_type_change_on_a_mixed_case_target_is_refused() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = db.pool.get().await.expect("acquire connection");
        client
            .batch_execute(
                "create schema \"Custom\"; \
                 create table \"Custom\".\"Totals\" (id bigint primary key, total numeric)",
            )
            .await
            .expect("seed the mixed-case target");

        let merged = parse("TRANSFORM totals FROM s SELECT a + 1 AS total").expect("parse");
        let fields = merged.fields.clone();
        let check = |family: ValueType| {
            let (merged, fields, client) = (&merged, &fields, &client);
            async move {
                let field_types = HashMap::from([("total".to_string(), family)]);
                check_alter_column_types(
                    &***client,
                    &AlterTypeContext {
                        merged,
                        source_table: "public.s",
                        source_columns: &HashMap::new(),
                        field_types: &field_types,
                        qualified_target: "Custom.Totals",
                        display_target: "Totals",
                    },
                    fields,
                )
                .await
            }
        };
        let err = check(ValueType::Boolean)
            .await
            .expect_err("numeric to boolean is a type change");
        assert!(
            matches!(err, CatalogError::UnsupportedAlter(_)),
            "expected UnsupportedAlter, got {err:?}"
        );
        assert!(
            check(ValueType::Numeric).await.is_ok(),
            "an unchanged type passes"
        );
    }
}

/// [`plan_alter`] nets an edit's clauses against each other.
#[cfg(test)]
mod retyped_read_tests {
    use super::*;
    use crate::float::FloatWidth;
    use crate::integer::IntWidth;

    const INT: ValueType = ValueType::Integer(IntWidth::Int4);
    const DOUBLE: ValueType = ValueType::Float(FloatWidth::Float8);

    /// `t` over `s`, whose `x` was recorded as `integer` and is `double
    /// precision` now, and whose `y` is `numeric` in both.
    fn retyped(definition: &str, build: &[&str]) -> Option<RetypedRead> {
        let def = parse(definition).expect("parse the definition");
        let recorded: HashMap<String, ValueType> = [
            ("x".to_string(), INT),
            ("y".to_string(), ValueType::Numeric),
        ]
        .into();
        let live: HashMap<String, ValueType> = [
            ("x".to_string(), DOUBLE),
            ("y".to_string(), ValueType::Numeric),
            ("w".to_string(), ValueType::Numeric),
        ]
        .into();
        let build: Vec<String> = build.iter().map(|f| f.to_string()).collect();
        field_over_retyped_column(&def, &build, &recorded, &live)
    }

    #[test]
    fn a_built_field_reading_a_retyped_column_is_named_with_both_types() {
        assert_eq!(
            retyped("TRANSFORM t FROM s SELECT y AS y, x + y AS xy", &["xy"]),
            Some(RetypedRead {
                field: "xy".to_string(),
                column: "x".to_string(),
                recorded: INT,
                live: DOUBLE,
            })
        );
    }

    #[test]
    fn an_unbuilt_field_reading_a_retyped_column_is_left_alone() {
        assert_eq!(
            retyped("TRANSFORM t FROM s SELECT x AS x, y + y AS y2", &["y2"]),
            None
        );
    }

    #[test]
    fn a_built_field_reading_a_retyped_column_through_a_field_is_named() {
        let read = retyped(
            "TRANSFORM t FROM s SELECT x + y AS xy, xy + y AS later",
            &["later"],
        )
        .expect("`later` reads `x` through `xy`");
        assert_eq!((read.field.as_str(), read.column.as_str()), ("later", "x"));
    }

    #[test]
    fn a_column_added_since_the_record_is_not_retyped() {
        assert_eq!(
            retyped("TRANSFORM t FROM s SELECT w + y AS wy", &["wy"]),
            None
        );
    }

    #[test]
    fn a_passthrough_of_a_retyped_column_is_named() {
        assert_eq!(
            retyped("TRANSFORM t FROM s SELECT x AS x", &["x"]).map(|read| read.column),
            Some("x".to_string())
        );
    }
}

#[cfg(test)]
mod plan_alter_tests {
    use super::*;
    use crate::defs::ast::Statement;
    use crate::defs::parser::parse_statement;

    /// The definition `t`'s fields, `a` and `z` (`a + a`), edited by
    /// `ALTER TRANSFORM t <clauses>`.
    fn plan(clauses: &str) -> Result<AlterPlan, CatalogError> {
        let current = parse("TRANSFORM t FROM s SELECT a AS a, a + a AS z")
            .expect("parse the definition")
            .fields;
        plan_without(&current, clauses)
    }

    fn plan_without(current: &[FieldDef], clauses: &str) -> Result<AlterPlan, CatalogError> {
        let Statement::AlterTransform(alter) =
            parse_statement(&format!("ALTER TRANSFORM t {clauses}")).expect("parse the edit")
        else {
            panic!("expected an ALTER TRANSFORM");
        };
        plan_alter("t", current, &alter.clauses)
    }

    /// Only `a`: the edit's `z` is new.
    fn plan_new_z(clauses: &str) -> Result<AlterPlan, CatalogError> {
        let current = parse("TRANSFORM t FROM s SELECT a AS a")
            .expect("parse the definition")
            .fields;
        plan_without(&current, clauses)
    }

    fn names(fields: &[FieldDef]) -> Vec<&str> {
        fields.iter().map(|f| f.name.as_str()).collect()
    }

    #[test]
    fn an_add_then_a_drop_of_the_same_field_cancel() {
        let plan = plan_new_z("ADD a + a AS z, DROP z").expect("plan");
        assert_eq!(names(&plan.fields), ["a"]);
        assert!(plan.real_adds.is_empty(), "{plan:?}");
        assert!(plan.real_alters.is_empty(), "{plan:?}");
        assert!(plan.real_drops.is_empty(), "{plan:?}");
    }

    #[test]
    fn an_add_altered_and_then_dropped_cancels() {
        let plan = plan_new_z("ADD a + a AS z, ALTER z AS a + a + a, DROP z").expect("plan");
        assert_eq!(names(&plan.fields), ["a"]);
        assert!(
            plan.real_adds.is_empty() && plan.real_alters.is_empty(),
            "{plan:?}"
        );
        assert!(plan.real_drops.is_empty(), "{plan:?}");
    }

    #[test]
    fn a_drop_then_an_add_replaces_the_field() {
        let plan = plan("DROP z, ADD a > a AS z").expect("plan");
        assert_eq!(names(&plan.fields), ["a", "z"]);
        assert_eq!(plan.real_drops, ["z"]);
        assert_eq!(names(&plan.real_adds), ["z"]);
        assert!(plan.real_alters.is_empty(), "{plan:?}");
    }

    #[test]
    fn a_replace_dropped_again_is_only_a_drop() {
        let plan = plan("DROP z, ADD a > a AS z, DROP z").expect("plan");
        assert_eq!(names(&plan.fields), ["a"]);
        assert_eq!(plan.real_drops, ["z"]);
        assert!(
            plan.real_adds.is_empty() && plan.real_alters.is_empty(),
            "{plan:?}"
        );
    }

    #[test]
    fn an_alter_of_an_added_field_changes_what_is_added() {
        let plan = plan_new_z("ADD a + a AS z, ALTER z AS a > a").expect("plan");
        assert_eq!(names(&plan.real_adds), ["z"]);
        assert_eq!(plan.real_adds[0], plan.fields[1]);
        assert!(
            plan.real_alters.is_empty() && plan.real_drops.is_empty(),
            "{plan:?}"
        );
    }

    #[test]
    fn an_alter_and_its_reversal_cancel() {
        let plan = plan("ALTER z AS a + a + a, ALTER z AS a + a").expect("plan");
        assert!(plan.real_alters.is_empty(), "{plan:?}");
    }

    #[test]
    fn a_field_added_twice_is_added_once() {
        let plan = plan_new_z("ADD a + a AS z, ADD a + a AS z").expect("plan");
        assert_eq!(names(&plan.real_adds), ["z"]);
        assert_eq!(names(&plan.fields), ["a", "z"]);

        let err = plan_new_z("ADD a + a AS z, ADD a > a AS z").expect_err("two formulas");
        assert!(
            matches!(err, CatalogError::AlterFieldAlreadyExists { ref field, .. } if field == "z"),
            "{err:?}"
        );
    }

    #[test]
    fn a_field_dropped_twice_is_dropped_once() {
        let plan = plan("DROP z, DROP z").expect("plan");
        assert_eq!(plan.real_drops, ["z"]);
        assert_eq!(names(&plan.fields), ["a"]);
    }

    /// Every sequence of up to four clauses over two names and two formulas,
    /// from each of a few starting definitions, plans what applying the
    /// clauses one at a time as separate edits would do to the target's
    /// columns: a column the definition had survives unless a clause drops
    /// it, a field whose column didn't survive is added, and a surviving
    /// column whose formula ends up different is altered.
    #[test]
    fn the_plan_matches_the_clauses_applied_one_at_a_time() {
        let exprs = [Expr::Column("a".into()), Expr::NumberLiteral("1".into())];
        let field = |name: &str, e: usize| FieldDef {
            name: name.into(),
            expr: exprs[e].clone(),
        };
        let mut alphabet = Vec::new();
        for name in ["y", "z"] {
            for e in 0..exprs.len() {
                alphabet.push(AlterClause::Add(field(name, e)));
                alphabet.push(AlterClause::Alter(field(name, e)));
            }
            alphabet.push(AlterClause::Drop(name.into()));
        }
        let mut sequences: Vec<Vec<AlterClause>> = vec![vec![]];
        let mut frontier = sequences.clone();
        for _ in 0..4 {
            frontier = frontier
                .iter()
                .flat_map(|s| {
                    alphabet.iter().map(move |c| {
                        let mut s = s.clone();
                        s.push(c.clone());
                        s
                    })
                })
                .collect();
            sequences.extend(frontier.iter().cloned());
        }
        let starts = [
            vec![],
            vec![field("z", 0)],
            vec![field("z", 1)],
            vec![field("y", 0), field("z", 1)],
        ];

        // The reference: each field carries whether its column is one the
        // definition had (`true`) or one an earlier clause created.
        type Model = Vec<(FieldDef, bool)>;
        let apply = |model: &mut Model, clause: &AlterClause| -> Result<(), &'static str> {
            match clause {
                AlterClause::Add(f) => match model.iter().find(|(m, _)| m.name == f.name) {
                    Some((m, _)) if m.expr == f.expr => {}
                    Some(_) => return Err("exists"),
                    None => model.push((f.clone(), false)),
                },
                AlterClause::Alter(f) => match model.iter_mut().find(|(m, _)| m.name == f.name) {
                    Some((m, _)) => m.expr = f.expr.clone(),
                    None => return Err("not found"),
                },
                AlterClause::Drop(name) => model.retain(|(m, _)| &m.name != name),
            }
            Ok(())
        };

        for start in &starts {
            for clauses in &sequences {
                let context = format!("start {start:?}, clauses {clauses:?}");
                let mut model: Model = start.iter().map(|f| (f.clone(), true)).collect();
                let expected = clauses.iter().try_for_each(|c| apply(&mut model, c));
                let plan = match (expected, plan_alter("t", start, clauses)) {
                    (Ok(()), Ok(plan)) => plan,
                    (Err("exists"), Err(CatalogError::AlterFieldAlreadyExists { .. }))
                    | (Err("not found"), Err(CatalogError::AlterFieldNotFound { .. })) => continue,
                    (expected, actual) => panic!("{context}: {expected:?} vs {actual:?}"),
                };
                let fields_where = |keep: &dyn Fn(&FieldDef, bool) -> bool| -> Vec<FieldDef> {
                    model
                        .iter()
                        .filter(|(f, had)| keep(f, *had))
                        .map(|(f, _)| f.clone())
                        .collect()
                };
                assert_eq!(plan.fields, fields_where(&|_, _| true), "{context}");
                assert_eq!(plan.real_adds, fields_where(&|_, had| !had), "{context}");
                assert_eq!(
                    plan.real_alters,
                    fields_where(&|f, had| had && !start.contains(f)),
                    "{context}"
                );
                let lost: Vec<&str> = start
                    .iter()
                    .filter(|s| !model.iter().any(|(m, had)| *had && m.name == s.name))
                    .map(|s| s.name.as_str())
                    .collect();
                let mut drops: Vec<&str> = plan.real_drops.iter().map(String::as_str).collect();
                drops.sort_unstable();
                assert_eq!(drops, lost, "{context}");
            }
        }
    }
}

#[cfg(test)]
mod error_code_tests {
    use super::*;

    #[test]
    fn source_table_not_found_is_not_found() {
        assert_eq!(
            CatalogError::SourceTableNotFound("widgets".to_string()).code(),
            ErrorCode::NotFound
        );
    }

    #[test]
    fn unknown_value_type_is_internal() {
        assert_eq!(
            CatalogError::UnknownValueType {
                column: "price".to_string(),
                // A made-up token: `money` is a recognized one
                // (`ValueType::Other(PgType::Money)`).
                text: "frobnicate".to_string(),
            }
            .code(),
            ErrorCode::Internal
        );
    }

    /// [`CatalogError::Parse`] must delegate to [`ParseError::code`] rather
    /// than hardcoding a category.
    #[test]
    fn parse_delegates_to_the_wrapped_parse_error() {
        let inner = ParseError::UnterminatedString;
        let expected = inner.code();
        let wrapped = CatalogError::Parse(inner);

        assert_eq!(wrapped.code(), expected);
        assert_eq!(wrapped.code(), ErrorCode::Parse);
    }

    /// [`CatalogError::Validate`] must delegate to [`ValidationError::code`]
    /// rather than hardcoding a category.
    #[test]
    fn validate_delegates_to_the_wrapped_validation_error() {
        let inner = ValidationError::DuplicateFieldName {
            name: "total".to_string(),
        };
        let expected = inner.code();
        let wrapped = CatalogError::Validate(inner);

        assert_eq!(wrapped.code(), expected);
        assert_eq!(wrapped.code(), ErrorCode::Validation);
    }
}

/// [`encode_value_type`]/[`decode_value_type`] are the
/// persistence codec for `transform_definitions.source_columns` — every
/// [`ValueType`] a real column can carry must round-trip through it exactly,
/// and an unrecognized token must be rejected rather than silently
/// misparsed, since `dependents_of`/`definition_by_id`/`definition_by_target`
/// all trust this pair to reconstruct a live [`TransformDef`]'s typing.
#[cfg(test)]
mod value_type_codec_tests {
    use super::*;

    #[test]
    fn every_value_type_round_trips_through_the_persisted_token() {
        let all = [
            ValueType::Numeric,
            ValueType::Text,
            ValueType::Boolean,
            ValueType::Uuid,
            ValueType::Other(PgType::Bytea),
            ValueType::Other(PgType::Jsonb),
            ValueType::Other(PgType::TimestampTz),
            ValueType::Other(PgType::Unrecognized),
        ];
        // The integer widths, from `IntWidth::ALL` so a future width is
        // covered by construction rather than by remembering to add it.
        let all = all
            .into_iter()
            .chain(IntWidth::ALL.into_iter().map(ValueType::Integer))
            // The float widths, from `FloatWidth::ALL` for the same
            // reason: a future width is covered by construction.
            .chain(FloatWidth::ALL.into_iter().map(ValueType::Float));
        for value_type in all {
            let token = encode_value_type(&value_type);
            assert_eq!(
                decode_value_type(token),
                Some(value_type),
                "token {token:?} did not round-trip"
            );
        }
    }

    #[test]
    fn the_four_original_tokens_are_unchanged() {
        // The original lattice's persisted spelling must stay
        // byte-identical — these tokens are durably stored in
        // `transform_definitions` rows, so changing them would break every
        // persisted definition.
        assert_eq!(encode_value_type(&ValueType::Numeric), "numeric");
        assert_eq!(encode_value_type(&ValueType::Text), "text");
        assert_eq!(encode_value_type(&ValueType::Boolean), "boolean");
        assert_eq!(encode_value_type(&ValueType::Uuid), "uuid");
    }

    #[test]
    fn an_unrecognized_token_does_not_decode() {
        assert_eq!(decode_value_type("frobnicate"), None);
    }
}

#[cfg(test)]
mod reported_status_tests {
    use super::{StatusNode, TransformStatus, derive_reported, derive_reported_statuses};

    fn node(
        id: i64,
        target: &str,
        status: crate::defs::StoredStatus,
        reads: &[&str],
    ) -> StatusNode {
        StatusNode {
            id,
            target: target.to_string(),
            status,
            reads: reads.iter().map(|t| t.to_string()).collect(),
            paused_columns: Vec::new(),
        }
    }

    #[test]
    fn a_reader_of_a_non_live_upstream_reports_catching_up() {
        use super::StoredStatus::*;
        let catching_up = TransformStatus::CatchingUp;
        for upstream in [Paused, Quarantined, WaitingToBackfill, Backfilling] {
            let reported = derive_reported_statuses(&[
                node(1, "public.u", upstream, &["public.s"]),
                node(2, "public.d", Live, &["public.u"]),
            ]);
            assert_eq!(
                reported[&1],
                TransformStatus::from(upstream),
                "the upstream reports what it is"
            );
            assert_eq!(
                reported[&2], catching_up,
                "a reader of a {upstream:?} upstream"
            );
        }
    }

    #[test]
    fn a_reader_of_a_live_upstream_stays_live() {
        use super::StoredStatus::*;
        let reported = derive_reported_statuses(&[
            node(1, "public.u", Live, &["public.s"]),
            node(2, "public.d", Live, &["public.u", "public.other"]),
        ]);
        assert_eq!(reported[&2], TransformStatus::Live);
    }

    #[test]
    fn a_joined_table_is_an_upstream_too() {
        use super::StoredStatus::*;
        let catching_up = TransformStatus::CatchingUp;
        // `public.r` reads its own source and, as its `JOIN` table, the
        // target `public.u`.
        let reported = derive_reported_statuses(&[
            node(1, "public.u", Paused, &["public.s"]),
            node(2, "public.r", Live, &["public.reports", "public.u"]),
        ]);
        assert_eq!(reported[&2], catching_up);
    }

    #[test]
    fn the_rule_is_transitive_down_a_chain() {
        use super::StoredStatus::*;
        let catching_up = TransformStatus::CatchingUp;
        // Listed downstream-first so a single pass can't get it right.
        let reported = derive_reported_statuses(&[
            node(3, "public.c", Live, &["public.b"]),
            node(2, "public.b", Live, &["public.a"]),
            node(1, "public.a", Paused, &["public.s"]),
        ]);
        assert_eq!(reported[&1], TransformStatus::Paused);
        assert_eq!(reported[&2], catching_up);
        assert_eq!(reported[&3], catching_up);
    }

    #[test]
    fn a_reader_of_a_paused_column_reports_catching_up_and_names_it_down_the_chain() {
        use super::StoredStatus::*;
        let catching_up = TransformStatus::CatchingUp;
        let mut reader = node(2, "public.agg", Live, &["public.t"]);
        reader.paused_columns = vec!["t.col".to_string()];
        let (reported, causes) = derive_reported(&[
            node(1, "public.t", Live, &["public.s"]),
            reader,
            node(3, "public.chained", Live, &["public.agg"]),
            node(4, "public.unrelated", Live, &["public.t"]),
        ]);
        assert_eq!(
            reported[&1],
            TransformStatus::Live,
            "the paused column's own definition"
        );
        assert_eq!(reported[&2], catching_up);
        assert_eq!(reported[&3], catching_up, "a reader of the reader");
        assert_eq!(
            reported[&4],
            TransformStatus::Live,
            "reads no paused column"
        );
        assert_eq!(causes[&2], ["t.col"]);
        assert_eq!(causes[&3], ["t.col"], "names the root cause");
        assert!(!causes.contains_key(&4));
    }

    #[test]
    fn only_a_live_status_is_ever_changed() {
        use super::StoredStatus::*;
        let reported = derive_reported_statuses(&[
            node(1, "public.u", Paused, &["public.s"]),
            node(2, "public.d", Paused, &["public.u"]),
            node(3, "public.e", Backfilling, &["public.u"]),
        ]);
        assert_eq!(reported[&2], TransformStatus::Paused);
        assert_eq!(reported[&3], TransformStatus::Backfilling);
    }
}

#[cfg(test)]
mod table_not_accessible_tests {
    use super::*;
    use crate::error_code::Message as _;

    fn not_accessible(usage: bool, privilege: bool) -> CatalogError {
        CatalogError::TableNotAccessible {
            table: "public.orders".to_string(),
            role: "trellis".to_string(),
            owner: "app_owner".to_string(),
            lacks_schema_usage: usage,
            lacks_table_privilege: privilege,
        }
    }

    #[test]
    fn the_message_names_what_the_role_lacks_and_the_doc_section() {
        let doc = "see \"One Trellis role\" in docs/recommendations.md";
        let usage = not_accessible(true, false).message().to_string();
        assert!(
            usage.contains("lacks USAGE on schema \"public\""),
            "{usage}"
        );
        assert!(!usage.contains("app_owner"), "{usage}");
        let privilege = not_accessible(false, true).message().to_string();
        assert!(
            privilege.contains("isn't a member of \"app_owner\", the table's owner"),
            "{privilege}"
        );
        assert!(!privilege.contains("USAGE on schema"), "{privilege}");
        let both = not_accessible(true, true).message().to_string();
        assert!(both.contains("lacks USAGE on schema \"public\""), "{both}");
        assert!(both.contains("\"app_owner\""), "{both}");
        for message in [usage, privilege, both] {
            assert!(
                message.starts_with(
                    "table \"public.orders\" exists, but role \"trellis\", which Trellis runs as, "
                ),
                "{message}"
            );
            assert!(message.ends_with(doc), "{message}");
        }
        assert_eq!(not_accessible(true, true).code(), ErrorCode::Validation);
    }
}

/// ADR-0018 and ADR-0024 rule 3: the catalog scans that read every
/// definition handle one outside this binary's grammar window as that
/// window's rules require, and skip one this binary can't run without
/// parsing it.
#[cfg(test)]
mod grammar_window_tests {
    use super::grammar::CURRENT_GRAMMAR_VERSION;
    use super::*;

    /// Text no grammar reads: a scan that parsed it would fail.
    const UNPARSABLE: &str = "TRANSFORM chained FROM t SELECT FROBNICATE a AS a_copy";

    /// Seeds `public.t` over `public.s`, `public.chained` reading `t.a`,
    /// and `public.other` over the unrelated `public.u`, then stamps the
    /// grammar versions given for `chained` and `other`.
    async fn seed(client: &impl GenericClient, chained: i32, other: i32) {
        client
            .batch_execute(
                "insert into source_table_versions (source_table, version) \
                 values ('public.s', 1), ('public.t', 1), ('public.u', 1); \
                 insert into transform_definitions \
                 (target_table, source_table, source_version, definition_text, status) \
                 values \
                 ('public.t', 'public.s', 1, 'TRANSFORM t FROM s SELECT a AS a', 'live'), \
                 ('public.chained', 'public.t', 1, \
                  'TRANSFORM chained FROM t SELECT a AS a_copy', 'live'), \
                 ('public.other', 'public.u', 1, \
                  'TRANSFORM other FROM u SELECT a AS a', 'paused')",
            )
            .await
            .expect("seed definitions");
        for (target, version) in [("public.chained", chained), ("public.other", other)] {
            client
                .execute(
                    "update transform_definitions set grammar_version = $2 \
                     where target_table = $1",
                    &[&target, &version],
                )
                .await
                .expect("stamp");
        }
    }

    /// Makes `public.chained` one a release before `floor` can't run, with
    /// text no grammar reads.
    async fn above_floor(client: &impl GenericClient, floor: &str) {
        client
            .execute(
                "update transform_definitions set floor_version = $1, definition_text = $2 \
                 where target_table = 'public.chained'",
                &[&floor, &UNPARSABLE],
            )
            .await
            .expect("stamp the floor");
    }

    fn floors(binary: &str) -> Floors {
        Floors::of_release(binary, std::sync::Arc::from([]))
    }

    /// A pool whose binary runs as release `binary`.
    fn pool_as(db: &testkit::TestDatabase, binary: &str) -> Pool {
        Pool::new(
            &crate::config::Config::from_dsn(db.dsn().to_string())
                .expect("valid dsn")
                .with_binary_version(binary),
        )
        .expect("pool")
    }

    /// A definition older than the window is left out of the capture
    /// readers, so it can't stop capture for every other one; so is one
    /// newer than the window, which this binary can't run.
    #[tokio::test]
    async fn capture_readers_leave_out_a_too_old_and_a_too_new_definition() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = db.pool.get().await.expect("acquire connection");
        let old = grammar::OLDEST_SUPPORTED_GRAMMAR_VERSION - 1;
        seed(&**client, old, CURRENT_GRAMMAR_VERSION).await;
        let floors = floors("0.2.0");

        let definitions = capture_readers(&**client, &floors)
            .await
            .expect("capture readers");
        let targets: Vec<&str> = definitions.iter().map(|d| d.target.as_str()).collect();
        assert_eq!(targets, ["public.t", "public.other"]);

        client
            .execute(
                "update transform_definitions set grammar_version = $1, definition_text = $2 \
                 where target_table = 'public.chained'",
                &[&(CURRENT_GRAMMAR_VERSION + 1), &UNPARSABLE],
            )
            .await
            .expect("stamp newer");
        let definitions = capture_readers(&**client, &floors)
            .await
            .expect("a newer definition doesn't fail the read");
        let targets: Vec<&str> = definitions.iter().map(|d| d.target.as_str()).collect();
        assert_eq!(targets, ["public.t", "public.other"]);
    }

    /// Dropping a field is refused while a definition this binary can't run
    /// (a newer grammar, or a floor above it) could read it; a newer
    /// definition over an unrelated table, or a too-old one, doesn't hold it
    /// up, and the pause cascade and the other lineage scans skip them all.
    #[tokio::test]
    async fn a_field_drop_is_refused_past_a_definition_this_binary_cant_run() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = db.pool.get().await.expect("acquire connection");
        let newer = CURRENT_GRAMMAR_VERSION + 1;
        seed(&**client, newer, newer).await;
        let floors = floors("0.2.0");

        for unrunnable in ["newer grammar", "floor above"] {
            if unrunnable == "floor above" {
                client
                    .execute(
                        "update transform_definitions set grammar_version = $1",
                        &[&CURRENT_GRAMMAR_VERSION],
                    )
                    .await
                    .expect("current grammar");
                above_floor(&**client, "0.3.0").await;
            }
            match check_no_column_dependents_via(&**client, &floors, "t", "a").await {
                Err(err @ CatalogError::CannotRun { .. }) => {
                    assert_eq!(err.code(), ErrorCode::VersionFloor);
                    let message = err.to_string();
                    assert!(
                        message.contains("drop column a of t")
                            && message.contains("public.chained")
                            && message.contains("then RESUME it or DROP it there"),
                        "{unrunnable}: {message}"
                    );
                }
                other => panic!("{unrunnable}: expected CannotRun, got {other:?}"),
            }
            assert_eq!(
                column_dependents_any_keyspace(&**client, &floors, "t", "a")
                    .await
                    .expect("the lineage scan skips it"),
                Vec::<(String, String)>::new(),
                "{unrunnable}"
            );
            assert!(
                !reads_column(&**client, &floors, ("chained", "a_copy"), ("t", "a"))
                    .await
                    .expect("reads_column skips it"),
                "{unrunnable}"
            );
            assert_eq!(
                column_dependents(&pool_as(&db, "0.2.0"), "t", "a")
                    .await
                    .expect("cascade"),
                Vec::<(String, String)>::new(),
                "{unrunnable}"
            );
        }

        client
            .execute(
                "update transform_definitions \
                 set grammar_version = $1, floor_version = '0.2.0', \
                     definition_text = 'TRANSFORM chained FROM t SELECT a AS a_copy' \
                 where target_table = 'public.chained'",
                &[&(grammar::OLDEST_SUPPORTED_GRAMMAR_VERSION - 1)],
            )
            .await
            .expect("stamp too old");
        assert_eq!(
            column_dependents_any_keyspace(&**client, &floors, "t", "a")
                .await
                .expect("an unrelated newer definition and a too-old one don't refuse"),
            Vec::<(String, String)>::new()
        );
    }

    /// Every lookup of one definition, every scan of a table's readers and
    /// the reported statuses skip a definition above the running release
    /// without parsing it (its text parses under no grammar) and without
    /// failing; a release that meets its floor reads it again.
    #[tokio::test]
    async fn every_load_path_skips_a_definition_above_the_running_release() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = db.pool.get().await.expect("acquire connection");
        seed(&**client, CURRENT_GRAMMAR_VERSION, CURRENT_GRAMMAR_VERSION).await;
        // `chained` reads `t`, and is applying, so only its floor keeps it
        // out of `t`'s readers.
        client
            .batch_execute(
                "insert into schema_nodes (table_name, is_source, is_target) \
                 values ('public.t', true, true), ('public.chained', false, true); \
                 insert into schema_edges (from_node_id, to_node_id, kind) \
                 select f.id, t.id, 'source' from schema_nodes f, schema_nodes t \
                 where f.table_name = 'public.t' and t.table_name = 'public.chained'",
            )
            .await
            .expect("chained's edge");
        assert_eq!(
            transforms_for_source(&pool_as(&db, "0.3.0"), "public.t")
                .await
                .expect("readers of t under the release that runs chained")
                .len(),
            1
        );
        above_floor(&**client, "0.3.0").await;
        let chained: i64 = client
            .query_one(
                "select id from transform_definitions where target_table = 'public.chained'",
                &[],
            )
            .await
            .expect("chained's id")
            .get(0);
        let older = pool_as(&db, "0.2.0");

        assert!(
            definition_by_id(&older, chained)
                .await
                .expect("by id")
                .is_none()
        );
        assert!(
            definition_by_target(&older, "chained")
                .await
                .expect("by target")
                .is_none()
        );
        assert!(
            definition_by_target(&older, "t")
                .await
                .expect("by target")
                .is_some(),
            "another definition still loads"
        );
        assert!(
            transforms_for_source(&older, "public.t")
                .await
                .expect("readers of t")
                .is_empty()
        );
        reported_statuses_with_causes(&**client, older.floors())
            .await
            .expect("reported statuses");

        // The release that meets the floor reads it, and only then parses the
        // text, which fails as unreadable text does.
        let newer = pool_as(&db, "0.3.0");
        assert!(definition_by_target(&newer, "chained").await.is_err());
    }

    /// Pausing a definition this release can't run withdraws every resume
    /// that would complete without the operator (a pending resume request,
    /// an upstream cause), keeps the reason it was already paused for after
    /// its own, and changes nothing the second time.
    #[tokio::test]
    async fn the_pause_withdraws_every_resume_and_keeps_the_earlier_reason() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut client = db.pool.get().await.expect("acquire connection");
        seed(&**client, CURRENT_GRAMMAR_VERSION, CURRENT_GRAMMAR_VERSION).await;
        above_floor(&**client, "0.3.0").await;
        client
            .batch_execute(
                "update transform_definitions set status = 'paused' \
                 where target_table = 'public.chained'; \
                 insert into resume_requests (transform_id) \
                 select id from transform_definitions where target_table = 'public.chained'; \
                 insert into capture_failures \
                     (transform_id, source_table, columns, error, kind, caused_by) \
                 select c.id, 'public.t', '{}', 'resuming: waiting for t', 'capture', t.id \
                 from transform_definitions c, transform_definitions t \
                 where c.target_table = 'public.chained' and t.target_table = 'public.t'",
            )
            .await
            .expect("a resume waiting on its upstream");
        let floors = floors("0.2.0");
        let pause = async |client: &mut tokio_postgres::Client| {
            let txn = crate::fence::begin(client).await.expect("begin");
            let paused = grammar::pause_unrunnable_in(&txn, &floors, CURRENT_GRAMMAR_VERSION)
                .await
                .expect("pause");
            txn.commit().await.expect("commit");
            paused.len()
        };
        assert_eq!(pause(&mut client).await, 1);
        let row = client
            .query_one(
                "select d.status, cf.error, cf.caused_by is null, \
                        exists (select 1 from resume_requests r where r.transform_id = d.id) \
                 from transform_definitions d join capture_failures cf on cf.transform_id = d.id \
                 where d.target_table = 'public.chained'",
                &[],
            )
            .await
            .expect("chained's pause");
        let (status, error, no_cause, requested): (String, String, bool, bool) =
            (row.get(0), row.get(1), row.get(2), row.get(3));
        assert_eq!(status, "paused");
        assert!(
            error.starts_with("this release can't run transform public.chained")
                && error.ends_with("It was already paused: resuming: waiting for t"),
            "{error}"
        );
        assert!(no_cause && !requested);
        assert_eq!(pause(&mut client).await, 0);
    }
}

#[cfg(test)]
mod alter_target_width_tests {
    use super::*;
    use crate::defs::ast::Expr;

    fn field(name: &str) -> FieldDef {
        FieldDef {
            name: name.to_string(),
            expr: Expr::Column("v".to_string()),
        }
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn live(count: usize) -> HashSet<String> {
        (0..count).map(|i| format!("c{i}")).collect()
    }

    /// A target of 1600 live columns takes no more; one short takes one.
    #[test]
    fn an_alter_that_adds_past_the_column_limit_overflows() {
        assert_eq!(
            alter_target_overflow(1599, &live(1599), &[], &[field("x")]),
            None
        );
        assert_eq!(
            alter_target_overflow(1600, &live(1600), &[], &[field("x")]),
            Some((1601, 0))
        );
    }

    /// An `ADD` of a column the target already has creates nothing
    /// (`add column if not exists`), and a drop in the same edit makes room
    /// for a live column but not an attribute number.
    #[test]
    fn an_alter_counts_what_it_creates_and_what_it_drops_by_the_attributes_kept() {
        assert_eq!(
            alter_target_overflow(1600, &live(1600), &[], &[field("c3")]),
            None
        );
        // Dropping `c0` then adding `x` leaves 1600 live columns but needs a
        // 1601st attribute: the dropped column keeps its number.
        assert_eq!(
            alter_target_overflow(1600, &live(1600), &names(&["c0"]), &[field("x")]),
            Some((1601, 1))
        );
        // Dropping `c3` and adding it back makes a new `c3`, whose number is
        // a 1601st attribute.
        assert_eq!(
            alter_target_overflow(1600, &live(1600), &names(&["c3"]), &[field("c3")]),
            Some((1601, 1))
        );
        assert_eq!(
            alter_target_overflow(1599, &live(1599), &names(&["c3"]), &[field("c3")]),
            None
        );
        // Columns dropped by earlier edits count the same.
        assert_eq!(
            alter_target_overflow(1600, &live(1590), &[], &[field("x")]),
            Some((1601, 10))
        );
        // Over the limit by live columns alone, no dropped column is blamed.
        assert_eq!(
            alter_target_overflow(1610, &live(1600), &[], &[field("x")]),
            Some((1601, 0))
        );
    }
}

#[cfg(test)]
mod virtual_generated_tests {
    //! The refusal of a virtual generated column, over catalog rows alone:
    //! every server version runs it, though only PostgreSQL 18 has such
    //! columns.

    use super::*;
    use crate::defs::join::{JOINED, Side};
    use crate::error_code::Message as _;

    fn def(text: &str) -> TransformDef {
        parse(text).unwrap_or_else(|e| panic!("{text}: {e:?}"))
    }

    /// `g` is virtual, computed as `img * 2`.
    fn virtual_g() -> VirtualColumns {
        VirtualColumns::from([("g".to_string(), "img * 2".to_string())])
    }

    /// The column `def` is refused for on `table`'s `side`, if any.
    fn refused(text: &str, side: Option<Side>, table: &str) -> Option<String> {
        match reject_virtual_generated_reads(&def(text), side, table, &virtual_g()) {
            Ok(()) => None,
            Err(CatalogError::VirtualGeneratedColumn {
                table: refused_table,
                column,
                expression,
            }) => {
                assert_eq!(refused_table, table);
                assert_eq!(expression, "img * 2");
                Some(column)
            }
            Err(other) => panic!("{text}: unexpected refusal {other:?}"),
        }
    }

    #[test]
    fn every_column_capture_would_image_is_refused_when_virtual() {
        for text in [
            // A 1-1 passthrough, and a calculated field reading it.
            "TRANSFORM p FROM bv SELECT g AS g",
            "TRANSFORM p FROM bv SELECT g + 1 AS h",
            // A `GROUP BY` key, and an aggregate's argument.
            "TRANSFORM s FROM bv GROUP BY g SELECT g AS g, COUNT(*) AS c",
            "TRANSFORM s FROM bv GROUP BY grp SELECT grp AS grp, SUM(g) AS total",
        ] {
            assert_eq!(
                refused(text, None, "public.bv").as_deref(),
                Some("g"),
                "{text}"
            );
        }
    }

    #[test]
    fn a_join_is_refused_for_either_tables_virtual_column() {
        // `bv`'s `ON` column, then a field over `bv`, as the joined table.
        for text in [
            "TRANSFORM j FROM a JOIN bv ON a.k = bv.g GROUP BY a.grp \
             SELECT a.grp AS grp, COUNT(*) AS c",
            "TRANSFORM j FROM a JOIN bv ON a.k = bv.k GROUP BY a.grp \
             SELECT a.grp AS grp, SUM(bv.g) AS total",
            "TRANSFORM j FROM a LEFT JOIN bv ON a.k = bv.k SELECT a.r AS r, bv.g AS bg",
        ] {
            assert_eq!(
                refused(text, Some(JOINED), "public.bv").as_deref(),
                Some("g"),
                "{text}"
            );
            // `a` has no `g` read from it.
            assert_eq!(refused(text, Some(Side::From), "public.a"), None, "{text}");
        }
        // The same for the `FROM` table's columns.
        let text = "TRANSFORM j FROM bv JOIN a ON bv.g = a.k GROUP BY bv.grp \
                    SELECT bv.grp AS grp, COUNT(*) AS c";
        assert_eq!(
            refused(text, Some(Side::From), "public.bv").as_deref(),
            Some("g")
        );
    }

    #[test]
    fn a_definition_not_reading_the_virtual_column_is_accepted() {
        for text in [
            "TRANSFORM p FROM bv SELECT img AS img",
            "TRANSFORM p FROM bv SELECT img * 2 AS doubled",
            "TRANSFORM s FROM bv GROUP BY grp SELECT grp AS grp, SUM(img) AS total",
        ] {
            assert_eq!(refused(text, None, "public.bv"), None, "{text}");
        }
        let text = "TRANSFORM j FROM a JOIN bv ON a.k = bv.k GROUP BY a.grp \
                    SELECT a.grp AS grp, SUM(bv.img) AS total";
        assert_eq!(refused(text, Some(JOINED), "public.bv"), None);
        // No virtual column at all: nothing to refuse.
        assert!(
            reject_virtual_generated_reads(
                &def("TRANSFORM p FROM bv SELECT g AS g"),
                None,
                "public.bv",
                &VirtualColumns::new()
            )
            .is_ok()
        );
    }

    #[test]
    fn the_refusal_names_the_table_the_column_its_expression_and_the_remedy() {
        let err = reject_virtual_generated_reads(
            &def("TRANSFORM p FROM bv SELECT g AS g"),
            None,
            "public.bv",
            &virtual_g(),
        )
        .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Validation);
        assert!(err.is_define_refusal());
        assert_eq!(
            err.message().to_string(),
            "column \"g\" of public.bv is a virtual generated column (GENERATED ALWAYS AS \
             (img * 2) VIRTUAL), which Trellis can't capture: a capture trigger can't read a \
             value PostgreSQL computes only when a query reads the row. Write the expression \
             in the definition in place of the column, where Trellis's grammar covers it (in a \
             1-1 transform, under a field name no source column has), or make the column STORED"
        );
    }
}

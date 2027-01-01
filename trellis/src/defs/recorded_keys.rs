//! The key Trellis keys each table by (`definition_keys`): one record per
//! table, taken the first time a definition keys by it
//! (`docs/decisions/0026-source-keys.md#keeping-the-key`). From then on the
//! table's row identity ([`super::ddl::identity_key_columns`]) is the index
//! over exactly the recorded columns, never another unique index.
//!
//! - [`record`]: define records the key of each table it keys by. A target's
//!   key comes from its definition ([`target_key`]), never from its indexes.
//! - [`check`]: a build's start and the re-validation refuse a key they
//!   can't key by now, by name, rather than guess.
//! - [`rekey_for_resume`]: a resume applies [`decide`] to each table and
//!   re-keys a 1-1 target in place to its source's key
//!   ([`repair_target_key`]).
//! - [`backfill_in`]: attach records the keys of definitions an earlier
//!   release stored without one, and pauses those it keyed by a deferrable
//!   primary key ([`deferrable_reasons`]) or by a key's `INCLUDE` columns.
//!
//! # The tie to the relation
//!
//! A record holds the oid of the relation it was taken from and the oid of
//! `definition_keys` itself ([`tied_to`]). A record whose relation oid isn't
//! the one at the name now was taken from a table since dropped (a partition
//! conversion is a drop and a create): it is no record of the new table. A
//! table keeps its oid through `ALTER TABLE ... ADD PRIMARY KEY`, `REINDEX
//! CONCURRENTLY`, a rewrite (`ALTER ... TYPE`, `VACUUM FULL`, `CLUSTER`) and
//! `pg_upgrade`. A logical restore creates every table again under new oids,
//! and `definition_keys` with them: a record whose stored `definition_keys`
//! oid isn't the live one came with a restore, so it holds by name until
//! [`retie_restored`] ties it again (at attach and on a detected restore).

use tokio_postgres::GenericClient;
use tokio_postgres::types::Type;

use super::ast::{KeySpace, TransformDef};
use super::catalog::CatalogError;
use super::ddl::{self, DdlError};
use super::floor::Floors;
use super::model::Definition;
use crate::pool::quote_ident;
use crate::staging::pause_message::PauseReason;

/// The SQL condition a `definition_keys` row `k` meets when it is a record of
/// the relation at the name now, given `regclass` (a parameter or literal
/// holding the table's [`ddl::regclass_arg`]): taken from that relation, or
/// brought with the tables by a logical restore (see the module doc).
pub(crate) fn tied_to(regclass: &str) -> String {
    format!(
        "(k.relation_oid = pg_catalog.to_regclass({regclass})::pg_catalog.oid \
          or k.catalog_oid <> k.tableoid)"
    )
}

/// The key columns `def`'s target is keyed by, in key order, given its
/// source's (a `JOIN`'s `FROM` table's) key columns: an aggregate's or
/// `JOIN`'s `GROUP BY` columns, or a 1-1 target's source key.
pub(crate) fn target_key(def: &TransformDef, source_key: &[String]) -> Vec<String> {
    match &def.key_space {
        KeySpace::Aggregate { group_by } => group_by.clone(),
        KeySpace::Join(join) => join.group_by.iter().map(|k| k.column.clone()).collect(),
        KeySpace::OneToOne | KeySpace::JoinOneToOne(_) => source_key.to_vec(),
    }
}

/// Whether `def`'s target is keyed by its source's (a `JOIN`'s `FROM`
/// table's) key: a 1-1 transform, plain or `JOIN`.
fn keys_target_by_source(def: &TransformDef) -> bool {
    matches!(
        def.key_space,
        KeySpace::OneToOne | KeySpace::JoinOneToOne(_)
    )
}

async fn key_names(
    client: &impl GenericClient,
    table: &str,
) -> Result<Vec<String>, tokio_postgres::Error> {
    Ok(ddl::identity_key_columns(client, table)
        .await?
        .into_iter()
        .map(|c| c.name)
        .collect())
}

/// The key columns `table` is keyed by, for a record or a released
/// definition's attach: its row identity, or a deferrable
/// primary key's key columns, which no row identity reads but which define
/// keyed the table by (or an earlier release did), so they stay its key
/// while it refuses to key by them ([`missing`]).
async fn released_key_names(
    client: &impl GenericClient,
    table: &str,
) -> Result<Vec<String>, tokio_postgres::Error> {
    match super::source_key::deferrable_primary_key(client, table).await? {
        Some(DdlError::DeferrablePrimaryKey { key, .. }) => Ok(key),
        _ => key_names(client, table).await,
    }
}

/// `table`'s key: the one recorded for it, else its row identity now. A 1-1
/// target an earlier release keyed by its source key's `INCLUDE` columns has
/// a record and no index over it until its `RESUME` re-keys it.
async fn key_of(
    client: &impl GenericClient,
    table: &str,
) -> Result<Vec<String>, tokio_postgres::Error> {
    match recorded_for(client, table).await? {
        Some(key) => Ok(key),
        None => key_names(client, table).await,
    }
}

/// Records `key` as `table`'s (an unquoted `schema.table`), tied to the
/// relation at the name now, for every definition that keys by it: a record
/// it had, of this table or of one dropped since, is replaced. Nothing is
/// recorded for a table that doesn't exist or an empty key.
///
/// The record carries the key's encoding ([`encoding_now`]), which stays
/// until the key is recorded again.
async fn write(
    client: &impl GenericClient,
    table: &str,
    key: &[String],
) -> Result<(), tokio_postgres::Error> {
    if key.is_empty() {
        return Ok(());
    }
    let encoded = encoding_now(client, table, key).await?;
    write_encoded(client, table, key, &encoded).await
}

/// [`write`], with the encoding `encoded` instead of the one `key`'s index
/// gives it now.
async fn write_encoded(
    client: &impl GenericClient,
    table: &str,
    key: &[String],
    encoded: &[String],
) -> Result<(), tokio_postgres::Error> {
    if key.is_empty() {
        return Ok(());
    }
    client
        .execute(
            "insert into definition_keys \
                 (table_name, key_columns, relation_oid, catalog_oid, encoded_columns) \
             select $1, $2, r.oid, 'definition_keys'::pg_catalog.regclass::pg_catalog.oid, $4 \
             from (select pg_catalog.to_regclass($3)::pg_catalog.oid as oid) r \
             where r.oid is not null \
             on conflict (table_name) do update \
             set key_columns = excluded.key_columns, relation_oid = excluded.relation_oid, \
                 catalog_oid = excluded.catalog_oid, encoded_columns = excluded.encoded_columns",
            &[&table, &key, &ddl::regclass_arg(table), &encoded],
        )
        .await?;
    Ok(())
}

/// The encoding a record of `key` as `table`'s takes now: every key column
/// when the index over exactly `key` is `UNIQUE ... NULLS NOT DISTINCT`
/// (the only index a key column that can hold `NULL` is admitted on), and
/// none otherwise (a primary key, or a plain unique index over `NOT NULL`
/// columns). Empty when no index is over `key`.
pub(crate) async fn encoding_now(
    client: &impl GenericClient,
    table: &str,
    key: &[String],
) -> Result<Vec<String>, tokio_postgres::Error> {
    Ok(ddl::identity_key_columns_over(client, table, Some(key))
        .await?
        .into_iter()
        .filter(|c| c.nullable)
        .map(|c| c.name)
        .collect())
}

/// The encoding recorded for `table` (an unquoted `schema.table`), if it
/// has a record tied to it: its key columns and the ones of them encoded
/// ([`write`]).
pub(crate) async fn recorded_encoding(
    client: &impl GenericClient,
    table: &str,
) -> Result<Option<(Vec<String>, Vec<String>)>, tokio_postgres::Error> {
    Ok(client
        .query_typed_opt(
            &format!(
                "select k.key_columns, k.encoded_columns from definition_keys k \
                 where k.table_name = $1 and {}",
                tied_to("$2")
            ),
            &[
                (&table, Type::TEXT),
                (&ddl::regclass_arg(table), Type::TEXT),
            ],
        )
        .await?
        .map(|row| (row.get(0), row.get(1))))
}

/// The key columns of `table`'s record that render raw and can hold `NULL`
/// now (`ddl::not_null_sql`): a `DROP NOT NULL` on a key an earlier
/// release's record took raw over a `NULLS NOT DISTINCT` index, so a `NULL`
/// in them would render as an empty part ([`PauseReason::RawKeyNowNullable`]).
/// Empty without a record, or when every raw column is still `NOT NULL`.
pub(crate) async fn raw_now_nullable(
    client: &impl GenericClient,
    table: &str,
) -> Result<Vec<String>, tokio_postgres::Error> {
    Ok(client
        .query_typed(
            &format!(
                concat!(
                    "select a.attname::text \
                     from definition_keys k \
                     cross join unnest(k.key_columns) with ordinality c(name, ord) \
                     join pg_catalog.pg_attribute a \
                       on a.attrelid = pg_catalog.to_regclass($2) and a.attname = c.name \
                      and a.attnum > 0 and not a.attisdropped \
                     where k.table_name = $1 and {} \
                       and not c.name = any(k.encoded_columns) \
                       and not ",
                    crate::defs::ddl::not_null_sql!("a"),
                    " order by c.ord"
                ),
                tied_to("$2")
            ),
            &[
                (&table, Type::TEXT),
                (&ddl::regclass_arg(table), Type::TEXT),
            ],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect())
}

/// Records the key of each table a define of `def` keys by: its qualified
/// `source` and each of a `JOIN`'s qualified `joined` tables, by position
/// (the `KEY (...)` `def` declares for it, else its row-identity key now
/// unless the table has a record already, which it keeps) and its qualified
/// `target` ([`target_key`]), which the define keys and whose record is
/// always its own. A declared key is the table's for every reader of it:
/// define refuses one that differs from another reader's
/// ([`super::source_key::check_one_key`]).
///
/// A record kept keeps its encoding. Define refuses a table whose record
/// renders a key column raw that can hold `NULL` now
/// ([`super::source_key::admitted_key`]), so none is kept here.
pub(crate) async fn record(
    client: &impl GenericClient,
    def: &TransformDef,
    source: &str,
    joined: &[&str],
    target: &str,
) -> Result<(), tokio_postgres::Error> {
    record_except(client, def, source, joined, target, None).await
}

/// [`record`], recording nothing for `unkeyed`: a table an earlier release
/// keyed by a unique index that backs no key now ([`backfill_in`]), which
/// is no key to record.
async fn record_except(
    client: &impl GenericClient,
    def: &TransformDef,
    source: &str,
    joined: &[&str],
    target: &str,
    unkeyed: Option<&str>,
) -> Result<(), tokio_postgres::Error> {
    for table in std::iter::once(source).chain(joined.iter().copied()) {
        if unkeyed == Some(table) {
            continue;
        }
        let declared = super::source_key::declared_by_reader(def, source, joined, table);
        let recorded = recorded_for(client, table).await?;
        match declared {
            Some(key) if recorded.as_deref() != Some(key) => write(client, table, key).await?,
            Some(_) => {}
            // A deferrable primary key's columns are recorded, not another
            // unique index's: the table keys nothing until the key is
            // recreated not deferrable ([`deferrable_reasons`]).
            None if recorded.is_none() => {
                write(client, table, &released_key_names(client, table).await?).await?;
            }
            None => {}
        }
    }
    // A 1-1 target over a source left unkeyed is keyed by its own primary
    // key, the key its source had at define, not by whatever the source's
    // identity reads as now.
    let source_key = if unkeyed == Some(source) && keys_target_by_source(def) {
        super::source_key::primary_key_names(client, target).await?
    } else {
        key_of(client, source).await?
    };
    let key = target_key(def, &source_key);
    // A 1-1 target's key text is its source's, so its record takes the
    // source record's encoding: a source record migrated with only some
    // columns of a `NULLS NOT DISTINCT` key encoded would otherwise give the
    // target, keyed by that index's shape, every column encoded.
    if keys_target_by_source(def)
        && unkeyed != Some(source)
        && let Some((recorded, encoded)) = recorded_encoding(client, source).await?
        && recorded == key
    {
        return write_encoded(client, target, &key, &encoded).await;
    }
    write(client, target, &key).await
}

/// The key recorded for `table` (an unquoted `schema.table`), if it has a
/// record tied to it ([`tied_to`]), the way [`ddl::identity_key_columns`]
/// reads it.
pub(crate) async fn recorded_for(
    client: &impl GenericClient,
    table: &str,
) -> Result<Option<Vec<String>>, tokio_postgres::Error> {
    Ok(client
        .query_typed_opt(
            &format!(
                "select k.key_columns from definition_keys k where k.table_name = $1 and {}",
                tied_to("$2")
            ),
            &[
                (&table, Type::TEXT),
                (&ddl::regclass_arg(table), Type::TEXT),
            ],
        )
        .await?
        .map(|row| row.get(0)))
}

/// Ties each record a logical restore brought (its stored `definition_keys`
/// oid isn't the live one) to the table at its name now, so a drop and
/// create after the restore unties it again. A record whose table doesn't
/// exist is left as it is.
pub(crate) async fn retie_restored(
    client: &impl GenericClient,
    loaded_only: bool,
) -> Result<(), tokio_postgres::Error> {
    let restored: Vec<String> = client
        .query(
            "select k.table_name from definition_keys k \
             where k.catalog_oid <> k.tableoid and (not $1 or k.catalog_oid = 0)",
            &[&loaded_only],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    for table in restored {
        client
            .execute(
                "update definition_keys k \
                 set relation_oid = pg_catalog.to_regclass($2)::pg_catalog.oid, \
                     catalog_oid = k.tableoid \
                 where k.table_name = $1 and pg_catalog.to_regclass($2) is not null",
                &[&table, &ddl::regclass_arg(&table)],
            )
            .await?;
    }
    Ok(())
}

/// The raw key columns of `key` (`table`'s, each with its encoding) that
/// hold a `NULL` in a suspect leaf of `table`'s partition tree: a leaf that
/// reads the column as nullable while the root reads it as `NOT NULL`
/// (`ddl::not_null_sql`), the shape Postgres 18 leaves when `SET NOT NULL` on
/// a partitioned table validates over a `NOT VALID`, `NULL`-holding
/// partition (#2216). The catalog aims the check and a scan of each suspect
/// leaf observes it: a plain table, or a tree whose leaves read as its root
/// does, costs one catalog query and no scan, and a suspect leaf with no
/// `NULL` observes nothing. The scan tests `num_nulls(column) > 0`, which
/// the planner can't fold away through the root's `NOT NULL` as it folds
/// `column is null`.
pub(crate) async fn null_in_raw_key(
    client: &impl GenericClient,
    table: &str,
    key: &[ddl::PrimaryKeyColumn],
) -> Result<Vec<String>, tokio_postgres::Error> {
    let raw: Vec<String> = key
        .iter()
        .filter(|c| !c.nullable)
        .map(|c| c.name.clone())
        .collect();
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    let suspects = client
        .query_typed(
            concat!(
                "with recursive tree(oid) as ( \
                     select h.inhrelid from pg_catalog.pg_inherits h \
                     where h.inhparent = pg_catalog.to_regclass($1) \
                     union all \
                     select h.inhrelid from tree t \
                     join pg_catalog.pg_inherits h on h.inhparent = t.oid) \
                 select pg_catalog.format('%I.%I', n.nspname, c.relname), \
                        l.attname::text \
                 from tree t \
                 join pg_catalog.pg_class c on c.oid = t.oid and c.relkind <> 'p' \
                 join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
                 join pg_catalog.pg_attribute r \
                   on r.attrelid = pg_catalog.to_regclass($1) and r.attname::text = any($2) \
                  and r.attnum > 0 and not r.attisdropped \
                 join pg_catalog.pg_attribute l \
                   on l.attrelid = t.oid and l.attname = r.attname \
                 where ",
                crate::defs::ddl::not_null_sql!("r"),
                " and not ",
                crate::defs::ddl::not_null_sql!("l"),
                " order by 1, 2"
            ),
            &[
                (&ddl::regclass_arg(table), Type::TEXT),
                (&raw, Type::TEXT_ARRAY),
            ],
        )
        .await?;
    let mut found: Vec<String> = Vec::new();
    for row in suspects {
        let (leaf, column): (String, String) = (row.get(0), row.get(1));
        let held: bool = client
            .query_one(
                &format!(
                    "select exists (select 1 from only {leaf} \
                     where pg_catalog.num_nulls({}) > 0)",
                    crate::pool::quote_ident(&column)
                ),
                &[],
            )
            .await?
            .get(0);
        if held && !found.contains(&column) {
            found.push(column);
        }
    }
    Ok(found)
}

/// `table`'s unique indexes, oldest first, each as `name (key columns)` with
/// its `INCLUDE` columns and whatever keeps it from being a row identity.
pub(crate) async fn unique_indexes(
    client: &impl GenericClient,
    table: &str,
) -> Result<Vec<String>, tokio_postgres::Error> {
    Ok(client
        .query_typed(
            concat!(
                "select pg_catalog.format('%I (%s)%s%s', c.relname, \
                    (select string_agg(case when k.attnum = 0 then 'an expression' \
                                            else pg_catalog.quote_ident(a.attname) end, \
                                       ', ' order by k.ord) \
                     from unnest(i.indkey::int2[]) with ordinality k(attnum, ord) \
                     left join pg_catalog.pg_attribute a \
                       on a.attrelid = i.indrelid and a.attnum = k.attnum \
                     where k.ord <= i.indnkeyatts), \
                    case when i.indnatts > i.indnkeyatts then \
                        ' include (' || \
                        (select string_agg(pg_catalog.quote_ident(a.attname), ', ' \
                                           order by k.ord) \
                         from unnest(i.indkey::int2[]) with ordinality k(attnum, ord) \
                         join pg_catalog.pg_attribute a \
                           on a.attrelid = i.indrelid and a.attnum = k.attnum \
                         where k.ord > i.indnkeyatts) || ')' \
                    else '' end, \
                    concat_ws('', \
                        case when i.indisprimary then ', the primary key' end, \
                        case when not i.indisvalid then ', invalid' end, \
                        case when i.indpred is not null then ', partial' end, \
                        case when not i.indimmediate then ', deferrable' end, \
                        case when exists ( \
                                 select 1 \
                                 from unnest(i.indkey::int2[], i.indclass::oid[]) \
                                      with ordinality k(attnum, opclass, ord) \
                                 join pg_catalog.pg_opclass oc on oc.oid = k.opclass \
                                 where k.ord <= i.indnkeyatts and k.attnum <> 0 \
                                   and not oc.opcdefault) \
                             then ', under a non-default operator class' end, \
                        case when exists ( \
                                 select 1 \
                                 from unnest(i.indkey::int2[], i.indcollation::oid[]) \
                                      with ordinality k(attnum, coll, ord) \
                                 join pg_catalog.pg_attribute a \
                                   on a.attrelid = i.indrelid and a.attnum = k.attnum \
                                 where k.ord <= i.indnkeyatts \
                                   and k.coll <> a.attcollation) \
                             then ', under a collation other than its column''s' end, \
                        case when not i.indnullsnotdistinct and exists ( \
                                 select 1 \
                                 from unnest(i.indkey::int2[]) with ordinality k(attnum, ord) \
                                 join pg_catalog.pg_attribute a \
                                   on a.attrelid = i.indrelid and a.attnum = k.attnum \
                                 where k.ord <= i.indnkeyatts and not ",
                crate::defs::ddl::not_null_sql!("a"),
                ") \
                             then ', over a nullable column and not NULLS NOT DISTINCT' end, \
                        case when not i.indnullsnotdistinct and exists ( \
                                 select 1 \
                                 from unnest(i.indkey::int2[]) with ordinality k(attnum, ord) \
                                 join pg_catalog.pg_attribute a \
                                   on a.attrelid = i.indrelid and a.attnum = k.attnum \
                                 where k.ord <= i.indnkeyatts and a.attnotnull and not ",
                crate::defs::ddl::not_null_sql!("a"),
                ") \
                             then ' (a NOT NULL ... NOT VALID column is nullable until \
                                   VALIDATE CONSTRAINT)' end)) \
             from pg_catalog.pg_index i \
             join pg_catalog.pg_class c on c.oid = i.indexrelid \
             where i.indrelid = pg_catalog.to_regclass($1) and i.indisunique \
             order by i.indexrelid"
            ),
            &[(&ddl::regclass_arg(table), Type::TEXT)],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect())
}

/// The refusal for `table` (an unquoted `schema.table`) when it has a record
/// tied to it and no index over the recorded key now: the table, the
/// recorded key and the unique indexes it has. `None` when it has one, has
/// no record, or doesn't exist (its own check reports that).
pub(crate) async fn missing(
    client: &impl GenericClient,
    table: &str,
) -> Result<Option<DdlError>, tokio_postgres::Error> {
    let Some(recorded) = recorded_for(client, table).await? else {
        return Ok(None);
    };
    if !ddl::identity_key_columns(client, table).await?.is_empty() {
        return Ok(None);
    }
    let trellis_target = super::source_key::is_trellis_target(client, table).await?;
    // The recorded key's index is there, as a deferrable primary key (made
    // deferrable after define, or defined by an earlier release): that is
    // the refusal, with its remedy.
    if !trellis_target
        && let Some(deferrable) = super::source_key::deferrable_primary_key(client, table).await?
        && let DdlError::DeferrablePrimaryKey { key, .. } = &deferrable
        && same_columns(key, &recorded)
    {
        return Ok(Some(deferrable));
    }
    Ok(Some(DdlError::RecordedKeyMissing {
        table: table.to_string(),
        indexes: unique_indexes(client, table).await?,
        trellis_target,
        recorded,
    }))
}

/// Whether `a` and `b` are the same key columns, in any order.
fn same_columns(a: &[String], b: &[String]) -> bool {
    let (mut a, mut b) = (a.to_vec(), b.to_vec());
    a.sort();
    b.sort();
    a == b
}

/// What a resume reads of one table a definition keys by ([`decide`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableKey {
    /// The recorded key columns, if the table's name has a record, and
    /// whether that record is tied to the relation at the name now
    /// ([`tied_to`]): `false` for a record of a table since dropped.
    pub(crate) recorded: Option<(Vec<String>, bool)>,
    /// Whether the table has a valid primary key or qualifying unique index
    /// over exactly the recorded columns.
    pub(crate) resolves: bool,
    /// The table's primary key's key columns, in key order; empty when it
    /// has none.
    pub(crate) primary_key: Vec<String>,
    /// Whether the table is a definition's target, keyed by its definition.
    pub(crate) trellis_target: bool,
    /// The `KEY (...)` the definition declares for the table (ADR-0026):
    /// its key whatever the table's primary key is, and `resolves` is then
    /// whether an index backs it ([`super::source_key::backing`]).
    pub(crate) declared: Option<Vec<String>>,
    /// Whether a key column the record renders raw can hold `NULL` now
    /// ([`raw_now_nullable`]): the record is taken again, in the encoding
    /// its index gives it now.
    pub(crate) raw_nullable: bool,
}

/// What a resume does with one table's key ([`decide`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Rekey {
    /// The record holds: nothing to do.
    Keep,
    /// Record these columns, tied to the relation at the name now, for
    /// every reader of the table.
    Record(Vec<String>),
    /// A Trellis target lost the index over its recorded key: only the index
    /// coming back repairs it.
    Missing { recorded: Vec<String> },
    /// A user table's key changed, and it has no primary key to take: no
    /// other unique index is taken instead.
    NoPrimaryKey { recorded: Vec<String> },
    /// No index backs the table's declared `KEY (...)`: only one built
    /// again repairs it.
    Unbacked { declared: Vec<String> },
}

/// What a resume of a definition does with the key of one table it keys by,
/// `key` (`docs/decisions/0026-source-keys.md#keeping-the-key`).
///
/// A record that holds (tied to the table, with its index) is kept. A
/// Trellis target keeps the key its definition gave it: the record is tied
/// again to a table with its index, and refused without one. A user table
/// whose key changed (no index over the record, a record of a dropped
/// table, or a primary key other than the record, whatever unique index
/// over the recorded columns is left) takes its primary key now, for every
/// kind of reader, and refuses without one: a 1-1 target keyed by the old
/// key is re-keyed to it ([`target_repair`]). A user table with no record
/// at all is keyed by its row identity and keeps it.
pub(crate) fn decide(key: &TableKey) -> Rekey {
    // A declared `KEY` is the table's key while an index backs it, whatever
    // its primary key does: it is recorded again for a table at the name
    // that isn't the one recorded, and never replaced by the primary key.
    if let Some(declared) = &key.declared {
        if !key.resolves {
            return Rekey::Unbacked {
                declared: declared.clone(),
            };
        }
        return match &key.recorded {
            Some((recorded, true)) if recorded == declared && !key.raw_nullable => Rekey::Keep,
            _ => Rekey::Record(declared.clone()),
        };
    }
    let Some((recorded, tied)) = &key.recorded else {
        return Rekey::Keep;
    };
    // A user table's primary key is what capture keys it by: one other than
    // the record is a changed key even while a unique index over the
    // recorded columns is left.
    let primary_key_moved =
        !key.trellis_target && !key.primary_key.is_empty() && key.primary_key != *recorded;
    if key.resolves && (*tied || key.trellis_target) && !primary_key_moved {
        return if *tied && !key.raw_nullable {
            Rekey::Keep
        } else {
            Rekey::Record(recorded.clone())
        };
    }
    if key.trellis_target {
        return Rekey::Missing {
            recorded: recorded.clone(),
        };
    }
    if key.primary_key.is_empty() {
        return Rekey::NoPrimaryKey {
            recorded: recorded.clone(),
        };
    }
    Rekey::Record(key.primary_key.clone())
}

/// What [`decide`] reads of `table` (an unquoted `schema.table`); `None`
/// when it doesn't exist, which the re-validation reports itself.
async fn table_key(
    client: &impl GenericClient,
    table: &str,
    declared: Option<&[String]>,
) -> Result<Option<TableKey>, tokio_postgres::Error> {
    let regclass = ddl::regclass_arg(table);
    let Some(row) = client
        .query_typed_opt(
            &format!(
                "select (select k.key_columns from definition_keys k where k.table_name = $2), \
                        coalesce((select {} from definition_keys k where k.table_name = $2), \
                                 false), \
                        exists (select 1 from transform_definitions d \
                                where d.target_table = $2), \
                        array(select a.attname::text \
                              from pg_catalog.pg_index i \
                              cross join unnest(i.indkey::int2[]) with ordinality k(attnum, ord) \
                              join pg_catalog.pg_attribute a \
                                on a.attrelid = i.indrelid and a.attnum = k.attnum \
                              where i.indrelid = r.oid and i.indisprimary \
                                and k.ord <= i.indnkeyatts \
                              order by k.ord) \
                 from (select pg_catalog.to_regclass($1) as oid) r \
                 where r.oid is not null",
                tied_to("$1")
            ),
            &[(&regclass, Type::TEXT), (&table, Type::TEXT)],
        )
        .await?
    else {
        return Ok(None);
    };
    let recorded: Option<Vec<String>> = row.get(0);
    let resolves = match (declared, &recorded) {
        (Some(key), _) => super::source_key::backing(client, table, key)
            .await?
            .is_some(),
        (None, Some(columns)) => !ddl::identity_key_columns_over(client, table, Some(columns))
            .await?
            .is_empty(),
        (None, None) => false,
    };
    Ok(Some(TableKey {
        recorded: recorded.map(|columns| (columns, row.get(1))),
        resolves,
        primary_key: row.get(3),
        trellis_target: row.get(2),
        declared: declared.map(<[String]>::to_vec),
        raw_nullable: !raw_now_nullable(client, table).await?.is_empty(),
    }))
}

/// The `KEY (...)` `definition` declares for its source (a `JOIN`'s `FROM`
/// table), if any.
fn declared_on_source(definition: &Definition) -> Option<Vec<String>> {
    let def = &definition.def;
    super::source_key::declared_on(def, super::join::spec(def).map(|_| super::join::Side::From))
        .map(<[String]>::to_vec)
}

/// The tables `definition` keys by, each with the `KEY (...)` it declares
/// for it: its source, each of a `JOIN`'s joined tables by position, and
/// its target, in that order.
async fn tables_of(
    client: &impl GenericClient,
    definition: &Definition,
) -> Result<Vec<(String, Option<Vec<String>>)>, CatalogError> {
    let mut tables = vec![(
        definition.source_table.clone(),
        declared_on_source(definition),
    )];
    let joined = super::catalog::joined_tables_of(client, definition.id).await?;
    for (index, joined) in joined.into_iter().enumerate() {
        let side = super::join::Side::Joined(super::join::Position::of_index(index));
        tables.push((
            joined,
            super::source_key::declared_on(&definition.def, Some(side)).map(<[String]>::to_vec),
        ));
    }
    tables.push((definition.target_table.clone(), None));
    Ok(tables)
}

/// The refusal [`decide`]'s `rekey` makes for `table`, or `None` for one it
/// doesn't refuse.
async fn refusal(
    client: &impl GenericClient,
    table: &str,
    rekey: Rekey,
) -> Result<Option<CatalogError>, tokio_postgres::Error> {
    Ok(match rekey {
        Rekey::Keep | Rekey::Record(_) => None,
        Rekey::Missing { recorded } => Some(CatalogError::Ddl(DdlError::RecordedKeyMissing {
            table: table.to_string(),
            recorded,
            indexes: unique_indexes(client, table).await?,
            trellis_target: true,
        })),
        Rekey::NoPrimaryKey { recorded } => {
            Some(CatalogError::Ddl(DdlError::NoPrimaryKeyToRecord {
                table: table.to_string(),
                recorded,
                indexes: unique_indexes(client, table).await?,
            }))
        }
        Rekey::Unbacked { declared } => Some(CatalogError::Ddl(DdlError::KeyNotBacked {
            table: table.to_string(),
            indexes: unique_indexes(client, table).await?,
            partitioned: super::partition_tree::is_partitioned_root(client, table).await?,
            key: declared,
        })),
    })
}

/// A resume's re-keying of `definition`, in `txn`, before it re-validates:
/// a 1-1 target keyed by another key than its source's now is re-keyed in
/// place ([`repair_target_key`]), then each table it keys by has what
/// [`decide`] says. A re-recorded key is the table's, for every reader of
/// it, so it commits only with the resume. Refuses as [`target_repair`] and
/// [`decide`] do; the caller's savepoint undoes what was made before.
///
/// A re-recorded key that differs from the recorded one also pauses every
/// other reader of the table still running ([`pause_running_readers`]): the
/// capture pass takes a primary key that is the table's record as every
/// reader's key (`staging::schema_change::pause_readers_of_missing`), so a
/// reader that wasn't paused when the key changed (this one was paused for
/// another reason, and resumed before the pass saw the change) would
/// otherwise read rows keyed by the new key into state keyed by the old. A
/// re-keyed 1-1 target's own record is one of them: the transforms reading
/// it are paused, and their own resume follows these rules over its new key.
/// A record taken again over the same columns in another encoding (a raw
/// key that can hold `NULL` now, [`raw_now_nullable`]) pauses them the same
/// way ([`PauseReason::RawKeyNowNullable`]).
pub(crate) async fn rekey_for_resume(
    txn: &tokio_postgres::Transaction<'_>,
    definition: &Definition,
) -> Result<(), CatalogError> {
    let repaired = repair_target_key(txn, definition).await?;
    for Rerecord {
        table,
        old,
        columns,
    } in rekey(txn, definition, repaired.as_ref()).await?
    {
        let encoded_before = recorded_encoding(txn, &table).await?.map(|(_, e)| e);
        write(txn, &table, &columns).await?;
        if old != columns {
            let reason = PauseReason::KeyRerecorded {
                table: table.clone(),
                old: old.clone(),
                new: columns.clone(),
            };
            pause_running_readers(txn, definition.id, &table, &reason).await?;
        } else if let Some(before) = encoded_before
            && recorded_encoding(txn, &table).await?.map(|(_, e)| e) != Some(before)
        {
            // Same columns, another encoding: every key the other readers
            // stored or staged renders the old way.
            let reason = PauseReason::RawKeyNowNullable {
                table: table.clone(),
                columns: columns.clone(),
            };
            pause_running_readers(txn, definition.id, &table, &reason).await?;
        }
        crate::instance_log::info!(
            transform = %definition.target_table,
            table = %table,
            key = %columns.join(", "),
            "recorded the key of a table whose key changed while its reader was paused"
        );
    }
    Ok(())
}

/// A key [`rekey_for_resume`] records for a table ([`Rekey::Record`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Rerecord {
    /// The table (an unquoted `schema.table`).
    pub(crate) table: String,
    /// Its recorded key columns now.
    pub(crate) old: Vec<String>,
    /// The key columns recorded for it.
    pub(crate) columns: Vec<String>,
}

/// What [`rekey_for_resume`] does with `definition`'s keys, reading only:
/// the key it records for each table whose [`decide`] is a record, or the
/// refusal it makes. `repaired` is the re-keying [`repair_target_key`]
/// makes of the target first ([`target_repair`]): the target then has the
/// index over the repair's key, which is recorded for it.
pub(crate) async fn rekey(
    client: &impl GenericClient,
    definition: &Definition,
    repaired: Option<&TargetRepair>,
) -> Result<Vec<Rerecord>, CatalogError> {
    let mut records = Vec::new();
    for (table, declared) in tables_of(client, definition).await? {
        let Some(key) = table_key(client, &table, declared.as_deref()).await? else {
            continue;
        };
        if let Some(repair) = repaired.filter(|r| r.target == table) {
            // Recorded again over the same columns too when the repair
            // changed only the key's encoding (a source key recorded again
            // in another encoding, [`target_repair`]).
            let old = key.recorded.map(|(old, _)| old).unwrap_or_default();
            let encoded = recorded_encoding(client, &table)
                .await?
                .map(|(_, encoded)| !encoded.is_empty());
            if old != repair.key || encoded != Some(repair.nullable) {
                records.push(Rerecord {
                    table,
                    old,
                    columns: repair.key.clone(),
                });
            }
            continue;
        }
        match decide(&key) {
            Rekey::Keep => {}
            Rekey::Record(columns) => records.push(Rerecord {
                old: key.recorded.map(|(old, _)| old).unwrap_or_default(),
                table,
                columns,
            }),
            rekey => {
                if let Some(err) = refusal(client, &table, rekey).await? {
                    return Err(err);
                }
            }
        }
    }
    Ok(records)
}

/// Records `rerecords` ([`rekey`]) in `txn` and nothing else: a resume's
/// outcome does it in a transaction it rolls back, so the re-validation it
/// reports reads the keys a resume's would (`staging::pause_message`).
///
/// Every record's row lock is taken first, without waiting: a record
/// another transaction holds (a resume or define writing it) fails it with
/// `lock_not_available` at once. Holding one record while it waits for
/// another could close a deadlock with a resume writing the same two
/// records in the other order (two `JOIN`s over one pair of tables), whose
/// deadlock check, having waited first, would fail the resume.
pub(crate) async fn write_rerecords(
    txn: &tokio_postgres::Transaction<'_>,
    rerecords: &[Rerecord],
) -> Result<(), tokio_postgres::Error> {
    let tables: Vec<&str> = rerecords.iter().map(|r| r.table.as_str()).collect();
    txn.execute(
        "select 1 from definition_keys where table_name = any($1) for update nowait",
        &[&tables],
    )
    .await?;
    for r in rerecords {
        write(txn, &r.table, &r.columns).await?;
    }
    Ok(())
}

/// Pauses every definition but `resumed` that reads `table` (its source or
/// a `JOIN`'s joined table) and is still running, as the capture pass pauses
/// the readers of a primary key redefined from `old` to `new`: they are
/// keyed by `old`, and their own resume rebuilds them over `new`. A paused
/// reader is left alone, so this never waits on a concurrent resume of one.
async fn pause_running_readers(
    txn: &tokio_postgres::Transaction<'_>,
    resumed: i64,
    table: &str,
    reason: &PauseReason,
) -> Result<(), CatalogError> {
    let running: Vec<i64> = txn
        .query(
            &format!(
                "select id from transform_definitions \
                 where id <> $1 and {} and status = any($3) \
                 order by id",
                super::catalog::reads_table_sql("transform_definitions", "$2")
            ),
            &[
                &resumed,
                &table,
                &super::model::StoredStatus::dispatchable(),
            ],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    for id in running {
        if super::lifecycle::pause(txn, id, reason).await? {
            crate::instance_log::warn!(transform_id = id, table = %table, "definition paused: {reason}");
        }
    }
    Ok(())
}

/// Refuses `definition` when a table it keys by has a key it can't key by
/// now: what [`decide`] refuses, and a record tied to the table that has no
/// index (a resume re-records it first, [`rekey_for_resume`]). A record of a
/// dropped table refuses only as [`decide`] does: the table at the name is
/// keyed by its row identity until a resume ties it. It also refuses a
/// `NULL` in a key column the record renders raw ([`null_in_raw_key`]).
pub(crate) async fn check(
    client: &impl GenericClient,
    definition: &Definition,
) -> Result<(), CatalogError> {
    for (table, declared) in tables_of(client, definition).await? {
        let Some(key) = table_key(client, &table, declared.as_deref()).await? else {
            continue;
        };
        let tied = key.recorded.as_ref().is_some_and(|(_, tied)| *tied);
        match decide(&key) {
            Rekey::Keep => {}
            Rekey::Record(_) if !tied => {}
            Rekey::Record(_) => {
                if let Some(err) = missing(client, &table).await? {
                    return Err(CatalogError::Ddl(err));
                }
            }
            rekey => {
                if let Some(err) = refusal(client, &table, rekey).await? {
                    return Err(err);
                }
            }
        }
        // A `NULL` in a key column the record renders raw (a suspect leaf of
        // a partitioned table, #2216) would be keyed as an empty part, or
        // missed by a build's range comparisons.
        if !key.trellis_target {
            let pk = ddl::identity_key_columns(client, &table).await?;
            let columns = null_in_raw_key(client, &table, &pk).await?;
            if !columns.is_empty() {
                return Err(CatalogError::Ddl(DdlError::NullInNotNullKey {
                    table,
                    columns,
                }));
            }
        }
    }
    Ok(())
}

/// `table`'s `INCLUDE` columns (an unquoted `schema.table`), in index order,
/// that an earlier release read as key columns: those of the index that
/// release keyed `table` by (its primary key, else its oldest immediate,
/// non-partial unique index that is `NULLS NOT DISTINCT` or over `NOT NULL`
/// columns only, `INCLUDE` columns counted), when that index's key columns
/// are `key`. Empty otherwise: any other index with `INCLUDE` columns, a
/// covering index beside the key among them, never keyed anything. It reads
/// bare `attnotnull`, as that release did, not `ddl::not_null_sql`.
async fn included_columns(
    client: &impl GenericClient,
    table: &str,
    key: &[String],
) -> Result<Vec<String>, tokio_postgres::Error> {
    Ok(client
        .query_typed(
            "select array(select a.attname::text \
                          from unnest(i.indkey::int2[]) with ordinality k(attnum, ord) \
                          join pg_catalog.pg_attribute a \
                            on a.attrelid = i.indrelid and a.attnum = k.attnum \
                          where k.ord > i.indnkeyatts \
                            and a.attname::text <> all($2) \
                          order by k.ord) \
             from (select i.* from pg_catalog.pg_index i \
                   where i.indrelid = pg_catalog.to_regclass($1) \
                     and (i.indisprimary \
                          or (i.indisunique and i.indimmediate and i.indpred is null \
                              and i.indexprs is null \
                              and (i.indnullsnotdistinct \
                                   or not exists ( \
                                       select 1 from pg_catalog.pg_attribute a \
                                       where a.attrelid = i.indrelid \
                                         and a.attnum = any(i.indkey) \
                                         and not a.attnotnull)))) \
                   order by i.indisprimary desc, i.indexrelid \
                   limit 1) i \
             where i.indnatts > i.indnkeyatts \
               and array(select a.attname::text \
                         from unnest(i.indkey::int2[]) with ordinality k(attnum, ord) \
                         join pg_catalog.pg_attribute a \
                           on a.attrelid = i.indrelid and a.attnum = k.attnum \
                         where k.ord <= i.indnkeyatts \
                         order by k.ord) = $2",
            &[
                (&ddl::regclass_arg(table), Type::TEXT),
                (&key, Type::TEXT_ARRAY),
            ],
        )
        .await?
        .into_iter()
        .next()
        .map(|row| row.get(0))
        .unwrap_or_default())
}

/// The `capture_failure` of a 1-1 definition reading `source`, a 1-1 target
/// an earlier release keyed by `table`'s key with its `INCLUDE` columns
/// (#1722), so that release keyed this target by them too.
pub(crate) fn included_upstream_reason(
    target: &str,
    source: &str,
    table: &str,
    included: &[String],
) -> String {
    format!(
        "transform {target} reads {source}, which an earlier release built over {table}'s key \
         with its INCLUDE columns ({}) as if they were key columns, so it keyed {target} by \
         them too; they are not part of the key. RESUME {source} first, then RESUME this \
         transform, which re-keys it and rebuilds it (its target keeps its rows, user indexes \
         and grants, and loses the columns it no longer creates), or drop the transform and \
         define it again",
        included.join(", ")
    )
}

/// The `capture_failure` of a definition an earlier release built over the
/// `INCLUDE` columns of `table`'s key (#1722).
pub(crate) fn included_key_reason(target: &str, table: &str, included: &[String]) -> String {
    format!(
        "transform {target} was built by an earlier release over {table}'s key with its \
         INCLUDE columns ({}) as if they were key columns; they are not part of the key. \
         RESUME re-keys the transform and rebuilds it (a 1-1 target keeps its rows, user \
         indexes and grants, and loses the columns it no longer creates), or drop the \
         transform and define it again",
        included.join(", ")
    )
}

/// Ties the records a logical restore brought to the tables at their names
/// ([`retie_restored`]), then records the keys of every stored definition
/// whose target has no record (`definition_keys`): one a release before the
/// record existed stored. Run at attach
/// ([`super::grammar::pause_unloadable_in`]), in `txn`, after the
/// definitions this binary can't run or read are paused, which it skips.
///
/// In id order, so a definition reading another's target finds that target's
/// key recorded first. The target's key is the one its parsed definition
/// gives ([`target_key`]), even when the index today's rule would pick is a
/// user's: a definition whose target has no index over it then refuses its
/// next resume or build, by name ([`check`]). A source's and a joined table's
/// is its row identity now.
///
/// A definition whose source or joined table's key index has `INCLUDE`
/// columns was built over them as key columns (#1722): it is paused with a
/// `capture_failure` naming them ([`included_key_reason`]). So is a 1-1
/// definition reading such a definition's 1-1 target, at any depth, whose
/// target that release keyed by the same columns
/// ([`included_upstream_reason`]). Returns how many it paused.
pub(crate) async fn backfill_in(
    txn: &tokio_postgres::Transaction<'_>,
    floors: &Floors,
    oldest: i32,
    current: i32,
) -> Result<usize, CatalogError> {
    retie_restored(txn, true).await?;
    let rows = txn
        .query(
            &format!(
                "select d.id, d.source_table, d.target_table, {}, d.definition_text, \
                        d.grammar_version, d.floor_version \
                 from transform_definitions d \
                 where not exists (select 1 from definition_keys k \
                                   where k.table_name = d.target_table) \
                 order by d.id",
                super::catalog::joined_tables_array_sql("d")
            ),
            &[],
        )
        .await?;
    let mut paused = 0;
    // The 1-1 targets an earlier release keyed by an `INCLUDE` column, with
    // the table and the columns: a 1-1 reader of one is keyed by them too.
    let mut mis_keyed: Vec<(String, String, Vec<String>)> = Vec::new();
    for row in &rows {
        let (id, source, target, joined): (i64, String, String, Vec<String>) =
            (row.get(0), row.get(1), row.get(2), row.get(3));
        let joined: Vec<&str> = joined.iter().map(String::as_str).collect();
        let (text, grammar_version, floor): (&str, i32, &str) =
            (row.get(4), row.get(5), row.get(6));
        if floors
            .unrunnable_in(floor, grammar_version, current)
            .is_some()
        {
            continue;
        }
        let Ok(mut def) = super::grammar::load_in(text, grammar_version, oldest, current) else {
            continue;
        };
        let unkeyed = declare_released_keys(txn, id, &mut def, &source, &joined, &target).await?;
        record_except(
            txn,
            &def,
            &source,
            &joined,
            &target,
            unkeyed.as_ref().map(|(table, _)| table.as_str()),
        )
        .await?;
        if let Some((_, reason)) = unkeyed
            && super::lifecycle::pause(txn, id, &PauseReason::capture(&source, reason)).await?
        {
            paused += 1;
        }
        for reason in deferrable_reasons(txn, &def, &source, &joined, &target).await? {
            if super::lifecycle::pause(txn, id, &PauseReason::capture(&source, reason)).await? {
                paused += 1;
            }
        }
        let mut included = Vec::new();
        for table in std::iter::once(source.as_str()).chain(joined.iter().copied()) {
            let key = released_key_names(txn, table).await?;
            let columns = included_columns(txn, table, &key).await?;
            if !columns.is_empty() {
                included.push((table.to_string(), columns));
            }
        }
        let one_to_one = matches!(
            def.key_space,
            KeySpace::OneToOne | KeySpace::JoinOneToOne(_)
        );
        let upstream = mis_keyed
            .iter()
            .find(|(upstream, _, _)| *upstream == source)
            .filter(|_| one_to_one)
            .map(|(_, table, columns)| (table.clone(), columns.clone()));
        let reason = if let Some((table, columns)) = &upstream {
            Some(included_upstream_reason(&target, &source, table, columns))
        } else {
            included
                .first()
                .map(|(table, columns)| included_key_reason(&target, table, columns))
        };
        if one_to_one {
            let from = upstream.or_else(|| {
                included
                    .iter()
                    .find(|(table, _)| *table == source)
                    .map(|(table, columns)| (table.clone(), columns.clone()))
            });
            if let Some((table, columns)) = from {
                mis_keyed.push((target.clone(), table, columns));
            }
        }
        if let Some(reason) = reason
            && super::lifecycle::pause(txn, id, &PauseReason::capture(&source, reason)).await?
        {
            paused += 1;
        }
    }
    Ok(paused)
}

/// The `capture_failure` of a definition reading `table`, which has no
/// primary key and which an earlier release keyed by a unique index that
/// backs no key now (ADR-0026); `indexes` are its unique indexes.
pub(crate) fn unkeyed_reason(target: &str, table: &str, indexes: &[String]) -> String {
    format!(
        "transform {target} reads {table}, which has no primary key. An earlier release \
         keyed it by a unique index it chose; Trellis now keys a table by its primary key or \
         by a KEY (column, ...) the definition names, backed by a valid, immediate, \
         non-partial unique index over exactly those columns and no expression, every \
         column NOT NULL or the index NULLS NOT DISTINCT, and none of {table}'s does ({}). \
         Add a primary key (ALTER TABLE {table} ADD PRIMARY KEY ...) and RESUME this \
         transform, or DROP TRANSFORM and define it again with a valid KEY (...)",
        if indexes.is_empty() {
            "it has no unique index".to_string()
        } else {
            indexes.join(", ")
        }
    )
}

/// The `capture_failure` of a 1-1 definition reading `table`, which has no
/// primary key, whose target is keyed by `built_on` (the primary key
/// `table` had at define) while the index an earlier release chose for
/// `table` is over `chosen` ([`declare_released_keys`]).
pub(crate) fn rebuilt_key_reason(
    target: &str,
    table: &str,
    chosen: &[String],
    built_on: &[String],
) -> String {
    format!(
        "transform {target} reads {table}, which has no primary key. Its target is keyed by \
         ({}), the key {table} had when the transform was defined, and the unique index an \
         earlier release chose for {table} is over ({}), another key. Add the primary key \
         back (ALTER TABLE {table} ADD PRIMARY KEY ({})) and RESUME this transform, or \
         DROP TRANSFORM and define it again with a valid KEY (...)",
        built_on.join(", "),
        chosen.join(", "),
        built_on.join(", "),
    )
}

/// The `capture_failure` of a definition reading `table`, whose primary key
/// (`constraint`, over `key`) is deferrable: an earlier release keyed a
/// table by one, and Trellis now refuses it ([`DdlError::DeferrablePrimaryKey`]).
pub(crate) fn deferrable_key_reason(
    target: &str,
    table: &str,
    constraint: &str,
    key: &[String],
) -> String {
    format!(
        "transform {target} reads {table}, whose primary key ({}) is deferrable. An earlier \
         release keyed it by that key; Trellis no longer keys a table by a deferrable key, \
         which can hold duplicate keys inside a transaction. Recreate it not deferrable, in \
         one statement (ALTER TABLE {table} DROP CONSTRAINT {constraint}, ADD PRIMARY KEY \
         ({})), and RESUME this transform, or DROP TRANSFORM and define it again with KEY (...) \
         over a unique index that isn't deferrable",
        key.join(", "),
        key.join(", "),
    )
}

/// The `capture_failure` reasons ([`deferrable_key_reason`]) of a released
/// definition `def` over `source` and `joined`, one for each that is a user
/// table with a deferrable primary key and no `KEY` the definition declares
/// for it. Such a table keys nothing now: its record is that key's columns
/// ([`record_except`]), with no index the identity reads over them, and the
/// definition pauses; recreating the key not deferrable and `RESUME` repairs
/// it.
async fn deferrable_reasons(
    client: &impl GenericClient,
    def: &TransformDef,
    source: &str,
    joined: &[&str],
    target: &str,
) -> Result<Vec<String>, tokio_postgres::Error> {
    let mut reasons = Vec::new();
    for table in std::iter::once(source).chain(joined.iter().copied()) {
        if super::source_key::declared_by_reader(def, source, joined, table).is_some()
            || super::source_key::is_trellis_target(client, table).await?
        {
            continue;
        }
        if let Some(DdlError::DeferrablePrimaryKey {
            constraint, key, ..
        }) = super::source_key::deferrable_primary_key(client, table).await?
        {
            reasons.push(deferrable_key_reason(target, table, &constraint, &key));
        }
    }
    Ok(reasons)
}

/// A released definition over a user table with no primary key, which an
/// earlier release keyed by a unique index it chose (its oldest qualifying
/// one): the definition `id` gets that index's key columns as an explicit
/// `KEY (...)` for the table, written into its stored text, when that index
/// backs a key now ([`super::source_key::backing`], and the key types'
/// allowlist), so it keeps running on the same key (ADR-0026, #1745 rule
/// 8). Otherwise returns the table and its unique indexes, and nothing is
/// written: [`backfill_in`] pauses the definition with the returned
/// reason. A table that has a primary key (a deferrable one among them,
/// which [`deferrable_reasons`] pauses the definition for), a `KEY` the
/// definition declares already, or that is another transform's target, is
/// left as it is.
///
/// A 1-1 target (plain or `JOIN`) is keyed by its source's key as it was
/// at define, its primary key and its ledger over the same columns. Its
/// source can have no primary key now only because that key was dropped
/// after define, so the index the earlier release chose may be over other
/// columns than the target was built on. The index is taken only when its
/// columns are the target's primary key's; otherwise the definition is
/// paused, and adding the primary key back and `RESUME` repairs it. An
/// aggregate's or `JOIN`'s target is keyed by its group columns, which a
/// rebuild-free change of its source's key leaves alone.
async fn declare_released_keys(
    txn: &tokio_postgres::Transaction<'_>,
    id: i64,
    def: &mut TransformDef,
    source: &str,
    joined: &[&str],
    target: &str,
) -> Result<Option<(String, String)>, CatalogError> {
    use super::join::{Position, Side};
    let join = super::join::spec(def).is_some();
    let sides = std::iter::once((source, join.then_some(Side::From))).chain(
        joined
            .iter()
            .enumerate()
            .map(|(index, table)| (*table, Some(Side::Joined(Position::of_index(index))))),
    );
    let mut declared = Vec::new();
    for (table, side) in sides {
        if super::source_key::declared_on(def, side).is_some()
            || super::source_key::is_trellis_target(txn, table).await?
        {
            continue;
        }
        let has_primary_key: Option<bool> = txn
            .query_opt(
                "select exists (select 1 from pg_catalog.pg_index i \
                     where i.indrelid = c.oid and i.indisprimary) \
                 from pg_catalog.pg_class c where c.oid = pg_catalog.to_regclass($1)",
                &[&ddl::regclass_arg(table)],
            )
            .await?
            .map(|row| row.get(0));
        if has_primary_key != Some(false) {
            continue;
        }
        // The index the earlier release chose: with no record yet, the
        // identity's fallback (the oldest qualifying unique index, no
        // expression, its key columns only), or the record an earlier
        // definition over the same table was just given here.
        let chosen = key_names(txn, table).await?;
        let backs = if chosen.is_empty() {
            None
        } else {
            super::source_key::backing(txn, table, &chosen).await?
        };
        let admitted = match &backs {
            Some(columns) => match ddl::admit_key_types(txn, table, columns).await {
                Ok(_) => true,
                Err(err @ (ddl::DdlError::Db(_) | ddl::DdlError::Pool(_))) => {
                    return Err(CatalogError::Ddl(err));
                }
                Err(_) => false,
            },
            None => false,
        };
        if !admitted {
            let indexes = unique_indexes(txn, table).await?;
            return Ok(Some((
                table.to_string(),
                unkeyed_reason(target, table, &indexes),
            )));
        }
        if keys_target_by_source(def) && !matches!(side, Some(Side::Joined(_))) {
            let built_on = super::source_key::primary_key_names(txn, target).await?;
            let mut chosen_set = chosen.clone();
            chosen_set.sort();
            let mut built_set = built_on.clone();
            built_set.sort();
            if chosen_set != built_set {
                return Ok(Some((
                    table.to_string(),
                    rebuilt_key_reason(target, table, &chosen, &built_on),
                )));
            }
        }
        declared.push((side, chosen));
    }
    if declared.is_empty() {
        return Ok(None);
    }
    for (side, key) in declared {
        match side {
            None | Some(Side::From) => def.source_key = Some(key),
            Some(Side::Joined(position)) => {
                if let super::ast::KeySpace::Join(join) | super::ast::KeySpace::JoinOneToOne(join) =
                    &mut def.key_space
                {
                    join.joins[position.index()].right_key = Some(key);
                }
            }
        }
    }
    // The rendered text is in the current grammar, stamped as ADR-0018 says.
    // A name the current grammar refuses (a grammar-1 label over 63 bytes)
    // leaves no text to store, so the definition pauses instead.
    let (text, grammar_version) = match super::grammar::rewrite(def) {
        Ok(rewritten) => rewritten,
        Err(err) => {
            return Ok(Some((
                source.to_string(),
                format!(
                    "{target} must name its key as KEY (...), and its text can't be written \
                     in this release's grammar: {err}; drop the transform and define it again"
                ),
            )));
        }
    };
    txn.execute(
        "update transform_definitions set definition_text = $2, grammar_version = $3 \
         where id = $1",
        &[&id, &text, &grammar_version],
    )
    .await?;
    crate::instance_log::info!(
        transform_id = id,
        definition = %text,
        "named the key an earlier release keyed a table with no primary key by, as KEY (...)"
    );
    Ok(None)
}

/// Re-keys `definition`'s 1-1 target (plain or `JOIN`) in place, in `txn`,
/// before a resume re-validates it, to the key define would key it by now:
/// its source's key (a `JOIN`'s `FROM` table's) as the resume keys the
/// source ([`target_repair`]). That covers a source whose key changed while
/// the transform was paused (redefined in place, or the table created again
/// with another key, as a conversion to a partitioned table does, #1746) and
/// a target an earlier release built over its source key's `INCLUDE`
/// columns (#1722).
///
/// Under an `ACCESS EXCLUSIVE` lock on the target, the rows no new key can
/// hold are deleted first, while the target still has its old key and
/// columns: every row when a key column is added (none has a value for it),
/// else the rows whose new key is repeated. Then the target's key
/// constraint is replaced in place by one over the new key, a new key
/// column is added as define creates one (its type with no modifier, and
/// its collation), and a former key column the definition doesn't create is
/// dropped. The table, the user's indexes and grants stay. The rebuild writes
/// them again, re-derives every row and sweeps the target rows no source
/// row backs. A plain 1-1 target's ledger, keyed by the old key's text, is
/// emptied; a 1-1 `JOIN`'s hidden tables are recreated by the resume.
///
/// Returns the re-keying, which [`rekey`] records the target's key from;
/// `None` when the target is keyed by its source's key already. Refuses as
/// [`target_repair`] does.
pub(crate) async fn repair_target_key(
    txn: &tokio_postgres::Transaction<'_>,
    definition: &Definition,
) -> Result<Option<TargetRepair>, CatalogError> {
    let Some(repair) = target_repair(txn, definition).await? else {
        return Ok(None);
    };
    let TargetRepair {
        target,
        key,
        constraint,
        added,
        dropped,
        nullable,
        ..
    } = &repair;
    let table = ddl::qualified_target_table_ident(target);
    let mut actions: Vec<String> = added
        .iter()
        .map(|c| {
            // As define declares a key column ([`ddl::pk_columns_ddl`]): in
            // a nullable key, each column not null that is on the source.
            format!(
                "add column {}{}",
                ddl::pk_columns_ddl(std::slice::from_ref(c)).0[0],
                if *nullable && !c.nullable {
                    " not null"
                } else {
                    ""
                }
            )
        })
        .collect();
    actions.push(format!("drop constraint {}", quote_ident(constraint)));
    actions.extend(
        dropped
            .iter()
            .map(|c| format!("drop column {}", quote_ident(c))),
    );
    // A kept key column of a key that is encoded now can hold `NULL`, as
    // define declares one ([`ddl::pk_columns_ddl`]): a primary key left it
    // `NOT NULL`.
    if *nullable {
        actions.extend(
            key.iter()
                .filter(|c| !added.iter().any(|a| &a.name == *c))
                .map(|c| format!("alter column {} drop not null", quote_ident(c))),
        );
    }
    let key_list = key
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    // The lock first, as the `ALTER TABLE` would take it, so the delete
    // never upgrades a weaker one. The delete runs while the target still
    // has its old shape and key: a `NOT NULL` key column can then be added,
    // a publication of the target's deletes still finds its replica
    // identity, and a trigger on the target (capture of a transform
    // reading it, or the user's) still sees every column.
    txn.batch_execute(&format!("lock table {table} in access exclusive mode"))
        .await?;
    if !added.is_empty() {
        txn.batch_execute(&format!("delete from {table}"))
            .await
            .map_err(|err| CatalogError::from_dependency_failure(err, target))?;
    } else {
        let same = key
            .iter()
            .map(|c| format!("t.{0} is not distinct from r.{0}", quote_ident(c)))
            .collect::<Vec<_>>()
            .join(" and ");
        txn.batch_execute(&format!(
            "delete from {table} t using (select {key_list} from {table} \
             group by {key_list} having count(*) > 1) r where {same}"
        ))
        .await
        .map_err(|err| CatalogError::from_dependency_failure(err, target))?;
    }
    txn.batch_execute(&format!("alter table {table} {}", actions.join(", ")))
        .await?;
    txn.batch_execute(&format!(
        "alter table {table} add {} ({key_list})",
        if *nullable {
            "unique nulls not distinct"
        } else {
            "primary key"
        }
    ))
    .await?;
    if matches!(definition.def.key_space, KeySpace::OneToOne) {
        let ledger = ddl::qualified_target_table_ident(&super::ledger::ledger_table_name(target));
        txn.batch_execute(&format!("delete from {ledger}")).await?;
    }
    crate::instance_log::warn!(
        transform = %target,
        key = %key.join(", "),
        added = ?added.iter().map(|c| &c.name).collect::<Vec<_>>(),
        dropped = ?dropped,
        "re-keyed a 1-1 target in place to its source's key"
    );
    Ok(Some(repair))
}

/// The re-keying [`repair_target_key`] makes of a 1-1 target keyed by
/// another key than its source's now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TargetRepair {
    /// The target (an unquoted `schema.table`).
    pub(crate) target: String,
    /// The key it is re-keyed by: its source's, in key order.
    pub(crate) key: Vec<String>,
    /// The key constraint over the old key, which is replaced.
    constraint: String,
    /// The new key columns it adds, as define creates them.
    pub(crate) added: Vec<ddl::PrimaryKeyColumn>,
    /// The former key columns it drops.
    pub(crate) dropped: Vec<String>,
    /// Whether a key column can be NULL: the new key is then a
    /// `unique nulls not distinct` constraint rather than a primary key.
    nullable: bool,
    /// Whether the transform takes an `ALTER TRANSFORM` (a plain 1-1, not a
    /// 1-1 `JOIN`), which adds a dropped column back as a field.
    pub(crate) alterable: bool,
}

/// The key `definition`'s source (a `JOIN`'s `FROM` table) has once a
/// resume has re-keyed it: the one [`decide`] keeps or records, with each
/// column as a copy declares it. `None` when [`decide`] refuses it, which
/// [`rekey`] reports, or no index is over it.
async fn source_key_now(
    client: &impl GenericClient,
    definition: &Definition,
) -> Result<Option<Vec<ddl::PrimaryKeyColumn>>, tokio_postgres::Error> {
    let source = definition.source_table.as_str();
    let declared = declared_on_source(definition);
    let Some(key) = table_key(client, source, declared.as_deref()).await? else {
        return Ok(None);
    };
    // A kept record keeps its encoding; a key recorded again takes the one
    // its index gives it now ([`encoding_now`]).
    let pk = match decide(&key) {
        Rekey::Keep => ddl::identity_key_columns(client, source).await?,
        Rekey::Record(columns) => {
            ddl::identity_key_columns_over(client, source, Some(&columns)).await?
        }
        _ => return Ok(None),
    };
    Ok((!pk.is_empty()).then_some(pk))
}

/// Every object depending on `table`'s column `column`, or (with `column`
/// `None`) on its key constraint `constraint` or that constraint's index
/// `index`, but those and the column's own `NOT NULL`: a user's view
/// (through its rewrite rule), index, constraint, foreign key or statistics
/// object, named with its schema whatever the `search_path`, so a resume's
/// outcome names it as the resume does. One dropped after `pg_depend` is read
/// has no identity and is left out.
async fn dependents(
    client: &impl GenericClient,
    table: &str,
    column: Option<&str>,
    constraint: u32,
    index: u32,
) -> Result<Vec<String>, tokio_postgres::Error> {
    Ok(client
        .query_typed(
            "select distinct o.type || ' ' || o.identity \
             from pg_catalog.pg_depend d \
             left join pg_catalog.pg_rewrite r \
               on d.classid = 'pg_catalog.pg_rewrite'::pg_catalog.regclass \
              and r.oid = d.objid \
             cross join lateral pg_catalog.pg_identify_object( \
                 case when r.oid is not null then 'pg_catalog.pg_class'::pg_catalog.regclass \
                      else d.classid end, \
                 coalesce(r.ev_class, d.objid), \
                 case when r.oid is not null then 0 else d.objsubid end) o \
             where case when $2::text is null then \
                       d.deptype = 'n' \
                       and ((d.refclassid = 'pg_catalog.pg_constraint'::pg_catalog.regclass \
                             and d.refobjid = $3) \
                            or (d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass \
                                and d.refobjid = $4)) \
                   else d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass \
                       and d.refobjid = pg_catalog.to_regclass($1) \
                       and exists (select 1 from pg_catalog.pg_attribute a \
                                   where a.attrelid = d.refobjid \
                                     and a.attnum = d.refobjsubid and a.attname = $2) end \
               and not (d.classid = 'pg_catalog.pg_constraint'::pg_catalog.regclass \
                        and (d.objid = $3 or exists ( \
                            select 1 from pg_catalog.pg_constraint c \
                            where c.oid = d.objid and c.contype = 'n'))) \
               and not (d.classid = 'pg_catalog.pg_class'::pg_catalog.regclass \
                        and d.objid = $4) \
               and o.identity is not null \
             order by 1",
            &[
                (&ddl::regclass_arg(table), Type::TEXT),
                (&column, Type::TEXT),
                (&constraint, Type::OID),
                (&index, Type::OID),
            ],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect())
}

/// What [`repair_target_key`] would do to `definition`'s target, reading
/// only: `None` when it does nothing (not a 1-1 transform, its target
/// keyed by its source's key now, or no key constraint over its recorded
/// key, which [`check`] refuses). A resume's outcome reports it
/// (`staging::pause_message`).
///
/// The target's key constraint is the one over its recorded key, or, for a
/// target an earlier release built over its source key's `INCLUDE` columns
/// (or over those of the 1-1 target it reads), the one over the recorded key
/// followed by columns that are neither key columns nor fields: define
/// creates no other column, so only that release's key has them.
///
/// Refuses, naming them, as define of the definition would refuse the
/// target's shape now, or where re-keying would take what isn't Trellis's: a
/// new key column whose name a target column other than a former key column
/// already has (a field of that name, or a column the user added,
/// [`CatalogError::KeyColumnTaken`]), and an object other than the key that
/// depends on a column it would drop or on the key constraint it replaces (a
/// user's view, index or foreign key, [`CatalogError::KeyRepairBlocked`],
/// [`CatalogError::KeyConstraintBlocked`]).
pub(crate) async fn target_repair(
    client: &impl GenericClient,
    definition: &Definition,
) -> Result<Option<TargetRepair>, CatalogError> {
    if !keys_target_by_source(&definition.def) {
        return Ok(None);
    }
    let target = definition.target_table.as_str();
    let Some(recorded) = recorded_for(client, target).await? else {
        return Ok(None);
    };
    let Some(source_key) = source_key_now(client, definition).await? else {
        return Ok(None);
    };
    let key: Vec<String> = source_key.iter().map(|c| c.name.clone()).collect();
    let fields: Vec<&str> = definition
        .def
        .fields
        .iter()
        .map(|f| f.name.as_str())
        .collect();
    let mut exact = None;
    let mut legacy = None;
    for row in client
        .query_typed(
            "select c.oid, c.conname::text, c.conindid, i.indnullsnotdistinct, \
                    array(select a.attname::text \
                          from unnest(i.indkey::int2[]) with ordinality k(attnum, ord) \
                          join pg_catalog.pg_attribute a \
                            on a.attrelid = i.indrelid and a.attnum = k.attnum \
                          where k.ord <= i.indnkeyatts \
                          order by k.ord) \
             from pg_catalog.pg_constraint c \
             join pg_catalog.pg_index i on i.indexrelid = c.conindid \
             where c.conrelid = pg_catalog.to_regclass($1) and c.contype in ('p', 'u') \
               and i.indexprs is null \
             order by c.contype, c.oid",
            &[(&ddl::regclass_arg(target), Type::TEXT)],
        )
        .await?
    {
        let columns: Vec<String> = row.get(4);
        let found = (
            row.get::<_, u32>(0),
            row.get::<_, String>(1),
            row.get::<_, u32>(2),
            columns.clone(),
            row.get::<_, bool>(3),
        );
        if columns == recorded {
            exact.get_or_insert(found);
        } else if let Some(extra) = columns.strip_prefix(recorded.as_slice())
            && !extra.is_empty()
            && extra
                .iter()
                .all(|c| !fields.contains(&c.as_str()) && !recorded.contains(c))
        {
            legacy.get_or_insert(found);
        }
    }
    let Some((constraint_oid, constraint, index_oid, old, nulls_not_distinct)) = exact.or(legacy)
    else {
        return Ok(None);
    };
    // The target's key encodes as its source's does: a source key recorded
    // again in the encoding its `NULLS NOT DISTINCT` index gives it now (a
    // raw key that can hold `NULL`, [`raw_now_nullable`]) re-keys a primary
    // key target to a `NULLS NOT DISTINCT` one over the same columns.
    let nullable = source_key.iter().any(|c| c.nullable);
    if old == key && nulls_not_distinct == nullable {
        return Ok(None);
    }
    let columns: Vec<String> = client
        .query_typed(
            "select a.attname::text from pg_catalog.pg_attribute a \
             where a.attrelid = pg_catalog.to_regclass($1) and a.attnum > 0 \
               and not a.attisdropped",
            &[(&ddl::regclass_arg(target), Type::TEXT)],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    let mut added = Vec::new();
    for column in &source_key {
        if old.contains(&column.name) {
            continue;
        }
        if columns.contains(&column.name) {
            return Err(CatalogError::KeyColumnTaken {
                table: target.to_string(),
                column: column.name.clone(),
                source_table: definition.source_table.clone(),
                field: fields.contains(&column.name.as_str()),
            });
        }
        added.push(column.clone());
    }
    // A field never has a key column's name (define and `ALTER TRANSFORM`
    // refuse one, `FieldNamedAfterPrimaryKey`), so every former key column
    // is one the definition doesn't create; a field is never dropped.
    let dropped: Vec<String> = old
        .iter()
        .filter(|c| !key.contains(c) && !fields.contains(&c.as_str()))
        .cloned()
        .collect();
    for column in &dropped {
        let blocking = dependents(client, target, Some(column), constraint_oid, index_oid).await?;
        if !blocking.is_empty() {
            return Err(CatalogError::KeyRepairBlocked {
                table: target.to_string(),
                column: column.clone(),
                dependents: blocking,
            });
        }
    }
    let blocking = dependents(client, target, None, constraint_oid, index_oid).await?;
    if !blocking.is_empty() {
        return Err(CatalogError::KeyConstraintBlocked {
            table: target.to_string(),
            constraint,
            dependents: blocking,
        });
    }
    Ok(Some(TargetRepair {
        target: target.to_string(),
        nullable,
        key,
        constraint,
        added,
        dropped,
        alterable: matches!(definition.def.key_space, KeySpace::OneToOne),
    }))
}

/// For a unit test on a bare database, which has no catalog: an empty
/// `definition_keys` on its `search_path`, so
/// [`ddl::identity_key_columns`] reads no record.
#[cfg(test)]
pub(crate) const TEST_TABLE_DDL: &str = "create table if not exists public.definition_keys \
     (table_name text primary key, key_columns text[], relation_oid oid, catalog_oid oid, \
      encoded_columns text[] not null default '{}')";

#[cfg(test)]
mod tests {
    use super::*;

    async fn connect(dsn: &str) -> tokio_postgres::Client {
        let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(TEST_TABLE_DDL)
            .await
            .expect("definition_keys");
        client
    }

    /// `public.t`'s record: key `(a)`, tied to the table there now.
    const TIE_T_TO_A: &str = "insert into public.definition_keys values \
         ('public.t', '{a}', 'public.t'::regclass, 'public.definition_keys'::regclass)";

    async fn key(client: &tokio_postgres::Client, table: &str) -> Vec<String> {
        key_names(client, table).await.expect("the key")
    }

    /// A table without a primary key, with two qualifying unique keys: with
    /// no record, its identity is the older index, and a `REINDEX
    /// CONCURRENTLY` of that one makes the other older and swaps it. With
    /// the key recorded, the identity stays through the reindex, and
    /// through a user's unique index over the same columns plus another.
    #[tokio::test]
    async fn a_recorded_key_survives_a_reindex_of_the_other_key() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table public.t (a integer, b integer, \
                     constraint t_a unique nulls not distinct (a), \
                     constraint t_b unique nulls not distinct (b))",
            )
            .await
            .expect("the table");
        assert_eq!(key(&client, "public.t").await, ["a"]);
        client
            .batch_execute("reindex index concurrently public.t_a")
            .await
            .expect("reindex");
        assert_eq!(
            key(&client, "public.t").await,
            ["b"],
            "with no record, the oldest index wins"
        );

        for sql in [
            TIE_T_TO_A,
            "reindex index concurrently public.t_b",
            "create unique index t_ab on public.t (a, b) nulls not distinct",
        ] {
            client.batch_execute(sql).await.expect(sql);
        }
        assert_eq!(key(&client, "public.t").await, ["a"]);
        client
            .batch_execute("reindex index concurrently public.t_a")
            .await
            .expect("reindex the recorded key");
        assert_eq!(key(&client, "public.t").await, ["a"]);
        assert!(
            missing(&client, "public.t").await.expect("check").is_none(),
            "the recorded key has its index"
        );
    }

    /// A dependent dropped after `pg_depend` is read blocks nothing. The
    /// repeatable-read snapshot holds the scan before the drop, while
    /// `pg_identify_object` reads the catalog as it is now.
    #[tokio::test]
    async fn a_dependent_dropped_after_the_scan_is_left_out() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table public.t (a integer); \
                 create view public.kept as select a from public.t; \
                 create view public.gone as select a from public.t",
            )
            .await
            .expect("the table and its views");
        client
            .batch_execute("begin isolation level repeatable read; select 1")
            .await
            .expect("take the snapshot");
        connect(db.dsn())
            .await
            .batch_execute("drop view public.gone")
            .await
            .expect("drop");
        assert_eq!(
            dependents(&client, "public.t", Some("a"), 0, 0)
                .await
                .expect("dependents"),
            ["view public.kept"]
        );
    }

    /// A composite key over a lower-case and a capitalised column matches its
    /// index: the two sides of the match sort the names under one collation.
    #[tokio::test]
    async fn a_recorded_composite_key_over_mixed_case_columns_has_its_index() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table public.t (a integer not null, \"B\" integer not null, \
                     primary key (a, \"B\")); \
                 insert into public.definition_keys values \
                     ('public.t', '{a,B}', 'public.t'::regclass, \
                      'public.definition_keys'::regclass)",
            )
            .await
            .expect("the table");
        assert_eq!(key(&client, "public.t").await, ["a", "B"]);
    }

    /// A declared composite key over mixed-case columns finds its backing
    /// index, in the declared order, however the names collate.
    #[tokio::test]
    async fn a_declared_composite_key_over_mixed_case_columns_has_a_backing_index() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table public.t (a integer not null, \"B\" integer not null, \
                     primary key (a, \"B\")); \
                 insert into public.definition_keys values \
                     ('public.t', '{B,a}', 'public.t'::regclass, \
                      'public.definition_keys'::regclass)",
            )
            .await
            .expect("the table");
        let columns = vec!["B".to_string(), "a".to_string()];
        let backing = super::super::source_key::backing(&client, "public.t", &columns)
            .await
            .expect("query")
            .expect("backed");
        let names: Vec<_> = backing.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["B", "a"]);
    }

    /// All-lower-case names collate differently under `C` and ICU too
    /// (`line1` vs `line_id`), so the recorded key still finds its index.
    #[tokio::test]
    async fn a_recorded_composite_key_over_underscore_and_digit_columns_has_its_index() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table public.t (line1 integer not null, line_id integer not null, \
                     primary key (line1, line_id)); \
                 insert into public.definition_keys values \
                     ('public.t', '{line1,line_id}', 'public.t'::regclass, \
                      'public.definition_keys'::regclass)",
            )
            .await
            .expect("the table");
        assert_eq!(key(&client, "public.t").await, ["line1", "line_id"]);
    }

    /// The declared-key counterpart of the all-lower-case case above.
    #[tokio::test]
    async fn a_declared_composite_key_over_underscore_and_digit_columns_has_a_backing_index() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table public.t (line1 integer not null, line_id integer not null, \
                     primary key (line1, line_id)); \
                 insert into public.definition_keys values \
                     ('public.t', '{line_id,line1}', 'public.t'::regclass, \
                      'public.definition_keys'::regclass)",
            )
            .await
            .expect("the table");
        let columns = vec!["line_id".to_string(), "line1".to_string()];
        let backing = super::super::source_key::backing(&client, "public.t", &columns)
            .await
            .expect("query")
            .expect("backed");
        let names: Vec<_> = backing.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["line_id", "line1"]);
    }

    /// With the recorded key's index gone, the table has no identity rather
    /// than another index's, and the refusal names the table, the recorded
    /// key and every unique index it has, with what keeps each one from
    /// serving.
    #[tokio::test]
    async fn a_recorded_key_without_its_index_is_refused_by_name() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table public.t (a integer not null, b integer, c integer); \
                 create table public.transform_definitions (target_table text); \
                 create unique index t_b on public.t (b) include (c) nulls not distinct; \
                 create unique index t_a_part on public.t (a) where c > 0; \
                 create unique index t_expr on public.t ((a + b))",
            )
            .await
            .expect("the table");
        client.batch_execute(TIE_T_TO_A).await.expect("the record");
        assert!(key(&client, "public.t").await.is_empty());
        let refusal = missing(&client, "public.t")
            .await
            .expect("check")
            .expect("refused")
            .to_string();
        for part in [
            "table 'public.t'",
            "recorded for it (a)",
            "t_b (b) include (c)",
            "t_a_part (a), partial",
            "t_expr (an expression)",
        ] {
            assert!(refusal.contains(part), "{part:?} in {refusal}");
        }
        assert!(
            missing(&client, "public.gone")
                .await
                .expect("check")
                .is_none(),
            "a table with no record isn't refused"
        );
    }

    /// A record of a table dropped since is no record of the table created
    /// at the name: its identity is its own primary key. A logical restore's
    /// record (the stored `definition_keys` oid isn't the live one) holds by
    /// name, and [`retie_restored`] ties it to the table there, so a drop
    /// and create after that unties it again.
    #[tokio::test]
    async fn a_record_is_of_the_relation_it_was_taken_from() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table public.t (a integer not null, b integer not null, \
                     unique (a), primary key (b))",
            )
            .await
            .expect("the table");
        client.batch_execute(TIE_T_TO_A).await.expect("the record");
        assert_eq!(key(&client, "public.t").await, ["a"], "the record holds");
        for sql in [
            "alter table public.t alter column b type bigint",
            "vacuum full public.t",
            "reindex table concurrently public.t",
        ] {
            client.batch_execute(sql).await.expect(sql);
        }
        assert_eq!(
            key(&client, "public.t").await,
            ["a"],
            "rewrites keep the oid"
        );

        client
            .batch_execute(
                "drop table public.t; \
                 create table public.t (a integer not null, b integer not null, \
                     unique (a), primary key (b))",
            )
            .await
            .expect("recreated");
        assert_eq!(
            key(&client, "public.t").await,
            ["b"],
            "the old table's record is no record of the new one"
        );
        assert_eq!(recorded_for(&client, "public.t").await.expect("read"), None);

        // As a restore leaves it: a record from another database's
        // `definition_keys`.
        client
            .batch_execute("update public.definition_keys set relation_oid = 0, catalog_oid = 0")
            .await
            .expect("restored");
        assert_eq!(key(&client, "public.t").await, ["a"], "held by name");
        retie_restored(&client, false).await.expect("retie");
        assert_eq!(key(&client, "public.t").await, ["a"], "tied again");
        client
            .batch_execute(
                "drop table public.t; \
                 create table public.t (a integer not null, b integer not null, \
                     unique (a), primary key (b))",
            )
            .await
            .expect("recreated");
        assert_eq!(key(&client, "public.t").await, ["b"], "untied by the drop");
    }

    fn table(recorded: Option<(&[&str], bool)>, resolves: bool, pk: &[&str]) -> TableKey {
        let names = |c: &[&str]| c.iter().map(|c| c.to_string()).collect::<Vec<_>>();
        TableKey {
            recorded: recorded.map(|(c, tied)| (names(c), tied)),
            resolves,
            primary_key: names(pk),
            trellis_target: false,
            declared: None,
            raw_nullable: false,
        }
    }

    /// A record whose raw key column can hold `NULL` now (a `DROP NOT NULL`
    /// under a record from before #2147's encoding) is taken again, over the
    /// same columns, by a resume (T0254's remedy); one that can't is kept,
    /// whatever its index's shape now.
    #[test]
    fn a_resume_records_again_a_raw_key_that_can_hold_null() {
        let k: &[&str] = &["k"];
        let raw = |declared: bool| TableKey {
            declared: declared.then(|| cols(k)),
            raw_nullable: true,
            ..table(Some((k, true)), true, if declared { &[] } else { k })
        };
        assert_eq!(decide(&raw(true)), Rekey::Record(cols(k)));
        assert_eq!(decide(&raw(false)), Rekey::Record(cols(k)));
        let kept = TableKey {
            raw_nullable: false,
            ..raw(true)
        };
        assert_eq!(decide(&kept), Rekey::Keep);
    }

    /// A declared `KEY` (ADR-0026) is the table's key while an index backs
    /// it, whatever its primary key is or becomes: a resume keeps it, ties
    /// it again to a table created again at the name, and never takes the
    /// primary key instead; with no index backing it, it refuses, for every
    /// kind of reader.
    #[test]
    fn a_resume_keeps_a_declared_key_and_never_takes_the_primary_key() {
        let k: &[&str] = &["k"];
        let declared = |recorded, resolves, pk| TableKey {
            declared: Some(cols(k)),
            ..table(recorded, resolves, pk)
        };
        for pk in [&[][..], &["id"][..], &["id", "g"][..], k] {
            assert_eq!(
                decide(&declared(Some((k, true)), true, pk)),
                Rekey::Keep,
                "{pk:?}"
            );
            assert_eq!(
                decide(&declared(Some((k, false)), true, pk)),
                Rekey::Record(cols(k)),
                "{pk:?}"
            );
            assert_eq!(
                decide(&declared(None, true, pk)),
                Rekey::Record(cols(k)),
                "{pk:?}"
            );
            for recorded in [Some((k, true)), Some((k, false)), None] {
                assert_eq!(
                    decide(&declared(recorded, false, pk)),
                    Rekey::Unbacked { declared: cols(k) },
                    "{pk:?}"
                );
            }
        }
    }

    fn cols(c: &[&str]) -> Vec<String> {
        c.iter().map(|c| c.to_string()).collect()
    }

    /// The re-validate-and-re-record decision a resume makes for each table.
    #[test]
    fn a_resume_keeps_re_records_or_refuses_a_key() {
        let id: &[&str] = &["id"];
        let wide: &[&str] = &["pid", "id"];
        // A record that holds is kept.
        assert_eq!(decide(&table(Some((id, true)), true, id)), Rekey::Keep);
        // A primary key redefined in place, or the table created again with
        // another one: every reader takes it, a 1-1 transform re-keying its
        // target to it (`target_repair`).
        for tied in [true, false] {
            let changed = table(Some((id, tied)), false, wide);
            assert_eq!(decide(&changed), Rekey::Record(cols(wide)));
        }
        // Created again with the same key: tied to the new table, even with
        // another unique index over the old columns left.
        assert_eq!(
            decide(&table(Some((id, false)), false, id)),
            Rekey::Record(cols(id))
        );
        assert_eq!(
            decide(&table(Some((id, false)), true, wide)),
            Rekey::Record(cols(wide)),
            "a new table's primary key, not the old key's surviving unique index"
        );
        // The primary key moved in place with a unique index over the old
        // columns left: capture keys the table by the primary key, so it is
        // taken.
        let moved = table(Some((id, true)), true, &["u"]);
        assert_eq!(decide(&moved), Rekey::Record(cols(&["u"])));
        // No primary key to take: refused, whatever unique index it has.
        for (tied, resolves) in [(true, false), (false, false), (false, true)] {
            assert_eq!(
                decide(&table(Some((id, tied)), resolves, &[])),
                Rekey::NoPrimaryKey { recorded: cols(id) }
            );
        }
        // No record: keyed by its row identity, as before.
        assert_eq!(decide(&table(None, false, &[])), Rekey::Keep);

        // A Trellis target keeps its definition's key: tied again when it
        // has its index, refused without, whatever primary key it has.
        let target = |tied, resolves, pk| TableKey {
            trellis_target: true,
            ..table(Some((&["ga"], tied)), resolves, pk)
        };
        assert_eq!(decide(&target(true, true, &[])), Rekey::Keep);
        assert_eq!(
            decide(&target(false, true, &[])),
            Rekey::Record(cols(&["ga"]))
        );
        for tied in [true, false] {
            assert_eq!(
                decide(&target(tied, false, &["n"])),
                Rekey::Missing {
                    recorded: cols(&["ga"])
                }
            );
        }
    }

    /// A resume outcome's re-records ([`write_rerecords`]) of two records,
    /// the second held by another transaction (a resume that wrote it and
    /// is about to write the first): they fail at once, rather than hold
    /// the first while they wait for the second, which would deadlock with
    /// that resume.
    #[tokio::test]
    async fn rerecords_fail_at_once_on_a_record_another_transaction_holds() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut client = connect(db.dsn()).await;
        let mut holder = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table public.a (x int primary key); \
                 create table public.b (x int primary key); \
                 insert into public.definition_keys values \
                     ('public.a', '{y}', 'public.a'::regclass, 0), \
                     ('public.b', '{y}', 'public.b'::regclass, 0)",
            )
            .await
            .expect("the tables and their records");
        let held = crate::fence::begin(&mut holder).await.expect("begin");
        held.batch_execute(
            "update public.definition_keys set key_columns = '{x}' where table_name = 'public.b'",
        )
        .await
        .expect("hold b's record");
        let rerecords = ["public.a", "public.b"].map(|table| Rerecord {
            table: table.to_string(),
            old: vec!["y".to_string()],
            columns: vec!["x".to_string()],
        });
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        let written = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            write_rerecords(&txn, &rerecords),
        )
        .await
        .expect("the re-records don't wait for b's record");
        let err = written.expect_err("b's record is held");
        assert_eq!(
            err.code(),
            Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE),
            "{err}"
        );
        txn.rollback().await.expect("rollback");
        held.rollback().await.expect("release b's record");
    }
}

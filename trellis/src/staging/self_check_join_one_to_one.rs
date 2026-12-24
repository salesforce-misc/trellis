//! `self_check` of a 1-1 `JOIN` target (ADR-0013, ADR-0021).
//!
//! The root `a` is joined to one table per position, `b` at position 1 and
//! `b<p>` at each position `p` after it (a star). [`compare`] audits one page
//! of one part, each a keyset walk of its own keys, in this order:
//!
//! 1. **The target** (`t`, [`Audit::target_sql`]), a page of `a`'s primary
//!    key: the target's rows against the multi-join.
//! 2. **`R` against `a`** (`r`, [`Audit::ledger_sql`]), a page of `a`'s
//!    primary key: `a`'s read columns against `R`'s live entries.
//! 3. **`R`'s entries with no `a` row** (`ro`, [`Audit::orphans_sql`]), a
//!    page of `R`'s live entries by their key text.
//! 4. Then per position, tagged with its number from position 2 on (`m2`,
//!    `mo2`, `d2`): **`M` against `b`** (`m`) and **`M`'s entries with no
//!    `b` row** (`mo`), the same for the joined side.
//! 5. **Duplicates** (`d`, [`duplicate_page`]): a join key that holds more
//!    than one live entry in `M`. `b`'s `ON` columns are unique, and the
//!    target reads the newest live entry of a key, which masks a duplicate:
//!    this is where `b` losing its uniqueness shows, before a revalidation
//!    pauses the transform.
//!
//! A divergence of a hidden table is a [`Divergence::Cell`] whose column is
//! `join1_<id>_<r|m|m<p>>.<column>`, keyed by its row's primary key text. An
//! entry on one side only is a cell whose column is `__entry` (`live` against
//! nothing), so a row whose every value is `NULL` is reported as well. A key
//! with duplicates is a cell `live_entries` of `M`, the count against `1`,
//! keyed by the join key's text.
//!
//! The walk's cursor ([`super::self_check::SelfCheckScope::after`]) carries the
//! part: `<tag>:<key>` continues a part after a key, and a bare tag starts
//! one. No cursor starts the target's part.
//!
//! Each part reads a source as its copy (`R`, or a position's `M`) has
//! applied it ([`super::self_check_ring`]): a key with an unapplied change is
//! the row before its unapplied changes, any other key its live row. The
//! target part joins `a` as `R` has applied it to each position's table as
//! its `M` has: each `a` row to the row the newest live entry of its key
//! names (the apply's rule: the latest applied position, then the highest
//! key), so a target that follows `R` and the `M`s agrees while changes are
//! in flight.
//!
//! In `Standard` mode a divergence is re-checked after a fresh wait on a key
//! the ring can't vouch for; on every key of the target part while the
//! definition has a pending fan-out (`super::join_one_to_one::fan_out`),
//! whose rows past its cursor still join the row `M` held before; and on the
//! duplicates part whenever `b`'s ring holds an unapplied row.
//!
//! The fields are rendered by [`super::self_check_joins`]'s renderer, which
//! shares nothing with the apply path's (`super::join_one_to_one`).
//!
//! Cost: `t`, `r` and `m` range-scan the source's primary key index and
//! probe the ledger by its primary key (`t` also each position's table by
//! its join key, for its window of `a` rows only, and decodes each
//! position's pending images once per page); `ro` and `mo` look a page
//! of ledger keys up in the source by primary key; `d` reads and counts
//! `M`'s entries by its join-key index.

use std::collections::{BTreeSet, HashMap, HashSet};

use tokio_postgres::types::PgLsn;

use crate::defs::ast::JoinKind;
use crate::defs::catalog;
use crate::defs::ddl::{self, PrimaryKeyColumn};
use crate::defs::join::{self as spec, Position, Side as JoinSide};
use crate::defs::join_one_to_one::HiddenTable;
use crate::defs::ledger as schema;
use crate::defs::model::Definition;
use crate::pool::{Pool, quote_ident, value_text_sql};

use super::ImageColumns;
use super::one_to_one_ledger::LedgerRef;
use super::page::PendingFence;
use super::self_check::{ComparePass, Divergence, Page, SelfCheckError, SelfCheckScope, diff_page};
use super::self_check_groups::Uncertain;
use super::self_check_joins::{joined_alias, render};
use super::self_check_keyset::{Keyset, recollated_pairs};
use super::self_check_ring::Ring;

#[cfg(any(test, feature = "test-util"))]
pub mod snapshot;

/// One part of the walk (the module doc), in walk order: the target's, `R`'s
/// two, then three per position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Part {
    /// The target against the live join.
    Target,
    /// `R` against `a`.
    From,
    /// `R`'s live entries against `a`.
    FromOrphans,
    /// A position's `M` against its table.
    Joined(Position),
    /// A position's `M`'s live entries against its table.
    JoinedOrphans(Position),
    /// Keys with more than one live entry in a position's `M`.
    Duplicates(Position),
}

impl Part {
    /// Every part of the walk of a `JOIN` of `positions` joined tables, in
    /// walk order.
    fn walk(positions: usize) -> Vec<Part> {
        let mut parts = vec![Part::Target, Part::From, Part::FromOrphans];
        for position in (0..positions).map(Position::of_index) {
            parts.extend([
                Part::Joined(position),
                Part::JoinedOrphans(position),
                Part::Duplicates(position),
            ]);
        }
        parts
    }

    fn tag(self) -> String {
        let at = |base: &str, position: Position| joined_alias(base, position);
        match self {
            Part::Target => "t".to_string(),
            Part::From => "r".to_string(),
            Part::FromOrphans => "ro".to_string(),
            Part::Joined(position) => at("m", position),
            Part::JoinedOrphans(position) => at("mo", position),
            Part::Duplicates(position) => at("d", position),
        }
    }

    /// The part `tag` names, at any position a `JOIN` may have.
    fn of_tag(tag: &str) -> Option<Part> {
        Self::walk(spec::MAX_POSITIONS)
            .into_iter()
            .find(|part| part.tag() == tag)
    }

    /// The part after this one in the walk of a `JOIN` of `positions` joined
    /// tables, or `None` after the last.
    fn next(self, positions: usize) -> Option<Part> {
        let walk = Self::walk(positions);
        let at = walk.iter().position(|part| *part == self)?;
        walk.get(at + 1).copied()
    }
}

/// The part and the key within it a cursor continues after (the module doc).
/// A cursor of no part's form continues the target's part after it.
fn parse_cursor(after: Option<&str>) -> (Part, Option<String>) {
    let Some(after) = after else {
        return (Part::Target, None);
    };
    match after.split_once(':') {
        Some((tag, key)) => match Part::of_tag(tag) {
            Some(part) => (part, Some(key.to_string())),
            None => (Part::Target, Some(after.to_string())),
        },
        None => match Part::of_tag(after) {
            Some(part) => (part, None),
            None => (Part::Target, Some(after.to_string())),
        },
    }
}

/// The cursor that follows a page of `part` that ended at `page_end`
/// (`None`: the part's end), in the walk of a `JOIN` of `positions` joined
/// tables.
fn next_cursor(part: Part, page_end: Option<String>, positions: usize) -> Option<String> {
    match page_end {
        Some(key) => Some(format!("{}:{key}", part.tag())),
        None => part.next(positions).map(Part::tag),
    }
}

/// The column a divergence of a hidden table's entry that exists on one side
/// only names.
const ENTRY: &str = "__entry";

/// What an entry's values start with on each side that has it, so a row whose
/// values are all `NULL` still differs from no row.
const LIVE: &str = "live";

/// Refuses a 1-1 `JOIN` definition with a field or a `WHERE` the comparison
/// can't render.
pub(super) fn check_renders(def: &Definition) -> Result<(), SelfCheckError> {
    let exprs = def.def.fields.iter().map(|field| &field.expr);
    for expr in exprs.chain(def.def.predicate.filter()) {
        render(&def.def, expr, "a", "b").map_err(|detail| SelfCheckError::UnsupportedExpr {
            target: def.def.target.clone(),
            detail,
        })?;
    }
    Ok(())
}

/// The columns [`Audit::expected_target`] adds to a position's picked rows:
/// the `a` key a row is picked for, its entry's `applied_lsn` and its key
/// text, by which the newest is picked.
const PICKED_FOR: &str = "__trellis_for";
const PICKED_LSN: &str = "__trellis_lsn";
const PICKED_KEY: &str = "__trellis_key";

/// One side of the join: its source, the hidden ledger that copies it and the
/// columns the ledger holds.
struct Side {
    /// `r` or `m`, the ledger's part of its name.
    ledger_name: String,
    /// The tag of this side's ring CTEs: `a` for the root, the side's alias
    /// for a joined table ([`joined_alias`] of `b`).
    tag: String,
    /// The source, qualified and unquoted: what the ring names it.
    table: String,
    /// The source, qualified and quoted.
    ident: String,
    /// The source's primary key, which the ledger's keys encode.
    pk: Vec<PrimaryKeyColumn>,
    ledger: LedgerRef,
    /// The columns the ledger copies, in the order a page compares them.
    columns: Vec<String>,
    /// The side's join key columns, in `ON` order.
    key: Vec<String>,
    /// What its ring images are read as: `columns` and `pk`
    /// ([`Ring::columns`]).
    image: ImageColumns,
    /// What a key object is read as: `pk`'s columns.
    key_image: ImageColumns,
    /// `S_P`, read ahead of the page ([`Ring::fence`]).
    fence: PendingFence,
}

impl Side {
    fn ring(&self, id: i64) -> Ring<'_> {
        Ring {
            src_table: &self.table,
            source_row: self.ident.clone(),
            source_pk: &self.pk,
            transform_id: id,
            tag: &self.tag,
            columns: self.image.clone(),
            fence: self.fence.clone(),
        }
    }

    /// The source's rows as its ledger has applied them: the live row of a key
    /// with no unapplied change, the row before its unapplied changes
    /// otherwise (no row if there was none), as a derived table's body.
    fn applied(&self, ring: &Ring<'_>) -> String {
        let [live, pending] = self.applied_branches(ring);
        format!("({live} union all {pending})")
    }

    /// [`Self::applied`]'s two branches: the live rows of the keys with no
    /// unapplied change, and the row before the unapplied changes of the
    /// others.
    ///
    /// The live branch's test is a `not in`, which Postgres runs as one
    /// hashed subplan. The ring's CTEs are estimated at a row or two, so a
    /// `not exists` under a `limit` plans as a nested loop that scans every
    /// pending key once per source row. Without a `NULL` in the list, the
    /// `not in` is that `not exists`.
    fn applied_branches(&self, ring: &Ring<'_>) -> [String; 2] {
        let pend = ring.pend_cte();
        [
            format!(
                "select {s} from {ident} s \
                 where {skey} not in (select p.__k from {pend} p where p.__k is not null)",
                s = ring.columns.select("s"),
                ident = self.ident,
                skey = ddl::pk_key_sql_expr(&self.pk, Some("s")),
            ),
            format!(
                "select {r} from {pend} p \
                 cross join lateral {image} \
                 where jsonb_typeof(p.__i) = 'object'",
                r = ring.columns.select("r"),
                image = ring.record("p.__i", "r"),
            ),
        ]
    }

    /// The first `$1` rows of [`Self::applied`] past `keyset`'s cursor, in
    /// its order, with their key as `__k` and its columns as `__c0…`
    /// ([`Keyset::select_carried`]): a [`Keyset::side`]'s body. Each branch
    /// is ordered and limited on its own, so the live one is a range scan of
    /// the source's primary key. Over the union, with joins on top, Postgres
    /// plans the branches for their total cost and sorts every row past the
    /// cursor.
    fn applied_window(&self, ring: &Ring<'_>, keyset: &Keyset) -> String {
        let refs = keyset.refs(None);
        let carried = keyset.select_carried(&refs);
        let order = keyset.order_by(&refs);
        let key = ddl::pk_key_sql_expr(keyset.columns(), None);
        keyset.side(&refs, |cond| {
            let branches: Vec<String> = self
                .applied_branches(ring)
                .iter()
                .map(|branch| {
                    format!("(select * from ({branch}) w where {cond} order by {order} limit $1)")
                })
                .collect();
            format!(
                "select {key} as __k{carried}, w.* from ({}) w order by {order} limit $1",
                branches.join(" union all ")
            )
        })
    }

    /// The name of a divergence's column in this side's ledger.
    fn divergence_column(&self, column: &str) -> String {
        format!("{}.{column}", self.ledger_name)
    }
}

/// One field of the target.
struct Field {
    name: String,
    /// The field over the aliases `a` and `b`, cast to its target column's
    /// type.
    sql: String,
}

/// One joined table of the audit, at its position.
struct Joined {
    position: Position,
    /// A `LEFT JOIN` (else `INNER`).
    left: bool,
    /// The `FROM` table's join key columns at this position, in `ON` order.
    from_key: Vec<String>,
    side: Side,
}

impl Joined {
    /// The alias the target part's lateral row of this position is read
    /// through, which the fields read it by: `b`, `b2`, ...
    fn alias(&self) -> String {
        joined_alias("b", self.position)
    }
}

/// What the audit reads of the definition, read once per page.
struct Audit<'a> {
    def: &'a Definition,
    a: Side,
    /// Each joined table, in position order.
    joined: Vec<Joined>,
    /// The fields the page compares: not the paused ones.
    fields: Vec<Field>,
    /// The definition's `WHERE`, rendered by this audit's renderer over `a`
    /// and the positions' aliases, as the fields are; `None` without one.
    /// Only the target part reads it: `R` and every `M` hold every row.
    predicate: Option<String>,
}

impl Audit<'_> {
    fn id(&self) -> i64 {
        self.def.id
    }

    /// The joined table at `position`, or `None` past the definition's last.
    fn at(&self, position: Position) -> Option<&Joined> {
        self.joined.get(position.index())
    }

    /// The `ON` terms of `joined`'s position, over the aliases `a` and `x`:
    /// `a`'s column read under the collation `on_collations` names for its
    /// term (the `ON` pairs' [`recollated_pairs`]), `x`'s as it is, so an
    /// index on the joined table's join key serves the probe.
    fn on(joined: &Joined, on_collations: &[Option<String>]) -> String {
        joined
            .from_key
            .iter()
            .zip(&joined.side.key)
            .zip(on_collations)
            .map(|((a, b), collation)| match collation {
                Some(collation) => format!(
                    "a.{} collate {collation} = x.{}",
                    quote_ident(a),
                    quote_ident(b)
                ),
                None => format!("a.{} = x.{}", quote_ident(a), quote_ident(b)),
            })
            .collect::<Vec<_>>()
            .join(" and ")
    }

    /// [`recollated_pairs`] of each position's `ON` terms, in position order.
    async fn on_collations(
        &self,
        client: &tokio_postgres::Client,
    ) -> Result<Vec<Vec<Option<String>>>, SelfCheckError> {
        let mut collations = Vec::with_capacity(self.joined.len());
        for joined in &self.joined {
            collations.push(
                recollated_pairs(
                    client,
                    (&self.a.ident, &joined.from_key),
                    (&joined.side.ident, &joined.side.key),
                )
                .await?,
            );
        }
        Ok(collations)
    }

    /// The expected target of the `a` rows `rows` (a CTE of rows of
    /// [`Side::applied`], `a` as `R` has applied it, keyed by `__k`): each
    /// with the fields of the row on its key at each position, as that
    /// position's `M` has applied it, the newest live entry's when a key has
    /// several. Returns the CTEs it reads (each ending `, `, after `rows`'s)
    /// and a derived table named `e`, its columns `a`'s primary key's and
    /// `__f<i>` for each field. `on_collations` is [`Self::on_collations`].
    ///
    /// Each position's rows are picked for every `a` row at once, then
    /// joined to `rows` by `__k`: a lateral per `a` row would read the
    /// position's pending images once per row, so a page would cost the
    /// window times the position's backlog. The pending images are decoded
    /// once, in their own CTE.
    fn expected_target(
        &self,
        rows: &str,
        pk: &[PrimaryKeyColumn],
        on_collations: &[Vec<Option<String>>],
    ) -> (String, String) {
        let mut columns: Vec<String> = pk
            .iter()
            .map(|c| format!("a.{n} as {n}", n = quote_ident(&c.name)))
            .collect();
        columns.extend(
            self.fields
                .iter()
                .enumerate()
                .map(|(i, f)| format!("({}) as __f{i}", f.sql)),
        );
        let mut ctes = String::new();
        let mut joins = Vec::with_capacity(self.joined.len());
        for (joined, collations) in self.joined.iter().zip(on_collations) {
            let side = &joined.side;
            let ring = side.ring(self.id());
            let [live, pending] = side.applied_branches(&ring);
            let key = ddl::pk_key_sql_expr(&side.pk, Some("c"));
            let on = Self::on(joined, collations);
            let images = format!("__{}_img", side.tag);
            let pick = format!("__{}_pick", side.tag);
            // The live rows are probed per `a` row by the table's join-key
            // index, as a lateral: `offset 0` keeps Postgres from flattening
            // it into a join that, under a small estimate of `rows`, reads
            // the whole table per page. The images are joined to `rows` in
            // one pass. The apply's rule picks the latest applied entry,
            // then the highest key: `distinct on` keeps the first row of
            // each `a` key in that order.
            ctes.push_str(&format!(
                "{images} as materialized ({pending}), \
                 {pick} as materialized ( \
                     select distinct on ({A}) * from ( \
                         select mm.{applied_lsn} as {LSN}, ({key}) collate \"C\" as {KEY}, c.* \
                         from (select a.__k as {A}, x.* from {rows} a \
                               cross join lateral \
                                   (select x.* from ({live}) x where {on} offset 0) x \
                               union all \
                               select a.__k, x.* from {rows} a join {images} x on {on}) c \
                         left join {m} mm on mm.{key_col} = ({key}) collate \"C\" \
                             and not mm.{tomb}) p \
                     order by {A}, {LSN} desc nulls last, {KEY} desc), ",
                A = PICKED_FOR,
                LSN = PICKED_LSN,
                KEY = PICKED_KEY,
                m = side.ledger.ident,
                key_col = quote_ident(schema::KEY_COLUMN),
                tomb = quote_ident(schema::TOMBSTONE_COLUMN),
                applied_lsn = quote_ident(schema::APPLIED_LSN_COLUMN),
            ));
            joins.push(format!(
                "{join} {pick} {alias} on {alias}.{PICKED_FOR} = a.__k",
                join = if joined.left { "left join" } else { "join" },
                alias = joined.alias(),
            ));
        }
        // A row the predicate excludes is absent from the expected target,
        // so a target row of it is an extra row. The fields are in the
        // select list of the level whose `WHERE` is the predicate: none is
        // evaluated on an excluded row.
        let filter = self
            .predicate
            .as_ref()
            .map_or_else(String::new, |p| format!(" where ({p}) is true"));
        let table = format!(
            "(select {columns} from {rows} a {joins}{filter}) e",
            columns = columns.join(", "),
            joins = joins.join(" "),
        );
        (ctes, table)
    }

    /// The statement of a page of the target part. `$1` is the page's limit.
    /// Each row is `(side, page_end, key, values)`: side 1 the expected target,
    /// 2 the persisted one, 3 a key the page can't vouch for, 4 every key.
    ///
    /// The page's `a` rows are a window, the first `$1` of `a` as `R` has
    /// applied it past the cursor, and only they are joined: an `INNER`
    /// miss or the `WHERE` drops some, so the window, not the expected
    /// rows, says the page is full ([`Keyset::ranked_in_window`]).
    fn target_sql(&self, keyset: &Keyset, on_collations: &[Vec<Option<String>>]) -> String {
        let refs = keyset.refs(None);
        let carried = keyset.select_carried(&refs);
        let order = keyset.order_by(&refs);
        let key = ddl::pk_key_sql_expr(keyset.columns(), None);
        let (expected_ctes, expected) =
            self.expected_target("__win", keyset.columns(), on_collations);
        // The output function's text, not `::text`, which strips a
        // `char(n)`'s padding on both sides and so can't see it lost. Each
        // field is already cast to its target column's type ([`build`]).
        let recomputed_values: Vec<String> = (0..self.fields.len())
            .map(|i| value_text_sql(&format!("__f{i}")))
            .collect();
        let persisted_values: Vec<String> = self
            .fields
            .iter()
            .map(|f| value_text_sql(&quote_ident(&f.name)))
            .collect();
        let target = ddl::qualified_target_table_ident(&self.def.target_table);
        let persisted = keyset.side(&refs, |cond| {
            format!(
                "select {key} as __k{carried}, array[{}]::text[] as __v from {target} \
                 where {cond} order by {order} limit $1",
                persisted_values.join(", ")
            )
        });
        let recomputed = format!(
            "select {key} as __k{carried}, array[{}]::text[] as __v from {expected}",
            recomputed_values.join(", ")
        );
        let a_ring = self.a.ring(self.id());
        let b_rings: Vec<(Ring<'_>, &Side)> = self
            .joined
            .iter()
            .map(|joined| (joined.side.ring(self.id()), &joined.side))
            .collect();
        let b_ctes: String = b_rings
            .iter()
            .map(|(ring, side)| ring.one_to_one_ctes(&side.ledger))
            .collect();
        // A key uncertain at any position's ring touches every `a` row on it:
        // every key, as a two-table JOIN's `b` ring does.
        let b_uncertain: String = b_rings
            .iter()
            .map(|(ring, _)| {
                format!(
                    " or {} or exists ({})",
                    ring.global_sql(),
                    ring.uncertain_keys_sql()
                )
            })
            .collect();
        keyset.ranked_in_window(
            &format!(
                "{a_ctes}{b_ctes}__win as materialized ({window}), {expected_ctes}\
                 recomputed as materialized ({recomputed}), \
                 persisted as materialized ({persisted}), ",
                a_ctes = a_ring.one_to_one_ctes(&self.a.ledger),
                window = self.a.applied_window(&a_ring, keyset),
            ),
            "__win",
            &[(1, "recomputed"), (2, "persisted")],
            &[2],
            &format!(
                " union all select 3, page.page_end, u.__k, null::text[] \
                    from page, ({a_unc}) u \
                  union all select 4, page.page_end, '', null::text[] from page \
                   where {a_global}{b_uncertain} \
                      or exists (select 1 from join1_fan_out where transform_id = {id})",
                a_unc = a_ring.uncertain_keys_sql(),
                a_global = a_ring.global_sql(),
                id = self.id(),
            ),
        )
    }

    /// The statement of a page of a ledger's part against its source, `side`'s.
    /// `$1` is the limit. Each row is `(side, page_end, key, values)`: side 1
    /// the source's rows as the ledger has applied them, 2 the ledger's live
    /// entries on those keys, 3 a key the page can't vouch for, 4 every key.
    /// The values lead with [`LIVE`], then the columns the ledger copies.
    fn ledger_sql(&self, side: &Side, keyset: &Keyset) -> String {
        let refs = keyset.refs(None);
        let carried = keyset.select_carried(&refs);
        let order = keyset.order_by(&refs);
        let key = ddl::pk_key_sql_expr(keyset.columns(), None);
        let ring = side.ring(self.id());
        // The output function's text, as the target part's values are.
        let expected_values: Vec<String> = side
            .columns
            .iter()
            .map(|c| value_text_sql(&quote_ident(c)))
            .collect();
        let persisted_values: Vec<String> = side
            .columns
            .iter()
            .map(|c| value_text_sql(&format!("r.{}", quote_ident(c))))
            .collect();
        let expected = keyset.side(&refs, |cond| {
            format!(
                "select {key} as __k{carried}, array['{LIVE}', {}]::text[] as __v \
                 from {applied} e where {cond} order by {order} limit $1",
                expected_values.join(", "),
                applied = side.applied(&ring),
            )
        });
        let carried_e: String = (0..keyset.columns().len())
            .map(|i| format!(", e.__c{i} as __c{i}"))
            .collect();
        keyset.ranked(
            &format!(
                "{ctes}expected as materialized ({expected}), \
                 persisted as materialized ( \
                     select e.__k{carried_e}, array['{LIVE}', {persisted}]::text[] as __v \
                     from expected e \
                     join {ledger} r on r.{key_col} = e.__k collate \"C\" and not r.{tomb}), ",
                ctes = ring.one_to_one_ctes(&side.ledger),
                persisted = persisted_values.join(", "),
                ledger = side.ledger.ident,
                key_col = quote_ident(schema::KEY_COLUMN),
                tomb = quote_ident(schema::TOMBSTONE_COLUMN),
            ),
            &[(1, "expected"), (2, "persisted")],
            &[1],
            &format!(
                " union all select 3, page.page_end, u.__k, null::text[] \
                    from page, ({unc}) u \
                  union all select 4, page.page_end, '', null::text[] from page \
                   where {global}",
                unc = ring.uncertain_keys_sql(),
                global = ring.global_sql(),
            ),
        )
    }

    /// The statement that finds, among the keys `$1` (their text) and `$2` (the
    /// same keys as JSON objects of their primary key's columns), the live
    /// entries of `side`'s ledger with no row in the source as the ledger has
    /// applied it. Each row is `(kind, key)`: kind 0 an entry with no row, 3 a
    /// key the page can't vouch for, 4 every key.
    fn orphans_sql(&self, side: &Side) -> String {
        let ring = side.ring(self.id());
        let matched: Vec<String> = side
            .pk
            .iter()
            .map(|c| {
                let n = quote_ident(&c.name);
                if c.nullable {
                    format!("e.{n} is not distinct from kk.{n}")
                } else {
                    format!("e.{n} = kk.{n}")
                }
            })
            .collect();
        format!(
            "with {ctes}\
             keys as materialized ( \
                 select u.__k, k.* \
                 from unnest($1::text[], $2::text[]) as u(__k, __j) \
                 cross join lateral {key_image}), \
             orphans as ( \
                 select kk.__k from keys kk \
                 where exists (select 1 from {ledger} r \
                               where r.{key_col} = kk.__k and not r.{tomb}) \
                   and not exists (select 1 from {applied} e where {matched})) \
             select 0, __k from orphans \
             union all select 3, u.__k from ({unc}) u where u.__k in (select __k from keys) \
             union all select 4, '' where {global}",
            ctes = ring.one_to_one_ctes(&side.ledger),
            key_image = side.key_image.sql("u.__j::jsonb", "k"),
            ledger = side.ledger.ident,
            key_col = quote_ident(schema::KEY_COLUMN),
            tomb = quote_ident(schema::TOMBSTONE_COLUMN),
            applied = side.applied(&ring),
            matched = matched.join(" and "),
            unc = ring.uncertain_keys_sql(),
            global = ring.global_sql(),
        )
    }
}

/// One part's page: [`ComparePass`] minus the token.
struct Pass {
    rows_compared: i64,
    /// Where the part's next page starts, or `None` when it ended.
    page_end: Option<String>,
    divergences: Vec<Divergence>,
    uncertain: Uncertain,
}

/// One keyset page of the audit of `def`, the 1-1 `JOIN` definition whose
/// target is keyed by `pk` (`a`'s primary key), from the part and key `scope`
/// names (the module doc).
pub(super) async fn compare(
    pool: &Pool,
    def: &Definition,
    pk: &[PrimaryKeyColumn],
    scope: &SelfCheckScope,
    paused: &HashSet<String>,
    checked_through: PgLsn,
) -> Result<ComparePass, SelfCheckError> {
    let (part, after) = parse_cursor(scope.after.as_deref());
    let audit = build(pool, def, pk, paused).await?;
    let after = after.as_deref();
    let limit = scope.limit;
    // The side a joined part reads, or `None` for a position the definition
    // doesn't have: a cursor no walk of it hands out, which ends the walk.
    let joined = |position: Position| audit.at(position).map(|joined| &joined.side);
    let pass = match part {
        Part::Target => Some(target_page(pool, &audit, pk, after, limit).await?),
        Part::From => Some(ledger_page(pool, &audit, &audit.a, after, limit).await?),
        Part::FromOrphans => Some(orphan_page(pool, &audit, &audit.a, after, limit).await?),
        Part::Joined(position) => match joined(position) {
            Some(side) => Some(ledger_page(pool, &audit, side, after, limit).await?),
            None => None,
        },
        Part::JoinedOrphans(position) => match joined(position) {
            Some(side) => Some(orphan_page(pool, &audit, side, after, limit).await?),
            None => None,
        },
        Part::Duplicates(position) => match joined(position) {
            Some(side) => Some(duplicate_page(pool, &audit, side, after, limit).await?),
            None => None,
        },
    };
    let Some(pass) = pass else {
        return Ok(ComparePass {
            checked_through,
            rows_compared: 0,
            next_after: None,
            divergences: Vec::new(),
            uncertain: Uncertain::default(),
        });
    };
    Ok(ComparePass {
        checked_through,
        rows_compared: pass.rows_compared,
        next_after: next_cursor(part, pass.page_end, audit.joined.len()),
        divergences: pass.divergences,
        uncertain: pass.uncertain,
    })
}

/// The type of each column of `table` as a cast names it: the apply's own
/// rendering of a column's type (`type_sql`, ADR-0020), with no modifier.
async fn column_types(pool: &Pool, table: &str) -> Result<HashMap<String, String>, SelfCheckError> {
    let client = pool.get().await?;
    let rows = client
        .query(
            &format!(
                "select a.attname::text, {} \
                 from pg_catalog.pg_attribute a \
                 where a.attrelid = pg_catalog.to_regclass($1) and a.attnum > 0 \
                   and not a.attisdropped",
                crate::defs::copy_type::type_sql("a.atttypid")
            ),
            &[&ddl::regclass_arg(table)],
        )
        .await?;
    Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
}

/// Reads what the audit needs of `def`: the root and each joined table,
/// their ledgers, and the fields except the paused ones.
async fn build<'a>(
    pool: &Pool,
    def: &'a Definition,
    pk: &[PrimaryKeyColumn],
    paused: &HashSet<String>,
) -> Result<Audit<'a>, SelfCheckError> {
    let unsupported = |detail: String| SelfCheckError::UnsupportedExpr {
        target: def.def.target.clone(),
        detail,
    };
    let join = spec::spec(&def.def).expect("a 1-1 JOIN definition has a join");
    let tables = {
        let client = pool.get().await?;
        catalog::joined_tables_of(&**client, def.id).await?
    };
    if tables.len() != join.joins.len() {
        return Err(unsupported(format!(
            "a 1-1 JOIN of {} joined tables with {} recorded",
            join.joins.len(),
            tables.len()
        )));
    }
    let schema_name = pool.schema();
    let side = |name: JoinSide,
                table: &str,
                pk: Vec<PrimaryKeyColumn>,
                hidden: HiddenTable,
                tag: String| Side {
        ledger_name: hidden.name(def.id),
        tag,
        table: table.to_string(),
        ident: ddl::qualified_source_table(table),
        pk,
        ledger: LedgerRef::hidden(schema_name, def.id, hidden, &def.target_table),
        columns: spec::side_columns(&def.def, name).into_iter().collect(),
        key: spec::join_key(&def.def, name),
        image: ImageColumns::default(),
        key_image: ImageColumns::default(),
        fence: PendingFence::default(),
    };
    let mut a = side(
        JoinSide::From,
        &def.source_table,
        pk.to_vec(),
        HiddenTable::FromEntries,
        "a".to_string(),
    );
    let mut joined = Vec::with_capacity(tables.len());
    for ((position, spec_joined), table) in spec::positions(join).zip(&tables) {
        let table_pk = ddl::source_primary_key(pool, table).await?;
        joined.push(Joined {
            position,
            left: spec_joined.kind == JoinKind::Left,
            from_key: spec::from_key_at(&def.def, position),
            side: side(
                JoinSide::Joined(position),
                table,
                table_pk,
                HiddenTable::JoinedEntries(position),
                joined_alias("b", position),
            ),
        });
    }
    {
        let client = pool.get().await?;
        let fence = PendingFence::read(&**client).await?;
        for side in std::iter::once(&mut a).chain(joined.iter_mut().map(|j| &mut j.side)) {
            side.fence = fence.clone();
            side.image = ImageColumns::read(
                &**client,
                &side.ident,
                Ring::image_names(&side.columns, &side.pk),
            )
            .await?;
            side.key_image = ImageColumns::read(
                &**client,
                &side.ident,
                side.pk.iter().map(|c| c.name.as_str()),
            )
            .await?;
        }
    }
    let types = column_types(pool, &def.target_table).await?;
    let mut fields = Vec::new();
    for f in def.def.fields.iter().filter(|f| !paused.contains(&f.name)) {
        let sql = render(&def.def, &f.expr, "a", "b").map_err(unsupported)?;
        let sql = match types.get(&f.name) {
            Some(ty) => format!("({sql})::{ty}"),
            None => sql,
        };
        fields.push(Field {
            name: f.name.clone(),
            sql,
        });
    }
    let predicate = match def.def.predicate.filter() {
        Some(predicate) => Some(render(&def.def, predicate, "a", "b").map_err(unsupported)?),
        None => None,
    };
    Ok(Audit {
        def,
        a,
        joined,
        fields,
        predicate,
    })
}

/// A page of the statements' rows `(side, page_end, key, values)` as the two
/// sides' pages, the keys the page can't vouch for, and where it ends.
fn read_pages(
    rows: &[tokio_postgres::Row],
    target: &str,
) -> Result<(Page, Page, Uncertain, Option<String>), SelfCheckError> {
    let (mut one, mut two) = (Page::new(), Page::new());
    let mut uncertain = Uncertain::default();
    let mut page_end = None;
    for row in rows {
        page_end = row.get(1);
        let Some(key) = row.get::<_, Option<String>>(2) else {
            return Err(super::self_check::null_key(target));
        };
        match row.get::<_, i32>(0) {
            // The page's end alone ([`Keyset::ranked_in_window`]).
            0 => {}
            3 => {
                uncertain.keys.insert(key);
            }
            4 => uncertain.all = true,
            side => {
                let values: Vec<Option<String>> = row.get(3);
                if side == 1 {
                    one.insert(key, values);
                } else {
                    two.insert(key, values);
                }
            }
        }
    }
    Ok((one, two, uncertain, page_end))
}

/// A page of the target part.
async fn target_page(
    pool: &Pool,
    audit: &Audit<'_>,
    pk: &[PrimaryKeyColumn],
    after: Option<&str>,
    limit: i64,
) -> Result<Pass, SelfCheckError> {
    let client = pool.get().await?;
    let mut keyset = Keyset::resolve(&client, pk).await?;
    keyset.set_cursor(after)?;
    let sql = audit.target_sql(&keyset, &audit.on_collations(&client).await?);
    let rows = client.query(sql.as_str(), &[&limit]).await?;
    let (recomputed, persisted, uncertain, page_end) = read_pages(&rows, &audit.def.def.target)?;
    let columns: Vec<&str> = audit.fields.iter().map(|f| f.name.as_str()).collect();
    let diff = diff_page(&columns, recomputed, persisted, page_end);
    Ok(Pass {
        rows_compared: diff.rows_compared,
        page_end: diff.next_after,
        divergences: diff.divergences,
        uncertain,
    })
}

/// The plan of a page of the target part after the key text `after`, with
/// sequential scans disabled ([`super::self_check::explain_page`]).
#[cfg(any(test, feature = "internals"))]
pub(super) async fn explain_target(
    pool: &Pool,
    def: &Definition,
    pk: &[PrimaryKeyColumn],
    after: Option<&str>,
    limit: i64,
    executed: bool,
) -> Result<String, SelfCheckError> {
    let audit = build(pool, def, pk, &HashSet::new()).await?;
    let mut client = pool.get().await?;
    let mut keyset = Keyset::resolve(&client, pk).await?;
    keyset.set_cursor(after)?;
    let sql = audit.target_sql(&keyset, &audit.on_collations(&client).await?);
    let txn = client.transaction().await?;
    txn.batch_execute("set local enable_seqscan to off").await?;
    let rows = txn
        .query(
            format!("{} {sql}", super::self_check::explain_verb(executed)).as_str(),
            &[&limit],
        )
        .await?;
    txn.rollback().await?;
    Ok(rows
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n"))
}

/// A cell of `side`'s ledger on `key`.
fn ledger_cell(
    side: &Side,
    key: &str,
    column: &str,
    persisted: Option<String>,
    recomputed: Option<String>,
) -> Divergence {
    Divergence::Cell {
        key: key.to_string(),
        column: side.divergence_column(column),
        persisted,
        recomputed,
    }
}

/// A page of `side`'s ledger's part against its source (`Part::From`,
/// `Part::Joined`).
async fn ledger_page(
    pool: &Pool,
    audit: &Audit<'_>,
    side: &Side,
    after: Option<&str>,
    limit: i64,
) -> Result<Pass, SelfCheckError> {
    let client = pool.get().await?;
    let mut keyset = Keyset::resolve(&client, &side.pk).await?;
    keyset.set_cursor(after)?;
    let sql = audit.ledger_sql(side, &keyset);
    let rows = client.query(sql.as_str(), &[&limit]).await?;
    let (expected, persisted, uncertain, page_end) = read_pages(&rows, &audit.def.def.target)?;
    let mut divergences = Vec::new();
    for (key, values) in &expected {
        let Some(held) = persisted.get(key) else {
            divergences.push(ledger_cell(side, key, ENTRY, None, Some(LIVE.to_string())));
            continue;
        };
        // The values lead with `LIVE`, which both sides hold.
        for (column, (want, got)) in side
            .columns
            .iter()
            .zip(values.iter().skip(1).zip(held.iter().skip(1)))
        {
            if want != got {
                divergences.push(ledger_cell(side, key, column, got.clone(), want.clone()));
            }
        }
    }
    Ok(Pass {
        rows_compared: expected.len() as i64,
        page_end,
        divergences,
        uncertain,
    })
}

/// A page of `side`'s ledger's live entries, looked up in the source
/// (`Part::FromOrphans`, `Part::JoinedOrphans`).
async fn orphan_page(
    pool: &Pool,
    audit: &Audit<'_>,
    side: &Side,
    after: Option<&str>,
    limit: i64,
) -> Result<Pass, SelfCheckError> {
    let client = pool.get().await?;
    let ledger = &side.ledger.ident;
    let key_col = quote_ident(schema::KEY_COLUMN);
    let tomb = quote_ident(schema::TOMBSTONE_COLUMN);
    let keys: Vec<String> = match after {
        Some(after) => {
            client
                .query(
                    &format!(
                        "select {key_col} from {ledger} where not {tomb} and {key_col} > $1 \
                         order by {key_col} limit $2"
                    ),
                    &[&after, &limit],
                )
                .await?
        }
        None => {
            client
                .query(
                    &format!(
                        "select {key_col} from {ledger} where not {tomb} \
                         order by {key_col} limit $1"
                    ),
                    &[&limit],
                )
                .await?
        }
    }
    .iter()
    .map(|row| row.get(0))
    .collect();
    let page_end = (keys.len() as i64 == limit)
        .then(|| keys.last().cloned())
        .flatten();
    if keys.is_empty() {
        return Ok(Pass {
            rows_compared: 0,
            page_end: None,
            divergences: Vec::new(),
            uncertain: Uncertain::default(),
        });
    }
    // Each key as its primary key's columns, so the source is probed by its
    // index.
    let mut objects = Vec::with_capacity(keys.len());
    for key in &keys {
        let parts = ddl::split_pk_key(&side.pk, &side.table, key)?;
        let object: serde_json::Map<String, serde_json::Value> = side
            .pk
            .iter()
            .zip(parts)
            .map(|(column, part)| {
                (
                    column.name.clone(),
                    part.map_or(serde_json::Value::Null, |p| {
                        serde_json::Value::String(p.into_owned())
                    }),
                )
            })
            .collect();
        objects.push(serde_json::Value::Object(object).to_string());
    }
    let rows = client
        .query(audit.orphans_sql(side).as_str(), &[&keys, &objects])
        .await?;
    let mut divergences = Vec::new();
    let mut uncertain = Uncertain::default();
    for row in &rows {
        let key: String = row.get(1);
        match row.get::<_, i32>(0) {
            3 => {
                uncertain.keys.insert(key);
            }
            4 => uncertain.all = true,
            _ => divergences.push(ledger_cell(side, &key, ENTRY, Some(LIVE.to_string()), None)),
        }
    }
    divergences.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    Ok(Pass {
        rows_compared: keys.len() as i64,
        page_end,
        divergences,
        uncertain,
    })
}

/// A page of the join keys that hold more than one live entry in `side`'s
/// `M` (a joined table's): the next `limit` live entries with a key in the
/// key's order, and each key among them counted over all of `M`, so a key
/// whose entries straddle the page's end is counted whole on the page it
/// starts on.
async fn duplicate_page(
    pool: &Pool,
    audit: &Audit<'_>,
    side: &Side,
    after: Option<&str>,
    limit: i64,
) -> Result<Pass, SelfCheckError> {
    let client = pool.get().await?;
    let m = &side.ledger.ident;
    let mut keyset = Keyset::resolve_columns(&client, m, &side.key).await?;
    keyset.set_cursor(after)?;
    let refs = keyset.refs(None);
    let carried = keyset.select_carried(&refs);
    let order = keyset.order_by(&refs);
    let key = ddl::pk_key_sql_expr(keyset.columns(), None);
    let tomb = quote_ident(schema::TOMBSTONE_COLUMN);
    let not_null: Vec<String> = refs.iter().map(|r| format!("{r} is not null")).collect();
    let entries = keyset.side(&refs, |cond| {
        format!(
            "select {key} as __k{carried} from {m} \
             where {cond} and not {tomb} and {not_null} order by {order} limit $1",
            not_null = not_null.join(" and "),
        )
    });
    let carried_columns = keyset.carried(None);
    let same: Vec<String> = refs
        .iter()
        .zip(keyset.carried(Some("g")))
        .map(|(r, c)| format!("m.{r} = {c}"))
        .collect();
    let sql = format!(
        "with entries as materialized ( \
             select e.*, row_number() over (order by {carried_order}) as __rn \
             from ({entries}) e), \
         groups as ( \
             select min(__k) as __k, min(__rn) as __rn, {carried_list} \
             from entries group by {carried_list}) \
         select 0::int, null::text, count(*)::text, \
                (select __k from entries order by __rn desc limit 1), 0::bigint \
         from entries \
         union all \
         select 1, g.__k, c.n::text, null, g.__rn from groups g \
         cross join lateral (select count(*) as n from {m} m \
                             where {same} and not m.{tomb}) c \
         where c.n > 1",
        carried_order = keyset.order_by(&carried_columns),
        carried_list = carried_columns.join(", "),
        same = same.join(" and "),
    );
    let rows = client.query(sql.as_str(), &[&limit]).await?;
    let mut entries_read = 0;
    let mut last = None;
    let mut found = Vec::new();
    for row in &rows {
        match row.get::<_, i32>(0) {
            0 => {
                entries_read = row.get::<_, String>(2).parse::<i64>().unwrap_or(0);
                last = row.get::<_, Option<String>>(3);
            }
            _ => found.push((
                row.get::<_, i64>(4),
                row.get::<_, String>(1),
                row.get::<_, String>(2),
            )),
        }
    }
    found.sort();
    let divergences: Vec<Divergence> = found
        .into_iter()
        .map(|(_, key, count)| Divergence::Cell {
            key,
            column: side.divergence_column("live_entries"),
            persisted: Some(count),
            recomputed: Some("1".to_string()),
        })
        .collect();
    let page_end = (entries_read == limit).then_some(last).flatten();
    // A hand-off of a join key between two `b` rows holds two entries on it
    // while its two changes are applied out of order: what is found is the
    // ring's, not `M`'s, while `b`'s ring holds an unapplied row.
    let unapplied = if divergences.is_empty() {
        false
    } else {
        let ring = side.ring(audit.id());
        let ctes = ring.one_to_one_ctes(&side.ledger);
        client
            .query_one(
                &format!(
                    "with {} select {}",
                    ctes.trim_end().trim_end_matches(','),
                    ring.unapplied_sql()
                ),
                &[],
            )
            .await?
            .get(0)
    };
    Ok(Pass {
        rows_compared: entries_read,
        page_end,
        divergences,
        uncertain: Uncertain {
            all: unapplied,
            keys: BTreeSet::new(),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cursor_names_its_part_and_key() {
        for positions in 1..=spec::MAX_POSITIONS {
            for part in Part::walk(positions) {
                let bare = parse_cursor(Some(&part.tag()));
                assert_eq!(bare, (part, None));
                let keyed = parse_cursor(Some(&format!("{}:a:b", part.tag())));
                assert_eq!(keyed, (part, Some("a:b".to_string())));
                assert_eq!(
                    next_cursor(part, Some("k".to_string()), positions),
                    Some(format!("{}:k", part.tag()))
                );
            }
        }
        assert_eq!(parse_cursor(None), (Part::Target, None));
        assert_eq!(
            parse_cursor(Some("17")),
            (Part::Target, Some("17".to_string()))
        );
        assert_eq!(next_cursor(Part::Target, None, 1), Some("r".to_string()));
        let last = Part::Duplicates(Position::FIRST);
        assert_eq!(next_cursor(last, None, 1), None);
        assert_eq!(next_cursor(last, None, 2), Some("m2".to_string()));
    }

    #[test]
    fn a_position_is_tagged_from_position_2_on() {
        let second = Position::from_number(2).unwrap();
        assert_eq!(Part::Joined(Position::FIRST).tag(), "m");
        assert_eq!(Part::Joined(second).tag(), "m2");
        assert_eq!(Part::JoinedOrphans(second).tag(), "mo2");
        assert_eq!(Part::Duplicates(second).tag(), "d2");
        // No position 1 by number, none past the cap, no zero-padding: each is
        // a key of the target's part.
        for tag in ["m1", "mo0", "d5", "m02", "mx"] {
            assert_eq!(Part::of_tag(tag), None, "{tag}");
            assert_eq!(
                parse_cursor(Some(tag)),
                (Part::Target, Some(tag.to_string()))
            );
        }
    }

    #[test]
    fn the_walk_visits_every_part_once_in_order() {
        for positions in 1..=spec::MAX_POSITIONS {
            let mut part = Part::Target;
            let mut seen = vec![part];
            while let Some(next) = part.next(positions) {
                seen.push(next);
                part = next;
            }
            assert_eq!(seen, Part::walk(positions));
            assert_eq!(seen.len(), 3 + 3 * positions);
        }
        let tags: Vec<String> = Part::walk(2).into_iter().map(Part::tag).collect();
        assert_eq!(tags, ["t", "r", "ro", "m", "mo", "d", "m2", "mo2", "d2"]);
    }
}

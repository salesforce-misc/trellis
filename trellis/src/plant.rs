//! Planted ordering bugs: known-wrong engine behavior the generative tiers
//! must catch, switched on one at a time by an environment variable.
//! **Test-only.** This module, and every hook that consults it, compiles
//! only under `cfg(any(test, feature = "test-util"))`, so no production
//! build carries any of it.
//!
//! A plant is chosen per *process*: [`PLANT_ENV`] is read once ([`armed`]).
//! The default suite never sets it; an in-process "arm" call would leak
//! into every other test thread, so a planted run is always a process of
//! its own, and a subprocess engine inherits the variable. An unknown name
//! panics on first use rather than running unplanted. Hooks call [`fires`];
//! sweeps read [`fired`] and [`reached`].
//!
//! # Adding a plant
//!
//! 1. Add a variant to [`Plant`], with a doc comment naming the invariant it
//!    breaks, and add it to [`Plant::ALL`] and [`Plant::name`].
//! 2. At the engine site, add one clearly marked hook, gated like this:
//!
//!    ```ignore
//!    // Planted bug: <what it breaks>. See `crate::plant`.
//!    #[cfg(any(test, feature = "test-util"))]
//!    if crate::plant::fires(crate::plant::Plant::MyPlant, <would it change anything>) {
//!        <the wrong behavior>;
//!    }
//!    ```
//!
//!    Pass [`fires`] a condition that is true only when the plant actually
//!    changes what the engine does here, so [`fired`] counts real
//!    misbehavior, not visits, and [`reached`] counts the times it would
//!    have. Compute the condition armed or not, so an unarmed baseline
//!    counts its reaches; where it costs a query the correct path doesn't
//!    run, guard the query with [`visit`] and name the plant in
//!    [`Plant::reach_counts_passes`]. Keep the hook to a few lines: the
//!    correct path must read exactly as it did before.
//! 3. Pin it: name the deterministic interleaving test that fails with it
//!    armed (`TRELLIS_TEST_PLANT=<name> cargo test -p trellis --test <file>
//!    <test>`) in its doc comment.
//! 4. Run the sweep of a tier that reaches it (`generative::plant_sweep`),
//!    list it in the `not_gated` of the tiers that don't, and record its
//!    catch rate. The reachability floor holds each tier's baseline to
//!    reaching the site
//!    (`docs/generative-test-suite.md#the-reachability-floor`).
//!
//! A plant is never "fixed": it is the regression the tier exists to catch.
//! If the engine code it hooks is rewritten, move the hook to the site that
//! now carries the same invariant, or delete the plant if the invariant is
//! gone.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

/// The environment variable that arms a plant, by its [`Plant::name`].
/// Unset or empty arms nothing.
pub const PLANT_ENV: &str = "TRELLIS_TEST_PLANT";

/// One planted ordering bug. Each breaks one invariant, at one engine site.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Plant {
    /// A 1-1 target applies every change without
    /// ADR-0002's I2 (`staging::one_to_one_ledger::update_entries`): not
    /// skipped when a Re-derive already read it, nor when a newer change
    /// already applied. A page that drains after a newer one for the same key
    /// then leaves the older value behind.
    StaleOneToOneWrite,
    /// ADR-0002 I4: tombstone GC (`staging::retire::collect_tombstones`)
    /// collects through the highest drained segment instead of the
    /// contiguous drained prefix, so a tombstone goes while an older change
    /// to its key is still in an undrained segment, which then applies to
    /// the fresh entry and brings the deleted row back.
    EarlyTombstoneGc,
    /// ADR-0002 I1 for the build: a 1-1 Re-derive build's chunk,
    /// or its sweep, reads and rewrites its keys' entries without first
    /// taking their entry locks (`staging::build::one_to_one`), so it reads
    /// an entry a page is between reading and writing.
    ChunkWithoutEntryLock,
    /// ADR-0002 R1 on the group basis: a page takes no lock on the groups it
    /// already has hidden rows for (`staging::group_basis::lock_groups` only
    /// inserts the missing ones), so two pages on one group lose a change.
    ///
    /// Pinned by `group_basis_interleavings`'s
    /// `r1_a_page_waits_for_a_page_that_applied_to_its_group`.
    GbSkipGroupLock,
    /// ADR-0002 R2 on the group basis: a page refuses a change by its
    /// transaction id against the basis snapshot's `xmax`, not by the
    /// basis's visibility test (`staging::group_basis`'s apply statement),
    /// so a change in flight when the basis was taken is lost.
    ///
    /// Pinned by `group_basis_interleavings`'s
    /// `r2_a_change_in_flight_at_the_basis_applies`.
    GbLsnNotVisibility,
    /// A page folds a key's ring rows into one side (the first
    /// old image and the last new image, under the last transaction) before
    /// staging them (`staging::group_basis::GroupTargetPlan::push`). A group
    /// whose basis falls between two of the key's changes then keeps a row
    /// the basis saw arrive and no change takes away.
    ///
    /// Pinned by `group_basis_interleavings`'s
    /// `f2_a_basis_between_two_changes_of_a_key`.
    GbFoldSidesPerKey,
    /// ADR-0002 R4: the zero-group GC (`staging::retire`'s
    /// `collect_zero_groups`) collects every zero group, ignoring its basis
    /// and its stamp against the contiguous drained prefix, so a change the
    /// basis saw applies a second time. Covers a `JOIN`'s `P` and `M` cells.
    ///
    /// Pinned by `group_basis_interleavings`'s
    /// `r4_a_zero_group_with_a_basis_stays_until_the_prefix_passes_its_stamp`
    /// and `join_interleavings`'s `family13_…`.
    GbEarlyZeroGc,
    /// ADR-0002, "An aggregate's build is one absolute write per
    /// structure": a group-basis rebuild (`staging::group_basis::rebuild`)
    /// takes its snapshot before it locks its groups, so a page that commits
    /// in between is overwritten by the absolute write.
    ///
    /// Pinned by `group_basis_rebuild`'s
    /// `a_page_that_commits_between_the_enumeration_and_the_locks`.
    GbBuildSnapshotBeforeLocks,
    /// ADR-0002, "An aggregate's build is one absolute write per structure":
    /// the zero-group GC (`staging::retire`'s `collect_zero_groups`)
    /// collects a plain aggregate's zero groups under a fresh build, before
    /// the build's insert reaches them.
    ///
    /// Pinned by `group_basis_build`'s
    /// `a_zero_group_made_inside_the_first_statement_needs_the_gc_skip` and
    /// `the_zero_group_gc_skips_a_definition_under_a_fresh_build`.
    ///
    /// No generative tier reaches it: it needs the GC to run inside the
    /// first statement.
    GbGcIgnoresBuild,
    /// ADR-0028 W1: a write-once build's first statement
    /// (`staging::group_basis`'s `write_once_sql`) enumerates no hidden row,
    /// so a group only the hidden table names keeps its stale partials.
    ///
    /// Pinned by `group_basis_build`'s
    /// `a_group_only_the_hidden_table_names_goes_to_zero`.
    ///
    /// No generative tier reaches it: it needs the group's last change
    /// drained and its segment retired before the snapshot.
    GbBuildNoHiddenBranch,
    /// ADR-0028 W1: a write-once build's first statement enumerates no
    /// visible target row, so a resume leaves a target row whose group no
    /// source row, hidden row or undrained change names.
    ///
    /// Pinned by `group_basis_resume`'s
    /// `target_rows_of_groups_the_source_lost_are_removed` and
    /// `hand_edited_partials_and_target_rows_are_repaired`.
    GbBuildNoTargetBranch,
    /// ADR-0028 W1: a write-once build's first statement enumerates no old
    /// image of an undrained change, so a group only such an image names is
    /// not written, and its delete's page later drives it below zero.
    ///
    /// Pinned by `group_basis_build`'s `a_group_only_an_old_image_names`.
    GbBuildNoRingBranch,
    /// ADR-0028 W1: a write-once build's first statement matches the
    /// source's groups to the enumeration by `=`, so the `NULL` group both
    /// name is two candidate rows.
    ///
    /// Pinned by `group_basis_resume`'s
    /// `the_null_group_of_the_target_and_the_source_is_one_group`.
    GbBuildNullKeyByEquality,
    /// ADR-0028 W1: a write-once build's first statement skips the groups
    /// that have a hidden row (`on conflict do nothing`) instead of locking
    /// them, so a page can apply to such a straggler while the second
    /// statement rewrites it.
    ///
    /// Pinned by `group_basis_build`'s
    /// `a_page_waits_on_a_straggler_the_first_statement_locked`.
    ///
    /// No generative tier reaches it: it needs a page to commit between the
    /// second statement's snapshot and its update.
    GbBuildStragglerUnlocked,
    /// ADR-0002, "An aggregate's build is one absolute write per structure":
    /// a leaf's write-once first statement enumerates every group, not only
    /// those the leaf's scope routes to it, so it rewrites another leaf's
    /// group from rows that hold none of it.
    ///
    /// Pinned by `partition_group_basis_build`'s
    /// `a_leaf_build_leaves_another_leafs_groups_alone`.
    ///
    /// No generative sweep tier reaches it: none builds over a partitioned
    /// source.
    GbBuildLeafUnrouted,
    /// ADR-0019 JR1: a `JOIN` page takes no `J` lock on its keys
    /// (`staging::join`'s `write_locked` inserts only the missing `J` rows),
    /// so two pages changing one key from opposite sides lose the cross term
    /// `ΔP ⊗ ΔM`.
    ///
    /// Pinned by `join_interleavings`'s
    /// `jr1_the_j_lock_orders_two_sides_with_no_shared_cell`.
    JoinNoJLock,
    /// ADR-0019 JR2: a `JOIN` page computes its product from each side's
    /// partials as they were before it took its `J` locks (`staging::join`'s
    /// `write_locked`), so a page of the other side that commits in between
    /// is missing from the product.
    ///
    /// Pinned by `join_interleavings`'s `family1_…` (a page frozen before
    /// its `J` lock).
    JoinOtherSideBeforeJ,
    /// ADR-0019 JR3: a `LEFT JOIN` page computes each key's
    /// unmatched term as if its `J.matches` never crossed zero
    /// (`staging::join`'s product), so a key's first matching row, or its
    /// last one leaving, doesn't move its `P` cells out of or into the
    /// `NULL` joined group.
    ///
    /// Pinned by `join_interleavings`'s `family2_flips_left`.
    JoinDropFlip,
    /// `staging::group_basis`'s "Zero groups": a `JOIN` page takes no lock on
    /// the `T` groups it already has hidden rows for, so the zero-group GC
    /// collects one between the page's lock statement and its write, or two
    /// pages on one `T` group lose a delta.
    ///
    /// Pinned by `join_interleavings`'s
    /// `a_collection_never_takes_a_t_group_from_under_its_page`.
    JoinTSkipLock,
    /// ADR-0021: a 1-1 `JOIN` page inserts its `J` rows but doesn't lock them
    /// (`staging::join_one_to_one`), so another writer of the key runs
    /// between the page's read of `M` and its target write.
    ///
    /// Pinned by `join_star_families`'s
    /// `an_a_page_holds_its_j_row_until_it_commits` and
    /// `f3_an_a_move_races_a_b_update_of_its_new_key`.
    Join1NoJLock,
    /// ADR-0021: a 1-1 `JOIN` page, or a build chunk, doesn't check that the
    /// key an `R` entry holds, read again after the entry lock, is in the key
    /// set it locked, so a row that moved keys is written under a `J` lock it
    /// doesn't hold.
    ///
    /// Pinned by `join_star_families`'s
    /// `a_key_that_moved_under_the_page_rolls_it_back_and_the_retry_locks_both`.
    Join1NoRecheck,
    /// ADR-0002's I2 on a 1-1 `JOIN`'s hidden ledger keeps only its
    /// applied-position check (`staging::one_to_one_ledger::update_entries`):
    /// an Apply the entry's basis already saw is applied again, so an older
    /// change drained after a Re-derive read a newer one puts its value back.
    ///
    /// Pinned by `join_star_families`'s
    /// `r17_a_stale_root_apply_after_a_rederive_is_refused` (`R`) and
    /// `join_star_joined_families`'s
    /// `r17_a_stale_joined_apply_after_a_joined_rederive_is_refused` (`M`).
    Join1LsnOnly,
    /// ADR-0002's I2 on a 1-1 `JOIN`'s hidden ledger keeps only its
    /// visibility check: an Apply older than the entry's applied position
    /// whose transaction the basis didn't see overwrites a newer state.
    ///
    /// Pinned by `join_star_families`'s
    /// `an_older_root_apply_after_a_newer_one_is_refused` (`R`) and
    /// `join_star_joined_families`'s
    /// `an_older_joined_apply_after_a_newer_one_is_refused` (`M`).
    Join1VisOnly,
    /// ADR-0021: a 1-1 `JOIN` page reads its `R` entries without locking
    /// them. The entry lock is the only thing ordering two writers of a row
    /// with a NULL join key, which has no `J` row.
    ///
    /// Pinned by `join_star_families`'s
    /// `n_two_pages_on_a_row_null_keyed_at_the_position_queue_on_its_entry`
    /// and
    /// `n_a_rederive_and_an_apply_of_a_row_null_keyed_at_the_position_queue_on_its_entry`
    /// (`R`), and `join_star_joined_families`'s
    /// `n_a_joined_rederive_and_an_apply_of_a_row_null_keyed_queue_on_its_entry`
    /// (`M`).
    Join1NoEntryLock,
    /// ADR-0021 (#1371 F4/F5): a 1-1 `JOIN` page locks only its changes' new
    /// keys, not the key its `R` or `M` entry holds nor a `b` change's old
    /// key, so a row moving off a key does so under no lock on it.
    ///
    /// Pinned by `join_star_families`'s
    /// `a_row_moving_off_a_key_locks_the_key_it_leaves` (the `a` side) and
    /// `join_star_joined_families`'s
    /// `f4_a_joined_row_moving_off_a_key_locks_the_key_it_leaves` (the `b`
    /// side).
    Join1OldKeyUnlocked,
    /// ADR-0021: a 1-1 `JOIN` Re-derive takes the entry's basis one statement
    /// after its read of the live row instead of in it, so a change committed
    /// between the two is in the basis but not the row, and its Apply is
    /// refused.
    ///
    /// Pinned by `join_star_families`'s
    /// `a_root_change_between_a_rederives_read_and_its_snapshot_is_applied`
    /// (`R`) and `join_star_joined_families`'s
    /// `a_joined_change_between_a_joined_rederives_read_and_its_snapshot_is_applied`
    /// (`M`).
    Join1SnapshotAfterRead,
    /// ADR-0021 (#1375 R19): a 1-1 `JOIN` page, or a build chunk, doesn't
    /// check that the join key its Re-derive read of an `a` row found is in
    /// the key set it locked, so a row that moved onto a key is written under
    /// no `J` lock on it.
    ///
    /// Pinned by `join_star_families`'s
    /// `r19_a_root_rederive_whose_row_moved_onto_a_held_key_retries`, and in a
    /// chunk by `join_one_to_one_build`'s
    /// `c10_a_chunk_whose_rederived_row_moved_onto_a_key_it_did_not_lock_retries`.
    Join1RdNoKey,
    /// ADR-0021 (#1375 R18): [`Plant::Join1RdNoKey`] for a Re-derive of a `b`
    /// row: its `M` entry is written, and its new key fanned out to, under no
    /// `J` lock on that key.
    ///
    /// Pinned by `join_star_joined_families`'s
    /// `r18_a_joined_rederive_whose_row_moved_onto_a_held_key_retries`.
    Join1BrdNoKey,
    /// ADR-0021 (#1371 F14/F15): a 1-1 `JOIN` page inserts no placeholder for
    /// an `R` or `M` entry it doesn't find, so it locks nothing and its change
    /// is lost, and two pages on a new row don't queue on its insert.
    ///
    /// Pinned by `join_star_families`'s
    /// `two_root_pages_on_a_new_row_queue_on_the_placeholder` (`R`) and
    /// `join_star_joined_families`'s
    /// `f15_a_new_joined_rows_insert_and_update_applied_out_of_order` (`M`).
    Join1NoPlaceholder,
    /// ADR-0021: a 1-1 `JOIN` page reads `M` (and `R`, for its fan-out) before
    /// it locks `J`, so it reads around a `b` page holding `J[k]` with its `M`
    /// write uncommitted.
    ///
    /// Pinned by `join_star_families`'s
    /// `f1_an_a_page_on_a_key_reads_m_only_after_the_b_page_on_it_commits`.
    Join1MBeforeJ,
    /// ADR-0021 (#1375 C10): a 1-1 `JOIN` build chunk doesn't check that the
    /// join keys its insert-from-read found are in the key set it locked, so
    /// a row that moved onto a key gets its `R` entry and target row under no
    /// `J` lock on that key.
    ///
    /// Pinned by `join_one_to_one_build`'s
    /// `c10_a_chunk_whose_row_moved_onto_a_key_it_did_not_lock_retries`.
    Join1ChunkNoKey,
    /// ADR-0021 (#1481 H1): a 1-1 `JOIN`'s rebuild sweep skips its orphan
    /// pass, so the target row of an `a` row deleted while the transform was
    /// paused is never removed.
    ///
    /// Pinned by `join_one_to_one_build`'s
    /// `h1_a_resume_removes_the_rows_of_a_rows_deleted_while_paused`.
    Join1NoOrphanPass,
    /// ADR-0021 (#1481 H3): a 1-1 `JOIN`'s orphan pass deletes the target
    /// rows of the orphans it read by statement, without their entry lock and
    /// a re-read of `a`. A row re-inserted and applied between the read and
    /// the delete is lost.
    ///
    /// Pinned by `join_one_to_one_build`'s
    /// `h3_a_row_reinserted_after_the_orphan_read_is_kept`.
    Join1OrphanDelete,
    /// ADR-0021: a 1-1 `JOIN` build's `M` pass walks only the rows `b` has,
    /// not `M`'s live entries whose `b` row is gone, so the chunks join `a`
    /// rows to a `b` row deleted while the definition didn't apply.
    ///
    /// Pinned by `join_one_to_one_build`'s
    /// `the_m_pass_tombstones_the_m_entries_of_b_rows_gone_before_a_rebuild`.
    Join1MPassBOnly,
    /// ADR-0021: a 1-1 `JOIN` build's plan job leaves its sweep's bound at
    /// the build's start instead of moving it past the `M` pass, so an `R`
    /// entry a page re-derived between the two, against the `M` the pass
    /// then replaced, reads as fresh and is not swept.
    ///
    /// Pinned by `join_one_to_one_build`'s
    /// `s1_an_entry_a_page_rederived_before_the_m_pass_is_swept`,
    /// `s2_an_entry_an_earlier_build_wrote_before_the_m_pass_is_swept` and
    /// `s3_a_fresh_build_sweeps_an_entry_its_chunks_did_not_visit`.
    Join1SweepStartBound,
    /// ADR-0021 (#1375 T8): a 1-1 `JOIN`'s `TRUNCATE` empties the side's
    /// ledger (`R` or `M`) but doesn't raise its truncate floor, so a change
    /// of that side from before the truncate applies over it.
    ///
    /// Pinned by `join_star_truncate`'s
    /// `pp_t8_a_stale_page_after_the_truncate_is_refused`, at the two-table
    /// shape and on a star.
    Join1TruncateNoFloor,
    /// ADR-0021 (#1375 T1 to T7): a 1-1 `JOIN`'s truncate page takes the
    /// pair's lock row `FOR SHARE`, as every other page does, instead of
    /// `FOR UPDATE`, so a page of the pair runs beside the truncate's.
    ///
    /// Pinned by `join_star_truncate`'s
    /// `pp_t1_to_t7_a_truncate_races_a_page_of_either_table`, at the two-table
    /// shape and on a star. It fails only on a `TRUNCATE a`: the rebuild's
    /// start orders a joined table's truncate page anyway.
    Join1TruncateShareLock,
    /// ADR-0021: a `TRUNCATE a` of a 1-1 `JOIN` raises `R`'s floor but leaves
    /// its entries, so a later change of `b` fans out to them and writes the
    /// rows of `a` rows that are gone.
    ///
    /// Pinned by `join_star_truncate`'s
    /// `px4_a_truncate_of_a_empties_r_and_the_target_and_later_changes_apply`,
    /// at the two-table shape and on a star.
    Join1TruncateKeepsR,
    /// ADR-0021: a `TRUNCATE b` of a 1-1 `JOIN`, at any position, raises that
    /// position's `M` floor but leaves its entries, so an `a` change before
    /// the rebuild reaches its key joins the `b` row that is gone.
    ///
    /// Pinned by `join_star_truncate`'s
    /// `px5_a_truncate_of_a_joined_table_empties_its_m_before_the_rebuild_runs`,
    /// at the two-table shape and on a star, and
    /// `xt1_a_page_truncating_both_joined_tables_empties_both_ms_and_starts_one_rebuild`.
    Join1TruncateKeepsM,
    /// ADR-0021: a `TRUNCATE b` of a 1-1 `JOIN` starts no rebuild of the
    /// target, so the rows of `a` keep the `b` side they held.
    ///
    /// Pinned by `join_star_truncate`'s
    /// `px6_a_truncate_of_a_joined_table_rebuilds_the_target`, at the
    /// two-table shape and on a star, and
    /// `xt1_a_page_truncating_both_joined_tables_empties_both_ms_and_starts_one_rebuild`.
    Join1TruncateNoRebuild,
    /// ADR-0021: a `TRUNCATE b` page of a 1-1 `JOIN` takes its definition's
    /// row after the pair's lock row, not before it, and deadlocks with a
    /// rebuild's start, which takes them in the other order.
    ///
    /// Pinned by `join_star_truncate`'s
    /// `px7_a_truncate_of_a_joined_table_and_a_rebuild_start_take_the_definition_row_first`,
    /// at the two-table shape and on a star, and
    /// `xt1_a_page_truncating_both_joined_tables_takes_the_definition_row_first`.
    Join1TruncateDefAfterLock,
    /// ADR-0021: a 1-1 `JOIN`'s fan-out writes the target rows of the `a`
    /// rows the definition holds in quarantine, so a `b` change rewrites a
    /// row the release has yet to re-derive.
    ///
    /// Gated by the held-key tier (`held_key_planted_bugs_are_caught`) and
    /// pinned by `join_one_to_one_quarantine`'s
    /// `a_fan_out_leaves_a_held_row_as_it_was`.
    Join1FanOutHeldRow,
    /// ADR-0021: a release of a held row of a 1-1 `JOIN`'s `a` leaves its
    /// Re-derive to the `Recompute` it stages, so a `b` change on its key
    /// that drains first fans out over the stale `R` entry and holds the row
    /// again.
    ///
    /// Pinned by `join_one_to_one_quarantine`'s
    /// `a_release_before_a_pending_fan_out_of_its_key_stays_released`.
    Join1ReleaseNoRederive,
    /// #1991 rule 18: a `LEFT`-only 1-1 `JOIN` with a `WHERE` skips its
    /// fan-out's delete (`staging::join_one_to_one::Entries::may_delete`), so
    /// a `b` change that makes rows stop qualifying leaves them in the
    /// target. Fires only on a `LEFT`-only definition with a `WHERE`, at a
    /// fan-out.
    ///
    /// Pinned by `join_star_where`'s
    /// `a_left_only_fan_out_deletes_the_rows_that_stop_qualifying` and
    /// `a_b_change_of_no_key_races_an_a_change_of_its_row`.
    Join1WhereFanOutNoDelete,
    /// ADR-0021: a 1-1 `JOIN` with a `WHERE` deletes by the presence test
    /// alone, not by the membership the upsert reads
    /// (`staging::join_one_to_one::write_target`), so a row that stops
    /// qualifying stays. Fires only on a definition with a `WHERE`.
    ///
    /// Pinned by `join_star_where`'s
    /// `an_a_change_of_no_key_races_a_b_change_of_its_row` and
    /// `a_left_only_fan_out_deletes_the_rows_that_stop_qualifying`.
    Join1WhereDeletePresenceOnly,
    /// #1991 rule 3: a 1-1 `JOIN`'s membership reads `(<p>) is not false`
    /// (`staging::join_one_to_one`'s shape), so a row whose `WHERE` is `NULL`
    /// gets a target row. Fires only on a definition with a `WHERE`.
    ///
    /// Pinned by `join_star_where`'s
    /// `a_guarded_field_and_predicate_only_columns` and
    /// `a_truncate_of_b_rebuilds_membership`.
    Join1WhereNullAsTrue,
    /// #1991 rule 12: a 1-1 `JOIN`'s build chunk writes its target rows with
    /// no `WHERE` (`staging::join_one_to_one::build`'s chunk). Fires only on
    /// a definition with a `WHERE`.
    ///
    /// Pinned by `join_star_where`'s `a_truncate_of_b_rebuilds_membership`
    /// and `a_resume_rebuilds_the_rows_whose_membership_changed_while_paused`.
    Join1WhereBuildUnfiltered,
    /// #1464 U1: a 1-1 `JOIN` page's `J` statements, the insert of its keys
    /// and their lock (`staging::join_one_to_one::j_statements`), run
    /// unsorted, so two pages that share keys take their `J` rows in
    /// different orders and deadlock.
    ///
    /// Pinned by `staging::join_one_to_one`'s unit test
    /// `u1_the_j_statements_are_one_insert_and_one_lock_sorted_by_position_and_key`.
    StarJUnsorted,
    /// A root writer of a star 1-1 `JOIN` (an `a` page, Re-derive or build
    /// chunk's page) leaves its keys at the last position out of `J` (but
    /// those a joined change of the page holds too), so a writer of that
    /// position's joined table on the key runs beside it and one of them
    /// recomputes the row from a stale `M`. Fires only on a star.
    ///
    /// Pinned by `join_star_root`'s
    /// `ps1a_a_root_moving_both_keys_races_a_change_of_its_new_key_at_the_last_position`,
    /// `ps2_…`, `ps5_…` and `cx_f2e_…`, and `join_star_truncate`'s
    /// `ps3_a_root_insert_races_a_change_of_its_key_after_a_truncate_at_the_other_position`
    /// and `cx_f5d_…` (as written).
    StarRootSkipJLast,
    /// [`Plant::StarRootSkipJLast`] at the first position. Fires only on a
    /// star.
    ///
    /// Pinned by `join_star_root`'s
    /// `ps1b_a_root_moving_both_keys_races_a_change_of_its_new_key_at_the_first_position`,
    /// and `join_star_truncate`'s
    /// `cx_f5d_a_root_insert_races_a_change_of_its_key_while_the_truncates_rebuild_is_pending`
    /// (swapped).
    StarRootSkipJFirst,
    /// [`Plant::StarRootSkipJLast`] at a middle position, of a star of three
    /// or more joined tables. Fires only there.
    ///
    /// Pinned by `join_star_root`'s
    /// `a_root_moving_every_key_races_a_change_of_its_new_key_at_the_middle_position`
    /// and `join_star_n4`'s `f14a_a_root_moving_every_key_races_a_change_of_its_new_key_at_each_position`
    /// and `a_root_rederive_whose_key_moved_at_the_middle_position_retries`.
    StarRootSkipJMiddle,
    /// A root writer of a star 1-1 `JOIN` leaves the last position out of its
    /// late-key retry: an `R` entry's held key, or a Re-derive's live key,
    /// there that isn't in the page's `J` set doesn't roll the page back.
    /// Fires only on a star, when that key is the only one that moved.
    ///
    /// Pinned by `join_star_root`'s
    /// `ps4a_a_root_rederive_whose_key_moved_at_the_last_position_retries`.
    StarLateSkipLast,
    /// [`Plant::StarLateSkipLast`] at the first position.
    ///
    /// Pinned by `join_star_root`'s
    /// `ps4b_a_root_rederive_whose_key_moved_at_the_first_position_retries`.
    StarLateSkipFirst,
    /// #1459 Decision item 1: a joined-table writer of a star 1-1 `JOIN`
    /// locks its own `J` but not the `R` entries of the rows it fans out to
    /// (the R-entry rule), so a writer at another position on one of those
    /// rows recomputes it from a stale entry. Fires only on a star, when the
    /// page fans out.
    ///
    /// Pinned by `join_star_joined`'s `cx_f1a_…` to `cx_f1f_…` and
    /// `cx_f6e_…`, and by `join_star_crossing`'s
    /// `crossing_mixed_pages_write_per_position_target_batches_without_deadlock`
    /// (a deadlock); at n = 4, by `join_star_n4`'s
    /// `f14a_joined_writers_on_the_new_key_at_two_positions_queue_on_the_rows_they_share`,
    /// `f15a_…` and `f13a_…`.
    StarOwnJOnly,
    /// #1459 Decision item 1: a star's joined-table writer locks its fan-out
    /// rows' `R` entries only after it has read `M` and written the target.
    /// Fires only on a star, when the page fans out.
    ///
    /// Pinned by `join_star_joined`'s `cx_f1a_…`, `cx_f1b_…` and `cx_f1e_…`.
    StarRAfterM,
    /// The R-entry rule skipped for the fan-out rows of a star's last
    /// position; the others keep it. Fires only on a star, when the page fans
    /// out at the last position.
    ///
    /// Pinned by `join_star_joined`'s `cx_f1a_…` and `cx_f1c_…`.
    StarLastNoR,
    /// #1459 Decision item 1: a star page locks its `R` entries in one
    /// statement per position (the root's with the first), or at three or
    /// more joined positions in two (positions 1 and 2, then the rest), not
    /// one, so two pages fanning out at crossing positions deadlock (retried,
    /// never a wrong row). Fires only on a star, when the page would take
    /// more than one statement.
    ///
    /// Pinned by `join_star_crossing`'s `cx_f3b_…` (`deadlocks_logged()` is
    /// empty), and at n = 4, where it splits positions 1 and 2 from 3, by
    /// `join_star_n4`'s `f13a_a_cycle_of_mixed_pages_across_three_positions_queues_without_deadlock`.
    StarRSplit,
    /// #1459's F11: a star's joined-table entry's held key, or a joined
    /// Re-derive's live key, is re-checked against the page's whole `J` set,
    /// not its fan-out keys at that position, so a key the page holds only
    /// for a root item passes. Fires only on a star, when the key is in `J`
    /// but not among the fan-out keys.
    ///
    /// Pinned by `join_star_joined`'s `cx_f11a_…` and `ps7_…`.
    StarRecheckJ,
    /// [`Plant::StarRecheckJ`] at a star's last position only.
    ///
    /// Pinned by `join_star_joined`'s `cx_f11a_…` and `ps7_…`, in their
    /// swapped orientation (the late key at the last position), and by
    /// `join_star_n4`'s `f15a_a_late_m_key_at_the_last_position_…` and
    /// `a_joined_entry_whose_key_moved_onto_a_root_key_retries_at_each_position`.
    StarRecheckSkipLast,
    /// #1459 Decision item 1: a star's fan-out chunk recomputes its batch
    /// without re-taking the batch's `R` entries, holding `J` for its own key
    /// only, so it writes a row from an `M` entry a writer at another
    /// position has since changed. Fires only on a star, when the chunk has
    /// a batch.
    ///
    /// Pinned by `join_star_fan_out`'s `cx_f10a_…` (a lost update) and
    /// `cx_f10c_…` (a chunk at the other position doesn't queue).
    StarChunkNoR,
    /// #1464's XT2: a star's `TRUNCATE` deletes the pending fan-out markers
    /// of the positions it truncates only, not those of every position.
    /// Fires only on a star.
    ///
    /// Pinned by `join_star_fan_out`'s `xt2_…` pins.
    StarTruncateKeepsOtherMarkers,
    /// A build chunk of a star 1-1 `JOIN` leaves its range's keys at the last
    /// position out of `J`, and its insert-from-read's late-key check skips
    /// that position, so a row that moved there after the chunk's unlocked
    /// read gets its `R` entry and target row under no `J` lock on its new
    /// key. Fires only on a star, when the chunk holds a key there or its
    /// insert finds a key there outside its set.
    ///
    /// Pinned by `join_star_build`'s
    /// `ps6a_a_chunk_whose_row_moved_onto_a_key_it_did_not_lock_at_the_last_position_retries`.
    StarChunkSkipJLast,
    /// [`Plant::StarChunkSkipJLast`] at the first position. Fires only on a
    /// star.
    ///
    /// Pinned by `join_star_build`'s
    /// `ps6b_a_chunk_whose_row_moved_onto_a_key_it_did_not_lock_at_the_first_position_retries`.
    StarChunkSkipJFirst,
    /// ADR-0002 "Multi-hop": a drain page reads the target-mutation seam's
    /// write token when it begins (`staging::target_mutations`), before its
    /// row locks, rather than after its last write, so it can stage a newer
    /// image under an older token and a reader of the target keeps the older
    /// state.
    ///
    /// Pinned by `join_one_to_one_over_targets`'s
    /// `s2_seam_rows_of_one_key_order_by_their_writers_commits`.
    SeamTokenEarly,
    /// ADR-0002 "Multi-hop": the target-mutation seam stages each changed key
    /// of a target on the image feed as a `Recompute` with neither image,
    /// rather than a CDC-shaped row with its old and new images, so a row
    /// that moves keys or groups in the target leaves its old cell as it was.
    /// Only an aggregate `JOIN` or a group-basis reader goes wrong: a 1-1
    /// `JOIN` takes such a row as a Re-derive request.
    ///
    /// Pinned by `join_over_targets`'s `writes_to_both_upstreams_reach_the_join`
    /// and `group_basis_chained`'s
    /// `an_upstream_row_that_moves_group_leaves_its_old_group`.
    SeamImagelessRow,
    /// #1117 Rx5: a group-basis aggregate's extremes probe
    /// (`staging::group_basis`'s probe statement) writes the extremes and
    /// their stamp but not their basis `__xbasis`, so a change the probe
    /// already read applies to the extremes again when its page drains.
    ///
    /// Pinned by `group_basis_min_max`'s
    /// `f2_every_sequence_drained_out_of_order` and
    /// `f5_an_all_null_group_gains_and_loses_a_value_in_reverse`.
    GbxProbeNoXbasis,
    /// #1117 rule 1: the extremes share the partials' basis. The probe stamps
    /// `__basis`/`__stamp` instead of `__xbasis`/`__xstamp`, and the apply
    /// filters the extremes by `__basis`, so a change the probe saw but whose
    /// page hasn't drained is refused for the partials too.
    ///
    /// Pinned by `group_basis_min_max`'s
    /// `f4_an_insert_below_the_next_value_racing_the_probe` and
    /// `f2_every_sequence_drained_out_of_order`.
    GbxSharedBasis,
    /// #1117 Rx5: a page probes its groups' extremes before its lock
    /// statement, and not after its apply, so a page of the same group that
    /// commits in between is overwritten by the probe's older read.
    ///
    /// Pinned by `group_basis_min_max`'s
    /// `f4p_the_next_value_deleted_and_drained_before_the_lock`.
    GbxProbeBeforeLock,
    /// #1117 Rx4: a retraction never probes a group whose extreme is `NULL`,
    /// so a deletion that drains before its insertion, onto a group whose
    /// arguments were all `NULL`, leaves the insertion's value as the
    /// extreme.
    ///
    /// Pinned by `group_basis_min_max`'s
    /// `f5_an_all_null_group_gains_and_loses_a_value_in_reverse`.
    GbxNullExtremeNoProbe,
    /// The extremes probe matches a `NULL` group key by `=`, so it finds no
    /// row of a group with a `NULL` key part and reads its extremes as
    /// `NULL`.
    ///
    /// Pinned by `group_basis_min_max`'s
    /// `f5_the_null_group_probes_its_own_rows` and
    /// `f5_every_pattern_of_null_group_columns_probes_its_own_rows`.
    GbxNullKeyByEquality,
    /// #1117 Rx7: the zero-group GC (`staging::retire`'s
    /// `collect_zero_groups`) ignores the extremes' stamp `__xstamp`, so it
    /// collects a zero group whose probe saw an insertion not yet drained,
    /// and the extremes lose what the probe read.
    ///
    /// Pinned by `group_basis_min_max`'s
    /// `f6_a_zero_group_a_probe_stamped_stays_until_the_prefix_passes_it`.
    GbxGcIgnoresXstamp,
    /// #1117 Rx6: an absolute write of a group-basis aggregate (a recompute,
    /// a release, a partition correction, a build or a rebuild) writes the
    /// partials and their basis but leaves each extreme, and its basis and
    /// stamp, as they were.
    ///
    /// Pinned by `partition_group_basis`'s
    /// `min_and_max_through_a_leaf_truncate_are_recomputed` and
    /// `group_basis_min_max`'s `a_build_writes_the_extremes_and_their_basis`.
    GbxAbsoluteWriteKeepsExtremes,
    /// ADR-0013: `self_check` reads the source's extremes under the partials'
    /// basis `__basis` instead of their own `__xbasis`
    /// (`staging::self_check_groups`'s side 7), so a probe that saw a change
    /// the drain hasn't applied yet reads as a divergence.
    ///
    /// Pinned by `group_basis_min_max`'s
    /// `self_check_reads_the_extremes_under_their_own_basis` and
    /// `self_check_agrees_at_every_step_of_f2`.
    ScExtremesUnderBasis,
    /// ADR-0013: `self_check` never compares a hidden extreme with the
    /// source's (side 7's values are not checked), so a wrong extreme goes
    /// unreported.
    ///
    /// Gated by the generative tampering tier
    /// (`extremes_tamper_planted_bugs_are_caught`), and pinned by
    /// `group_basis_min_max`'s
    /// `self_check_compares_each_extreme_with_the_sources`.
    ScExtremesUncompared,
    /// ADR-0013: `self_check` compares only the groups the source's partials
    /// or the hidden table list, not those only side 7 (the source's
    /// extremes) has, so a hidden row lost from a group whose partials are
    /// zero goes unreported.
    ///
    /// Pinned by `group_basis_min_max`'s
    /// `self_check_compares_the_groups_only_the_extremes_have`.
    ScExtremeGroupsUncompared,
    /// A column pause or resume of a star 1-1 `JOIN`
    /// (`staging::quarantine::pause_fence`), and a `RESUME` of the whole star
    /// (`staging::quarantine::lock_frozen`), bump the version fences of the
    /// `FROM` table and the first joined table only, so a page of a later
    /// position's table commits a write after the pause or resume returns.
    /// Fires only on a star.
    ///
    /// Pinned by `join_star_quarantine`'s
    /// `a_column_pause_waits_for_a_page_of_the_middle_joined_table` and
    /// `a_resume_waits_for_a_page_of_the_middle_joined_table`.
    StarFenceFirstOnly,
    /// A star page's held rows park with the origin of its first position's
    /// changes only (`staging::join_one_to_one`'s `held_origin`), so a row a
    /// later position's fan-out holds parks with an unknown origin and holds
    /// back no watermark token. Fires only on a star, for a change of a later
    /// position.
    ///
    /// Pinned by `join_star_quarantine`'s
    /// `a_row_a_middle_fan_out_holds_is_parked_with_the_changes_origin`.
    StarHeldOriginFirstOnly,
    /// A star page judges whether its fan-out may hold a row
    /// (`staging::join_one_to_one::definition_locks`) from its first
    /// position's records only, so a page fanning out at a later position
    /// takes the definition's row after its lock row and deadlocks with a
    /// rebuild's start. Fires only on a star page with records past the first
    /// position.
    ///
    /// Pinned by `join_star_quarantine`'s
    /// `a_middle_fan_out_that_holds_a_row_and_a_rebuild_start_never_deadlock`.
    StarDefLockFirstOnly,
    /// The target-mutation seam (`staging::target_mutations`) counts a
    /// definition as a reader of a target only when it reads it as its source
    /// or its first joined table, so the seam stages nothing for a star
    /// joining the target at a later position. Fires only when that changes
    /// whether the target has readers.
    ///
    /// Pinned by `join_star_quarantine`'s
    /// `a_star_with_a_one_to_one_target_at_the_middle_position_converges`.
    StarReadsFirstOnly,
    /// `Trellis::sample_quarantined` of a whole definition leaves out the
    /// first key it holds, while `held_keys.count` still counts it.
    ///
    /// Gated by the held-key tier (`generative`'s `held_keys.rs`,
    /// `held_key_planted_bugs_are_caught`) and pinned by its
    /// `erroring_inserts_and_updates_follow_the_held_key_model`.
    HeldKeyUnlisted,
    /// A delete of a key a definition holds in quarantine applies to that
    /// definition (`staging::apply::key_exclusions`) instead of being parked,
    /// so its target row goes before the key is released.
    ///
    /// Gated by the held-key tier (`held_key_planted_bugs_are_caught`) and
    /// pinned by its `erroring_inserts_and_updates_follow_the_held_key_model`.
    HeldKeyDeleteApplies,
    /// When a page fails and one definition's share of it fails alone
    /// (`staging::quarantine::pause_definitions_failing_alone`), every
    /// definition reading the page's tables is paused (T0247), not just the
    /// one that fails. Fires only when such a page has a reader whose share
    /// applies.
    ///
    /// Gated by the held-key tier's isolation draw
    /// (`held_key_planted_bugs_are_caught`) and pinned by its
    /// `a_sum_overflowing_in_one_page_pauses_only_its_definition`.
    IsolationPausesEveryReader,
    /// ADR-0002: a plain aggregate's page stages an update's old image
    /// whatever its `WHERE` gives (`staging::group_basis`'s stage statement),
    /// so a row that was no member retracts a contribution it never made.
    /// Fires only on a definition with a `WHERE`.
    ///
    /// Pinned by `group_basis_where`'s
    /// `membership_flips_in_two_pages_in_both_orders` and
    /// `every_transition_matches_the_filtered_query`.
    GbWhereOldImage,
    /// #1991 rule 3: a plain aggregate's membership reads `(<p>) is not
    /// false` (`staging::group_basis::route`), so a row whose `WHERE` is
    /// `NULL` counts. Fires only on a definition with a `WHERE`.
    ///
    /// Pinned by `group_basis_where`'s
    /// `every_transition_matches_the_filtered_query`.
    GbWhereNullAsTrue,
    /// #1991 rule 12: a plain aggregate's build reads the source with no
    /// `WHERE` (`staging::group_basis`'s write-once statement). Fires only on
    /// a definition with a `WHERE`.
    ///
    /// Pinned by `group_basis_where`'s `build_and_apply_agree` and
    /// `every_transition_matches_the_filtered_query`.
    GbWhereBuildUnfiltered,
    /// #1991 rule 17: a plain aggregate names the groups it recomputes only
    /// from images its `WHERE` passes (`staging::group_basis`'s naming
    /// statement), so an image holding only the group columns (a parked
    /// change's, a partition correction's) names nothing. Fires only on a
    /// definition with a `WHERE`.
    ///
    /// Pinned by `group_basis_where`'s
    /// `a_release_names_groups_from_group_only_images` and
    /// `a_crossing_update_around_a_group_recompute`.
    GbWhereFilteredNaming,
    /// ADR-0002: a plain 1-1 page writes every Apply's image whatever its
    /// `WHERE` gives (`staging::apply`'s `failing_apply_keys`), so a change
    /// that leaves a row failing keeps a target row. Fires only on a
    /// definition with a `WHERE`.
    ///
    /// Pinned by `one_to_one_where`'s
    /// `every_transition_matches_the_filtered_query`.
    O2oWhereApplyUnfiltered,
    /// #1991 rule 3: a plain 1-1's membership reads `(<p>) is not false`
    /// (`staging::one_to_one_render`), so a row whose `WHERE` is `NULL` gets
    /// a target row. Fires only on a definition with a `WHERE`.
    ///
    /// Pinned by `one_to_one_where`'s
    /// `every_transition_matches_the_filtered_query`.
    O2oWhereNullAsTrue,
    /// #1991 rule 12: a plain 1-1's build writes every source row, its
    /// `WHERE` ignored (`staging::build::one_to_one`'s plan). Fires only on a
    /// definition with a `WHERE`.
    ///
    /// Pinned by `one_to_one_where`'s `request_backfill_repairs_membership`.
    O2oWhereBuildUnfiltered,
    /// #1991 rule 16: a change that leaves a plain 1-1 row failing deletes
    /// its target row but records a live entry, not a tombstone
    /// (`staging::apply`), so the ledger outgrows the target. Fires only on a
    /// page with such a change.
    ///
    /// Pinned by `one_to_one_where`'s
    /// `a_failing_apply_with_no_entry_leaves_a_tombstone`.
    O2oWhereNoTombstone,
    /// ADR-0019: a join aggregate's `WHERE` filters the `FROM` side's rows
    /// (`P`) but not the joined side's (`M`) (`staging::join`'s side plans).
    /// Fires only on a definition with a conjunct over the joined table.
    ///
    /// Pinned by `join_where`'s
    /// `each_side_filters_its_own_rows_through_build_and_every_crossing` and
    /// `truncate_and_resume_keep_the_filter`.
    JoinWhereMUnfiltered,
    /// #1991 rule 11: a plain 1-1 page reads a column its image lacks (staged
    /// before a capture widen) as `NULL` rather than failing the page
    /// (`staging::one_to_one_render`'s `row_sql`), so a member row whose
    /// `WHERE` reads it drops silently. Fires only on a definition with a
    /// `WHERE`.
    ///
    /// Pinned by `one_to_one_where`'s
    /// `an_image_without_the_predicate_column_fails_the_page`.
    O2oWhereColumnNotImaged,
    /// #1991 rule 11: a plain aggregate's page reads a predicate column its
    /// image lacks as `NULL` rather than failing the page
    /// (`staging::group_basis`'s `contributes`). Fires only on a definition
    /// with a `WHERE`.
    ///
    /// Pinned by `group_basis_where`'s
    /// `an_image_without_the_predicate_column_fails_the_page`.
    GbWhereColumnNotImaged,
    /// The capture functions read the active ring slot from `segment_pointer`
    /// (`capture::sql`'s `function_body`), not from the `ring_slot_mirror`
    /// sequence. At `REPEATABLE READ` or `SERIALIZABLE` the table answers
    /// from the transaction's snapshot, so a transaction that read before a
    /// seal and writes after it stages its rows in a slot already sealed,
    /// where no batch claims them.
    ///
    /// Pinned by `capture_install`'s
    /// `a_repeatable_read_writer_is_captured_into_a_batch_that_claims_it`.
    CaptureSlotFromSnapshot,
    /// A capture re-reads only when its table's begin trigger is missing,
    /// never because another capture of the table staged rows inside the
    /// statement's span (`capture::sql`'s `function_body`), so a nested
    /// statement's rewrite of a row (an application `AFTER ROW` trigger) is
    /// staged before the outer statement's older transition image.
    ///
    /// Pinned by `capture_reread`'s
    /// `a_nested_write_in_a_subtransaction_is_the_live_row`.
    CaptureSkipNestedReread,
    /// A field build releases a field an `ALTER TRANSFORM … ADD` or `ALTER`
    /// holds out of Apply without waiting for the capture widen to land or
    /// for its gate to clear (`staging::build`'s `capture_release`), so a row
    /// staged without the column reaches the field and its key is
    /// quarantined. Fires on every release check of a field that awaits its
    /// capture.
    ///
    /// Pinned by `capture_join`'s
    /// `a_widened_field_waits_for_the_rows_staged_before_the_widen` and
    /// `an_alter_adding_a_field_on_a_new_source_column_waits_for_the_widen`.
    FieldReleaseBeforeWiden,
    /// A batch's fenced read (`staging::seal`'s `window_over_fence`) takes
    /// its fences with each transaction id cut to its low 32 bits, while the
    /// ring's `row_txid`s stay full `xid8`s, so past the first 32-bit epoch a
    /// fence sees none of the rows it fenced.
    ///
    /// Pinned by `staging`'s `sealing::a_batch_fenced_past_the_epoch_boundary_reads_its_rows`.
    /// No sweep tier gates it: only the `db_admin` property's xid-aging
    /// action crosses the boundary (`generative::plant_sweep`'s
    /// `PlantPath::DbAdmin`).
    FenceXid32,
    /// Capture renders a nullable `KEY (...)` column's part of the ring key
    /// as its bare text (`capture::sql`'s `key_expr`), so a `NULL` part reads
    /// as `''` and the row's changes stage under the `''` row's key. Fires
    /// only on a source read through a `KEY (...)` with a nullable column.
    ///
    /// Pinned by `source_keys`'s `nullable_key_capture` tests (e.g.
    /// `a_null_key_is_a_row_of_its_own_through_every_write`), and gated by
    /// the concurrent tier's `source_key` sweep.
    NullKeyAsEmpty,
    /// The heartbeat daemon (`staging::liveness`'s `run_daemon`) paces its
    /// ticks on the engine's clock instead of its real-time ticker, so a
    /// clock stepped back stops refreshes until it catches up, and the
    /// stale-claim sweep reclaims a live worker's claim. Fires on each
    /// skipped tick with a claim registered.
    ///
    /// Pinned by `generative`'s `db_admin.rs`
    /// `a_live_claim_outlives_an_engine_clock_step_back`. Only the `db_admin`
    /// property steps the engine clock (`PlantPath::DbAdmin`).
    HeartbeatOnEngineClock,
    /// The capture audit (`capture::triggers`'s `findings`) doesn't read a
    /// trigger's state: a trigger that is disabled, or whose row changed
    /// under its recorded oid, is no finding, so writes made while it was off
    /// never reach the ring and no definition pauses.
    ///
    /// Pinned by `generative`'s `source_ddl` tests
    /// `capture_disabled_across_a_pass_pauses_its_readers` and
    /// `capture_disabled_and_restored_inside_one_interval_pauses_its_readers`.
    /// No sweep tier gates it: only the source-DDL property draws a disabled
    /// trigger (`generative::plant_sweep`'s `PlantPath::SourceDdl`).
    CaptureSkipTriggerState,
}

impl Plant {
    /// Every plant, in the order the concurrent tier's sweep runs them.
    pub const ALL: &'static [Plant] = &[
        Plant::StaleOneToOneWrite,
        Plant::EarlyTombstoneGc,
        Plant::ChunkWithoutEntryLock,
        Plant::GbSkipGroupLock,
        Plant::GbLsnNotVisibility,
        Plant::GbFoldSidesPerKey,
        Plant::GbEarlyZeroGc,
        Plant::GbBuildSnapshotBeforeLocks,
        Plant::GbGcIgnoresBuild,
        Plant::GbBuildNoHiddenBranch,
        Plant::GbBuildNoTargetBranch,
        Plant::GbBuildNoRingBranch,
        Plant::GbBuildNullKeyByEquality,
        Plant::GbBuildStragglerUnlocked,
        Plant::GbBuildLeafUnrouted,
        Plant::JoinNoJLock,
        Plant::JoinOtherSideBeforeJ,
        Plant::JoinDropFlip,
        Plant::JoinTSkipLock,
        Plant::Join1NoJLock,
        Plant::Join1NoRecheck,
        Plant::Join1LsnOnly,
        Plant::Join1VisOnly,
        Plant::Join1NoEntryLock,
        Plant::Join1OldKeyUnlocked,
        Plant::Join1SnapshotAfterRead,
        Plant::Join1RdNoKey,
        Plant::Join1BrdNoKey,
        Plant::Join1NoPlaceholder,
        Plant::Join1MBeforeJ,
        Plant::Join1ChunkNoKey,
        Plant::Join1NoOrphanPass,
        Plant::Join1OrphanDelete,
        Plant::Join1MPassBOnly,
        Plant::Join1SweepStartBound,
        Plant::Join1TruncateNoFloor,
        Plant::Join1TruncateShareLock,
        Plant::Join1TruncateKeepsR,
        Plant::Join1TruncateKeepsM,
        Plant::Join1TruncateNoRebuild,
        Plant::Join1TruncateDefAfterLock,
        Plant::Join1FanOutHeldRow,
        Plant::Join1ReleaseNoRederive,
        Plant::Join1WhereFanOutNoDelete,
        Plant::Join1WhereDeletePresenceOnly,
        Plant::Join1WhereNullAsTrue,
        Plant::Join1WhereBuildUnfiltered,
        Plant::StarJUnsorted,
        Plant::StarRootSkipJLast,
        Plant::StarRootSkipJFirst,
        Plant::StarRootSkipJMiddle,
        Plant::StarLateSkipLast,
        Plant::StarLateSkipFirst,
        Plant::StarOwnJOnly,
        Plant::StarRAfterM,
        Plant::StarLastNoR,
        Plant::StarRSplit,
        Plant::StarRecheckJ,
        Plant::StarRecheckSkipLast,
        Plant::StarChunkNoR,
        Plant::StarTruncateKeepsOtherMarkers,
        Plant::StarChunkSkipJLast,
        Plant::StarChunkSkipJFirst,
        Plant::SeamTokenEarly,
        Plant::SeamImagelessRow,
        Plant::GbxProbeNoXbasis,
        Plant::GbxSharedBasis,
        Plant::GbxProbeBeforeLock,
        Plant::GbxNullExtremeNoProbe,
        Plant::GbxNullKeyByEquality,
        Plant::GbxGcIgnoresXstamp,
        Plant::GbxAbsoluteWriteKeepsExtremes,
        Plant::ScExtremesUnderBasis,
        Plant::ScExtremesUncompared,
        Plant::ScExtremeGroupsUncompared,
        Plant::StarFenceFirstOnly,
        Plant::StarHeldOriginFirstOnly,
        Plant::StarDefLockFirstOnly,
        Plant::StarReadsFirstOnly,
        Plant::HeldKeyUnlisted,
        Plant::HeldKeyDeleteApplies,
        Plant::IsolationPausesEveryReader,
        Plant::GbWhereOldImage,
        Plant::GbWhereNullAsTrue,
        Plant::GbWhereBuildUnfiltered,
        Plant::GbWhereFilteredNaming,
        Plant::O2oWhereApplyUnfiltered,
        Plant::O2oWhereNullAsTrue,
        Plant::O2oWhereBuildUnfiltered,
        Plant::O2oWhereNoTombstone,
        Plant::JoinWhereMUnfiltered,
        Plant::O2oWhereColumnNotImaged,
        Plant::GbWhereColumnNotImaged,
        Plant::CaptureSlotFromSnapshot,
        Plant::CaptureSkipNestedReread,
        Plant::FieldReleaseBeforeWiden,
        Plant::FenceXid32,
        Plant::NullKeyAsEmpty,
        Plant::HeartbeatOnEngineClock,
        Plant::CaptureSkipTriggerState,
    ];

    /// The name [`PLANT_ENV`] takes.
    pub fn name(self) -> &'static str {
        match self {
            Plant::StaleOneToOneWrite => "stale_one_to_one_write",
            Plant::EarlyTombstoneGc => "early_tombstone_gc",
            Plant::ChunkWithoutEntryLock => "chunk_without_entry_lock",
            Plant::GbSkipGroupLock => "gb_skip_group_lock",
            Plant::GbLsnNotVisibility => "gb_lsn_not_visibility",
            Plant::GbFoldSidesPerKey => "gb_fold_sides_per_key",
            Plant::GbEarlyZeroGc => "gb_early_zero_gc",
            Plant::GbBuildSnapshotBeforeLocks => "gb_build_snapshot_before_locks",
            Plant::GbGcIgnoresBuild => "gb_gc_ignores_build",
            Plant::GbBuildNoHiddenBranch => "gb_build_no_hidden_branch",
            Plant::GbBuildNoTargetBranch => "gb_build_no_target_branch",
            Plant::GbBuildNoRingBranch => "gb_build_no_ring_branch",
            Plant::GbBuildNullKeyByEquality => "gb_build_null_key_by_equality",
            Plant::GbBuildStragglerUnlocked => "gb_build_straggler_unlocked",
            Plant::GbBuildLeafUnrouted => "gb_build_leaf_unrouted",
            Plant::JoinNoJLock => "join_no_j_lock",
            Plant::JoinOtherSideBeforeJ => "join_other_side_before_j",
            Plant::JoinDropFlip => "join_drop_flip",
            Plant::JoinTSkipLock => "join_t_skip_lock",
            Plant::Join1NoJLock => "join1_no_j_lock",
            Plant::Join1NoRecheck => "join1_no_recheck",
            Plant::Join1LsnOnly => "join1_lsn_only",
            Plant::Join1VisOnly => "join1_vis_only",
            Plant::Join1NoEntryLock => "join1_no_entry_lock",
            Plant::Join1OldKeyUnlocked => "join1_old_key_unlocked",
            Plant::Join1SnapshotAfterRead => "join1_snapshot_after_read",
            Plant::Join1RdNoKey => "join1_rd_no_key",
            Plant::Join1BrdNoKey => "join1_brd_no_key",
            Plant::Join1NoPlaceholder => "join1_no_placeholder",
            Plant::Join1MBeforeJ => "join1_m_before_j",
            Plant::Join1ChunkNoKey => "join1_chunk_no_key",
            Plant::Join1NoOrphanPass => "join1_no_orphan_pass",
            Plant::Join1OrphanDelete => "join1_orphan_delete",
            Plant::Join1MPassBOnly => "join1_m_pass_b_only",
            Plant::Join1SweepStartBound => "join1_sweep_start_bound",
            Plant::Join1TruncateNoFloor => "join1_truncate_no_floor",
            Plant::Join1TruncateShareLock => "join1_truncate_share_lock",
            Plant::Join1TruncateKeepsR => "join1_truncate_keeps_r",
            Plant::Join1TruncateKeepsM => "join1_truncate_keeps_m",
            Plant::Join1TruncateNoRebuild => "join1_truncate_no_rebuild",
            Plant::Join1TruncateDefAfterLock => "join1_truncate_def_after_lock",
            Plant::Join1FanOutHeldRow => "join1_fan_out_held_row",
            Plant::Join1ReleaseNoRederive => "join1_release_no_rederive",
            Plant::Join1WhereFanOutNoDelete => "join1_where_fan_out_no_delete",
            Plant::Join1WhereDeletePresenceOnly => "join1_where_delete_presence_only",
            Plant::Join1WhereNullAsTrue => "join1_where_null_as_true",
            Plant::Join1WhereBuildUnfiltered => "join1_where_build_unfiltered",
            Plant::StarJUnsorted => "star_j_unsorted",
            Plant::StarRootSkipJLast => "star_root_skip_j_last",
            Plant::StarRootSkipJFirst => "star_root_skip_j_first",
            Plant::StarRootSkipJMiddle => "star_root_skip_j_middle",
            Plant::StarLateSkipLast => "star_late_skip_last",
            Plant::StarLateSkipFirst => "star_late_skip_first",
            Plant::StarOwnJOnly => "star_own_j_only",
            Plant::StarRAfterM => "star_r_after_m",
            Plant::StarLastNoR => "star_last_no_r",
            Plant::StarRSplit => "star_r_split",
            Plant::StarRecheckJ => "star_recheck_j",
            Plant::StarRecheckSkipLast => "star_recheck_skip_last",
            Plant::StarChunkNoR => "star_chunk_no_r",
            Plant::StarTruncateKeepsOtherMarkers => "star_truncate_keeps_other_markers",
            Plant::StarChunkSkipJLast => "star_chunk_skip_j_last",
            Plant::StarChunkSkipJFirst => "star_chunk_skip_j_first",
            Plant::SeamTokenEarly => "seam_token_early",
            Plant::SeamImagelessRow => "seam_imageless_row",
            Plant::GbxProbeNoXbasis => "gbx_probe_no_xbasis",
            Plant::GbxSharedBasis => "gbx_shared_basis",
            Plant::GbxProbeBeforeLock => "gbx_probe_before_lock",
            Plant::GbxNullExtremeNoProbe => "gbx_null_extreme_no_probe",
            Plant::GbxNullKeyByEquality => "gbx_null_key_by_equality",
            Plant::GbxGcIgnoresXstamp => "gbx_gc_ignores_xstamp",
            Plant::GbxAbsoluteWriteKeepsExtremes => "gbx_absolute_write_keeps_extremes",
            Plant::ScExtremesUnderBasis => "sc_extremes_under_basis",
            Plant::ScExtremesUncompared => "sc_extremes_uncompared",
            Plant::ScExtremeGroupsUncompared => "sc_extreme_groups_uncompared",
            Plant::StarFenceFirstOnly => "star_fence_first_only",
            Plant::StarHeldOriginFirstOnly => "star_held_origin_first_only",
            Plant::StarDefLockFirstOnly => "star_def_lock_first_only",
            Plant::StarReadsFirstOnly => "star_reads_first_only",
            Plant::HeldKeyUnlisted => "held_key_unlisted",
            Plant::HeldKeyDeleteApplies => "held_key_delete_applies",
            Plant::IsolationPausesEveryReader => "isolation_pauses_every_reader",
            Plant::GbWhereOldImage => "gb_where_old_image",
            Plant::GbWhereNullAsTrue => "gb_where_null_as_true",
            Plant::GbWhereBuildUnfiltered => "gb_where_build_unfiltered",
            Plant::GbWhereFilteredNaming => "gb_where_filtered_naming",
            Plant::O2oWhereApplyUnfiltered => "o2o_where_apply_unfiltered",
            Plant::O2oWhereNullAsTrue => "o2o_where_null_as_true",
            Plant::O2oWhereBuildUnfiltered => "o2o_where_build_unfiltered",
            Plant::O2oWhereNoTombstone => "o2o_where_no_tombstone",
            Plant::JoinWhereMUnfiltered => "join_where_m_unfiltered",
            Plant::O2oWhereColumnNotImaged => "o2o_where_column_not_imaged",
            Plant::GbWhereColumnNotImaged => "gb_where_column_not_imaged",
            Plant::CaptureSlotFromSnapshot => "capture_slot_from_snapshot",
            Plant::CaptureSkipNestedReread => "capture_skip_nested_reread",
            Plant::FieldReleaseBeforeWiden => "field_release_before_widen",

            Plant::FenceXid32 => "fence_xid32",
            Plant::NullKeyAsEmpty => "null_key_as_empty",
            Plant::HeartbeatOnEngineClock => "heartbeat_on_engine_clock",
            Plant::CaptureSkipTriggerState => "capture_skip_trigger_state",
        }
    }

    /// The plant [`Plant::name`] names, if any.
    pub fn from_name(name: &str) -> Option<Plant> {
        Plant::ALL.iter().copied().find(|p| p.name() == name)
    }

    /// Whether the site's reach counts passes of its hook ([`visit`],
    /// [`reach_pass`]) rather than times its precondition held: a reach
    /// shows only that the path ran.
    pub fn reach_counts_passes(self) -> bool {
        matches!(
            self,
            Plant::GbEarlyZeroGc
                | Plant::GbLsnNotVisibility
                | Plant::JoinOtherSideBeforeJ
                | Plant::JoinDropFlip
                | Plant::StarReadsFirstOnly
                | Plant::Join1FanOutHeldRow
                | Plant::SeamTokenEarly
                | Plant::CaptureSlotFromSnapshot
                | Plant::CaptureSkipNestedReread
        )
    }
}

/// Parses [`PLANT_ENV`]'s value: `None` for unset or empty.
///
/// # Panics
///
/// On a name that isn't a [`Plant::name`], listing the valid ones.
fn parse(value: Option<&str>) -> Option<Plant> {
    let name = value.map(str::trim).filter(|v| !v.is_empty())?;
    match Plant::from_name(name) {
        Some(plant) => Some(plant),
        None => panic!(
            "{PLANT_ENV}={name:?} names no plant; valid names: {}",
            Plant::ALL
                .iter()
                .map(|p| p.name())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

static ARMED: OnceLock<Option<Plant>> = OnceLock::new();
static FIRED: AtomicU64 = AtomicU64::new(0);

/// The plant this process runs with, read from [`PLANT_ENV`] on the first
/// call. Logs a warning the first time, when one is armed.
pub fn armed() -> Option<Plant> {
    *ARMED.get_or_init(|| {
        let plant = parse(std::env::var(PLANT_ENV).ok().as_deref());
        if let Some(plant) = plant {
            crate::instance_log::warn!(
                plant = plant.name(),
                "{PLANT_ENV} armed a planted ordering bug: this engine is deliberately wrong \
                 (test-only)"
            );
        }
        plant
    })
}

/// The hook every plant site calls: true when `plant` is the armed one and
/// `changes_behavior` says acting on it would change what the engine does
/// here, in which case the caller takes the planted path. Each true return
/// is counted in [`fired`]; each true `changes_behavior`, armed or not, is
/// counted as a reach of `plant`'s site ([`reached`]).
pub fn fires(plant: Plant, changes_behavior: bool) -> bool {
    if changes_behavior {
        reach_plant(plant);
    }
    let fires = changes_behavior && armed() == Some(plant);
    if fires {
        FIRED.fetch_add(1, Ordering::Relaxed);
    }
    fires
}

/// Whether a `pg_snapshot`'s text names an id past the first 32-bit epoch,
/// so cutting its ids to 32 bits changes it ([`Plant::FenceXid32`]).
pub(crate) fn snapshot_past_first_epoch(snapshot: &str) -> bool {
    snapshot_ids(snapshot).any(|id| id > u64::from(u32::MAX))
}

/// A `pg_snapshot`'s text with each id cut to its low 32 bits
/// ([`Plant::FenceXid32`]).
pub(crate) fn snapshot_as_32_bit(snapshot: &str) -> String {
    let (head, xip) = snapshot.rsplit_once(':').unwrap_or((snapshot, ""));
    let cut = |part: &str| {
        part.split(',')
            .filter(|id| !id.is_empty())
            .map(|id| (id.parse::<u64>().expect("a snapshot id") & u64::from(u32::MAX)).to_string())
            .collect::<Vec<_>>()
            .join(",")
    };
    let (xmin, xmax) = head.split_once(':').expect("xmin:xmax:xip");
    format!("{}:{}:{}", cut(xmin), cut(xmax), cut(xip))
}

fn snapshot_ids(snapshot: &str) -> impl Iterator<Item = u64> + '_ {
    snapshot
        .split([':', ','])
        .filter(|id| !id.is_empty())
        .map(|id| id.parse::<u64>().expect("a snapshot id"))
}

/// The hook of a site whose precondition costs a query the correct path
/// doesn't run: true when `plant` is armed, and the caller runs the query
/// and passes its answer to [`fires`]. Unarmed, it counts a reach of the
/// site for each pass of the hook instead ([`reached`]): a count of the
/// path, not of the precondition.
pub fn visit(plant: Plant) -> bool {
    if armed() == Some(plant) {
        return true;
    }
    reach_pass(plant);
    false
}

/// Counts one pass of `plant`'s hook as a reach of its site, for a site
/// that can't see its precondition unarmed. The plant must be one
/// [`Plant::reach_counts_passes`] names, so a report can say its count is
/// of the path.
pub fn reach_pass(plant: Plant) {
    debug_assert!(
        plant.reach_counts_passes(),
        "{} counts passes of its hook: add it to Plant::reach_counts_passes",
        plant.name()
    );
    reach_plant(plant);
}

/// Counts one reach of `plant`'s site: for a site whose precondition shows
/// only where the correct path acts on it (a statement it fails), not at
/// its hook.
pub fn reach_plant(plant: Plant) {
    reach_slot(&REACHED, plant as usize, plant.name()).fetch_add(1, Ordering::Relaxed);
}

/// How many times the armed plant has changed the engine's behavior in this
/// process. A sweep reads it before and after each case, so a plant that is
/// never reached is told apart from one that is reached and not caught.
pub fn fired() -> u64 {
    FIRED.load(Ordering::Relaxed)
}

/// A reach marker: an engine path with no planted bug, counted the way a
/// plant's site is, so a sweep can show its tier's programs run it.
///
/// # Adding a marker
///
/// Add a variant, with a doc comment naming the path, to [`Marker::ALL`]
/// and [`Marker::name`], and at the site one gated line:
///
/// ```ignore
/// #[cfg(any(test, feature = "test-util"))]
/// crate::plant::reach(crate::plant::Marker::MyPath);
/// ```
///
/// A marker is a site like a plant's, so the reachability floor
/// (`generative::reach_floor`) holds every tier to it, or to an exemption
/// that says why the tier can't reach it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Marker {
    /// Capture renders a trigger function whose key has a nullable column
    /// (an explicit `KEY (…)`), which escapes the column's `NULL`
    /// (`capture::sql`'s `key_expr`).
    CaptureNullableKey,
    /// Reconciliation widens an installed table's capture functions to
    /// image a column, key or group-key column they didn't
    /// (`capture::install`'s `reconcile_for`).
    CaptureWiden,
    /// A drain's failure is Postgres refusing the role a privilege (or
    /// row-level security), which halts the definitions it reaches rather
    /// than isolating keys (`staging::quarantine`'s `classify`).
    PrivilegeHalts,
}

impl Marker {
    /// Every marker.
    pub const ALL: &'static [Marker] = &[
        Marker::CaptureNullableKey,
        Marker::CaptureWiden,
        Marker::PrivilegeHalts,
    ];

    /// The marker's site name, which no plant's name repeats.
    pub fn name(self) -> &'static str {
        match self {
            Marker::CaptureNullableKey => "capture_nullable_key",
            Marker::CaptureWiden => "capture_widen",
            Marker::PrivilegeHalts => "privilege_halts",
        }
    }
}

static REACHED: [AtomicU64; Plant::ALL.len()] = [const { AtomicU64::new(0) }; Plant::ALL.len()];
static MARKED: [AtomicU64; Marker::ALL.len()] = [const { AtomicU64::new(0) }; Marker::ALL.len()];

/// The counter at `index`, for the site `name`.
///
/// # Panics
///
/// When the variant is missing from its `ALL` list, which sizes the
/// counters.
fn reach_slot<'a>(counters: &'a [AtomicU64], index: usize, name: &str) -> &'a AtomicU64 {
    counters
        .get(index)
        .unwrap_or_else(|| panic!("site {name} has no reach counter: add it to its ALL list"))
}

/// Counts one pass of `marker`'s path.
pub fn reach(marker: Marker) {
    reach_slot(&MARKED, marker as usize, marker.name()).fetch_add(1, Ordering::Relaxed);
}

/// Whether `site`'s reach counts passes of a path rather than times a
/// plant's precondition held: a marker's, or a plant's that
/// [`Plant::reach_counts_passes`] names.
pub fn counts_passes(site: &str) -> bool {
    Plant::from_name(site).map_or(Marker::ALL.iter().any(|m| m.name() == site), |p| {
        p.reach_counts_passes()
    })
}

/// Every site's name: each plant's, then each marker's.
pub fn sites() -> impl Iterator<Item = &'static str> {
    Plant::ALL
        .iter()
        .map(|p| p.name())
        .chain(Marker::ALL.iter().map(|m| m.name()))
}

/// How many times this process has reached each site, by [`sites`]'s
/// name and in its order, zeros included: a plant's site when its
/// precondition held (armed or not), a marker's when its path ran.
pub fn reached() -> Vec<(&'static str, u64)> {
    Plant::ALL
        .iter()
        .map(|&p| (p.name(), reach_slot(&REACHED, p as usize, p.name())))
        .chain(
            Marker::ALL
                .iter()
                .map(|&m| (m.name(), reach_slot(&MARKED, m as usize, m.name()))),
        )
        .map(|(name, counter)| (name, counter.load(Ordering::Relaxed)))
        .collect()
}

/// Adds another process's counts to this one's: `fired` to [`fired`], and
/// each `(site, count)` to [`reached`]. A harness that runs the engine in a
/// child process folds the child's counts in this way, so one reading
/// covers both. Returns the site names it doesn't know.
pub fn absorb<'a>(fired: u64, reached: impl IntoIterator<Item = (&'a str, u64)>) -> Vec<String> {
    FIRED.fetch_add(fired, Ordering::Relaxed);
    let mut unknown = Vec::new();
    for (name, count) in reached {
        let counter = if let Some(p) = Plant::from_name(name) {
            reach_slot(&REACHED, p as usize, name)
        } else if let Some(&m) = Marker::ALL.iter().find(|m| m.name() == name) {
            reach_slot(&MARKED, m as usize, name)
        } else {
            unknown.push(name.to_string());
            continue;
        };
        counter.fetch_add(count, Ordering::Relaxed);
    }
    unknown
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every variant indexes its own counter (the `ALL` lists hold each
    /// variant once), and no site name repeats across plants and markers.
    #[test]
    fn every_site_has_its_own_counter_and_name() {
        let mut plants: Vec<usize> = Plant::ALL.iter().map(|&p| p as usize).collect();
        plants.sort_unstable();
        assert_eq!(plants, (0..Plant::ALL.len()).collect::<Vec<_>>());
        let mut markers: Vec<usize> = Marker::ALL.iter().map(|&m| m as usize).collect();
        markers.sort_unstable();
        assert_eq!(markers, (0..Marker::ALL.len()).collect::<Vec<_>>());
        let mut names: Vec<&str> = sites().collect();
        let all = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), all, "site names must be unique");
    }

    /// A site counts as reached when its precondition holds, whether or not
    /// its plant is armed; a marker when its path runs; and absorbed counts
    /// add to both readings. Other tests in this process can reach the same
    /// sites, so the counts are checked as lower bounds.
    #[test]
    fn reach_counts_preconditions_markers_and_absorbed_counts() {
        let count = |name: &str| {
            reached()
                .into_iter()
                .find(|(site, _)| *site == name)
                .map(|(_, n)| n)
                .expect("a site")
        };
        let plant = Plant::GbWhereColumnNotImaged;
        let plant_before = count(plant.name());
        assert!(!fires(plant, true), "nothing is armed in the default suite");
        assert!(count(plant.name()) > plant_before);

        let marker = Marker::CaptureWiden;
        let marker_before = count(marker.name());
        reach(marker);
        assert!(count(marker.name()) > marker_before);

        let fired_before = fired();
        let unknown = absorb(
            2,
            [(plant.name(), 30), (marker.name(), 40), ("no_such_site", 1)],
        );
        assert_eq!(unknown, vec!["no_such_site".to_string()]);
        assert!(fired() >= fired_before + 2);
        assert!(count(plant.name()) >= plant_before + 31);
        assert!(count(marker.name()) >= marker_before + 41);
    }

    #[test]
    fn a_snapshot_cut_to_32_bits() {
        let snapshot = "4294967300:4294967310:4294967301,4294967305";
        assert!(snapshot_past_first_epoch(snapshot));
        assert_eq!(snapshot_as_32_bit(snapshot), "4:14:5,9");
        assert!(!snapshot_past_first_epoch("700:710:"));
        assert_eq!(snapshot_as_32_bit("700:710:"), "700:710:");
    }

    #[test]
    fn every_plant_round_trips_through_its_name() {
        for &plant in Plant::ALL {
            assert_eq!(parse(Some(plant.name())), Some(plant));
        }
        let mut names: Vec<&str> = Plant::ALL.iter().map(|p| p.name()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), Plant::ALL.len(), "plant names must be unique");
    }

    #[test]
    fn unset_or_empty_arms_nothing() {
        assert_eq!(parse(None), None);
        assert_eq!(parse(Some("")), None);
        assert_eq!(parse(Some("  ")), None);
    }

    #[test]
    #[should_panic(expected = "names no plant")]
    fn an_unknown_name_panics_instead_of_running_unplanted() {
        parse(Some("stale_one_to_one_writ"));
    }

    /// The default suite never sets [`PLANT_ENV`], so no hook is live in
    /// it. If this fails, something exported the variable into the test
    /// environment, and every engine test in the process ran planted.
    #[test]
    fn the_default_suite_runs_with_no_plant_armed() {
        assert_eq!(armed(), None, "{PLANT_ENV} is set in the test environment");
        assert!(!fires(Plant::StaleOneToOneWrite, true));
    }
}

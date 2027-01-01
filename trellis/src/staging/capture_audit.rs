//! The capture audit `self_check` runs before its recompute comparison
//! (docs/decisions/0013-self-check-production-recompute-audit.md#the-capture-audit-runs-first).
//!
//! [`audit`] reads the catalog for every table a definition reads and
//! reports each problem as a [`CaptureFault`]. A silent fault stops the
//! table's changes reaching the ring; a loud one fails every captured write.
//!
//! # What the audit expects
//!
//! What `capture::install` installs:
//!
//! - **Five triggers per captured table**, named by
//!   [`crate::capture::sql::trigger_name`], each `ENABLE ALWAYS` and calling
//!   its event's function. A recorded partitioned root (ADR-0017) is audited
//!   on every recorded node still in the tree, each calling the root's
//!   functions.
//! - **Five functions in the instance schema**, named by
//!   [`crate::capture::sql::function_name`], each `SECURITY DEFINER` and
//!   owned by the ring's owner (`capture::install`'s `RING_OWNER` query,
//!   shared here), which need not own the schema.
//! - **The privileges a function's body uses, held by its owner**: `USAGE`
//!   on the instance schema, `INSERT` on every ring segment, `USAGE` (or
//!   `UPDATE`) on `staging_change_id_seq`, `USAGE` (or `SELECT`) on
//!   `ring_slot_mirror`, which `pg_sequence_last_value` reads, and `SELECT`
//!   on the captured table, which the function re-reads.
//! - **No hierarchy** ([`crate::defs::hierarchy`]) the pass has not recorded.
//!
//! It also reports, on every table the definition reads, the seam-fed ones
//! included: row-level security that applies to the ring's owner or to the
//! role `self_check` runs as ([`crate::defs::row_security`]), and a
//! logical-replication subscription into the table
//! ([`crate::defs::subscription`]), whose apply worker fires only row-level
//! triggers. The definition's target is checked for row-level security
//! against the caller's role, which stands in for the workers' that write it.
//!
//! # Scope
//!
//! Only a definition whose capture must already be installed is audited
//! (docs/staging-and-claiming/01-capture-by-triggers.md#which-definitions-may-start-a-build).
//! The trigger and function checks cover the tables capture feeds
//! (`defs::tables_to_capture`), not another definition's target. The audit
//! does not check that the functions image every column now read: the
//! reconcile pass widens them, so a mismatch is normal between two passes.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

use tokio_postgres::GenericClient;

use crate::capture::install::{self, RING_OWNER};
use crate::capture::sql::{CaptureEvent, function_name, trigger_name};
use crate::capture::{CaptureError, partitions};
use crate::defs::catalog::{self, CatalogError};
use crate::defs::ddl::regclass_arg;
use crate::defs::hierarchy::{self, Hierarchy};
use crate::defs::model::{Definition, StoredStatus};
use crate::defs::row_security::{self, RowSecurity};
use crate::defs::subscription::{self, Subscribed};
use crate::staging::append::RING_SIZE;

/// One way a table's capture is broken, found by `audit`. Each names the
/// captured table as its unquoted `schema.table` identity, except
/// [`CaptureFault::MissingPrivilege`], which is about the instance, not one
/// table.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[non_exhaustive]
pub enum CaptureFault {
    /// None of the table's capture triggers or functions exist.
    NotInstalled { table: String },
    /// This trigger is missing from the table, while some of its other
    /// capture pieces exist.
    MissingTrigger { table: String, trigger: String },
    /// This trigger exists but isn't `ENABLE ALWAYS`. `enabled` is its
    /// `pg_trigger.tgenabled`: `D` (disabled), `O` (fires only in a session
    /// whose `session_replication_role` is `origin` or `local`) or `R` (fires
    /// only when it is `replica`).
    TriggerNotAlways {
        table: String,
        trigger: String,
        enabled: String,
    },
    /// This capture function (`schema.function`) is missing, while some of
    /// the table's other capture pieces exist.
    MissingFunction { table: String, function: String },
    /// This trigger calls some function other than `function`, its event's
    /// capture function.
    WrongFunction {
        table: String,
        trigger: String,
        function: String,
    },
    /// This capture function is owned by `owner`, not by `expected`, the role
    /// that owns the instance's ring. It runs as its owner.
    FunctionOwner {
        table: String,
        function: String,
        owner: String,
        expected: String,
    },
    /// This capture function isn't `SECURITY DEFINER`, so it runs as
    /// whichever role writes the table, which needs privileges on Trellis's
    /// schema the application doesn't have.
    NotSecurityDefiner { table: String, function: String },
    /// `role`, which a capture function runs as, lacks `privilege` on
    /// `object`, which the function uses. A captured write then fails.
    MissingPrivilege {
        role: String,
        privilege: String,
        object: String,
    },
    /// The table is in a partition or inheritance hierarchy
    /// (`crate::defs::hierarchy`): it became a partition or an inheritance
    /// parent or child after its definition was accepted, or was dropped and
    /// recreated as a partitioned table or as one of those. Its statement
    /// triggers miss some writes to it, or capture another table's rows as
    /// its own. One fault per way it is in one. The staging worker's capture
    /// pass pauses the table's readers for it.
    Hierarchy(Hierarchy),
    /// The table's row-level security policies apply to the ring's owner, or
    /// to the role `self_check` runs as
    /// (`crate::defs::row_security`). Capture's re-read is refused, and
    /// each read of the table, `self_check`'s recompute included, would
    /// fail under the policies. Checked on every
    /// table the definition reads, including one the target-mutation seam
    /// feeds. Also reported for the definition's own target
    /// (`RowSecurity::target`) when the policies apply to the caller's
    /// role, standing in for the workers' that write it: their updates and
    /// deletes skip the rows the policies hide, and their inserts fail.
    RowSecurity(RowSecurity),
    /// A logical-replication subscription replicates into the table
    /// (`crate::defs::subscription`). Its apply worker fires only
    /// row-level triggers, so the capture triggers, installed and enabled as
    /// they are, never see the changes it applies. Checked on every table the
    /// definition reads, including one the target-mutation seam feeds, which
    /// doesn't see them either.
    Subscribed(Subscribed),
}

impl CaptureFault {
    /// The captured table this fault is on, or `None` for
    /// [`CaptureFault::MissingPrivilege`].
    pub fn table(&self) -> Option<&str> {
        match self {
            CaptureFault::NotInstalled { table }
            | CaptureFault::MissingTrigger { table, .. }
            | CaptureFault::TriggerNotAlways { table, .. }
            | CaptureFault::MissingFunction { table, .. }
            | CaptureFault::WrongFunction { table, .. }
            | CaptureFault::FunctionOwner { table, .. }
            | CaptureFault::NotSecurityDefiner { table, .. } => Some(table),
            CaptureFault::Hierarchy(hierarchy) => Some(hierarchy.table()),
            CaptureFault::RowSecurity(rls) => Some(&rls.table),
            CaptureFault::Subscribed(sub) => Some(&sub.table),
            CaptureFault::MissingPrivilege { .. } => None,
        }
    }
}

impl fmt::Display for CaptureFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CaptureFault::NotInstalled { table } => {
                write!(f, "{table} has no capture triggers or functions")
            }
            CaptureFault::MissingTrigger { table, trigger } => {
                write!(f, "the capture trigger {trigger} on {table} is missing")
            }
            CaptureFault::TriggerNotAlways {
                table,
                trigger,
                enabled,
            } => {
                let state = match enabled.as_str() {
                    "D" => "disabled",
                    "O" => "enabled only for origin sessions",
                    "R" => "enabled only for replica sessions",
                    _ => "not enabled",
                };
                write!(
                    f,
                    "the capture trigger {trigger} on {table} is {state} \
                     (tgenabled = {enabled}), not ENABLE ALWAYS"
                )
            }
            CaptureFault::MissingFunction { table, function } => {
                write!(f, "{table}'s capture function {function} is missing")
            }
            CaptureFault::WrongFunction {
                table,
                trigger,
                function,
            } => write!(
                f,
                "the capture trigger {trigger} on {table} doesn't call {function}"
            ),
            CaptureFault::FunctionOwner {
                table,
                function,
                owner,
                expected,
            } => write!(
                f,
                "{table}'s capture function {function} is owned by {owner}, not by {expected}, \
                 the owner of the Trellis ring"
            ),
            CaptureFault::NotSecurityDefiner { table, function } => write!(
                f,
                "{table}'s capture function {function} isn't SECURITY DEFINER"
            ),
            CaptureFault::MissingPrivilege {
                role,
                privilege,
                object,
            } => write!(
                f,
                "role {role}, which the capture functions run as, lacks {privilege} on {object}"
            ),
            CaptureFault::Hierarchy(hierarchy) => write!(f, "{hierarchy}"),
            CaptureFault::RowSecurity(rls) => write!(f, "{rls}"),
            CaptureFault::Subscribed(sub) => write!(f, "{sub}"),
        }
    }
}

/// Every [`CaptureFault`] on the tables `def` reads, in a deterministic
/// order: per table (sorted), its trigger and function faults in event
/// order, then its hierarchy faults, then its row-level security, then the
/// subscription that replicates into it; then the row-level security on
/// the definition's target; then the privilege faults, per role.
/// Empty for a definition whose capture needn't be installed yet.
pub async fn audit(
    client: &impl GenericClient,
    schema: &str,
    def: &Definition,
) -> Result<Vec<CaptureFault>, CatalogError> {
    if !matches!(def.status, StoredStatus::Backfilling | StoredStatus::Live) {
        return Ok(Vec::new());
    }
    let mut faults = Vec::new();
    // Each role a capture function runs as, and the tables it captures.
    let mut runs_as: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (table, captured) in read_tables(client, def).await? {
        if captured {
            let Some(installed) = read_installed(client, schema, &table, &table).await? else {
                // A dropped table: the recompute's own read of it reports that.
                continue;
            };
            for owner in installed.events.iter().filter_map(|e| e.owner.clone()) {
                runs_as.entry(owner).or_default().insert(table.clone());
            }
            faults.extend(installed_faults(&table, &installed));
            // A recorded partitioned root is no fault (the pass pauses one
            // that doesn't comply), but each recorded node carries the
            // root's functions on its own five triggers (ADR-0017). Only a
            // node still in the tree is audited: one attached since the pass
            // is bare until the next pass, and one detached since keeps its
            // triggers only until then.
            let recorded = partitions::recorded(client, &table)
                .await
                .map_err(|e| capture_error(&table, e))?;
            faults.extend(
                hierarchy::hierarchy(client, &table)
                    .await?
                    .into_iter()
                    .filter(|h| !(recorded.is_some() && matches!(h, Hierarchy::Partitioned { .. })))
                    .map(CaptureFault::Hierarchy),
            );
            if let Some(recorded) = recorded {
                let live: BTreeSet<String> = install::descendants(client, &table)
                    .await
                    .map_err(|e| capture_error(&table, e))?
                    .into_iter()
                    .collect();
                for node in recorded.nodes.iter().skip(1) {
                    if !live.contains(&node.name) {
                        continue;
                    }
                    if let Some(node_installed) =
                        read_installed(client, schema, &table, &node.name).await?
                    {
                        faults.extend(installed_faults(&node.name, &node_installed));
                    }
                }
            }
        }
        // A table the seam feeds has no capture function, so only the
        // workers read it, as their own role, which the caller's stands in
        // for ([`row_security::Readers::Session`]).
        let readers = if captured {
            row_security::Readers::RingAndSession
        } else {
            row_security::Readers::Session
        };
        if let Some(rls) = row_security::applying(client, schema, &table, readers).await? {
            faults.push(CaptureFault::RowSecurity(rls));
        }
        if let Some(sub) = subscription::subscribed(client, &table).await? {
            faults.push(CaptureFault::Subscribed(sub));
        }
    }
    // The target, which Trellis writes as the worker's role and the
    // recompute comparison reads as the caller's. The caller's role stands
    // in for the workers'.
    if let Some(rls) = row_security::applying(
        client,
        schema,
        &def.target_table,
        row_security::Readers::Target,
    )
    .await?
    {
        faults.push(CaptureFault::RowSecurity(rls));
    }
    for (role, tables) in runs_as {
        let tables: Vec<String> = tables.into_iter().collect();
        faults.extend(privilege_faults(client, schema, &role, &tables).await?);
    }
    Ok(faults)
}

/// The tables `def` reads: its source and a `JOIN`'s joined table, sorted,
/// each with whether capture feeds it, which is every table but a
/// definition's target here (the seam feeds those).
async fn read_tables(
    client: &impl GenericClient,
    def: &Definition,
) -> Result<Vec<(String, bool)>, CatalogError> {
    let mut tables = BTreeSet::from([def.source_table.clone()]);
    // A `JOIN` reads its joined tables as it reads its `FROM`.
    tables.extend(catalog::joined_tables_of(client, def.id).await?);
    let tables: Vec<String> = tables.into_iter().collect();
    let seam_fed: BTreeSet<String> = client
        .query(
            "select target_table from transform_definitions where target_table = any($1)",
            &[&tables],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    Ok(tables
        .into_iter()
        .map(|t| {
            let captured = !seam_fed.contains(&t);
            (t, captured)
        })
        .collect())
}

/// One table's capture pieces, as the catalog has them.
#[derive(Debug, Clone, PartialEq, Eq)]
struct InstalledCapture {
    /// The role that owns the instance's ring, which the functions should
    /// belong to. `None` if the schema has no ring.
    ring_owner: Option<String>,
    /// One per [`CaptureEvent::ALL`], in that order.
    events: Vec<EventCapture>,
}

/// One event's trigger and function.
#[derive(Debug, Clone, PartialEq, Eq)]
struct EventCapture {
    /// The trigger's name.
    trigger: String,
    /// The function, qualified by the instance schema.
    function: String,
    /// `pg_trigger.tgenabled`, if the trigger exists.
    enabled: Option<String>,
    /// Whether the trigger calls this event's function.
    calls_function: bool,
    /// The function's owner, if the function exists.
    owner: Option<String>,
    /// Whether the function is `SECURITY DEFINER`.
    security_definer: bool,
}

/// A [`CaptureError`] from the partition reads [`audit`] makes, which only
/// query the catalog, as a [`CatalogError`].
fn capture_error(table: &str, error: CaptureError) -> CatalogError {
    match error {
        CaptureError::Db(e) => CatalogError::Db(e),
        CaptureError::Catalog(e) => e,
        _ => CatalogError::Backfill(crate::intake::IntakeError::InvalidTableName(
            table.to_string(),
        )),
    }
}

/// Reads `table`'s triggers and functions in one statement. `None` if the
/// table doesn't exist.
///
/// `table` names the functions (a partitioned root's set serves every node);
/// `node` is the table whose triggers are read (`table` itself, or one of its
/// nodes).
async fn read_installed(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
    node: &str,
) -> Result<Option<InstalledCapture>, CatalogError> {
    // Only a name that isn't a `schema.table` identity has no function name,
    // and the catalog qualifies every table it records.
    let Ok(functions) = CaptureEvent::ALL
        .iter()
        .map(|event| function_name(table, *event))
        .collect::<Result<Vec<_>, _>>()
    else {
        return Ok(None);
    };
    let triggers: Vec<String> = CaptureEvent::ALL
        .iter()
        .map(|event| trigger_name(schema, *event))
        .collect();
    let rows = client
        .query(
            &format!(
                "select pg_catalog.to_regclass($3) is not null, \
                        pg_catalog.pg_get_userbyid({RING_OWNER})::text, \
                        t.tgenabled::text, t.tgfoid = p.oid, \
                        pg_catalog.pg_get_userbyid(p.proowner)::text, p.prosecdef \
                 from unnest($2::text[], $4::text[]) with ordinality as e(function, trigger, ord) \
                 cross join (select oid from pg_catalog.pg_namespace where nspname = $1) n \
                 left join pg_catalog.pg_proc p \
                   on p.proname = e.function and p.pronargs = 0 and p.pronamespace = n.oid \
                 left join pg_catalog.pg_trigger t \
                   on t.tgrelid = pg_catalog.to_regclass($3) and t.tgname = e.trigger \
                  and not t.tgisinternal \
                 order by e.ord"
            ),
            &[
                &schema,
                &functions,
                &crate::defs::ddl::regclass_arg(node),
                &triggers,
            ],
        )
        .await?;
    let Some(first) = rows.first() else {
        // No such schema: nothing of this instance's can be installed.
        return Ok(None);
    };
    if !first.get::<_, bool>(0) {
        return Ok(None);
    }
    let ring_owner: Option<String> = first.get(1);
    let events = rows
        .iter()
        .zip(functions)
        .zip(triggers)
        .map(|((row, function), trigger)| EventCapture {
            trigger,
            function: format!("{schema}.{function}"),
            enabled: row.get(2),
            calls_function: row.get::<_, Option<bool>>(3) == Some(true),
            owner: row.get(4),
            security_definer: row.get::<_, Option<bool>>(5) == Some(true),
        })
        .collect();
    Ok(Some(InstalledCapture { ring_owner, events }))
}

/// The trigger and function faults of `installed`, one table's pieces: a
/// single [`CaptureFault::NotInstalled`] when none exist.
fn installed_faults(table: &str, installed: &InstalledCapture) -> Vec<CaptureFault> {
    if installed
        .events
        .iter()
        .all(|e| e.enabled.is_none() && e.owner.is_none())
    {
        return vec![CaptureFault::NotInstalled {
            table: table.to_string(),
        }];
    }
    let mut faults = Vec::new();
    for event in &installed.events {
        let table = table.to_string();
        match &event.enabled {
            None => faults.push(CaptureFault::MissingTrigger {
                table: table.clone(),
                trigger: event.trigger.clone(),
            }),
            Some(enabled) => {
                if enabled != "A" {
                    faults.push(CaptureFault::TriggerNotAlways {
                        table: table.clone(),
                        trigger: event.trigger.clone(),
                        enabled: enabled.clone(),
                    });
                }
                // A missing function is its own fault; the trigger can't
                // call it then, so saying so again would only repeat it.
                if event.owner.is_some() && !event.calls_function {
                    faults.push(CaptureFault::WrongFunction {
                        table: table.clone(),
                        trigger: event.trigger.clone(),
                        function: event.function.clone(),
                    });
                }
            }
        }
        match &event.owner {
            None => faults.push(CaptureFault::MissingFunction {
                table,
                function: event.function.clone(),
            }),
            Some(owner) => {
                if let Some(expected) = &installed.ring_owner
                    && owner != expected
                {
                    faults.push(CaptureFault::FunctionOwner {
                        table: table.clone(),
                        function: event.function.clone(),
                        owner: owner.clone(),
                        expected: expected.clone(),
                    });
                }
                if !event.security_definer {
                    faults.push(CaptureFault::NotSecurityDefiner {
                        table,
                        function: event.function.clone(),
                    });
                }
            }
        }
    }
    faults
}

/// Each privilege a capture function's body uses that `role` lacks (see the
/// module doc, "What the audit expects"). `tables` are the tables `role`'s
/// functions capture, which they re-read, as unquoted `schema.table`
/// identities.
async fn privilege_faults(
    client: &impl GenericClient,
    schema: &str,
    role: &str,
    tables: &[String],
) -> Result<Vec<CaptureFault>, CatalogError> {
    let quoted: Vec<String> = tables.iter().map(|t| regclass_arg(t)).collect();
    let rows = client
        .query(
            &format!(
                "select 'USAGE', pg_catalog.quote_ident($2), \
                        pg_catalog.has_schema_privilege($1::name, $2, 'USAGE') \
                 union all \
                 select 'INSERT', o, pg_catalog.has_table_privilege($1::name, o, 'INSERT') \
                 from (select pg_catalog.format('%I.%I', $2, 'seg_' || i) as o, i \
                       from pg_catalog.generate_series(0, {last}) as i) s \
                 union all \
                 select 'USAGE', o, \
                        pg_catalog.has_sequence_privilege($1::name, o, 'USAGE, UPDATE') \
                 from (select pg_catalog.format('%I.%I', $2, 'staging_change_id_seq') as o) s \
                 union all \
                 select 'USAGE', o, \
                        pg_catalog.has_sequence_privilege($1::name, o, 'USAGE, SELECT') \
                 from (select pg_catalog.format('%I.%I', $2, 'ring_slot_mirror') as o) s \
                 union all \
                 select 'SELECT', o, pg_catalog.has_table_privilege($1::name, r, 'SELECT') \
                 from (select u.o, pg_catalog.to_regclass(u.q) as r \
                       from unnest($3::text[], $4::text[]) as u(o, q)) s \
                 where r is not null",
                last = RING_SIZE - 1
            ),
            &[&role, &schema, &tables, &quoted],
        )
        .await?;
    // Null for a table dropped after `to_regclass` found it: no fault of the
    // role's.
    Ok(rows
        .into_iter()
        .filter(|row| row.get::<_, Option<bool>>(2) == Some(false))
        .map(|row| CaptureFault::MissingPrivilege {
            role: role.to_string(),
            privilege: row.get(0),
            object: row.get(1),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(trigger: &str, enabled: Option<&str>, owner: Option<&str>) -> EventCapture {
        EventCapture {
            trigger: trigger.to_string(),
            function: format!("trellis.cap_{trigger}"),
            enabled: enabled.map(str::to_string),
            calls_function: enabled.is_some() && owner.is_some(),
            owner: owner.map(str::to_string),
            security_definer: owner.is_some(),
        }
    }

    fn installed(events: Vec<EventCapture>) -> InstalledCapture {
        InstalledCapture {
            ring_owner: Some("trellis_role".to_string()),
            events,
        }
    }

    fn complete() -> Vec<EventCapture> {
        ["insert", "update", "delete", "truncate"]
            .iter()
            .map(|e| event(e, Some("A"), Some("trellis_role")))
            .collect()
    }

    #[test]
    fn a_complete_install_has_no_fault() {
        assert_eq!(installed_faults("public.t", &installed(complete())), vec![]);
    }

    #[test]
    fn nothing_installed_is_one_fault_not_eight() {
        let events = ["insert", "update", "delete", "truncate"]
            .iter()
            .map(|e| event(e, None, None))
            .collect();
        assert_eq!(
            installed_faults("public.t", &installed(events)),
            vec![CaptureFault::NotInstalled {
                table: "public.t".to_string()
            }]
        );
    }

    #[test]
    fn a_trigger_that_isnt_enable_always_is_a_fault_whatever_its_other_state() {
        let mut events = complete();
        events[1].enabled = Some("D".to_string());
        events[2].enabled = Some("O".to_string());
        let faults = installed_faults("public.t", &installed(events));
        assert_eq!(
            faults,
            vec![
                CaptureFault::TriggerNotAlways {
                    table: "public.t".to_string(),
                    trigger: "update".to_string(),
                    enabled: "D".to_string(),
                },
                CaptureFault::TriggerNotAlways {
                    table: "public.t".to_string(),
                    trigger: "delete".to_string(),
                    enabled: "O".to_string(),
                },
            ]
        );
        assert!(
            faults[0].to_string().contains("is disabled"),
            "{}",
            faults[0]
        );
    }

    #[test]
    fn a_missing_function_is_not_also_reported_as_the_trigger_calling_something_else() {
        let mut events = complete();
        events[0].owner = None;
        events[0].calls_function = false;
        events[0].security_definer = false;
        assert_eq!(
            installed_faults("public.t", &installed(events)),
            vec![CaptureFault::MissingFunction {
                table: "public.t".to_string(),
                function: "trellis.cap_insert".to_string(),
            }]
        );
    }

    #[test]
    fn a_trigger_calling_another_function_a_foreign_owner_and_an_invoker_function_are_faults() {
        let mut events = complete();
        events[0].calls_function = false;
        events[1].owner = Some("someone_else".to_string());
        events[2].security_definer = false;
        events[3].enabled = None;
        assert_eq!(
            installed_faults("public.t", &installed(events)),
            vec![
                CaptureFault::WrongFunction {
                    table: "public.t".to_string(),
                    trigger: "insert".to_string(),
                    function: "trellis.cap_insert".to_string(),
                },
                CaptureFault::FunctionOwner {
                    table: "public.t".to_string(),
                    function: "trellis.cap_update".to_string(),
                    owner: "someone_else".to_string(),
                    expected: "trellis_role".to_string(),
                },
                CaptureFault::NotSecurityDefiner {
                    table: "public.t".to_string(),
                    function: "trellis.cap_delete".to_string(),
                },
                CaptureFault::MissingTrigger {
                    table: "public.t".to_string(),
                    trigger: "truncate".to_string(),
                },
            ]
        );
    }
}

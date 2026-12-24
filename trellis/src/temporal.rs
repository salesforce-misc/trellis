//! Text-stability classification of Postgres's temporal types (`date`,
//! `time`, `timetz`, `timestamp`, `timestamptz`, `interval`) for the join,
//! `GROUP BY` and primary-key roles.
//!
//! Start at [`is_text_stable`]: the conjunction of the two properties a
//! text-matched key needs. The per-family findings are in
//! `docs/type-support.md#temporal-types`; the two rules they follow from
//! (pinned output settings, one renderer) are in
//! `docs/type-support.md#text-rendering`.
//!
//! There is no `ValueType::Temporal`: every role these families hold is a
//! function of the family alone, which [`PgType`](crate::defs::pg_type::PgType)
//! already carries, so they stay `ValueType::Other(PgType::X)`.
//!
//! `timetz`'s `=` is not "same instant of day": `timetz_cmp_internal` sorts
//! by GMT-equivalent time and then by zone, so `'12:00:00+00'::timetz =
//! '17:30:00+05:30'::timetz` is false. That makes `=` identity on the stored
//! `(time, zone)` pair, which is what `timetz_out` prints.

use crate::defs::pg_type::PgType;

/// Whether `pg_type`'s text rendering is a bijection on its values and is
/// the same on every renderer inside the engine: what a raw-`::text`-matched
/// key role requires.
///
/// The `admission_is_exactly_the_conjunction_of_both_halves` test pins that
/// this stays the conjunction of the two halves.
pub const fn is_text_stable(pg_type: PgType) -> bool {
    is_bijective_under_text(pg_type) && is_render_consistent(pg_type)
}

/// Half one: `a::text = b::text` agrees with `pg_type`'s own `=` for every
/// value, so a single renderer's output can stand in for the value.
///
/// `interval` fails outright: `'1 day' = '24 hours'` is true but the two
/// render differently, which no GUC repairs. `timestamptz_out` renders in the
/// session's `TimeZone`, so `timestamptz` passes only because
/// [`crate::pool::DETERMINISTIC_TEXT_OUTPUT_GUCS`] pins `TimeZone = 'UTC'` on
/// every pool connection and in every capture function
/// (`crate::capture::sql::pinned_output_settings`).
const fn is_bijective_under_text(pg_type: PgType) -> bool {
    matches!(
        pg_type,
        PgType::Date | PgType::Time | PgType::TimeTz | PgType::Timestamp | PgType::TimestampTz
    )
}

/// Half two: every renderer the engine uses agrees on `pg_type`'s text.
///
/// `to_jsonb` renders `timestamp` and `timestamptz` through `jsonb`'s own
/// ISO-8601 writer (`2024-06-15T12:34:56`), not the type's output function
/// (`2024-06-15 12:34:56`). A key seeded once through `::text` and once
/// through `to_jsonb(t.*)` would land as two target rows for one group. So
/// no engine read uses `to_jsonb(t.*)`: each builds an explicit per-column
/// `jsonb_build_object` of each column's output-function text
/// (`staging::apply::row_as_text_jsonb_sql`), which is why both types are
/// admitted here.
pub const fn is_render_consistent(pg_type: PgType) -> bool {
    matches!(
        pg_type,
        PgType::Date
            | PgType::Time
            | PgType::TimeTz
            | PgType::Interval
            | PgType::Timestamp
            | PgType::TimestampTz
    )
}

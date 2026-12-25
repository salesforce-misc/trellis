//! The join-key type allowlist: which Postgres types the engine can match
//! as keys by their `::text` rendering. A type is admitted by its identity,
//! its OID (ADR-0020), never by the text that names it: a domain or other
//! user type named like a listed type (`create domain "integer" as numeric`)
//! is another type. A `JOIN`'s `ON` columns
//! ([`super::validate::validate_join`]), a 1-1 source's primary key
//! ([`super::ddl::source_primary_key`]) and the copied key types
//! ([`super::key_types`]) all gate on it.

use super::floor::{BASELINE, Release};

/// One type [`TEXT_STABLE_JOIN_KEY_TYPES`] admits as a join key, and the
/// release it arrived in. The release is a required part of every entry, so a
/// type can't join the list without declaring it (ADR-0024, [`super::floor`]).
#[derive(Debug, Clone, Copy)]
struct KeyTypeSpec {
    /// The type's name as `format_type` renders it, modifier stripped: the
    /// name a definition's floor records ([`JoinKey::Listed`]) and messages
    /// show.
    name: &'static str,
    /// The `pg_catalog` type's OID, by which a column's type is admitted.
    oid: u32,
    /// The release this type arrived in as a join key, which raises the floor
    /// of a definition keyed on it.
    since: Release,
}

const fn key_type(name: &'static str, oid: u32, since: Release) -> KeyTypeSpec {
    KeyTypeSpec { name, oid, since }
}

/// A way a definition's `JOIN ... ON` key is admitted, by the entry that
/// declares it. Recorded for the definition's floor where the validator
/// admits the key ([`admit_join_key`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKey {
    /// A type on the allowlist, by its name.
    Listed(&'static str),
    /// An enum type, which no fixed list can name: the catalog says a type
    /// is one (`pg_type.typtype = 'e'`).
    ///
    /// Text-stable like every listed type: `enumout` (what `<col>::text`
    /// calls, checked against `pg_cast` in
    /// `trellis/tests/defs/defs_enum.rs`) renders each value as its label
    /// verbatim, with no GUC dependence. An enum value's identity is its
    /// label, so the rendering is a bijection by construction.
    Enum,
}

impl JoinKey {
    /// The release this key type arrived in as a join key: its allowlist
    /// entry's. `None` for a name no entry declares.
    pub fn since(&self) -> Option<Release> {
        match *self {
            JoinKey::Listed(name) => TEXT_STABLE_JOIN_KEY_TYPES
                .iter()
                .find(|spec| spec.name == name)
                .map(|spec| spec.since),
            JoinKey::Enum => Some(BASELINE),
        }
    }
}

/// Postgres types whose equality is *text-stable*: `a::text = b::text`
/// agrees with the type's native `=` for every value
/// (`docs/type-support.md#text-rendering`). A positive allowlist and a
/// per-type fact: only the key's own type matters, not what it is compared
/// against. A type modifier never changes it, and isn't part of a type's
/// identity: a precision rounds on *input* (`'12:00:00.5678'::time(2)`
/// stores `12:00:00.57`), and what is stored still renders canonically.
///
/// Anything not named here is rejected as a join key. The refused types have
/// one value under two renderings: `numeric` (`1.0`/`1.00`),
/// `real`/`double precision` (`-0` and `0` are `=` but render `'-0'` and
/// `'0'`), `character` (its `=` ignores blank padding, its `::text` keeps
/// it), `citext`, `interval`, `boolean`, `inet`, `jsonb`. Reasons that need
/// more than a line sit beside the entries below.
const TEXT_STABLE_JOIN_KEY_TYPES: &[KeyTypeSpec] = &[
    key_type("smallint", 21, BASELINE),
    key_type("integer", 23, BASELINE),
    key_type("bigint", 20, BASELINE),
    // `oid_out` is canonical unsigned decimal: no sign, no leading zeros.
    // `oid` is not a `ValueType::Integer` (Postgres gives it no arithmetic),
    // but text-stability is a property of the rendering, not of the operator
    // set.
    key_type("oid", 26, BASELINE),
    key_type("uuid", 2950, BASELINE),
    key_type("text", 25, BASELINE),
    key_type("character varying", 1043, BASELINE),
    // The temporal families (`docs/type-support.md#temporal-types`;
    // `crate::temporal` has the per-family verdict this list mirrors).
    //
    // `timetz` is safe because its `=` is narrower than "same instant of
    // day": `'12:00:00+00'::timetz = '17:30:00+05:30'::timetz` is false.
    // `timetz_cmp_internal` sorts by GMT-equivalent time and then by zone,
    // so equality is identity on the stored `(time, zone)` pair, which is
    // what `timetz_out` prints.
    //
    // `timestamp` is text-stable only because its output function (which
    // its `::text` calls) is the engine's only renderer: a bare
    // `to_jsonb(t.*)` prints `2024-06-15T12:34:56`, and a key seeded once
    // each way would become two target rows. Live-row reads build a
    // per-column `jsonb_build_object` of output-function text
    // (`staging::apply::row_as_text_jsonb_sql`).
    //
    // `interval` stays off: `'24 hours'` and `'1 day'` are one value with
    // two renderings, which no GUC and no renderer reconciliation fixes.
    key_type("date", 1082, BASELINE),
    key_type("time without time zone", 1083, BASELINE),
    key_type("time with time zone", 1266, BASELINE),
    key_type("timestamp without time zone", 1114, BASELINE),
    // `timestamptz_out` renders in the session's `TimeZone`, so beyond what
    // `timestamp` needs it relies on `TimeZone` being pinned everywhere
    // Trellis renders a value: the pool pins
    // `crate::pool::DETERMINISTIC_TEXT_OUTPUT_GUCS` on every connection and
    // each capture function carries the same `SET` clauses
    // (`crate::capture::sql`).
    key_type("timestamp with time zone", 1184, BASELINE),
    // `byteaout` under the pinned `bytea_output = 'hex'` is a bijection: one
    // lowercase, even-length `\x` spelling per byte string
    // (`docs/type-support.md#bytea`).
    key_type("bytea", 17, BASELINE),
    // `cidr`/`macaddr`/`macaddr8` are listed; `inet` is not
    // (`docs/type-support.md#text-rendering`, `crate::netaddr`).
    //
    // `macaddr`/`macaddr8` have no `pg_cast` row for `text`, so their
    // `::text` is the output function, which normalizes every input spelling
    // to one lowercase colon-separated form.
    //
    // `inet` and `cidr` share one cast function (`network_show`).
    // `cidr_out` never omits the netmask, so it agrees with the cast for
    // every value. `inet_out`, which a capture trigger images and builds a
    // staged `key` from, omits `/prefixlen` when the netmask covers the
    // whole address (`192.168.1.5`, where the cast gives `192.168.1.5/32`),
    // so a raw `{col}::text = $1` match would silently mismatch. `inet` is
    // still a `GROUP BY` key: see
    // `validate::reject_unsupported_group_by_key_type`'s `Inet` arm.
    key_type("cidr", 650, BASELINE),
    key_type("macaddr", 829, BASELINE),
    key_type("macaddr8", 774, BASELINE),
    // `boolean` is not listed (`docs/type-support.md#boolean`). `boolout` is
    // a bijection (`t`/`f`), but `<col>::text` does not call it: `pg_cast`
    // names `pg_catalog.text(boolean)`, a dedicated cast that renders
    // `true`/`false`. No listed type has a `pg_cast` row for `text`, which
    // is why raw-text matching is sound for them.
    //
    // A capture trigger images a column with `format('%s', col)`, which
    // calls `boolout`, and builds a staged `key` from that. A
    // `{key}::text = $1` lookup would compare the live column's `true`
    // against the staged `t`. A lookup that casts the bound parameter to the
    // native type (`col = any($1::text[]::boolean[])`) is immune, because
    // `boolin` parses both spellings; so is the `GROUP BY` key role, because
    // the group basis (`staging::group_basis`) parses a key's text into its
    // native type.
    //
    // `bit` and `bit varying` have no `pg_cast` row for `text` either
    // (checked on Postgres 17): their `::text` is `bit_out`/`varbit_out`,
    // `IMMUTABLE`, GUC-free, one `0`/`1` spelling per value.
    //
    // Both are listed because this role never declares a new column from a
    // bare type. It compares an existing one through its own concrete
    // `format_type` (`bit(5)`, not bare `bit`, via `staging::apply`'s
    // `key_column_pg_type`), or copies the source's introspected type
    // (`ddl::source_primary_key`). Fixed-length `bit` is refused as a
    // `GROUP BY` key for a DDL reason (`docs/type-support.md#bit-strings`).
    key_type("bit", 1560, BASELINE),
    key_type("bit varying", 1562, BASELINE),
    // `jsonb` is not listed (`docs/type-support.md#jsonb`). Its `::text` is
    // `jsonb_out` (no `pg_cast` row), which canonicalizes object key order,
    // but an embedded number keeps its input scale: `'{"a":1}'::jsonb` and
    // `'{"a":1.0}'::jsonb` are `=` and render `{"a": 1}` and `{"a": 1.0}`.
    // See `crate::jsonb`.
];

/// [`TEXT_STABLE_JOIN_KEY_TYPES`] rendered for
/// [`super::validate::ValidationError::JoinUnsupportedKeyType`]'s `Display`,
/// so the message's list cannot drift from the allowlist.
pub(crate) fn supported_join_key_types() -> String {
    let names: Vec<&str> = TEXT_STABLE_JOIN_KEY_TYPES
        .iter()
        .map(|spec| spec.name)
        .collect();
    names.join(", ")
}

/// Every entry of [`TEXT_STABLE_JOIN_KEY_TYPES`], as the key it admits: what
/// the feature-floor manifest (`super::floor_manifest`) lists.
#[cfg(test)]
pub(super) fn listed_join_keys() -> Vec<JoinKey> {
    TEXT_STABLE_JOIN_KEY_TYPES
        .iter()
        .map(|spec| JoinKey::Listed(spec.name))
        .collect()
}

/// Whether the type whose OID is `type_oid` is in
/// [`TEXT_STABLE_JOIN_KEY_TYPES`]: [`key_entry`]'s rule for a type that isn't
/// an enum. A pure question: it records nothing for a floor.
pub(crate) fn is_text_stable_join_key_type(type_oid: u32) -> bool {
    listed_join_key(type_oid).is_some()
}

/// The allowlist entry for the type whose OID is `type_oid`, as the key it
/// admits.
fn listed_join_key(type_oid: u32) -> Option<JoinKey> {
    TEXT_STABLE_JOIN_KEY_TYPES
        .iter()
        .find(|spec| spec.oid == type_oid)
        .map(|spec| JoinKey::Listed(spec.name))
}

/// The entry that admits a key of the type whose OID is `type_oid`
/// (`is_enum`: the catalog says it is an enum, [`JoinKey::Enum`]), or `None`
/// when the type is refused: the one key-type rule for a `JOIN ... ON` key
/// ([`admit_join_key`]) and a source's row-identity key
/// ([`super::ddl::admit_key_types`]).
pub(crate) fn key_entry(type_oid: u32, is_enum: bool) -> Option<JoinKey> {
    if is_enum {
        // An enum is never a `pg_catalog` type, whatever it is named.
        return Some(JoinKey::Enum);
    }
    listed_join_key(type_oid)
}

/// Whether a `JOIN ... ON` key of the type whose OID is `type_oid`
/// (`is_enum`: an enum type) is admitted, recording the entry that admits it
/// for the floor of the definition being validated on this thread, if any
/// ([`super::floor::record`]). The validator's only way to admit a join key.
pub(crate) fn admit_join_key(type_oid: u32, is_enum: bool) -> bool {
    let Some(key) = key_entry(type_oid, is_enum) else {
        return false;
    };
    super::floor::record(super::floor::Feature::JoinKey(key));
    true
}

/// An OID no `pg_catalog` type has: the first a user type can get
/// (`FirstNormalObjectId`).
#[cfg(test)]
pub(crate) const USER_TYPE_OID: u32 = 16_384;

/// The `pg_catalog` type `format_type` renders as `rendering`, modifier
/// included; `None` for text it renders no such type as (an internal name
/// like `int4` or `timestamptz`, an extension's type, an enum), which a key
/// probe tries as a user type ([`USER_TYPE_OID`]). Tests only: the gates
/// themselves never read a type from its text.
#[cfg(test)]
pub(crate) fn rendered_type(rendering: &str) -> Option<tokio_postgres::types::Type> {
    use tokio_postgres::types::Type;
    Some(match rendering {
        "smallint" => Type::INT2,
        "integer" => Type::INT4,
        "bigint" => Type::INT8,
        "integer[]" => Type::INT4_ARRAY,
        "oid" => Type::OID,
        "uuid" => Type::UUID,
        "text" => Type::TEXT,
        "text[]" => Type::TEXT_ARRAY,
        "character varying" | "character varying(20)" | "character varying(255)" => Type::VARCHAR,
        "character" | "character(3)" => Type::BPCHAR,
        "\"char\"" => Type::CHAR,
        "name" => Type::NAME,
        "numeric" | "numeric(10,2)" => Type::NUMERIC,
        "real" => Type::FLOAT4,
        "double precision" => Type::FLOAT8,
        "boolean" => Type::BOOL,
        "date" => Type::DATE,
        "time without time zone" | "time(3) without time zone" => Type::TIME,
        "time with time zone" => Type::TIMETZ,
        "timestamp without time zone" | "timestamp(3) without time zone" => Type::TIMESTAMP,
        "timestamp with time zone" | "timestamp(3) with time zone" => Type::TIMESTAMPTZ,
        "interval" => Type::INTERVAL,
        "bytea" => Type::BYTEA,
        "json" => Type::JSON,
        "jsonb" => Type::JSONB,
        "inet" => Type::INET,
        "cidr" => Type::CIDR,
        "macaddr" => Type::MACADDR,
        "macaddr8" => Type::MACADDR8,
        "bit" | "bit(8)" | "\"bit\"" => Type::BIT,
        "bit varying" | "bit varying(8)" => Type::VARBIT,
        "money" => Type::MONEY,
        "xml" => Type::XML,
        "tsvector" => Type::TS_VECTOR,
        "tsquery" => Type::TSQUERY,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use tokio_postgres::types::Type;

    use super::*;
    use crate::defs::floor::{Feature, collect};

    /// Each entry's OID is the `pg_catalog` type its name renders.
    #[test]
    fn each_entry_is_the_type_its_name_renders() {
        let expected = [
            ("smallint", Type::INT2),
            ("integer", Type::INT4),
            ("bigint", Type::INT8),
            ("oid", Type::OID),
            ("uuid", Type::UUID),
            ("text", Type::TEXT),
            ("character varying", Type::VARCHAR),
            ("date", Type::DATE),
            ("time without time zone", Type::TIME),
            ("time with time zone", Type::TIMETZ),
            ("timestamp without time zone", Type::TIMESTAMP),
            ("timestamp with time zone", Type::TIMESTAMPTZ),
            ("bytea", Type::BYTEA),
            ("cidr", Type::CIDR),
            ("macaddr", Type::MACADDR),
            ("macaddr8", Type::MACADDR8),
            ("bit", Type::BIT),
            ("bit varying", Type::VARBIT),
        ];
        let listed: Vec<(&str, u32)> = TEXT_STABLE_JOIN_KEY_TYPES
            .iter()
            .map(|spec| (spec.name, spec.oid))
            .collect();
        let expected: Vec<(&str, u32)> = expected.iter().map(|(n, t)| (*n, t.oid())).collect();
        assert_eq!(listed, expected);
    }

    /// The validator's way to admit a join key records the entry that admits
    /// it, for every type on the allowlist and for an enum, and records
    /// nothing for a refusal. The allowlist itself is private to this module,
    /// so nothing else can admit a key type without its release.
    #[test]
    fn a_join_key_is_admitted_only_through_an_entry_with_a_release() {
        for spec in TEXT_STABLE_JOIN_KEY_TYPES {
            let (admitted, recorded) = collect(|| admit_join_key(spec.oid, false));
            assert!(admitted, "{}", spec.name);
            assert_eq!(recorded, [Feature::JoinKey(JoinKey::Listed(spec.name))]);
            assert_eq!(recorded[0].since(), Some(spec.since));
        }
        let (admitted, recorded) = collect(|| admit_join_key(USER_TYPE_OID, true));
        assert!(admitted);
        assert_eq!(recorded, [Feature::JoinKey(JoinKey::Enum)]);
        assert!(recorded[0].since().is_some());
        for refused in [
            Type::NUMERIC,
            Type::FLOAT4,
            Type::BOOL,
            Type::INET,
            Type::JSONB,
            Type::INTERVAL,
            Type::BPCHAR,
            Type::INT4_ARRAY,
        ] {
            let (admitted, recorded) = collect(|| admit_join_key(refused.oid(), false));
            assert!(!admitted && recorded.is_empty(), "{refused}");
        }
        // A user type is never a listed one, whatever it is named: a domain
        // (`create domain "integer" as numeric`) has an OID of its own.
        let (admitted, recorded) = collect(|| admit_join_key(USER_TYPE_OID, false));
        assert!(!admitted && recorded.is_empty());
    }

    /// The pure question and the recording admission agree on every type.
    #[test]
    fn the_pure_question_agrees_with_the_admission() {
        for ty in [Type::INT4, Type::VARCHAR, Type::NUMERIC, Type::INET] {
            assert_eq!(
                is_text_stable_join_key_type(ty.oid()),
                collect(|| admit_join_key(ty.oid(), false)).0,
                "{ty}"
            );
        }
    }
}

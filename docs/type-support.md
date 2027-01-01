# Data-type support matrix

Which PostgreSQL data types Trellis supports, in which role, and why the
roles that are refused are refused. The candidacy constraint is
[ADR-0004](decisions/0004-transform-definition-grammar.md): an operator,
function or type role is admitted only with semantics identical to stable
PostgreSQL, immutable, and one the renderer emits as the Postgres operator or function of that name.

A type is never simply "supported". It has a verdict in each of five roles,
ordered floor to ceiling:

1. **Passthrough** — captured as text and copied into a derived table
   unchanged. Nearly every type clears it (see
   [Unreferenceable types](#unreferenceable-types) for the exceptions).
2. **Join / `GROUP BY` key** — matched by equality. A `JOIN`'s `ON` column
   must be on the join-key allowlist (`TEXT_STABLE_JOIN_KEY_TYPES` in
   `trellis/src/defs/join_key_types.rs`, by Postgres type name, plus any enum). A
   `GROUP BY` key is gated on its `ValueType` instead
   (`validate::reject_unsupported_group_by_key_type`).
3. **Primary key** — identifies a row. A source's key must be on the same
   allowlist as join columns (`DdlError::UnsupportedPrimaryKeyType`). The role
   covers every table whose rows Trellis keys, both tables of a `JOIN`
   included.
4. **Computed 1-1 target** — a scalar calculated field produces this type.
   Needs an immutable operator or function in the registry and, for a
   constant, a typed literal.
5. **Aggregate target** — an aggregate calculated field has this type: `COUNT`,
   `SUM` or `AVG` over a number or `interval` column or expression, and, on a plain
   aggregate, `MIN` or `MAX` over a column of a number, date or time type
   ([`MIN` and `MAX`](#min-and-max)).

A `WHERE` predicate other than `TRUE` is not supported
([transforms](transforms.md#supported-sources-and-targets)), so no type has a
filter role.

## Matrix

| Mark | Meaning |
|---|---|
| yes | supported |
| no | refused at define time |
| n/a | no such construct in Postgres, or not meaningful |

| Postgres type(s) | Passthrough | Join key | `GROUP BY` key | Primary key | Computed 1-1 | Aggregates |
|---|---|---|---|---|---|---|
| `smallint` `integer` `bigint` | yes | yes | yes | yes | yes | `SUM` `AVG` `MIN` `MAX` |
| `oid` | yes | yes | yes | yes | typed literal only | `MIN` `MAX` (no arithmetic in Postgres) |
| `numeric` `decimal` | yes | no | yes | no | yes | `SUM` `AVG`; `MIN` `MAX` |
| `real` `double precision` | yes | no | no | no | yes | `SUM` `AVG` `MIN` `MAX` |
| `boolean` | yes | no | yes | no | yes | no |
| `uuid` | yes | yes | yes | yes | yes | no |
| `text` `varchar` `char(n)` | yes | `text` `varchar` only | yes | `text` `varchar` only | yes | no |
| `bytea` | yes | yes | yes | yes | typed literal | no |
| `date` `time` `timetz` `timestamp` `timestamptz` | yes | yes | yes | yes | yes; typed literal for all but `timestamptz` | `MIN` `MAX`, but not over `timetz` |
| `interval` | yes | no | no | no | yes | `SUM` `AVG` `MIN` `MAX` |
| `jsonb` | yes | no | no | no | typed literal | no |
| `inet` | yes | no | yes | no | typed literal | no |
| `cidr` | yes | yes | yes | yes | typed literal | no |
| `macaddr` `macaddr8` | yes | yes | yes | yes | typed literal | no |
| `bit` | yes | yes | no | yes | no | no |
| `bit varying` | yes | yes | yes | yes | typed literal | no |
| enum types | yes | yes | yes | yes | no | no |
| `json` `money` `xml` `tsvector` `tsquery` | yes | no | no | no | passthrough only | no |
| array, range, composite, domain, geometric, extension types (`citext`) | no | no | no | no | no | no |

`COUNT(*)` and `COUNT(<expr>)` are type-agnostic and typed `bigint`, as in
Postgres; they are omitted from the aggregate column. Which aggregates are
admitted is in [Aggregates that are not supported](#aggregates-that-are-not-supported).

### The types of the columns Trellis creates

A passthrough and a 1-1 target's key columns take their source column's type
at define, with no type modifier (a passthrough an `ALTER TRANSFORM … ADD` adds
takes it the same way). A `numeric(10,2)`, a `timestamp(3)`, a `char(5)`, a
`bit(8)`, a `varchar(40)` and an `interval(3)` column are each copied as
`numeric`, `timestamp`, `bpchar`, `"bit"`, `character varying` and `interval`.
A 1-1 target's key columns keep the source column's collation; a passthrough
takes the database default. A modifier constrains what the source can
hold. It plays no part in a comparison, a join or an index, and Postgres rounds
silently when it assigns a value into a `numeric(p,s)`, `timestamp(p)`,
`timestamptz(p)`, `time(p)`, `timetz(p)` or `interval` column, so a copy that
kept the modifier would lose values after a catalog-only widening that fires no
trigger. The type is the source column's type OID, rendered schema-qualified
whatever the session's `search_path`, by one function (`defs::copy_type`) that
every column Trellis creates and every cast to one goes through
([ADR-0020](decisions/0020-type-identity.md)). So `\d` on a target shows no
modifiers. A 1-1 copy holds the source's exact rendering: a `numeric` rewritten from
`1.25` to `1.2500`, an `interval` from `'1 day'` to `'24 hours'` and a float
from `-0` to `0` reach the copy, though each pair is equal as a value
([ADR-0020](decisions/0020-type-identity.md)). A `GROUP BY` key's column (in the target and its hidden table) takes its value family's type: `integer` or `bigint` by width, `text` for any
string, unconstrained `numeric`, a temporal type at full precision. A `char(n)` key
therefore holds `'ab'`, not `'ab  '`. A field
reads a `char(n)` or `name` key as its source type, as Postgres's `GROUP BY`
does, so `ch = 'ab  '` ignores trailing blanks. `OCTET_LENGTH` of such a key
read as `char(n)` would see the missing blanks, so it is refused
([T0246](errors.md#t0246-charkeypaddingfunction)). A `JOIN`
holds its `GROUP BY` and `ON` columns in each column's type and collation, in
its target and its hidden tables, with no modifier.

Two `JOIN` `ON` columns pair when they have the same type (`text` and
`varchar` count as one type) and the same deterministic collation. A type
modifier never counts: a `varchar(10)` column pairs with a `varchar(50)`, a
`text` or a Trellis target's unbounded copy of one, and a `timestamp(0)` with a
`timestamp(3)`, because the modifier plays no part in a comparison, and the
key lookups cast to the unbounded type, so no key is truncated. So widening
one side's modifier, which is routine, pauses nothing; a narrowing that
re-renders the stored keys pauses as any key column's does. `integer` against
`bigint` doesn't pair, because Trellis never casts a join key
([ADR-0020](decisions/0020-type-identity.md)).

A calculated field's column and an aggregate's or a `JOIN`'s field column
take the type define's inference gives their expression: `SUM` over an
`integer` is `bigint`, `AVG` over one is `numeric`.

None of them changes type when the source column does, with one exception:
an integer or float *width* (`integer` to `bigint`, `real` to `double
precision`, `bigint` to `numeric`), which has no unmodified form to copy as. A
change of any modifier (a wider or narrower `numeric` precision or scale, a
temporal or `interval` precision, a `char(n)` or `bit(n)` length, a `varchar`
bound or its move to `text`) changes no copy, and a widening of one needs no
pause and no rebuild. A change that re-renders the stored values (a `char(n)`
length, a `bit(n)` rewrite, a `numeric` scale, a narrower precision) rebuilds the
column's readers, or pauses one that keys by it, except that a wider `numeric`
scale pauses no `GROUP BY` key: its group rows keep the text they were written
with, which is still an equal value
([Numeric and floating point](#numeric-and-floating-point)). A width change pauses the
transforms that own the column, and `RESUME` re-types every column to the type
define would give it from the live schema before it rebuilds
([transforms — Supported sources and targets](transforms.md#supported-sources-and-targets)).
The re-type honours the operator's `statement_timeout`: a rewrite it cancels three times
ends the resume, and the transform stays paused with the remedies in its
`capture_failure` ([recommendations](recommendations.md#statement_timeout)).

## Text rendering

Trellis moves every value as text and matches keys by exact text, so a type is
usable as a key only when its text is a bijection with its `=`: one rendering
per value, and every value with one rendering. Two things keep renderings
deterministic.

**Pinned output settings.** Every connection Trellis opens, and every capture
function (as its own `SET` clauses), pins `DateStyle = 'ISO, YMD'`,
`bytea_output = 'hex'`, `extra_float_digits = 1`, `IntervalStyle = 'postgres'`,
`TimeZone = 'UTC'`, `lc_monetary = 'C'`, `standard_conforming_strings = on` and
`xmloption = 'content'` (`pool::DETERMINISTIC_TEXT_OUTPUT_GUCS`). A capture
image therefore does not depend on the writing session's settings, and a value
captured and the same value read back are rendered alike
(`trellis/tests/capture/capture_parity.rs` pins one column of each family against a
golden fixture).

**One renderer.** A capture image and a live re-read of a row render a column
with `format('%s', col)`, which calls the type's output function (the re-read
as a per-column `jsonb_build_object`, never a bare `to_jsonb(t.*)`, which
spells `timestamp` and `timestamptz` differently). Other reads (a key, a
comparison) may use `col::text`. For nearly every type `::text` is the output
function. The exceptions are types with a `pg_cast` row to `text`:

- `boolean`: `boolout` gives `t`/`f`, the cast gives `true`/`false`.
- `inet` (and `cidr`, which shares the cast function): `inet_out` omits the
  `/32` of a bare host address, `network_show` prints it. `cidr_out` never
  omits the prefix, so `cidr` has one spelling; `inet` has two.
- `char(n)`: the cast strips the trailing blanks the output function keeps.

These types have two spellings of one value, so they are refused as join
and primary keys. They are allowed as `GROUP BY` keys because an aggregate never
matches a group by its text: it compares typed group columns, and the type's
input function accepts both spellings
(`'192.168.1.5'::inet = '192.168.1.5/32'::inet`).

Each of the following is a per-type consequence of those two rules.

## Collation

String comparison follows the column's collation, which Trellis does not track
per value. So:

- **Key columns need a deterministic collation.** Trellis matches keys by exact
  text, but a nondeterministic collation's `=` (an ICU collation with
  `deterministic = false`) treats strings that differ as equal. The rule covers
  a source's primary key, each `GROUP BY` key and each `JOIN` `ON` column,
  and is refused at define time with an error
  naming the column and collation. A deterministic non-default collation such
  as `"C"` is fine. A 1-1 target's key columns take the source key's
  collation; an aggregate target's take the database default, which is always
  deterministic.
- **`STRPOS` and `REGEXP_COUNT` need a deterministic collation** on the column
  they read, directly or through `COALESCE` or another field. Postgres refuses
  them under a nondeterministic one (`STRPOS` only before version 18), while
  Trellis would compute them from the exact text. `CHAR_LENGTH` and
  `OCTET_LENGTH` accept any column.
- **Text comparisons need a deterministic collation** on the column they
  read (`=`, `<>`, `!=`, `IS [NOT] DISTINCT FROM`, `NULLIF`), directly or
  through `COALESCE`, a `CASE` result or another field: such a collation's `=`
  calls two different texts equal. `IS [NOT] NULL` accepts any column.
- **`char(n)`** is treated as `text` but is not on the key allowlist: its
  blank-padding is a hazard, not a volatility one. A string literal compared
  with one, or beside one in `COALESCE`, `NULLIF` or a `CASE`, is a `char(n)`,
  as Postgres types it: `ch = 'ab  '` ignores trailing blanks.

What happens when a collation changes after define is in
[capture drift](staging-and-claiming/capture-drift.md#a-re-typed-key-column-or-an-outgrown-copy),
and what that misses in known correctness gaps
([a nondeterministic one](known-correctness-gaps.md#a-read-column-given-a-nondeterministic-collation),
[`REGEXP_COUNT`](known-correctness-gaps.md#a-regexp_count-column-given-another-collation)).

## Exact integers

`smallint`, `integer` and `bigint` are `ValueType::Integer` with Postgres's
own overflow behaviour (`trellis/src/integer.rs`). `int4 + int4` is `integer`
and raises `22003` past range; `int4 + numeric` promotes to unbounded
`numeric`. `sum(int2|int4)` is `bigint`, `sum(int8)` is `numeric`, `avg(<int>)`
is `numeric`. `oid` is an
unsigned 32-bit integer with no arithmetic; its `oid_out` is canonical
decimal, so it is text-stable and a full key. Cross-checked against a live
server in `trellis/tests/defs/defs_exact_integers.rs`.

## Numeric and floating point

`numeric`/`decimal` is `ValueType::Numeric`. `1.0` and `1.00` are equal in
Postgres but render differently, so `numeric` is refused as a join key and
primary key. It is admitted as a `GROUP BY` key, where a group is one equal
value, as Postgres's own `GROUP BY` makes it: a group row holds one of the
equal values' texts. A group written as `1.25` stays `1.25` when a rewrite
re-renders the source's values as `1.2500`, and that is correct; a rebuild
doesn't rewrite a key whose rendering alone changed. A `MIN` or `MAX` over
`numeric` is likewise one equal value: `1.0` or `1.00`. `self_check` matches
an aggregate's and a `JOIN`'s groups, and compares their results, by the
type's `=` ([ADR-0013](decisions/0013-self-check-production-recompute-audit.md)).

A `SUM` or `AVG` over `numeric` (a column with or without a declared scale,
a `numeric` column of another transform's target, or an expression such as
`SUM(a * b)`, `SUM(CASE WHEN c THEN x ELSE 0 END)` or
`SUM(EXTRACT(dow FROM d))`) shows what Postgres's `sum()` and `avg()` show,
text included. A `SUM` shows the largest display scale among the group's
current values: `1.5` and `2.000` sum to `3.500`, and to `1.5` once `2.000`
leaves. An `AVG` divides that sum by the count, so its places follow the
sum's, as Postgres's do. `NaN`, and `Infinity` beside `-Infinity`, make both
`NaN`; one infinity alone is that infinity; once the value leaves, by a
delete, an update or a move to another group, they show the rest again. In
a `JOIN`, each value counts once per match, and not at all for a key with
none (`numeric(p,s)` refuses `Infinity` and `-Infinity` but admits `NaN`).
A running sum can do neither: it keeps the widest scale it ever held, and
can't subtract a special value back out. So the group's hidden row keeps the
finite values' sum, a count of values per display scale, and counts of
`NaN`, `Infinity` and `-Infinity`, in one map that leaves out the finite
values at the column's declared scale, so a `numeric(p,s)` column's map
stays empty while its values are finite
([ADR-0002](decisions/0002-async-data-flow.md#numeric-sums-count-their-scales-and-special-values)).
Checked in `trellis/tests/group_basis/group_basis_numeric_scales.rs` and
`trellis/tests/group_basis/group_basis_numeric_nan.rs`.

`real` and `double precision` are `ValueType::Float` (`trellis/src/float.rs`).
Postgres, not IEEE 754, is the oracle: `NaN = NaN` is true, `NaN` sorts above
`Infinity`, and `-0 = 0`. Operators follow Postgres's families: `real + real`
is `real`, a float mixed with anything else is `double precision`, a finite
overflow raises `22003` (as does a `*` or `/` that underflows to zero from
nonzero operands), `sum(real)` is `real`, `avg(real)` is
`double precision`. `COALESCE` resolves a `real`/`numeric` pair to `real`,
unlike the operators, and is modelled separately. `+`, `-`, `*` and `/` admit
a float mixed with an exact numeric. `>` admits a float against a bare number literal
(`f > 0.5`, `f > 1`) and refuses a float against any other exact numeric
([errors](errors.md#definition-checks)).
As in Postgres, the literal is cast to `double precision` and a `real` operand
is widened to `double precision`, so the comparison runs in `double precision`:
with `r = 0.1::real`, `r > 0.1` is true (the widened `r` is 0.10000000149...),
`r = 0.1` is false and `r > 0.1::real` is false. Floats are refused as every
key role. `-0` and `0` are equal but render as `'-0'` and `'0'`, which rules
out a join or primary key; a float `GROUP BY` key is not admitted yet. `SUM`
and `AVG` over a float are the exact sum of the values, rounded once to the
result type, with `NaN` and the infinities counted. This departs from
Postgres's `sum()`, which adds in scan order (`{1e20, 1, -1e20}` sums to 0
or 1; the exact sum is 1), adds `real`s
in `real`, and keeps a `-0` sum that the exact sum reads as `0`
([ADR-0002](decisions/0002-async-data-flow.md#float-and-interval-sums-are-exact)).
`extra_float_digits >= 1` is pinned for the
shortest-round-trip rendering `trellis::float::render` reproduces. Checked in
`trellis/tests/defs/defs_floats.rs`.

## Arithmetic

Operators follow Postgres's families, and a result type is the one
`CREATE TABLE AS` gives the expression (the conformance harness checks every
operator against a live server,
[the generative suite](generative-test-suite.md#expression-conformance)).

| Expression | Operands | Result |
|---|---|---|
| `a + b`, `a - b`, `a * b` | two integers | the wider integer (`smallint * smallint` is `smallint`) |
| | an integer and `numeric`, or two `numeric` | `numeric` |
| | two floats | the wider float (`real * real` is `real`) |
| | a float and anything else | `double precision` |
| `a / b` | at least one `numeric` or float | `numeric`, or the float rule |
| `a % b` | exact types only | two integers the wider integer, else `numeric`; the sign follows the dividend |
| `-a`, `ABS(a)` | any integer, `numeric` or float | the operand's type |
| `CEIL(a)`, `FLOOR(a)`, `TRUNC(a)` | `numeric`, `double precision` | the operand's type |
| `ROUND(a)`, `ROUND(a, n)`, `TRUNC(a, n)` | `numeric`; `n` an integer literal | `numeric`; rounds half away from zero, `TRUNC` toward zero |
| `CAST(a AS integer)` (or `int`, `int4`), `AS bigint` (or `int8`) | an integer of the same or a narrower width | the named integer; a cast to the operand's own type changes nothing |
| `CAST(a AS numeric)` (or `decimal`) | any integer or `numeric` | `numeric`; a `numeric` value keeps its digits (`1.50` stays `1.50`), and the result has no declared scale |

Prefix `-` binds tighter than every binary operator, and `*`, `/` and `%`
bind tighter than `+` and `-`. A minus before a number literal is one negative
literal typed by its value (`-2147483648` is an `integer`, as in Postgres,
not a negated `bigint`). An integer overflow, a division by zero and a float
overflow raise `22003` or `22012` for the row, as an overflowing `+` does. Where
Postgres would truncate, round differently by type or cast behind the user's
back (`integer / integer`, an integer or float argument to `ROUND`, `%` on a
float), define refuses the expression with a remedy
([errors](errors.md#definition-checks)).
Checked in `trellis/tests/expressions/arithmetic_key_spaces.rs` and
`trellis/tests/one_to_one/one_to_one_render.rs`.

## Comparison and logic

Comparisons, `AND`, `OR`, `NOT`, `IS [NOT] NULL`, the searched `CASE` and
`NULLIF` follow Postgres, which computes every value; define decides which
operand pairs are admitted and the type of the result (the conformance harness
checks each against a live server,
[the generative suite](generative-test-suite.md#expression-conformance)).

| Operands | `=`, `<>`, `!=`, `IS [NOT] DISTINCT FROM` | `<`, `<=`, `>`, `>=` |
|---|---|---|
| exact numerics (any integer width, `numeric`) | yes | yes |
| two floats (`real`, `double precision`) | yes (`NaN = NaN` is true, `NaN` sorts above every number, `-0 = 0`) | yes |
| a float and an exact numeric | refused (Postgres rounds the exact side to a float), except a bare number literal against a float | refused, same exception |
| one temporal type on both sides: `date`, `timestamp`, `timestamptz`, `time`, `timetz` | yes | yes |
| two different temporal types | refused | refused |
| `boolean`, `uuid` against their own type | yes | yes |
| `text` against `text` | yes, under a deterministic collation ([collation](#collation)) | refused (collation order) |
| any other pair or type | refused | refused |

A comparison, `IS [NOT] NULL`, `AND`, `OR` and `NOT` give `boolean`; `AND`, `OR`
and `NOT` take `boolean`, and `IS [NOT] NULL` takes any type. A `boolean`
field is a `boolean` column in the target and another field may read it.
`CASE` unifies its `THEN` and `ELSE` results as `COALESCE` unifies its
arguments (two integers the wider, an exact numeric with a float the float,
otherwise `numeric`; other types must match), and is `NULL` where no
condition holds and there is no `ELSE`. `NULLIF(a, b)` has `a`'s type for any
pair `=` admits, except where Postgres casts `a` to compare (an integer with
a `numeric`, an exact numeric with a float), which is refused. In an aggregate
argument, `COUNT(CASE WHEN c THEN 1 END)` and an integer `SUM(CASE WHEN c THEN
qty ELSE 0 END)` are admitted, and so are `SUM` and `AVG` of a `CASE` over a
`numeric`, which show the scale Postgres shows ([above](#numeric-and-floating-point)).

`TRUE` and `FALSE` are `boolean`. A `NULL` has no type of its own and takes
the one Postgres gives it from its context, so the target column has the type
`CREATE TABLE AS` gives the same text: beside an operand of type `t`, a `NULL`
is a `t` when an operator takes `t` on both sides (`int_col + NULL` is
`integer`, `smallint_col + NULL` is `smallint`, `date_col - NULL` is `integer`,
`text_col = NULL` is `boolean`), and two `NULL`s of a comparison are `text`;
among `CASE` results and `COALESCE` or `NULLIF` arguments it takes the others'
type, and `text` when they are all `NULL`; under `AND`, `OR`, `NOT` and as a
`WHEN` condition it is `boolean`; and `CAST(NULL AS <type>)` gives it any type
an expression here has a value of (`smallint`, `integer`, `bigint`,
`numeric`, `real`, `double precision`, `text`, `boolean`, `uuid`, `date`,
`time`, `timetz`, `timestamp`, `timestamptz`, `bytea`, `oid`, `inet`, `cidr`, `macaddr`,
`macaddr8`, `varbit`, `jsonb`). A field that is only `NULL` is a `text`
column; a field that reads it is computed from the literal, as Postgres
would read the inlined text (`NULL AS z, COALESCE(z, 1) AS n` makes `n` an
`integer`). Where Postgres finds a `NULL` ambiguous, or types it by its
function-candidate rules (a function or aggregate argument), define refuses it
([errors](errors.md#definition-checks)).
Checked in `trellis/tests/expressions/logic_key_spaces.rs`, `trellis/tests/expressions/null_literal_key_spaces.rs`,
`trellis/tests/one_to_one/one_to_one_render.rs` and the harness.

### `IN` lists

`x IN (a, b)` admits each element where `x = a` is admitted; `BETWEEN`'s bounds
are its two comparisons. Postgres compares an element that reads a column with
its own `=`, but two or more that read none at one common type of `x` and
those elements. Which elements read a column depends on how fields inline, so
a list of two or more is refused where the two readings can differ:

| List | Common type | Each `=` | Admitted |
|---|---|---|---|
| a `real` beside a number literal, `x` not `double precision` | `real`: the number rounds | `double precision` | refused |
| a `NULL` `x`, a string beside an element of another type | the elements': the string converts to it | `text` | refused |
| a `char(n)` or `name` `x`, an element of another string type | `x`'s type: padding ignored, `name` truncated | `text` | refused |
| any other pair `=` admits | agrees with each `=` | | yes |

## Dates and times

Date and time expressions follow Postgres, which computes every value; define
admits only the `IMMUTABLE` forms whose result type follows from their
operand types (the conformance harness checks each against a live server,
[the generative suite](generative-test-suite.md#expression-conformance)).

| Expression | Operands | Result |
|---|---|---|
| `d + n`, `n + d`, `d - n` | a `date`, a `smallint` or `integer` day count | `date` |
| `d1 - d2` | two `date`s | `integer`, the days between |
| `DATE_TRUNC('<unit>', ts)` | a `timestamp`; `<unit>` a literal: `microseconds`, `milliseconds`, `second`, `minute`, `hour`, `day`, `week` (to Monday), `month`, `quarter`, `year`, `decade`, `century`, `millennium` | `timestamp` |
| `EXTRACT(<field> FROM d)` | a `date`; `year`, `quarter`, `month`, `week`, `day`, `dow`, `isodow`, `doy`, `isoyear`, `decade`, `century`, `millennium`, `epoch` | `numeric` |
| `EXTRACT(<field> FROM ts)` | a `timestamp`; the date fields and `hour`, `minute`, `second`, `milliseconds`, `microseconds` | `numeric`; `epoch` is seconds since 1970-01-01 00:00 with no zone |
| `tz AT TIME ZONE 'UTC'` | a `timestamptz`; the literal `'UTC'` only | `timestamp` |
| `CAST(d AS timestamp)` | a `date` or a `timestamp` | `timestamp`; a `timestamp` keeps its fractional digits |

`EXTRACT` is an unconstrained `numeric`, which `SUM`, `AVG` and `COUNT` take; a
bucket for an aggregate is a 1-1 field
(`DATE_TRUNC('month', ts) AS bucket`, `EXTRACT(year FROM d) AS yr`) that an
aggregate over its target groups by (`timestamp` and `numeric` are `GROUP BY`
key types). `infinity` and `-infinity` follow Postgres. `d + n` past
5874897-12-31 or before 4714-11-24 BC, `d1 - d2` with an infinite date and a
`CAST` of a date past 294276-12-31 raise `22008` for the row, which is
quarantined like any data error. A constant that does fails every row the
same way: define doesn't evaluate constants
([expressions](expressions.md#arithmetic)).

What each form reads: none of these reads `DateStyle`, `IntervalStyle` or
`TimeZone` (the pins above stay). `AT TIME ZONE 'UTC'` parses its zone name
under `timezone_abbreviations`, which every Trellis session pins to
`Default` (`pool::EXPRESSION_INPUT_GUCS`). Where Postgres would silently pick
a `STABLE` overload that reads `TimeZone`, produce an `interval`, or read the
time zone database, define refuses the expression with a remedy
([errors](errors.md#definition-checks)).
Checked in `trellis/tests/expressions/date_key_spaces.rs`,
`trellis/tests/one_to_one/one_to_one_render.rs` and the harness.

## Temporal types

`date`, `time`, `timetz`, `timestamp` and `timestamptz` are keys in every
role, `GROUP BY` and primary key included (`temporal::is_text_stable`).

- `date_out` under the pinned `DateStyle` is a bijection (wide years, an
  explicit ` BC` suffix, `infinity` spellings). `time_out` and `timetz_out`
  read no setting. `timetz`'s `=` is identity on the stored `(time, zone)`
  pair, which is exactly what it prints.
- `timestamptz` is a bijection on the instant because `TimeZone` is pinned to
  `UTC` on both the pool and the capture function.
- `timestamp` and `timestamptz` are the two types where bare `to_jsonb`
  disagrees with `::text` (a `T` separator), which is why no engine read uses
  it. `defs_temporal.rs` sweeps the whole key allowlist for render agreement.
- **`interval`** is refused as a join and primary key: `'24 hours' = '1 day'`
  is true but they render differently, and no renderer fix helps. It is not
  admitted as a `GROUP BY` key yet. `SUM(interval)` is the
  exact fieldwise sum and raises `interval out of range` only when the final
  value is, where Postgres's `sum()` raises by scan order; `AVG(interval)`
  is Postgres's own division of the exact sum, so it is Postgres's `avg()`
  wherever the sum is in range
  ([ADR-0002](decisions/0002-async-data-flow.md#float-and-interval-sums-are-exact)).
- Typed literals exist for `DATE`, `TIMESTAMP`, `TIME` and `TIMETZ`, not
  `TIMESTAMPTZ` (no canonical-form checker) or `INTERVAL` (`interval_in` reads
  `IntervalStyle`). The text must be in Postgres's canonical output spelling.

`crate::temporal` classifies each family's text stability. Checked in
`trellis/tests/defs/defs_temporal.rs`.

## `bytea`

`byteaout` under the pinned `bytea_output = 'hex'` is a bijection (`\x` plus
lowercase hex), with no second renderer, so `bytea` is a key in every role. The typed
literal must be canonical lowercase hex. Checked in
`trellis/tests/defs/defs_bytea.rs`.

## `boolean`

`ValueType::Boolean`. Two spellings (see [Text rendering](#text-rendering)):
refused as join and primary key, admitted as a `GROUP BY` key.
`bool_and`/`bool_or` are refused at define
([#1118](https://github.com/salesforce-misc/trellis/issues/1118)): the
aggregate's current one-bit value cannot tell which of two different deletions
happened (deleting the `false` of `{false, true, true}` makes `bool_and` true;
deleting a `true` leaves it false). Checked in `trellis/tests/defs/defs_boolean.rs`.

## Network addresses

- `cidr`, `macaddr` and `macaddr8` have one `::text` spelling (the latter two
  normalize every input form to lowercase colon-grouped) and are full keys.
- `inet` has two spellings: refused as join/primary key, admitted as a
  `GROUP BY` key.
- Typed literals exist for `INET`, `CIDR`, `MACADDR` and `MACADDR8` in
  `network_show`'s always-explicit-prefix spelling. The IPv4-compatible IPv6
  form (`::192.168.1.1`) is rejected rather than risk mis-canonicalizing it.

Checked in `trellis/tests/defs/defs_netaddr.rs`.

## Bit strings

Neither `bit` nor `bit varying` has a second renderer, and both are join and
primary keys. They differ on DDL: a bare
`bit` declares `bit(1)`, which truncates, while a bare `bit varying` is
unconstrained. So a role that must declare a new column or cast from the bare
type is `bit varying` only: `GROUP BY` key and typed literal (`VARBIT`). Join
and primary keys reuse the existing column's own concrete type, so both work.
`bit_and`/`bit_or` are refused at define
([#1118](https://github.com/salesforce-misc/trellis/issues/1118)): deleting
different rows from the same group yields different results from one starting
value. Checked in `trellis/tests/defs/defs_bit.rs`.

## `jsonb`

`jsonb_out` canonicalizes object key order, but not embedded number scale:
`'{"a": 1}'::jsonb = '{"a": 1.0}'::jsonb` is true while the two render
differently. So `jsonb` is refused as every key role. The typed literal
`JSONB` must be in canonical spelling (sorted keys, no exponent notation,
canonical string escapes); it is rejected rather than normalized.

`JSONB_AGG` is refused at define
([#1040](https://github.com/salesforce-misc/trellis/issues/1040)). `json` has
no `=` and is never a key. Checked in `trellis/tests/defs/defs_jsonb.rs`.

## Enums

An enum type is identified by its OID ([ADR-0020](decisions/0020-type-identity.md)).
Each definition records the OID of every enum it reads beside the
schema-qualified name it casts by (`enum:<schema>.<type>`). Two distinct enum
types are distinct `ValueType`s, and two columns of different enum types are
never joinable.

- `enumout` is a bijection with no second renderer. Enums are join, `GROUP BY`
  and primary keys; the join/primary-key check reads the type's `typtype` from the catalog
  rather than a static list.
- There is no typed-literal syntax: a literal's keyword would be a per-schema
  identifier. A string literal beside an enum column under an equality or in
  an `IN` list is read as a value of the enum, as in Postgres
  ([expressions](expressions.md#comparison-and-logic)).

Postgres refuses a `DROP TYPE` of an enum while a column Trellis created
uses it, and the retype or drop of the source column that has to come first
pauses the definitions that read it, so the drop can follow their `RESUME`
or `DROP TRANSFORM`.

Renaming the type (`ALTER TYPE … RENAME TO`) or moving it to another schema
(`… SET SCHEMA`) is followed in place, whenever it happens: before the
staging worker's first pass over a new definition, or while the definition,
or the one whose target it reads, is paused. The type keeps its OID and every
value, so the worker's capture pass, on finding an OID a definition recorded
under another qualified name now, records the new name where Trellis casts by
it and releases the keys a drain held for the old name. Nothing pauses or
rebuilds. A logical dump and restore gives every type a new OID: the restore
pauses every definition, the pass compares none of their recorded OIDs, and
`RESUME` records the new ones. `pg_upgrade` keeps them.

Renaming a value (`ALTER TYPE … RENAME VALUE`), or re-typing a column from
one enum to another (`ALTER COLUMN … TYPE other_enum USING …`), pauses every
definition that reads the column, whatever the place: passthrough, key,
`GROUP BY`, `JOIN` column or an input to a calculated field. Trellis keeps
values as label text (staged changes, held keys, a 1-1 ledger's keys), and
that text no longer names a value of the type. `capture_failure` names the old
and new label or type. `RESUME` rebuilds the target from the source, from
empty for a target keyed by an enum source key, so it reads `backfilling`
until it converges. Adding a value (`ADD VALUE`) changes no label and pauses
nothing. How the pass finds each and what `RESUME` waits for is
[capture drift](staging-and-claiming/capture-drift.md#an-enum-value-relabelled).
A re-type from an enum to `text` keeps each label as a value and is handled as
any other re-type.

## `MIN` and `MAX`

A plain aggregate (not a `JOIN`) keeps `MIN` and `MAX`: a group stores each
extreme, an insertion moves it, and a retraction that removes it re-reads the
group's extreme from the source with one index probe
([ADR-0002](decisions/0002-async-data-flow.md#min-and-max-recompute-on-retract)).
Define requires that index, on the `GROUP BY` columns then the argument, and
refuses the rest of what it can't keep
([transforms — Supported sources and targets](transforms.md#supported-sources-and-targets)).

The argument is a plain source column of type `smallint`, `integer`,
`bigint`, `numeric`, `real`, `double precision`, `date`, `time`, `timestamp`,
`timestamptz`, `interval` or `oid` (`UnsupportedExtremeArgument` for any
other). `text` and `varchar` are among the refused: a collatable argument
would need the hidden extreme and the probe to agree on a collation. The result has the argument's type,
without a modifier
([The types of the columns Trellis creates](#the-types-of-the-columns-trellis-creates)). `NULL` arguments
are ignored, and a group whose arguments are all `NULL` has a `NULL`
extreme, as in Postgres.

Some of these types have values that are equal but print differently: `1.0`
and `1.00` in `numeric`, `-0` and `0` in a float, `'1 day'` and `'24 hours'`
in `interval`. An extreme is then one of the equal values, as Postgres's own
`min()` returns one of them, and its text may differ from what a fresh
`GROUP BY` shows. `self_check` compares it by the type's `=`, so that is no
divergence
([ADR-0013](decisions/0013-self-check-production-recompute-audit.md#comparison-semantics-exact-text-for-1-1-equal-values-for-aggregates-and-joins)).

## Aggregates that are not supported

An aggregate or `JOIN` transform admits `COUNT(*)`, `COUNT(col)`, and `SUM` or
`AVG` over a number or an `interval`: the aggregates Trellis keeps exact from
each change alone. A plain aggregate (not a `JOIN`)
also admits `MIN` and `MAX` over the types the matrix marks, which re-read the
source when a group's extreme is deleted ([`MIN` and `MAX`](#min-and-max)).
Every other aggregate is refused at define, named by its family
([errors](errors.md#definition-checks)): `MIN`/`MAX` on a `JOIN`,
`bool_and`/`bool_or`/`bit_and`/`bit_or`, `SUM`/`AVG` over another type, and
`array_agg`/`string_agg`/`jsonb_agg`.

## Typed literals and casts

A calculated field can spell a constant of a type that has no literal syntax
of its own: `DATE '2024-01-01'`, or the equivalent `CAST('2024-01-01' AS
date)`. The accepted keywords are `DATE`, `TIMESTAMP`, `TIME`, `TIMETZ`,
`BYTEA`, `OID`, `REAL`, `DOUBLE PRECISION`, `INET`, `CIDR`, `MACADDR`,
`MACADDR8`, `VARBIT` and `JSONB` (`defs::typed_literal::TYPED_LITERALS`). The
literal's text must be in the type's canonical Postgres output spelling, which
also makes the literal's spelling agree with Postgres's rendering byte for byte. A
`CAST(<expr> AS <type>)` over a non-literal admits only the lossless integer
widenings and an integer, `numeric` or `timestamp` cast to its own type ([Arithmetic](#arithmetic)), and a `date` to `timestamp` ([Dates and
times](#dates-and-times)), with Postgres's `int`, `int4`, `int8` and
`decimal` accepted as spellings of the target (and only there); every other one
is refused by name. See
[ADR-0004](decisions/0004-transform-definition-grammar.md#typed-literals-spell-constants-in-canonical-postgres-form).

## Immutability

`pg_proc.provolatile` is the ground truth, and several intuitions are wrong:

- `money` comparison is immutable but `cash_out` is `STABLE` (`lc_monetary`).
  The pin to `C` makes a passthrough column render identically everywhere;
  it is still refused as a key or computed value. Use `numeric`.
- `date_out`, `timestamp_out`, `timestamptz_out` and `interval_out` are
  `STABLE` because they read a setting; the pins above make them
  deterministic in Trellis. `time_out` and `timetz_out` read no setting.
- `date_in`/`timestamp_in` are `STABLE` because they accept relative spellings
  (`'today'`); only canonical ISO literals are admitted.
- `text`/`varchar` comparisons are `IMMUTABLE` in Postgres despite collation
  sensitivity; Trellis's own bar is a deterministic collation (see
  [Collation](#collation)).
- `jsonb_in`/`jsonb_out` are immutable.
- `xml`, `tsvector` and `tsquery` have no useful immutable equality or
  ordering.

## Unreferenceable types

A column whose type the registry can place in none of the families above (an
array, range, composite, domain, geometric or extension type such as `citext`)
is `PgType::Unrecognized`. It is captured as text, but it is kept out of the
validator's view (`Trellis::source_columns`), so a definition that names it
fails with an ordinary unresolved-column error. This applies to a source's
primary key too.

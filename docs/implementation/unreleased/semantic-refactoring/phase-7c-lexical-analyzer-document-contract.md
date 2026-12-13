# Phase 7C lexical analyzer and logical-document contract

Status: Implemented for target runtime version 1

Authority: Technical Design Baseline 2.1,
[`phase-7-native-lexical-core-implementation-plan.md`](phase-7-native-lexical-core-implementation-plan.md),
and the frozen
[`phase-7a-lexical-target-format-contract.md`](phase-7a-lexical-target-format-contract.md)

Permanent fixture:
`internal/search/reference/testdata/lexical_analyzer_document_contract_v1.json`

## Serving boundary

The runtime and logical documents in this tranche are target-build foundations.
The legacy analyzer, parser, storage and `SearchService` remain the serving
path. No target analyzer is selected by a retrieval request and no target
logical document is published as serving evidence.

## Runtime identity and Unicode policy

The runtime contract is `mycel-lexical-analyzer-runtime-v1`. Its compatibility
fingerprint binds the persisted analyzer-version structural fingerprint, exact
index/search pipelines, Go Unicode table version and runtime contract identity.
A Unicode table change therefore requires explicit compatibility review and a
new target generation; it cannot silently reuse an older generation.

Input must be valid UTF-8 and is limited to 16 MiB per invocation. The runtime
also admits at most 524,288 mapped runes, rejecting source or character-filter
expansion before unbounded allocation. Character filters run in declared order,
then output is normalized to Unicode NFC, then the tokenizer and token filters
run in declared order. Offsets always refer to
byte ranges in the original UTF-8 source value. A normalized or mapped token
may cover the complete original byte span that produced it.

The only accepted offset unit is `UTF8_BYTES`. Position increments preserve gaps
left by removed stop words. Repeated source values have independent value
ordinals; target phrase evaluation never crosses a value or lexical-field
boundary.

## Components and parameters

Runtime compilation fails closed for unknown implementations, wrong component
kinds, duplicate component IDs, unsupported parameters or parameter values.
There is no provider-defined executable code.

Character filters:

- `html_strip`: no parameters; removes bounded tag forms, decodes standard HTML
  entities and preserves original-source offset spans.
- `mapping`: exactly one `mappings` string-list parameter. Entries use
  `source=>replacement`; sources are unique, bucketed by first rune and
  longest-match-first. At most 1,024 entries, 4,096 bytes per entry and
  4,194,304 rune comparisons per invocation are admitted.

Tokenizers:

- `standard`: contiguous Unicode letter/digit tokens.
- `keyword`: one complete NFC-normalized source-value token, including internal
  whitespace and punctuation. The built-in lowercase filter defines the
  version-one exact keyword normalization policy.
- `technical`: preserves a complete technical identifier containing letters,
  digits and `._-/+#:@`, and emits deterministic delimiter, camel-case,
  acronym and digit-to-letter constituents. The complete identifier and first
  constituent share a position; later constituents advance monotonically.

Token filters:

- `lowercase`: deterministic Unicode lowercase conversion; no parameters.
- `stop`: exactly one of `language` (`english` or `french`) or a bounded explicit
  `words` string list. Explicit words admit at most 1 MiB in aggregate.
- `stemmer`: exactly one `language` (`english` or `french`). Runtime version one
  uses the checked-in conservative deterministic suffix rules; changing those
  rules requires a new runtime contract.
- `asciifolding`: optional boolean `preserve_original`; NFD combining marks are
  removed while source offsets remain unchanged.

The multilingual built-in remains deferred. Runtime version one never guesses a
language from source text.

## Built-ins

The five immutable catalog seeds compile through the same runtime used for
custom persisted pipelines:

| Catalog key | Pipeline |
|---|---|
| `myceldb.standard.v1` | standard tokenizer, lowercase |
| `myceldb.keyword.v1` | keyword tokenizer, lowercase |
| `myceldb.english.v1` | standard tokenizer, lowercase, English stop, English stemmer |
| `myceldb.french.v1` | standard tokenizer, lowercase, French stop, French stemmer |
| `myceldb.technical.v1` | technical tokenizer, lowercase |

All five emit positions and UTF-8 byte offsets. Catalog creation now validates
complete runtime parameter contracts before marking a version ready. Existing
persisted versions that cannot compile are rejected by target index-version
resolution without affecting legacy serving.

## Stable logical documents

A compiled logical-document plan binds one immutable lexical index version to:

- stable projection UUID and entity kind;
- stable lexical/source field UUIDs;
- exact index/search analyzer-version IDs and compatibility fingerprints;
- source field type/cardinality;
- schema mode and accepted permissive wildcard identity.

The logical document UUID is UUIDv5-style deterministic identity over projection
UUID, owner entity kind and owner entity UUID. It is independent of display
paths, schema field names, labels and the index version number.

Target documents read only `CanonicalFields` stable data-reference entries.
They never inspect node `Content`, node `Props`, direct public bucket names or
legacy path fallbacks. Declared source fields must be schema string fields.
Repeated fields retain authoritative array order. Multiple lexical fields may
analyze the same source field with different immutable analyzer versions.

A deterministic permissive wildcard UUID is derived from domain UUID and entity
kind. It is accepted only when the schema mode is permissive. It reads canonical
dynamic property and payload references in stable data-reference/key order,
recursively emits string leaves, and excludes dynamic meta values. Strict and
warn schemas reject the wildcard.

Logical documents retain only identities, revision evidence, field lengths,
value ordinals and analyzed terms/positions/offsets. They do not retain a second
copy of source text. Keyword terms may intentionally equal the normalized
source value because exact keyword identity is itself indexed data.

## Admission and failure behavior

Builds fail before unbounded analysis when canonical field counts, values,
source bytes, token counts, fields or transient document bytes exceed the frozen
Phase 7A ceilings. Invalid UTF-8, schema cardinality mismatch, non-string values,
unavailable analyzer versions and missing required analyzer features fail
closed. Error messages identify contracts and stable IDs but do not include
source values or analyzed token content.

Deterministic plan fingerprints and document digests are pinned in the permanent
reference fixture. Display-name changes do not affect either fingerprint.

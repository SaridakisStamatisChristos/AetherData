# AetherData — Master Implementation Handoff v1.0

**Wave IV / 02 of 06 · Engineering & Research Infrastructure · 2026-12-07**

**Target (proposed):** https://github.com/SaridakisStamatisChristos/AetherData  
**Predecessor:** AetherMesh. **Successor:** AetherExperiment.  
**Authority:** Developer specification only; inspect the actual repository before implementation. This document does not assert repository creation, code implementation, benchmark execution, CI or release qualification.  
**Release:** A–F, 30 mandatory subcampaigns. **Advanced:** G–L, 30 subcampaigns. All 60 initially OPEN.

## 1. Product decision and ownership

Build an independent local-first, CPU-capable scientific data engineering workstation. A scientist should import imperfect datasets, inspect their schema and quality, declare units and time semantics, construct validated transformations, review changes and export portable datasets plus complete provenance without writing source code. Preserve a clear distinction between original observations, inferred metadata, transformed values and model estimates. The application is not a spreadsheet replacement, general-purpose database administration client, arbitrary-code notebook, scientific simulator or inferential statistics workstation.

AetherStatistics owns inference, estimation and statistical model selection. AetherEconomics owns economic definitions, models and causal designs. AetherExperiment will own experiment scheduling, design and parameter campaigns; AetherWorkflow will own cross-tool orchestration; AetherNotebook will own executable scientific notebooks. AetherData owns typed datasets, tabular transformations, data quality, metadata, deterministic lineage and portable exchange. Consumers need only neutral documented artifacts; no other Aether repository is imported, installed, modified or used as a release prerequisite. Do not copy their internal implementations.

### User workflow
1. Import an explicitly supported local dataset and preview parsed rows, field types, missing tokens and rejected records. Confirm schema rather than silently accepting heuristic inference.
2. Declare physical units, role, keys, time zones, decimal precision, categories and quality rules. Save the original bytes and immutable normalized snapshot.
3. Profile values, distributions, missingness, duplicate keys and anomalies; view auditable warnings, not automatic diagnoses of data errors.
4. Construct a sequence or DAG of allowlisted transformations with typed parameters: filter, select, cast, derive, join, aggregate, reshape, resample, interpolate and explicit missing-data handling.
5. Preview effects, resource estimates, schema changes, row counts, lineage, invalid records and quality results. Run locally, compare snapshots and commit a new immutable revision only on accepted completion.
6. Export a neutral dataset, schema, report and replayable research bundle; load without internet or ecosystem software.

### Mandatory A–F envelope
- Tabular data only: flat nullable Boolean, signed int64, unsigned int64, finite float64, decimal128 with declared precision/scale, UTF-8 string, binary (Parquet/Arrow only), date32 and microsecond timestamps with declared naive or timezone-aware semantics; categorical labels and stable domain metadata. No arbitrary Python object columns or silent nested-type flattening. Unsupported logical types rejected with an actionable diagnostic and original bytes retained where safe.
- Local CSV/TSV, JSON Lines (flat scalar records), Arrow IPC file/stream and Parquet single-file import/export. Canonical project + manifest + typed columnar artifacts. Explicit format-specific loss policy; CSV is not inherently lossless and must carry a schema/null/escaping sidecar for lossless supported subset. No Excel macro handling, arbitrary database connection, HDF5/NetCDF, cloud connectors or unrestricted SQL in core.
- Strict schema, provenance, immutable project revisions, reproducible transformations; null handling, profiling, quality rules, explicit unit conversion, table joins, aggregation, wide/long reshape, time-series preparation, deterministic split and bounded descriptive summaries. Local browser workbench, Python SDK and CLI share one semantic engine.
- Native Python 3.11/3.12 on x86-64 Windows and Ubuntu, CPU only, offline after installing dependencies. Real local installation and browser tests. No mandatory GPU, account, SaaS, remote API, network database, commercial driver or external runtime.

## 2. Technology decisions and licensing

Recommended source-layout Python with PyArrow (canonical typed interchange and Parquet/IPC), Polars (lazy tabular transformations), NumPy/SciPy (bounded profiling and independent checks), Pydantic (strict typed plans), Matplotlib (static reports), and a local browser using bundled JS/CSS/Canvas/SVG. Pint or an audited finite unit registry may implement physical dimensions; use a fixed, versioned registry and explicit absolute-versus-difference temperature rules. No user-provided executable unit definitions. Avoid mandatory pandas dependency unless demonstrated useful; pandas can be a qualified optional SDK adapter or independent test oracle. Do not create two independent application semantics through separate engines. If the primary engine cannot faithfully support a declared decimal, timestamp or null rule, implement a narrowly scoped checked Arrow/Python operation or reject that operation/type combination explicitly before execution.

Pin qualified compatible versions at A1, with platform-resolved dependency inventories at F5. Do not assume latest is compatible. Polars streaming may fall back to in-memory execution; preflight memory, qualify supported plan classes, and do not claim hard memory bounds merely from enabling streaming. Arrow metadata and extension types are not trusted executable instructions; explicitly admit only supported types and prevent automatic extension-based behavior on untrusted inputs. DuckDB optional advanced adapter must disable external access and automatic extension installation/loading, operate on vetted in-memory registrations or separately scoped explicit paths, and accept only allowlisted typed query plans, never arbitrary untrusted SQL. A database setting is not a complete OS sandbox.

Source MIT recommended subject to rights review. Preserve all licenses and notices, inspect native/transitive dependency licenses and actual redistribution rights before distributing wheels with bundled dependencies. Core installation initially source/wheel + venv; do not claim standalone desktop installers. User datasets retain their own licenses and provenance; do not include private datasets in fixtures or public issue logs. Use original synthetic data and explicitly redistributable examples. No remote assets at startup.

Official references consulted during specification (not implementation evidence):
- Apache Arrow Parquet: https://arrow.apache.org/docs/python/parquet/parquet.html
- Arrow data types and Python API (verify selected version): https://arrow.apache.org/docs/python/api/datatypes.html
- Polars streaming execution: https://docs.pola.rs/user-guide/concepts/streaming/
- DuckDB security: https://duckdb.org/docs/stable/operations_manual/securing_duckdb/overview
- Pint offset units: https://pint.readthedocs.io/en/0.26/user/nonmult.html

## 3. Architecture and scientific contracts

```mermaid
flowchart LR
    RAW[Raw local bytes] --> ING[Bounded importer and schema review]
    ING --> DS[Typed immutable dataset]
    DS --> QC[Profiler and quality rules]
    DS --> PL[Typed transformation plan]
    PL --> EX[Preflight and shared execution engine]
    EX --> DS2[New dataset + lineage]
    DS2 --> QC
    DS2 --> X[Portable exchange / reports]
    DS2 --> P[Atomic revision store]
    P --> RE[Bundle replay / verification]
    UI[SDK / CLI / browser] --> PL
    UI --> QC
```

Recommended modules: `contracts`, `schema`, `units`, `ingest`, `storage`, `expressions`, `planner`, `transforms`, `joins`, `reshape`, `timeseries`, `profile`, `quality`, `lineage`, `projects`, `jobs`, `visualization`, `exports`, `bundles`, `cli`, `workbench`. Contracts -> scientific algorithms -> services -> interfaces. No UI import in core algorithms. Provide capability registry with operation ID/version, parameter schema, admissible types, failure conditions, deterministic ordering, unit propagation, cost estimation and documentation. No UI-specific calculations of scientific data.

### 3.1 Dataset model

`DatasetSchema`: schema_version, dataset ID/version, ordered unique stable field IDs and display names, logical data types, nullable flag, precision/scale, unit descriptor, semantic role, timestamp resolution/timezone, optional category domain (ordered only if declared), primary/candidate key and time-axis declarations, annotations and license metadata. Field names are UTF-8, length bounded, no duplicate names or collisions with reserved internal identifiers. Do not silently normalize names, Unicode or whitespace. Boolean is not numeric; integer is not automatically float. Avoid treating identifiers as quantities. Unknown or unspecified unit is distinct from dimensionless.

`Dataset`: schema, immutable ordered logical rows, stable internal row identity distinct from user business keys, Arrow/Parquet artifacts, semantic hash, row count, source provenance and operation lineage. Use explicit order rules: import source order; filter/project stable; stable sorting with recorded tie/null policy; joins order left ordinal then right ordinal for matches, unmatched right appended for full outer; grouping first encounter order or explicit deterministic key sort; reshape ordering declared. Never rely on backend hash-table iteration order. IDs deterministic from source identity and row ordinal; joins derive unique IDs from ordered parent pair and operation identity; aggregation derives from group key and operation identity. Row identity survives non-cardinality-changing transformations. For group/reshape lineage maintain reconstructable source mapping or bounded manifest references, not millions of embedded JSON IDs.

`ImportSpec`: raw hash, format, encoding, delimiter/quote/escape, header policy, decimal/grouping policy, null tokens, date format, timezone ambiguity policy, field mapping, error mode (`reject_all` default, explicit `quarantine_rows`), schema, source license. Preview and actual import use same parser and settings. Inference is advisory only. Preserve raw file bytes, logical record locations, parsed/rejected counts, rejected raw records with reasons and settings. Input filenames are labels, not paths for execution.

`Expression`: bounded typed AST of field references, typed literals, arithmetic, comparison, Boolean logic, conditional, explicit null predicates and allowlisted functions. No eval, exec, arbitrary Python, regex backreferences/unbounded pathological patterns, SQL fragments or dynamically loaded plugins. Static validation checks shape/types/units; record overflow, division by zero, invalid casts and domain errors. Default failure rejects operation rather than silent null; optional explicit null-with-diagnostics policy preserves row-level reason and counts.

`TransformPlan`: DAG or ordered operations with node IDs, operator ID/version, input artifact references, typed parameters, budget, expected schema and revision, seed where required. Validate acyclic graph and inputs before work; preflight cardinality and resource limits. `TransformResult`: status, output artifact/hash only if completed and valid, before/after counts, schema diff, diagnostics and error counts, lineage, execution settings, dependency versions, actual timings, resource observations and reproducibility signature. Distinguish invalid_input, unsupported, constraint_failed, conflict, numerical_failure, resource_limit, cancelled, interrupted, ok. A failed operation does not mutate HEAD or export partial rows as complete.

`Project`: content-addressed raw bytes, typed snapshots, operation plans, artifacts, revisions and parent links; named dataset references and expected revision ID. Atomic write temp + fsync where supported + replace, durable directory semantics where feasible. Locking across processes on Windows and POSIX, stale-lock recovery explicit. Immutable history; orphan temporary outputs recoverable or garbage-collected only through explicit operation. A crash must not promote incomplete manifest. Schema version migrations explicit and loss-audited; unknown versions rejected. Preserve original project before any migration.

### 3.2 Canonicalization and numerical semantics

Separate raw SHA-256, serialized file SHA-256 and semantic dataset digest. Parquet bytes depend on encoder/version/compression and must not be used as the sole content-equivalence criterion. Specify versioned canonical logical encoding: ordered schema with stable IDs, metadata allowlist, ordered rows, type tags, length-prefixed UTF-8/binary, little-endian fixed-width integers, signed decimal scaled integer, validity markers and normalized finite IEEE float64 (document whether negative zero is normalized; default normalize). Date as days since epoch; timestamp as exact int64 microseconds and declared timezone/naive tag. Hash streaming canonical records with domain-separated version header, not backend chunk boundaries; test different chunking/compression. Semantic digest includes units, category domains, logical order and row identity; source-provenance artifact has its own hash. An optional values-only digest may exclude identities but cannot replace project identity. Exclude machine path, wall clock and timing from semantic digest. Do not silently coerce arbitrary Arrow metadata into trusted schema.

Null is missing, distinct from zero, false, empty string and literal `NA` unless explicitly mapped. Core float values finite; NaN/Inf input must reject or explicitly map to null with reason counts and retained raw evidence. Distinguish null count from invalid input and quarantined rows. Never default-fill. All-null summaries undefined except counts; sample variance undefined for n<2. Report number observed and missing for every metric. Three-valued Boolean logic: TRUE AND NULL = NULL, FALSE AND NULL = FALSE, TRUE OR NULL = TRUE, FALSE OR NULL = NULL; NOT NULL = NULL. Filter keeps only TRUE by default with unknown count; optional keep-unknown policy explicit. Null joins default never match; no implicit empty/zero key equivalence. Null groups either explicit separate group or drop policy recorded. Arithmetic null propagation mandatory unless explicit coalesce.

Integer arithmetic detects overflow before cast/wrap; use checked widened intermediate or exact scalar fallback. Decimal arithmetic uses declared precision/scale and rounding (half-even default only when explicitly requested); detect overflow and inexact cast, avoid float intermediate. Float aggregations use stable summation (e.g. compensated/pairwise with recorded ordering), stable two-pass or Welford variance and scale checks; no nonfinite result presented as valid. Sample variance s² = sum((x-mean)²)/(n-1), population denominator n; standard deviation and quantile method recorded. Quantile default linear interpolation at h=(n-1)p among sorted observed values; report exact vs approximate. Pearson r computed from pairwise-complete rows with both n and undefined zero-variance handling; no implied causal interpretation. A bounded descriptive summary may support unweighted statistics initially, weighted statistics advanced. No arbitrary silently approximated statistics.

### 3.3 Units, categories and time

Units have dimension vector, scale, offset, semantic kind (absolute quantity, difference, ratio, count, currency, unknown) and registry version. Add/subtract compatible quantities with explicit conversion, never combine currencies without an explicit user conversion dataset and rate definition; currency conversion not core. Temperature T[K]=T[°C]+273.15, differences ΔK=Δ°C; subtraction of absolute temperatures gives difference; addition of two absolutes and multiplication of offset-unit absolute values rejected unless an explicit supported physical rule. Unit division/multiplication propagates dimensions. Log/exp require dimensionless ratio; percent/ratio conversion explicit. Aggregation cannot silently sum intensive values across time as if extensive; support numeric sum with user-declared semantics and warnings for unknown/intensive fields; integrations require explicit weights/time convention. Compare dimensions and unit bases before combining datasets. Keep category labels/domain and ordering; unknown categories rejected or explicitly extend domain with new revision. Never infer ordinal meaning from label order.

Timestamps: distinguish naive local wall time, timezone-aware instants and date-only. UTC storage for aware timestamps with original declared IANA zone retained, no automatic naive-to-UTC interpretation. Pin timezone database where necessary for cross-platform behavior. Ambiguous DST and nonexistent local time reject by default; explicitly selected fold/shift policy recorded. Reject unsupported precision loss on import; timestamp arithmetic separates elapsed duration from calendar offsets. Sort/duplicate timestamp checks per declared entity key; do not treat observations as equally spaced without proof. Time resampling defines bin anchor, timezone, left/right closure, label, aggregation, missing-bin policy and calendar vs fixed-duration semantics. Core supports fixed-duration UTC bins and date/calendar-day/month bins with explicit rules; other local-calendar/DST complexities reject if not qualified. Interpolation linear only within observed endpoints, within same entity, strict increasing unique coordinates, max-gap and no default extrapolation. Forward fill optional with explicit group/order/limit; no backward fill in forecasting-oriented preparation without leakage warning. Train/test split by time or stable row-ID hash and seed; fit derived imputation/scaling parameters on training partition only when requested. AetherExperiment owns downstream model design, not these basic transforms.

### 3.4 Resource, privacy and execution

Initial conservative guardrails: raw upload 128 MiB, decompressed logical dataset 512 MiB, 2M rows, 256 columns, 16 KiB per ordinary string cell, 2M output rows, 10M join match estimate maximum (output cap still applies), 64 plan nodes, AST 256 nodes/depth 24, 4 workers max/default one heavy worker, bounded queue 16, preview 200 rows/page and bounded 100k plot marks. These are engineering starting caps, not measured hardware capacity; adjust only with evidence. Preflight file metadata, decompressed byte estimate, expected group/join cardinality (sum nL(k)nR(k) for inner matches), sort/reshape growth and memory estimate before materialization. Never allocate Cartesian NxM arrays or unbounded cross join. Exact estimate if feasible, safe upper bound otherwise; unknown resource risk fails or uses qualified bounded processing. Measure process RSS separately from Python tracemalloc (native Arrow/Polars allocations not captured by latter). Enforce child-process budgets or OS controls for native parsing where appropriate; if hard cap unavailable, document limitation and conservative admission. No universal memory-safety claim from Python guards alone.

Local loopback service with random session capability, Host/Origin checks, CSRF protection for mutations, strict CSP, no remote scripts/fonts/telemetry, bounded bodies and safe file download names. Treat cells as text; escape HTML and spreadsheet-formula injection in user-selected safe CSV profile; lossless CSV profile must preserve values and warn about opening in spreadsheets, never claim both escaping and exact raw value parity without sidecar reversal. Reject traversal, symlinks, archive bombs, untrusted Arrow extension types, external references, unsafe deserialization, remote URLs, external filesystem reads and arbitrary path writes. Only explicit user-provided local paths in SDK/CLI; UI uses upload and scoped storage IDs. Never upload user data. Worker cancellation at safe points; noninterruptible library call isolated when needed, report limitation; cancellation cannot publish partial result. Test native Windows spawn and POSIX. Logs use dataset IDs and counts, not data samples by default.

## 4. Public SDK and CLI

Names may vary with ADR but provide equivalent complete operations. Example proposed API, not existing code:

```python
from aetherdata import DatasetSchema, ImportSpec, import_dataset, profile, execute, export_dataset
schema = DatasetSchema(fields=[
    {"name":"station", "dtype":"utf8", "nullable":False},
    {"name":"temperature", "dtype":"float64", "unit":"degC", "nullable":True},
])
dataset = import_dataset("observations.csv", ImportSpec(format="csv", schema=schema))
summary = profile(dataset)
result = execute(dataset, [{"op":"convert_unit","field":"temperature","to":"K"}])
assert result.status == "ok"
export_dataset(result.dataset, "observations.parquet", loss_policy="reject")
```

```shell
aetherdata doctor --json
aetherdata capabilities
aetherdata import observations.csv --spec import.json --output project/
aetherdata inspect project/ --dataset observations --json
aetherdata profile project/ --dataset observations --output profile.json
aetherdata validate project/ --rules quality.json
aetherdata plan validate transforms.json
aetherdata run project/ --plan transforms.json --expected-revision REV
aetherdata compare project/ --left REV1 --right REV2
aetherdata export project/ --dataset clean --format parquet --output clean.parquet
aetherdata bundle project/ --output research.zip
aetherdata replay research.zip --verify
aetherdata serve --root project/
```

All commands provide structured errors, meaningful exit codes (0 accepted, 2 invalid/unsupported, 3 execution/quality failure, 4 conflict/resource limit, 130 user interruption or documented equivalents), JSON output option, no interactive CLI requirement, same SDK engine. CLI files only explicit user paths. Browser binds to 127.0.0.1 by default and disallows public bind in initial core.

## 5. Campaigns A–F — Initial functional release

Every subcampaign requires actual implementation, documentation, tests, observed evidence at exact revision and acceptance state; no test-only substitute for missing functionality. Dependency order below is authoritative. Scoped tests during development; F5 full native matrix only. Every requirement initially OPEN.

### A — Foundation and typed dataset contracts

#### A1 · Installable scientific foundation
**Depends:** none.  
**Implement:** src-layout package, Python 3.11/3.12, qualified direct constraints and lock/inventory policy; capability registry and doctor including Arrow/Polars versions, threading and optional capabilities. Minimal synthetic diagnostic dataset. Native wheel build, clean install and CLI entry points. No ecosystem or cloud dependency. Establish AGENTS.md, CLAUDE.md, requirement ledger and checkpoint.  
**Acceptance:** installed wheel imported from fresh venv; SDK/CLI diagnostic returns typed schema and count; native matrix exercised at F5. Inspect manifests for forbidden ecosystem dependencies; reject unsupported Python with actionable diagnostic. Offline runtime after dependency acquisition. Record dependency versions, install commands and notices. No pretending source checkout equals wheel installation.

#### A2 · Strict canonical dataset and schema
**Depends:** A1.  
**Implement:** typed fields, units, category/time/key metadata, Arrow representation and strict validation of values and nullability; stable IDs; canonical logical hashing independent of chunk boundaries; bounded plan and result schema. Reject duplicate names/keys, unsupported nested/extensions, unknown fields, bool-as-int, float nonfinite and unrepresentable decimal/timestamp. Explicit conversion only.  
**Acceptance:** int64 max/min, uint64 max, decimal 0.1 exact, empty UTF-8, null vs false, Unicode variants and timezone roundtrip. Same logical rows/schema with two chunk layouts hash equally; one-bit valid value or unit/order/identity change changes digest. Test invalid values and schema versions; property tests on small typed tables. Schema serialization does not erase logical nullability or category domains.

#### A3 · Immutable local project and raw store
**Depends:** A2.  
**Implement:** staged bounded import, raw content hashes, artifact files with checksums, versioned project manifests, expected-revision atomic commits, raw/normalized distinction, locks, recovery and migration dispatch. Original source never overwritten.  
**Acceptance:** byte-identical raw roundtrip, tampered manifest/artifact rejection, symlink/traversal rejection, concurrent expected-head writers exactly one accepted, simulated pre-replace crash leaves prior HEAD readable, reopen recovers completed snapshot and marks incomplete transaction, unsupported future schema fails without modifying data. Test Windows path aliases/reserved names and POSIX links where supported.

#### A4 · Typed operation registry and execution semantics
**Depends:** A2,A3.  
**Implement:** bounded typed expression AST, static type/unit checking, allowlist registry, plan validation and topological scheduling; cancellation hooks, failure taxonomy and deterministic semantic result digest. Checked scalar arithmetic including integer overflow and decimal scale; null propagation and three-valued predicates. Resource preflight and dependency version recording.  
**Acceptance:** truth-table exhaustive tests, arithmetic and overflow against Python int/Decimal, divide-by-zero policy, incompatible dimensions, invalid field reference, cycle, excessive depth and forbidden expression injection rejected. Plan deterministic replay; failed node cannot publish downstream artifact. Schema predicted equals actual schema, including empty dataset; immutable input hash unchanged.

#### A5 · Shared SDK and CLI gate
**Depends:** A1–A4.  
**Implement:** typed SDK and CLI registry/doctor/import/inspect/validate/plan/run; user-facing diagnostics and stable machine-readable results, documented examples and fixture project. No independent CLI transformation implementation.  
**Acceptance:** SDK/CLI same import and operation digest, CLI nonzero exit on invalid input, no partial accepted artifact, clean-wheel import and offline fixture execution. Test spaces/Unicode in local paths, Windows and Ubuntu path handling at F5. Record reproducible commands.

### B — Data ingestion, validation and profiling

#### B1 · Explicit CSV and TSV ingestion
**Depends:** A5.  
**Implement:** strict dialect/encoding schema mapping, bounded preview, quoted delimiters/newlines, escaped quotes, BOM, missing tokens, numeric decimal/grouping, explicit dates, duplicate headers, rejected records and error policy. Streaming or bounded read, raw original hash and row locations. No guessing conversion from data samples without user confirmation.  
**Acceptance:** UTF-8 BOM fixture, CRLF/LF, embedded newline and quote, empty string vs null sentinel, leading-zero ID, decimal comma with semicolon, int64 overflow, malformed rows, invalid encoding, duplicate header. `reject_all` no revision; `quarantine_rows` counts parsed + rejected = logical records and preserves reasons. Preview mapping equals full parse. No implicit date locale.

#### B2 · Arrow, Parquet and JSONL interchange import
**Depends:** B1.  
**Implement:** local Arrow IPC file/stream and Parquet single-file reader with metadata/row-group preflight and explicit supported types; bounded flat JSONL parser rejecting duplicate keys, nonfinite values, unsupported nested values and inconsistent schema. Import Arrow nullability, decimal, binary, timestamps and categories faithfully or explicitly reject unsupported conversion. No arbitrary extension execution or remote file references.  
**Acceptance:** independent PyArrow fixture roundtrip values/schema, compressed-size vs logical budget rejection, unsupported extension/nested field and malformed metadata errors, decimal precision and timestamps including negative epoch, JSONL duplicate field and overflow rejection. Compare equivalent normalized datasets with values-only digest, retaining distinct original provenance. Do not compare byte hashes of different formats as semantic identity.

#### B3 · Descriptive profiles and distributions
**Depends:** B1,B2.  
**Implement:** per-column counts, null fraction, distinct counts, min/max, mean, variance, standard deviation, exact quantiles, histogram with explicit edges, categorical frequencies and pairwise numeric correlation (bounded number of fields). Stable algorithm and recorded observed counts; finite and all-null handling. UI plot data derives from profile.  
**Acceptance:** fixture R1 exact counts/quantiles, R2 cancellation/large values, constant/all-null/empty columns; histogram count conservation with edge inclusion, category ties deterministic; Pearson known ±1, zero variance undefined and pairwise n visible. Compare stable formulas to independent Decimal or NumPy/SciPy oracle, not wrapper parity alone. No automatic normality or causal claims.

#### B4 · Data quality rule engine
**Depends:** B3.  
**Implement:** explicit nonnull, uniqueness, key, range, category, pattern (bounded safe subset), monotonicity/time regularity, referential integrity and row-level cross-field rule constraints. Severity, unknown handling, rule version, counts and bounded example row IDs; quality report separates failed constraints from parse failure. Advisory robust outlier flags using IQR/MAD with recorded definition and zero-spread handling. Never automatically delete anomaly.  
**Acceptance:** composite uniqueness with declared null semantics, duplicate rows and keys distinct, missing foreign keys, boundary equality, outlier labels not removals, failed rule leaves dataset unchanged; deterministic counts match independent scalar enumeration. Reject invalid or malicious pattern and unbounded rule budgets. Blocking vs advisory rule policy explicit.

#### B5 · Data catalog and schema-drift gate
**Depends:** B1–B4.  
**Implement:** local catalog of named snapshots, source/license, metadata and quality status, schema diff (added/removed/type/nullability/units/category/time), row-count drift and bounded value-level comparison by explicitly declared unique key. No implicit row alignment. Search/paginate metadata and dataset preview; import and profile reproducible independently of filename.  
**Acceptance:** compare reordered fields and rows with documented exact vs key-aligned semantics, added field, type narrowing, unit mismatch and duplicate key refusal; identical snapshot report zero differences. Import repeat with same plan preserves normalized hash. Export drift report with exact counts and bounded example IDs. Catalog reload after restart retains versions and lineage.

### C — Typed transformation engine and data integrity

#### C1 · Selection, filtering, sorting and derived columns
**Depends:** A5,B5.  
**Implement:** projection, explicit rename, typed cast, filter, stable sort with null placement, derive AST expressions, conditional, coalesce, string trim/case/prefix, explicit unit conversion and categorical recoding. Preserve row IDs/order except declared sort. Show before/after schema and dropped row counts.  
**Acceptance:** null truth-table filter, stable tied sorting and null placement, cast failure counts, decimal scale changes and rounding, no wrap at integer bounds, leading-zero ID preserved unless explicit cast; temperature and dimension conversion fixture R3, incompatible units rejected. Compare small randomized plans with independent scalar oracle; no arbitrary script execution.

#### C2 · Missing data, duplicates and reversible cleaning
**Depends:** C1.  
**Implement:** explicit drop-null subset, constant fill, bounded forward fill by entity/order/limit, numeric mean/median fit and apply with stored fit artifact, duplicate detection and deterministic keep-first/last policy on declared key or full row. Annotate imputed values and parent lineage. Preview changes and quarantine/error reasons; preserve original nulls in prior snapshot.  
**Acceptance:** no-op clean preserves values, fill count and mask exact, all-null fit fails, duplicates with null handling and tie order verified; train-only fit fixture R7 unchanged when holdout perturbed. Invalid group/time order rejected; no hidden fill or extrapolation. Reopening original snapshot shows original observations unchanged.

#### C3 · Relational joins and concatenation
**Depends:** C1,C2.  
**Implement:** inner/left/right/full outer and semi/anti equijoins, explicit key mapping and cardinality contract (1:1, 1:m, m:1, m:m opt-in), null match policy default never, collision resolution and deterministic output order. Union/append requires compatible schema and explicit conversions. Preflight output cardinality, preserve row-level parent identity. No cross joins in core.  
**Acceptance:** R4 duplicates and unmatched/null keys; exact count formula for each join; fail declared m:1 on duplicated right; many-to-many over budget rejected before materialization; incompatible units/key types rejected; independently enumerate small tables with repeated keys and nulls; input order and output identities deterministic, schema correct on empty results. No silent loss of left rows or conflation of unknown keys.

#### C4 · Aggregation and reshaping
**Depends:** C3.  
**Implement:** group-by count rows/count nonnull, sum/min/max/mean/sample variance, exact median/quantiles within budget, explicit null-group policy, wide-to-long and pivot with duplicate-cell policy (reject default, explicit aggregation alternative), deterministic labels/order and unit propagation. Preserve group lineage and conservation checks when algebraically appropriate.  
**Acceptance:** R5 grouped sums/counts and null groups; all-null sum undefined by default, not zero; independent per-group scalar reduction; mean not average of group means without weighting; pivot duplicate rejected; lossless supported pivot/melt inverse under unique keys and homogeneous types/units with explicit original ordering; incompatible field types/units rejected; preflight wide-column limit. Distinguish row-count vs observed-count.

#### C5 · Transformation DAG and reproducibility gate
**Depends:** C1–C4.  
**Implement:** validated multi-input plan, intermediate artifact caching by semantic plan/input identity, explicit invalidation, topological evaluation and preview sample labeled nonfinal. Output only after required quality gates; branch revisions, compare output schema/data and reconstruct dependency lineage. Cancel before publish; no partial success promotion.  
**Acceptance:** equivalent DAG replay with same settings and seed yields same semantic output; change one parent invalidates dependent cache but not unrelated node; stale revision conflict, cache tampering, failed intermediate and cancellation retain original HEAD; cycle and resource-limit plans reject; every admitted operator has registry schema/docs and an executable example. Prove deterministic ordering on repeated runs; no claimed algebraic optimization if semantic equivalence not tested.

### D — Scientific preparation, time series and neutral exchange

#### D1 · Scientific units and metadata compatibility
**Depends:** C5.  
**Implement:** bounded versioned registry, dimension/scale/offset validation, explicit absolute vs difference temperature, derived unit propagation, dataset role and intensive/extensive metadata. Unit-aware arithmetic, comparisons, joins, aggregation and unit conversion operations. No currency-rate fabrication. Audit every admitted unit-related operation, not just standalone converter.  
**Acceptance:** R3 metre/centimetre, °C/K and differences, dimensional multiplication/division and ratio/log rules; reject ambiguous unknown-unit combination, two absolute temperatures added, percent/ratio mismatch until conversion, incompatible currency/nominal basis; numerical conversion roundtrip within declared tolerance, metadata exact. Unit registry revision included in digest. Test unit-aware joins and heterogeneous aggregation rejection.

#### D2 · Time-axis validation and resampling
**Depends:** C5,D1.  
**Implement:** declared date/timestamp/entity keys, timezone localization with explicit DST policy, ordered unique observations, fixed UTC interval and date calendar bins, resample sum/count/mean/last with declared anchor/closure/label, missing-bin retention and elapsed-time gap diagnostics. Preserve timestamps and source lineage.  
**Acceptance:** R6 bin boundaries and missing interval, leap day/month transition, DST ambiguous/nonexistent fixture, naive/aware mismatch and duplicates rejected; exact UTC epoch microseconds and timezone metadata roundtrip on both OS; independently enumerate bins; sum/count conservation for appropriate extensive inputs; no default fill. Reject unsupported calendar options instead of guessed behavior.

#### D3 · Interpolation, train/test split and leakage-aware preprocessing
**Depends:** D2,C2.  
**Implement:** bounded linear interpolation with max gap, no extrapolation, per-entity forward fill, lag/difference/rolling descriptive operations with explicit alignment/window/min periods, deterministic row-ID hash split with seed, time cutoff split and fitted mean/median/standardization artifacts on training subset. No forecasting estimator or model fitting beyond preprocessing.  
**Acceptance:** R7 interpolation endpoints, long-gap preserved, null window policy and lag group isolation; future perturbation never changes causal lag/rolling or fitted train parameters; zero variance standardization explicit failure/declared convention, empty train/test refusal; deterministic split replay and disjoint/exhaustive partitions. Centered windows marked noncausal; no leakage-safe claim for arbitrary user plan. Compare independent loop implementation.

#### D4 · Portable dataset exchange and loss reports
**Depends:** B2,C5,D1,D2,D3.  
**Implement:** canonical Arrow/Parquet exports and JSONL/CSV/TSV supported scalar subsets; schema/unit/time/row-ID sidecar, loss policy `reject` default or explicit lossy report. Null-token collision escaping with reversible sidecar rules; decimal/timestamp exact encoding; binary CSV unsupported by default. Safe spreadsheet profile distinct from lossless mode; formula-like strings escaped with visible change report. Atomic output and hash verification.  
**Acceptance:** R8 mixed typed dataset through Parquet/IPC and supported CSV sidecar; null/empty distinction, decimal and uint64 exact, negative epoch, Unicode/quotes/newlines and formula-like text. External reader confirms file validity; reimport semantic parity including metadata and row IDs where promised. Missing/tampered sidecar fails parity claim; unsupported loss rejected unless explicit. Output path and archive traversal tests. No remote dependencies.

#### D5 · Neutral interchange and preparation gate
**Depends:** D1–D4.  
**Implement:** versioned neutral `DatasetEnvelope` containing schema, ordered data artifact references, file and semantic hashes, provenance/quality/license, optional split membership and transformation history. Document independent reader contract; no project-specific imports/adapters. Validate neutral artifact with small independent Arrow/Python consumer and SDK/CLI parity.  
**Acceptance:** standalone consumer using only documented neutral envelope and common libraries recovers values, units, timestamps and split labels. Tamper and unknown version rejected. Replay clean fixture from raw bytes through transforms to export; failed quality plan remains visible but not accepted. No dependency on AetherStatistics/Economics/Experiment or other Aether repos; test installed package dependency and source boundary.

### E — Editable scientific data workstation

#### E1 · Local browser and dataset editor
**Depends:** A5,B5,C5,D5.  
**Implement:** accessible offline local workbench with project catalog, upload/preview/schema confirmation, unit/key/time metadata forms, dataset paging/search, profile/quality panel and saved revisions. User runs every admitted core operation without source editing, via generated schema forms or validated structured plan editor. Shared engine, no independent JS transforms. UI prevents unsafe markup from cell values.  
**Acceptance:** native Playwright smoke with CSV including BOM, explicit schema confirmation and null token, raw hash identity, preview and SDK/CLI output parity, invalid schema actionable error, save/reload unchanged hash. No external browser requests, strict CSP; test malicious text appears escaped, Host/Origin/CSRF reject. Rendered pagination bounded; keyboard focus and accessible labels.

#### E2 · Scientific visualization and quality dashboard
**Depends:** E1,B3,B4.  
**Implement:** histogram, box/quantile plot with defined whisker policy, category frequency, scatter, correlation heatmap with pairwise n, missingness matrix/summary, time plot with actual timestamp and null breaks, quality violation drill-down. Units, data counts, exact vs sampled marks and plot source artifact. Interactive selection links to row IDs; sampling deterministic, visible and never alters computation.  
**Acceptance:** chart data equals profile output, histogram and category counts conserve observed count, missing heatmap counts match source, null gap not connected, scatter sample reproducible and labeled, correlation undefined shown missing not zero. Every chart supported by exportable data and real rendered SVG/PNG. UI uses engine-provided bins/statistics, not unverified independent calculations. Browser screenshot actual dataset, no synthetic decoration masquerading as evidence.

#### E3 · Visual transformation pipeline and comparison
**Depends:** E1,E2,C5.  
**Implement:** editable ordered/DAG plan builder, operator search, typed parameters, schema and budget preflight, before/after table and quality comparison, explicit commit/rollback to new revision, lineage view. Preview sample labeled; full run can differ. Display failed node and skipped dependents. Compare by declared key or ordinal with incompatibility refusal.  
**Acceptance:** browser import -> cast/filter -> join -> aggregate -> save -> reopen -> replay, compare against SDK output hash; failed many-to-many/invalid cast preserves prior HEAD; edit plan invalidates affected preview; keyboard operation and accessible errors. No silent auto-clean or commit of unreviewed preview. Support all core operation schemas through form or validated plan editor.

#### E4 · Job lifecycle, limits and recovery
**Depends:** E1,E3.  
**Implement:** queued/running/completed/failed/cancelled/interrupted jobs, bounded workers and queue, progress at safe checkpoints, cancellation, persistent job record and artifact validation before publication. Shared root lock, revision compare-and-swap, restart recovers completed and marks interrupted jobs; user can rerun exact plan. Native noninterruptible calls honestly reported.  
**Acceptance:** queue saturation rejected, cancel queued and active between chunks, worker failure and process restart, parallel revision conflict, stale lock recovery path, no partial output referenced by HEAD, completed artifacts preserved. Windows and Ubuntu native tests, bounded messages/log size, responsive browser progress; no time estimate guarantee. Explicit tests using process or fault injection, not sleep-only fragile assertions.

#### E5 · Editable gallery and workstation gate
**Depends:** E1–E4.  
**Implement:** >=20 guided offline synthetic examples covering each core operation family and all supported interchange paths. Suggested gallery: sensor CSV, locale decimal, missing tokens, duplicate keys, foreign key quality, calibration unit conversion, thermal differences, categorized observations, precision/uint64, Arrow/Parquet, JSONL, null-safe filter, checked cast, missing-data fit, left/full join, pivot/melt, UTC resampling, month aggregation, interpolation, causal lag, train/test split, export/replay. Each has expected numeric or schema reference, limitations and editable plan.  
**Acceptance:** gallery registry covers every operator (may combine examples), all successful examples produce asserted reference values; adversarial examples explicitly expected failure and no commit. Run SDK/CLI across gallery; native browser representative import/quality/transform/reload/export flows. Actual graph/report outputs linked to example hashes. Examples offline and redistributable.

### F — Evidence, packaging and qualification

#### F1 · Scientific reports and export
**Depends:** E5,D4.  
**Implement:** canonical quality/profile/transform JSON, typed table exports, chart CSV/JSON/SVG/PNG and self-contained HTML reports with schema, units, missing/invalid counts, plan, assumptions, warnings, hashes and lineage. Escape user text, no remote links/resources required to render. Provide data-dictionary and data-quality report, before/after comparison.  
**Acceptance:** report chart data reproduces figure statistics, deterministic semantic roundtrip (do not require identical PNG bytes across renderers), unsafe HTML escaped, formula safety policy visible, all-null/empty data report valid, offline report loads with no network. Compare report numbers to independent fixture and source data. Export failed jobs only as diagnostic reports, not accepted datasets.

#### F2 · Research bundles, replay and archival
**Depends:** F1,C5,D5.  
**Implement:** bounded ZIP with strict manifest, raw source optional explicit inclusion, normalized input/output, plans, quality/profiles, chart sources, dependency/environment metadata, hashes and replay recipe. Distinguish self-contained replay from external raw source required; no false complete claim. Atomic creation and staged import, archive budgets and schema migration. Include private-data warning and explicit selection before raw export.  
**Acceptance:** import/replay self-contained fixture from raw to expected semantic digest; missing raw references reported, tampered file/manifest, duplicate entries, traversal, symlink, excessive uncompressed size rejected. Recovery from interrupted export/import; no data disclosed by default beyond user-selected bundle. Verify every included artifact hash and reject extra unexpected entries. Replay version mismatch reports unsupported or explicit migration; never claims equality when semantics differ.

#### F3 · Independent scientific and adversarial qualification
**Depends:** A5,B5,C5,D5,E5,F1,F2.  
**Implement:** comprehensive reference fixtures R1–R10, randomized differential checks vs scalar Python/Decimal and independent PyArrow/NumPy, property tests for nulls, joins, grouping, hashing, units, temporal boundaries, leakage and provenance; malformed input/fuzz seeds and regression witnesses. Offline guards, installed-wheel native test script, independent oracle subset rerun. No extra full matrix until F5.  
**Acceptance:** every hard criterion mapped to observed test/command/artifact; counterexamples preserved; no skipped mandatory tests or xfail masking failures; numeric tolerances justified per metric. Exact integer/decimal/key/null/hash parity; relative + scale-aware absolute tolerance for floating reductions. Independent oracle not just second call to same backend. Test all failure branches and optional absence. Source and installed dependency scan confirms independence. Native qualification script ready, executed fully at F5.

#### F4 · Performance, documentation and packaging
**Depends:** F1–F3.  
**Implement:** reproducible benchmark harness for import/profile/filter/group/join/time resample/Parquet roundtrip and export; fixed seeds, thread settings, warmups, >=3 measured repeats, raw times, median and spread, process RSS where available and Python allocations labeled separately. Compare against credible equivalent baseline (direct Polars or Arrow and scalar reference for small cases), verify semantic parity before timing. Produce graphical README from actual computed outputs, architecture diagrams, native install/doctor guidance, MIT or justified license, notices, SBOM/inventories and limits.  
**Acceptance:** benchmark fixtures and workload definitions in §7; no performance claim without execution, no benchmark gaming by skipping checks or changing null semantics; preserve raw logs and machine config. Bounded join overflow preflight tested. README links real outputs and data, no invented screenshots; dependency redistribution scope explicit. Clean wheel build includes static assets and examples or documented example install method. Native installer deferred; no binaries bundled without rights review.

#### F5 · Exact-revision release closure
**Depends:** F1–F4.  
**Implement:** freeze candidate SHA, full Windows/Ubuntu × Python 3.11/3.12 matrix, clean wheel install via local wheelhouse/no-index after acquisition, pip check, actual installed import, guarded offline SDK/CLI/browser workflow, critical fixture reruns, report/bundle replay, dependency inventories and artifact hashes. Audit 30 individually against original hard criteria, final report, release notes and checkpoint.  
**Acceptance:** all four native cells pass mandatory suite and browser smoke; no mandatory skip or stale SHA. Offline scope explicitly described (socket guards/browser routing not OS air gap). Verify artifact hashes and capture logs/commands/environment. Record optional unavailable capabilities honestly. If code or test changes after candidate, rerun affected qualification and full final gate at new SHA; documentation-only descendants checked for equivalence and reported. All 30 VERIFIED or explicit unresolved blockers/deviations; no false 100%. No merge/tag or G–L execution without explicit approval.

## 6. Campaigns G–L — Advanced development (all OPEN)

Execute only after F5 and explicit continuation approval. Each advanced package inherits the same data, provenance, resource, safety and evidence contracts. Never expand admitted scope by silently weakening a core invariant. Where a capability requires optional dependencies, absence must be diagnosed and the original core must continue to work. All acceptance anchors below are obligations, not claims of implementation.

### G — Large datasets and bounded execution

#### G1 · Partitioned and out-of-core storage
**Depends:** F5.  
**Implement:** partitioned local Parquet datasets with schema registry, immutable partition manifest, verified pruning, row identity/order across partitions, chunked ingestion and bounded materialization. Explicit partition keys and null partition policy. Reject arbitrary external references and partition path injection. Maintain semantic hash independent of chunk/partition layout; raw dataset fragments hashed separately.  
**Acceptance:** partitioned vs single-file parity for equivalent logical order, missing/tampered partition detection, deterministic partition pruning equals full scan; validate paths before opening; crash between partition write and commit leaves old manifest. Benchmark a dataset larger than configured in-memory admission limit with measured process RSS and disk budget. No claim of out-of-core execution where fallback materializes everything.

#### G2 · Streaming profiles and mergeable statistics
**Depends:** G1.  
**Implement:** exact mergeable counts, min/max, compensated sums and stable parallel variance with merge formula; approximate quantile/distinct/sketch methods as optional separately labeled operations, fixed error semantics and deterministic seeds where appropriate. Bounded category cardinality and explicit approximation/error fields.  
**Acceptance:** Welford/Chan merge against independent two-pass high-precision reference on unequal partitions; counts exact under arbitrary partition order; evaluate approximation rank/cardinality errors across reproducible distributions and adversarial duplicates, report failures and theoretical assumptions. Never relabel approximate quantiles as exact. Empty/all-null and overflow cases tested.

#### G3 · Resource-aware join, sort and aggregation
**Depends:** G1,G2.  
**Implement:** partition-aware joins, external stable sorting, spillable grouping, join-strategy selection based on declared budgets; skew detection and maximum expansion guards. Preserve exact core semantics, null policy, row order and ancestry. Spill directory contained, quota-controlled and cleaned only when safe.  
**Acceptance:** differential parity with C3/C4 on randomized datasets; heavy-key skew and m:m explosion refused or safely bounded; external sort equals stable in-memory sort with equal ties; interrupted spill recovers without accepted partial dataset. Measure peak RSS and temp-disk use under declared workloads, distinguish estimate from measured cap.

#### G4 · Parallel execution and incremental refresh
**Depends:** G1,G3.  
**Implement:** bounded local workers, partition task scheduling, deterministic reduction, cancellation and persistent shard state. Append-only incremental refresh for explicitly supported operations, cache invalidation for altered prior partitions, no general change-data-capture claim. Stable output ordering independent of scheduling.  
**Acceptance:** one vs multiple workers exact identity/counts and documented floating tolerances; append-only refresh equals full recomputation; changed/deleted partition invalidates dependent result; forced worker exit preserves completed shards and prevents stale publication. Native Windows spawn test; record thread/oversubscription controls and benchmark speedup honestly.

#### G5 · Large-data qualification gate
**Depends:** G1–G4.  
**Implement:** workload matrix spanning sizes, skew, null fractions and string lengths; resource instrumentation, independent reference slices, complete partition/replay reports. Audit claimed bounded paths and fallback decisions.  
**Acceptance:** all G packages independently mapped to observed evidence; large-data results checked against smaller exact oracles and algebraic invariants, no silent data loss; forced disk/memory budget rejection and interrupted recovery; publish raw timing/RSS/disk, parity and failures. No universal throughput or hardware claim.

### H — Multidimensional scientific datasets

#### H1 · Typed dimensions, coordinates and arrays
**Depends:** F5.  
**Implement:** separate schema for dense labeled arrays, dimensions, coordinates, dtype, mask, physical units, axis ordering and metadata; qualified xarray/NumPy adapter where useful. No silent conversion of arrays to tables. Document alignment and broadcasting by named dimension, not position by accident.  
**Acceptance:** independent NumPy oracle on 2D/3D fixtures, permuted axis names, singleton broadcast, coordinate mismatch and duplicate coordinate rejection. Missing masks, shape, dtype and unit parity; semantic hash independent of admitted chunking but sensitive to axis order. Reject object arrays and unbounded shapes.

#### H2 · NetCDF/HDF5 and multidimensional exchange
**Depends:** H1.  
**Implement:** optional qualified NetCDF/HDF5 adapters restricted to documented local numeric datasets and metadata; preflight logical size, dimensions, compression and supported attributes. Disable/reject external links and untrusted dynamic filter plugins; parse untrusted binary formats within appropriate process boundaries. Define fill-value versus mask handling, scale/offset decoding, calendar conventions and loss reports.  
**Acceptance:** independent generated files with packed values, missing data, dimensions, units and supported calendars; explicit unsupported-calendar/filter/external-link rejection; value/mask parity and roundtrip; absence of optional dependencies leaves core functional. Test malformed metadata and high expansion ratio, no arbitrary external file access.

#### H3 · Labeled slicing, alignment and reductions
**Depends:** H1,H2.  
**Implement:** named selection, coordinate slicing, explicit reindex/alignment modes, dimension-aware reductions, broadcasting, mask propagation and safe table conversion for bounded arrays. Weighted spatial/temporal aggregation only with explicit weights and semantic basis; no inference of area weighting from coordinate names.  
**Acceptance:** known separable analytic array, independent NumPy weighted sums, empty slices, irregular axes and coordinate mismatches; no silent nearest-neighbor alignment; table-array roundtrip for supported unique rectangular coordinates, reject nonrectangular/unbounded reshape. Conservation of declared extensive quantities under admitted aggregation.

#### H4 · Scientific array visualization and metadata
**Depends:** H1–H3.  
**Implement:** heatmaps, slices, axis/profile plots, dimension selector and explicit coordinate/unit labels; bounded visual downsampling with missing masks, color scales and source metadata. Optional neutral coordinate reference metadata with no implied spatial transform. Distinguish cell-centered and node-centered samples.  
**Acceptance:** plot values match selected coordinates and source array; transpose/axis-origin fixtures detect flipped dimensions, masks visible, logarithmic invalid values diagnosed, display reduction labeled. Export data for reproduction. Native browser representative slice/aggregate and reload smoke.

#### H5 · Multidimensional interoperability gate
**Depends:** H1–H4.  
**Implement:** neutral `ArrayEnvelope` extension, sample synthetic grids and time cubes, independent reader, array/table lineage and optional adapter qualification. Clearly separate array schema from tabular core.  
**Acceptance:** independent reader obtains exact dimensions/coordinates/masks/units, known numeric array fixtures, optional absence, corrupted artifacts, reproducible transformations and source/destination hashes. Document all unsupported formats and calendars. No mandatory solver or ecosystem dependency.

### I — Advanced connectors and query interfaces

#### I1 · Restricted relational query compiler
**Depends:** F5.  
**Implement:** typed relational query AST for projection, predicates, joins, grouping and bounded ordering/limits; optional DuckDB backend translating only vetted plans with parameterized literals and safely quoted known identifiers. External access and automatic extension installation/loading disabled before accepting plans. Do not execute arbitrary supplied SQL, shell commands or external table functions.  
**Acceptance:** parity with C1/C3/C4 for admitted plans, null/decimal/ordering and cardinality semantics; injection-like strings remain literal; attempts to read files, URL sources, secrets or load extensions refused; settings verified in actual runtime and tests run without network. Document defense boundary; DuckDB settings are not a complete sandbox.

#### I2 · Local read-only relational database import
**Depends:** I1.  
**Implement:** explicit read-only import of selected local SQLite and qualified DuckDB database tables/views from vetted copies or snapshots, with schema inspection, row limit, allowlisted typed query and transaction snapshot provenance. Disable untrusted extensions/attached sources; reject unsupported virtual tables or views if their external behavior cannot be bounded. No automatic discovery outside user-selected files.  
**Acceptance:** original DB hash unchanged after import, concurrent update snapshot semantics documented/tested, SQL injection-like labels safe, unsupported BLOB/type conversions explicit, no arbitrary PRAGMA/ATTACH/extensions. Missing/locked/corrupt database actionable error. Independent selected table values match reference query on safe fixture.

#### I3 · Spreadsheet interchange without executable content
**Depends:** I1,D4.  
**Implement:** optional XLSX adapter for supported cell values, explicit sheet/range mapping, workbook date epoch, typed null/empty/formula metadata and cached values policy. Never execute macros, formulas, links, DDE or external workbook fetches. Formula cells rejected or imported as inert text or explicitly stale cached values. Bounded ZIP/XML parsing and unsupported types reported.  
**Acceptance:** generated workbook with both date epochs, number/string IDs, merged cells, formula with missing cache, malicious external links and large compressed expansion. No network or execution. Roundtrip supported values using independent reader; safe export policy for formula-like strings, preserve declared data and record format losses.

#### I4 · Explicit source adapters and import recipes
**Depends:** I1–I3.  
**Implement:** versioned adapter interface for local sources, parameter schemas, capability negotiation and provenance; reusable import recipes, batch file selection and schema-drift preview. Optional future remote connectors require separate consent/security scope and are not initial advanced requirements. No dynamic untrusted adapter code from UI.  
**Acceptance:** recipe replay on same selected files, changed schema blocks or explicit migration, deterministic batch order, duplicate source handling, absent adapter and malformed plugin manifests refused. Independent test adapter with bounded local format, no ecosystem imports, explicit version compatibility. User data never sent externally.

#### I5 · Connector and query qualification gate
**Depends:** I1–I4.  
**Implement:** cross-backend conformance suite for admitted operation/type pairs, local import threat model, rights review of optional libraries, source lineage and failure diagnostics. Audit all file reads and network attempts in representative tests.  
**Acceptance:** same typed plan produces equal core semantics across supported backends or declared unsupported before execution; independent values oracle; read-only source unchanged, negative tests for external paths/extensions/links and malformed files; native optional capability matrix in final L5, scoped evidence at I5. No broader SQL compatibility or database security guarantee claimed.

### J — Advanced scientific data quality and preparation

#### J1 · Uncertainty and measurement metadata
**Depends:** F5,D1.  
**Implement:** measurement uncertainty fields, detection limits, censored/flagged observations, calibration version and instrument metadata; explicit propagation for admitted independent linear combinations and supported first-order rules with stated assumptions. Distinguish uncertainty, missingness and invalid observations. No automatic stochastic model fit.  
**Acceptance:** hand variance propagation for independent weighted sums, unit conversions of absolute values and standard uncertainty, reject negative uncertainty and unsupported correlations; censored values preserved without silently substituting half-limit. Metadata roundtrip, warnings and numeric reference checks.

#### J2 · Advanced temporal alignment and resampling
**Depends:** J1,D2,D3.  
**Implement:** as-of joins with direction/tolerance/entity and stable ties, irregular interval coverage, explicit calendar/timezone rules, duration-weighted averages for defined piecewise-constant observations, bounded higher-order interpolation only if justified. Preserve gaps, no unqualified extrapolation.  
**Acceptance:** hand as-of matches and tolerance boundaries, forward-match leakage warning, DST-length day and unequal duration weighting, missing interval coverage and duplicate timestamp policy. Compare scalar interval intersection oracle. No equivalence between observation mean and elapsed-time-weighted mean without appropriate sampling assumptions.

#### J3 · Advanced anomaly and drift diagnostics
**Depends:** J1,B4,B5.  
**Implement:** robust descriptive multivariate diagnostics (bounded robust z/MAD, distribution distance, missingness and category drift), baseline snapshots, user-declared threshold and effect-size definitions. No automated inferential verdict, no automatic record deletion or clinical/financial diagnosis. Report reference sample and missingness.  
**Acceptance:** synthetic shift/no-shift with exact known distribution metrics, constant/zero-MAD and insufficient baseline behavior, category domain differences and missingness not conflated with numeric drift; independent formula oracle; false-positive/negative examples documented. Deterministic labels and auditable threshold changes.

#### J4 · Feature preparation and data partition contracts
**Depends:** J1,J2,J3,D3.  
**Implement:** categorical encoding with unknown handling, train-fitted scaling and binning, bounded group/time-aware splits, leakage audit of admitted operations and fit/apply plans, feature lineage and inverse mapping where mathematically defined. No model selection, target prediction, opaque embedding or arbitrary code.  
**Acceptance:** train-only fit invariant under holdout mutation; group-disjoint and temporal-order tests, unseen category policy, zero-variance and missing fit failures, inverse scaling roundtrip, labels and source row IDs preserved. Test deliberate leakage counterexample rejected or explicitly warned; never promise universal leakage detection for arbitrary transformations.

#### J5 · Scientific preparation qualification gate
**Depends:** J1–J4.  
**Implement:** cross-domain synthetic measurement datasets, quality policy and split/replay evidence, quantitative error/coverage reports, explicit uncertainty and alignment assumptions. Review scientific terminology against core distinction between observation and derived feature.  
**Acceptance:** all J packages individually mapped to independent fixtures, missingness and uncertainty not silently conflated, exact lineage replay, failure/unsupported regimes preserved; numerical tolerances and limitations explicit. No statistical inference engine or policy/causal conclusion claimed.

### K — Neutral research data interfaces

#### K1 · Neutral dataset envelope v2 and schema evolution
**Depends:** G5,H5,I5,J5.  
**Implement:** versioned table/array envelopes, capability negotiation, stable schema IDs, migration rules and backward reader policy; content-addressed artifacts and metadata cross-reference. Formalize compatibility: additive nullable field, renamed display label with stable ID, incompatible type/unit changes.  
**Acceptance:** independent reader v1/v2 fixtures, explicit unsupported version and migration failure, lossless upgrade and reversible supported downgrade, no loss disguised as schema compatibility; reference schemas and conformance fixtures published. Metadata and artifact hashes verified independently.

#### K2 · Dataset lineage and research citation manifests
**Depends:** K1.  
**Implement:** graph of immutable source/transform artifacts, input/output IDs, author/source/license metadata, data dictionary, reproducible citation/export manifest and bounded lineage queries. Redaction of selected metadata only through new artifact with explicit loss record; no deletion of historical evidence without explicit policy.  
**Acceptance:** multi-parent lineage reconstructable, graph cycle/tamper rejection, source license preserved, redacted bundle excludes selected raw/metadata content and does not claim complete replay if missing; independent manifest reader verifies hashes. Test bounded graph traversal and shared subgraphs.

#### K3 · Data preparation plan interchange
**Depends:** K1,K2.  
**Implement:** neutral declarative preparation-plan envelope, typed input/output requirements, version constraints, explicit quality and resource gates; headless execution against selected local artifacts. Consumers may invoke documented CLI or SDK, no automatic cross-repository calls. Cache key includes semantics, input digests and operation versions.  
**Acceptance:** standalone runner replay from plan+inputs, mismatched versions/type/unit rejected, no arbitrary code/paths embedded, deterministic output/lineage, failure and cancellation states machine-readable. Two independent consumers using neutral manifest and documented CLI fixture; no mandatory AetherWorkflow/AetherExperiment install.

#### K4 · Dataset snapshots for reproducible studies
**Depends:** K1–K3.  
**Implement:** named immutable study datasets and partition memberships, data preparation protocol, version pinning, documented randomization, explicit external source references, archival selection and reproducible export. Distinguish data preparation from experiment design/scheduling and downstream estimation.  
**Acceptance:** train/validation/test membership stable and independently verifiable, source update cannot mutate prior study snapshot, changed preparation plan creates new version, missing references and incompatible schema fail, provenance report can regenerate dataset from admitted source bundle. No study result inferred from preparation alone.

#### K5 · Research interoperability qualification gate
**Depends:** K1–K4.  
**Implement:** neutral conformance suite, public schemas, reference reader and fixture archives, migration and provenance audit, licensing and private metadata review. Document boundaries with other Aether tools without importing them.  
**Acceptance:** neutral artifacts read in clean environment with only common qualified libraries; hashes and schema/units/splits preserved; explicit redaction and missing raw-source limitations; no dependency on another Aether repository, no covert network or source mutation. Verify all K requirements against exact scoped revision.

### L — Advanced workstation, extensibility and final release

#### L1 · Scalable interactive data exploration
**Depends:** K5,G5,H5.  
**Implement:** virtualized table, server-side pagination, bounded search/sort, interactive linked plots and row/array selection, progressive previews, data quality and lineage navigation for large projects. Approximate previews and sample selection labeled. No full-browser materialization of large table.  
**Acceptance:** native UI large fixture responsive within declared measured budgets, bounded page payload and memory, exact filter/query semantics, deterministic sample with selection mapping, cancellation and stale-view prevention. Manual visual/accessibility review plus automated smoke, record actual hardware/browser and limitations.

#### L2 · Editable preparation pipelines and reports
**Depends:** L1,K5.  
**Implement:** advanced DAG editor with nested reusable typed plans, schema/version diff, safe parameter substitution, per-node profile/quality, multiple inputs and comparison, reproducible report templates with no executable user content. Explicit versioning and immutable run history.  
**Acceptance:** browser constructs complex plan using only approved operators, invalid cycles and schema changes flagged, replay matches CLI and neutral plan export, failed node leaves completed independent nodes diagnostic but not falsely committed, template injection inert. Keyboard/accessibility and offline checks.

#### L3 · Qualified extension interface
**Depends:** L1,L2.  
**Implement:** typed operation/adapter extension registration for trusted installed packages, version/ABI compatibility, capability declarations, resource expectations, semantic contract test kit and explicit install/enable by SDK operator. UI never installs or executes arbitrary plugins. Separate trusted-code boundary from data input.  
**Acceptance:** sample trusted extension passes conformance and failure tests, incompatible version and duplicate operator ID rejected, unavailable extension cannot corrupt core plans, deterministic replay pins extension version. No claim of sandboxing arbitrary Python plugin; document privileges and trust requirements. Core runs with extensions absent.

#### L4 · Native distribution and long-term archival
**Depends:** L1–L3.  
**Implement:** native Windows/Ubuntu distribution approach (wheel + local launcher or standalone installer only if qualified and licensed), reproducible build metadata, signed artifact policy if actual signing available, dependency inventories and license review, backup/restore and migration of large project archives. No mandatory network updates.  
**Acceptance:** fresh native install/uninstall and offline launch, preserve user projects, backup/recovery tested with interruption and corruption, old supported schema migration validated, actual packaged dependencies and redistributability audited. Unsigned artifacts labeled unsigned; never claim signing/installer execution without observed evidence.

#### L5 · Advanced exact-revision qualification
**Depends:** L1–L4.  
**Implement:** full 60-package audit at exact advanced SHA, native mandatory/optional capability matrix, clean offline install, representative large-data and multidimensional workflows, independent oracles, regression and resource tests, artifact hashes, benchmark reruns, documentation and known limits.  
**Acceptance:** every mandatory criterion evidenced, no hidden skips, unsupported optional dependencies explicit; numerical and semantic correctness preserved across A–L; archival recovery and neutral exchange verified. Actual native package/install artifacts and visual review if claimed. Publish complete requirement ledger, report, release notes and checkpoint. No merge/tag or release without explicit approval.

## 7. Reference fixture ledger and evidence strategy

These are proposed exact or derived reference calculations, not measured execution results. Implement fixtures as small standalone files and tests with independent oracles; preserve seeds, parameters, expected output and numeric convention. Expand edge cases rather than hardcoding answers. The test oracle must not reuse the production implementation for the same mathematical claim.

| Fixture | Input / configuration | Expected reference and checks |
|---|---|---|
| R1 | Numeric column `[1, 2, null, 3, 4]` | rows 5, observed 4, missing 1, missing fraction 0.2, sum 10, mean 2.5, sample variance 5/3, population variance 1.25, median 2.5, q25 1.75, q75 3.25 under linear method; histogram edges [1,2,3,4], left-closed bins except last closed: [1,1,2]. |
| R2 | `[1e12+1, 1e12+2, 1e12+3]`; separate `[1e16, 1, -1e16]` | first mean 1e12+2, sample variance 1; second mathematical sum 1 (inputs exactly representable); compare with Decimal constructed from exact floats / math.fsum; no naive overflow or cancellation claim. Test `[null,null]`, constant and empty. |
| R3 | 1.25 m to cm; 0 °C to K; 30 °C−20 °C; 50% to ratio | 125 cm, 273.15 K, 10 K difference, 0.5; reject m+s, incompatible currencies and absolute °C+°C; area 2 m × 3 m = 6 m². Float comparisons documented. |
| R4 | left keys `[1,1,2,null]`, right `[1,1,3,null]`, null never matches | inner 4, left 6, right 6, full 8, semi 2, anti 2; 1:m and m:1 violated for key 1, m:m opt-in; null rows unmatched, left/right IDs unique. Verify exact stable output order by scalar nested-loop oracle. |
| R5 | groups `[a,a,b,b,null]`, values `[2,null,4,6,8]` | a row count 2, observed count 1, sum 2, mean 2, sample variance undefined; b count 2, sum 10, mean 5, sample variance 2; null group sum 8 if admitted; total 20. If null group dropped explicitly, grouped total 12 with omitted contribution 8. Separate unique pivot/melt fixture. |
| R6 | UTC timestamps 00:00,00:29,00:30,01:31 on same date, values 1,2,3,4; 30-min left-closed bins anchored midnight | bin 00:00 sum 3, 00:30 sum 3, 01:00 missing (count 0), 01:30 sum 4; counts [2,1,0,1]. Preserve null empty bin rather than automatic zero for sums. DST ambiguity: Europe/Athens 2025-10-26 03:30 local is ambiguous; 2025-03-30 03:30 nonexistent, reject without explicit policy. |
| R7 | coordinate [0,1,2,5,6], observed [0,null,4,null,12]; train [2,4,6], holdout [100] | interpolate index 1 to 2 with endpoint gap 2; missing at 5 remains null with max gap 3 because endpoints 2 and 6 gap 4. Train mean 4, population SD sqrt(8/3), sample SD 2; selected convention explicit. Change holdout to -100, fit unchanged; no extrapolation. |
| R8 | nullable text `['',null,'NA','=1+1','a,\nb']`, uint64 max, decimal 0.10 scale 2, aware negative-epoch timestamp and binary field | Arrow/Parquet preserve all admitted values/types and row IDs via documented envelope. CSV subset with explicit null token and escaping roundtrips null vs empty vs literal NA; binary rejected by default. Safe spreadsheet mode formula mitigation reported as change, separate lossless profile. |
| R9 | raw bytes containing UTF-8 BOM, CSV duplicate key, two transformations and simulated write failure | byte hash equals independent hashlib; expected revision unchanged on failed write, previous snapshot readable, accepted transform lineage references both raw and prior normalized digest; identical recipe replay same semantic identity. |
| R10 | synthetic table with typed rows, deterministic seed 42, select/filter/join/group/resample chain | independent scalar execution yields exact keys, counts, null masks, decimal values, order and row ancestry; numeric aggregates within documented tolerance. Change input row/value/units, corresponding digest/cache invalidates. Export and replay verified from clean wheel. |

Additional adversarial fixtures: malformed JSON duplicate keys; CSV quoted multiline record exceeding cap; invalid UTF-8; timestamp precision loss; uint64 arithmetic overflow; decimal rescale inexact; Unicode names with confusable but distinct code points; large join expansion; forbidden expression; all-null categories; zero variance; unsafe spreadsheet formula; HTML cell text; archive traversal/duplicate/symlink; Arrow/Parquet unsupported nested/extension types; timezone metadata loss; concurrent save; interrupted worker; cache tamper. Store minimized failing inputs and regression tests in `tests/regressions/` and preserve negative evidence.

### Proposed F4 benchmark workloads

| Workload | Deterministic specification | Baseline / parity |
|---|---|---|
| CSV import | 100k rows × 12 mixed fields, explicit null rate 5%, locale and quoted text fixtures separate | qualified reader and scalar reference sample, exact typed values and null masks |
| Profile | 250k rows × 12 numeric/categorical fields, 5% nulls, bounded exact quantiles | direct NumPy/PyArrow and scalar sample, counts exact |
| Filter/derive/group | 250k rows, 100 categories, checked numeric transformation and observed counts | equivalent direct Polars plus independent sample oracle |
| m:1 join | 200k fact rows, 10k unique dimension keys, 2% unmatched | exact match counts, order, schema and key parity; over-budget m:m adversarial case separately |
| Resample | 100k observations across 10 entities, fixed UTC bins, controlled gaps | scalar interval/bin reference for sample and total count conservation |
| Parquet/export/replay | 100k mixed typed rows, declared metadata, compression options pinned; profile/report and bundle | logical hashes, loss report, output bytes and independent reimport |

These are targets for measurement, not promised throughput. Record physical machine/runner, CPU, OS, Python/library versions, thread limits, dataset seed, actual row counts, input/output hashes, warmup/repeat methodology, median/min/max, process RSS (when available), Python allocation peak separately, temp disk and failures. Verify parity before timing and include equivalent validation overhead in comparisons. If a target is impractical on reference hardware, document measured smaller workload and reason; do not silently reduce workload or omit failure evidence. G5/L5 define larger workload matrix based on observed resources.

## 8. Testing, CI, qualification and execution policy

Core-code-first: implement actual shared scientific semantics before UI and packaging. Start by inspecting target repo, default/current branches, existing code, AGENTS.md/CLAUDE.md, workflows, licenses, and historical evidence. If nonexistent, report actual result and follow repository-creation authority; do not invent a repo or modify unrelated ones. If existing code, preserve verified functionality and map requirements before changing. Choose feature branch from verified main or legitimate approved successor. Use coherent commits, preserve history and record exact SHAs. No automatic merge.

Suggested local verification commands (adapt names to actual implementation):

```shell
python -m pip install -c constraints.txt -e '.[test,browser]'
python -m pytest tests/test_contracts.py tests/test_storage.py -q
python -m pytest tests/test_ingest.py tests/test_profile.py -q
python -m pytest tests/test_transforms.py tests/test_joins.py tests/test_timeseries.py -q
python -m pytest tests/test_exports.py tests/test_bundles.py -q
python scripts/benchmark.py --seed 42 --repeats 3 --output benchmark.json
python scripts/qualify.py --artifact-dir qualification-artifacts
```

These commands are proposed and must be reconciled with actual filenames and options. Scoped CI for A–E and F1–F4: relevant tests on Ubuntu, add narrowly targeted native test when a platform-specific defect needs it; avoid repeated expensive full matrices. F5 full four-cell matrix, L5 only after advanced authorization. Use clean wheel/venv, local wheelhouse and no-index install after dependency acquisition, pip check, actual installed-package path, qualified Chromium acquisition and loopback/browser smoke under network restrictions. Separate setup network from runtime. Guard Python socket and browser route requests; where possible observe native-process network behavior, otherwise disclose limitation. No OS air-gap claim from these tests alone. Test GUI from actual installed static assets, not repository-only files. No simulated tests or stale green CI claims. Rerun after changes affecting source, test harness, workflow, constraints or packaging. Docs-only commits can reuse qualified source evidence only with tree diff and explicit exact source attribution.

Use independent references: Python scalar loops and Decimal for checked operations, math.fsum and stable two-pass variance; independent Arrow/NumPy reader and reductions; explicit relational enumeration and time-bin calculations; small exhaustive truth tables and randomized property tests. Backend equivalence alone is not a proof. Define float tolerance relative 1e-10 plus documented scale-aware absolute tolerance for well-conditioned small analytic fixtures; use exact equality for integer, decimal, masks, category, key, declared order, schema and hash. Establish conditioning and error bounds where necessary; do not weaken tolerance after failure without justified record.

Maintain machine-readable and human requirement/evidence register with statuses OPEN, IMPLEMENTED_UNVERIFIED, VERIFIED, BLOCKED, USER_ACCEPTED_DEVIATION. For each of 60 IDs track exact acceptance anchor, dependencies, implementation paths, test names, command, source SHA, environment, observed result, artifact SHA-256, known limits and next action. All initial statuses OPEN. A single green matrix does not automatically close all packages. No test-only patch satisfies absent feature. Document optional unqualified capability separately from mandatory criteria; user-accepted deviations require actual user authorization, not agent assumption. A blocker on one package does not justify fabricating closure or stopping unrelated dependency-ready work.

## 9. Required repository documents and release artifacts

- `README.md`: graphical, actual scientific outputs, interface screenshots from running application, architecture diagram, capabilities, limitations, installation, quickstart SDK/CLI/browser, examples, license, qualification links. Clearly distinguish conceptual diagrams from real results.
- `LICENSE`, `THIRD_PARTY_NOTICES.md`, constraints and resolved dependency inventories, redistribution review, package metadata and source/wheel build instructions.
- `AGENTS.md`, `CLAUDE.md`, `CHECKPOINT.md`, `docs/MASTER_HANDOFF_V1.md` (preserve this complete document), `docs/REQUIREMENTS.md`, `docs/ARCHITECTURE.md`, `docs/SCHEMA.md`, `docs/NUMERICAL_SEMANTICS.md`, `docs/IMPORT_EXPORT.md`, `docs/TRANSFORMS.md`, `docs/UNITS_TIME.md`, `docs/WORKBENCH.md`, `docs/SECURITY_PRIVACY.md`, `docs/ADVANCED_ROADMAP.md` (all G–L packages and dependencies), `docs/QUALIFICATION_REPORT.md`, `docs/RELEASE_NOTES.md`, evidence manifests, raw benchmark records, reproducible fixtures, tests and gallery.
- Durable checkpoint contains actual branch/HEAD, origin, qualified source SHA, package IDs and evidence, observed runs, negative results, blockers, next dependency-ready work, exact commands, no unverified completion claim. Archive historical specifications rather than deleting them. Preserve prior source, tests and Git history.
- Source package, installed wheel artifacts, documented local wheelhouse acquisition, screenshots and figure source data, test XML and independent rerun reports, SHA-256 manifest, research bundles, neutral schemas and reader fixtures. Hosted CI artifacts may expire; commit durable textual manifests and reproducible instructions. Do not claim binaries persisted in Git if only manifests are preserved.

### AGENTS.md starter (copy/adapt, preserve constraints)

```markdown
# AetherData engineering instructions
- Authoritative scope: docs/MASTER_HANDOFF_V1.md. A–F first, G–L only after explicit approval.
- Core-code-first. One typed engine for SDK, CLI and browser. Preserve raw bytes and immutable revisions.
- No silent coercion, null fill, precision loss, unit change, timestamp inference, duplicate-key resolution or lossy export. Explicit user plan and auditable diagnostics.
- No mandatory Aether dependencies, remote APIs, GPUs, cloud, telemetry, arbitrary code or untrusted SQL. User data stays local.
- Reuse qualified libraries. Reject unsupported cases and bounded resource violations before accepted publication.
- Execute scoped CI while developing. Full four-cell native qualification at F5 and authorized L5. Record actual observed evidence with exact SHA; no false green or test-only closure.
- Maintain requirement ledger and CHECKPOINT.md. Preserve counterexamples and Git history. Do not merge or tag without explicit authorization.
```

### CLAUDE.md starter

```markdown
# AetherData collaborator contract
Read AGENTS.md, the master handoff, requirement ledger, checkpoint, and existing tests before changes. Independently challenge schema/hash equivalence, precision, missingness, join cardinality, time zones, leakage, data privacy, resource caps and recovery. Implement the smallest justified fix and run relevant tests. Preserve supported behavior, report exact revision and evidence, and never weaken scientific contracts merely to obtain passing CI. Do not modify other Aether repositories. No main merge or release without user approval.
```

## 10. Starting prompt — A–F implementation session

Execute the attached AetherData Master Implementation Handoff v1.0 end to end.

Activate Trillion Protocol.

Use @UCS-Pro R7, @Trillion Developer++, @Algorithm Foundry, @Cognitive Expansion Operator v2.0, @OmO Controller, @Aether Synthesis, Adversarial Reviewer, Assurance Kernel and any other relevant available skills.

Target repository: https://github.com/SaridakisStamatisChristos/AetherData

Inspect the actual repository, current branch, existing code, instructions and CI. Implement Campaigns A–F in full, covering all 30 subcampaigns A1–F5 in their specified dependency order.

Follow our core-code-first philosophy. Reuse mature computational libraries, particularly PyArrow, Polars, NumPy and SciPy. Deliver a genuinely usable local-first, offline, CPU-capable scientific data engineering workstation on native Windows and Ubuntu, with Python SDK, CLI, editable transformation pipelines, scientific visualization, immutable datasets, quality diagnostics and portable research artifacts.

Preserve exact typed semantics, null masks, decimal precision, physical units, time zones, row identities, explicit join cardinality, deterministic order, source lineage, safe resource bounds and reproducibility. Never silently coerce, fill, discard, approximate or export with loss. No mandatory dependency on any other Aether repository, arbitrary code execution, unrestricted SQL, GPU or cloud service.

Work autonomously. Implement missing functionality, not merely tests. Execute scoped CI during development, repair real failures, commit verified increments and maintain durable checkpoints. Execute full native release qualification at F5; verify all 30 mandatory packages individually, with exact source SHA, actual commands, environments, observed results and artifact hashes. Preserve negative results and disclose unresolved criteria rather than inventing 100% closure.

Include graphical README using actual scientific outputs and interface screenshots, architecture diagrams, suitable license, dependency notices, reproducible examples and benchmark evidence. Preserve this complete master specification and all 30 advanced G–L subcampaigns in the repository. Do not start G–L, merge to main or create a release tag without explicit approval. Do not return prematurely while executable work remains. Never claim unavailable plugin execution or unobserved evidence.

## 11. Advanced continuation prompt — G–L only after explicit approval

Activate Trillion Protocol. Recover the actual AetherData repository checkpoint, master specification, A–F qualification and complete historical evidence. Inspect branches and verify the qualified origin; preserve all working code and scientific results. Continue G1–L5 in dependency order only after confirming the user's advanced implementation authorization. Use the same available plugin stack and core-code-first approach. Deliver partitioned/scalable data processing, multidimensional arrays, restricted local connectors, advanced scientific preparation, neutral research interfaces, and advanced UI/distribution according to the exact handoff. No external ecosystem dependency or untrusted code execution. Scoped CI during development; full native qualification at L5. Preserve A–F invariants and test all 60 criteria, actual artifact hashes and limitations. No merge/tag without explicit approval.

## 12. Specification limitations and design decisions

This standalone developer specification follows the AetherMesh Wave IV handoff organization but establishes independent data semantics. Selected libraries and resource limits are proposed architecture decisions; verify actual compatibility, licenses and performance during implementation. Official documentation informed technology selection, not executable verification. A–F intentionally excludes general SQL, arbitrary code, multidimensional formats, remote connectors, inferential statistics, and orchestration. G–L add bounded extensions without mandatory cross-repository coupling. Initial native wheel/venv plus local browser satisfies the initial install contract; a standalone installer is advanced. No new repository work, scientific test execution or benchmark measurement was performed in authoring this specification. All 60 package statuses are OPEN until implementation evidence is observed.

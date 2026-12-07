# Advanced roadmap — not authorized for execution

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


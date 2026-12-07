# AetherData native qualification report

## Historical verdict (before closure repairs)

Native candidate `f700812b7a7ef29e3a3ed1f0557e109b34de71a6`: **4/4 native cells successful**. All 61 tests, zero skips/failures/errors, 36 installed CLI gallery examples and browser workflow per cell. All four ZIPs downloaded and SHA-256 matched GitHub's recorded digests; each internal 32-member hash manifest independently checked, zero mismatches. F4 actual screenshots, figure sources and full benchmark log are preserved in `docs/evidence/visuals/`.

| Native platform | Python | Tests | Gallery | Status |
|---|---:|---:|---:|---|
| Ubuntu 24.04 | 3.11 | 61 | 36 | PASS |
| Ubuntu 24.04 | 3.12 | 61 | 36 | PASS |
| Windows Server 2022 | 3.11 | 61 | 36 | PASS |
| Windows Server 2022 | 3.12 | 61 | 36 | PASS |

[Native run](https://github.com/SaridakisStamatisChristos/AetherData/actions/runs/47910676288) · [F4 benchmark run](https://github.com/SaridakisStamatisChristos/AetherData/actions/runs/47909756092) · [Artifact manifest](evidence/native-qualification.json).

The native matrix is real regression evidence, not blanket certification of all original hard criteria. The individual audit records residual obligations for A1–F4 and F5 has executed with unresolved acceptance requirements. No 30/30 strict qualification claim. No release authorization. No standalone binary redistribution rights opinion.

## Repair evidence

F4 first acquisition failed because Ubuntu 26.04 was unsupported by pinned Playwright. Runner pinned to Ubuntu 24.04, actual browser and full benchmarks passed. Initial F5 matrix passed both Linux cells, failed both Windows cells on the archive fsync read-only file handle. Repaired by opening the temporary file read/write, flushing then fsyncing. Full matrix rerun on repaired candidate. No weakened assertions or skipped required tests.

## Exact revision

The graphical README descendant `d76dfb522aa1bfe85c191aa5d6564d99db1d8718` changes README and visual evidence only relative to the candidate. This report, requirements register and checkpoint are further documentation-only additions; no application, test, script, dependency or workflow changes. No merge, tag or release. Original main bootstrap remains untouched. G–L frozen.

## Historical boundaries and deviations

See individual [requirement register](REQUIREMENTS.md) and original [master specification](MASTER_HANDOFF_V1.md). In particular, native binary decoder memory isolation, comprehensive crash/restart and path alias testing, full linked visualization and row-level missingness, worker process interruption, exhaustive independent oracles, and equivalent baseline timing/allocation measurements remain open. Offline guards are Python socket audit hooks and browser route filtering rather than OS-level network isolation. Dependency inventories record actual resolved packages and available license metadata; no mandatory external Aether projects.

This development branch may be evaluated and used as a candidate, but it does not meet a claim of complete acceptance of all 30 original hard gates.

## Closure candidate

`218b4f09eef547872de230b7bb273e6ecf5c1adc` scoped run [47916317239](https://github.com/SaridakisStamatisChristos/AetherData/actions/runs/47916317239) successful. New [F5](https://github.com/SaridakisStamatisChristos/AetherData/actions/runs/47916317201) and [F4](https://github.com/SaridakisStamatisChristos/AetherData/actions/runs/47915278663) initiated. See the updated individual register for repaired functions, independent tests and residual boundaries. Prior qualification does not automatically transfer to this candidate. No release authorization.

## Verified closure native results

Exact source `218b4f09eef547872de230b7bb273e6ecf5c1adc`: all four Windows/Ubuntu × Python 3.11/3.12 cells passed, each 87 tests, zero skips/errors/failures, 36 installed gallery entries, browser smoke including actual export/reimport, keyboard preflight, row selection and offline report. All four ZIP hashes match GitHub's reported hashes; independently verified 450 members per archive (1,800 total), zero mismatches/extra members. Browser external requests zero. See [closure-native-qualification.json](evidence/closure-native-qualification.json). The superseded candidate failed a fixture that omitted the required explicit category domain; the final run passed after declaring it. F4 benchmark still completed. Individual residual boundaries remain explicit; no strict 30/30 or release authorization.

## Verified closure F4

Run 47915278663 completed successfully. Artifact ZIP SHA-256 independently matched GitHub. All 11 workload records had asserted parity, one warmup and three measured repetitions; full-workload Python allocation peaks measured separately. Real screenshots/figures and raw benchmark log persisted at [closure-visuals](evidence/closure-visuals/manifest.json). Benchmark candidate `4d7e9ac6aa341dc245c1df5f9627932d299bb8a9`; final native candidate `218b4f09eef547872de230b7bb273e6ecf5c1adc`. Scope difference: Benchmark source predates final cache diagnostic checksum, workbench preflight estimates, quality definition serialization, drift export and independent neutral reader/test-only changes; timed operations do not use cache or nonempty quality rules. Native full gate on final candidate passed. Baseline scope is fixture-specific, not equivalent whole-product overhead. All later descendants are evidence/docs only. Individual qualification boundaries are not waived.

## Authorized release disposition

User authorized closure and release of the bounded initial version. Publish existing package version v0.1.0 as GitHub prerelease, retaining every residual boundary in the original requirement register. Historical no-release statements above describe the state before this authorization. No additional code changes; exact qualified wheel and evidence retained. No unconditional 30/30 acceptance claim.

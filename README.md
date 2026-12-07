# AetherData

Local-first scientific data engineering workstation (development candidate; not release-qualified).

See the [master handoff](docs/MASTER_HANDOFF_V1.md), [requirement ledger](docs/REQUIREMENTS.md), and [checkpoint](CHECKPOINT.md).

## Initial SDK and CLI

```sh
python -m pip install .
aetherdata doctor --json
aetherdata import examples/observations.csv --spec examples/import.json --output project/
aetherdata inspect project/ --dataset observations --json
```

The initial engine supports strict typed snapshots, raw bytes and immutable revisions, explicit CSV/TSV import and bounded projection/filter/derive plans. No arbitrary code, SQL, cloud, or GPU. More scientific operations, workbench, reports, and full native release qualification remain open.

# Architecture

Canonical Arrow table and immutable typed metadata form the scientific boundary. Polars may accelerate operations only after type/order/null parity checks; Python exact arithmetic handles precision-sensitive fallback. SDK, CLI and eventual workbench share the engine. Raw bytes → validated importer → typed snapshot → operation planner → immutable revisions → neutral exchange. No arbitrary code or SQL. Current implementation begins with installed runtime diagnostics.

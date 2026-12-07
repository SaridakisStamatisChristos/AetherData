# Catalog and drift (candidate)

Catalog entries are retrieved from immutable revision manifests and sorted by exact dataset label. Value comparisons require explicit ordinal or unique nonnull key alignment. Metadata changes are reported by stable field ID; incompatible field types, units or domains are not compared. No automatic alignment or repair. The SDK and CLI share the same comparison and quality code.

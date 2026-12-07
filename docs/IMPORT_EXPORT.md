# Initial explicit import

CSV/TSV import requires a confirmed ordered schema and dialect, explicit null tokens, and date/time format when needed. Numeric locale uses explicit decimal and grouping marks. Integers and decimals are exact; a declared float64 input uses binary64 rounding and rejects nonfinite values/underflow to zero. Raw bytes are retained by project import. Quarantine applies only to recoverable records; malformed quoting with uncertain boundaries rejects the import. Preview uses the same parser. Further interchange and lossless exports are pending.

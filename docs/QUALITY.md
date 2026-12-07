# Data quality (candidate)

Quality rules are declarative and never mutate observations. Blocking failures prevent acceptance only when an explicit quality gate is applied. Unknown policies are report/fail/pass. The safe pattern registry is finite and does not accept arbitrary regex. Uniqueness reports all duplicate members with a declared null policy. Referential integrity takes an explicit dataset. IQR/MAD outliers are advisory only, with undefined zero-spread cases. Example row identities are bounded. Full integration and independent qualification are pending.

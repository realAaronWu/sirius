# Paimon SQL execution profile

DuckDB plans and executes ordinary Paimon SQL in this build. Setting
`enable_paimon_gpu` to true reports that the native GPU path is unavailable.

The initial native profile targets a direct SELECT on one authenticated local
append-only Paimon scan. It retains the resolved snapshot, schema and field
identities through native reading. A validated empty-at-bind snapshot remains
empty. An unavailable numbered snapshot produces an error. Runtime failures
follow the retained scan's whole-query replay policy.

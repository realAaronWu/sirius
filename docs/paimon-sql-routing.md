# Paimon SQL routing checks

The SDK build preserves DuckDB's bound plan for a query containing
`paimon_scan`. A scan name can veto a rewrite but cannot authenticate a
provider. The default session setting `enable_paimon_gpu=false` keeps
the unsupported-function error when DuckDB fallback is forbidden.
Setting it to true requires the SDK build. With the current SDK no scan
qualifies for GPU execution. The request then records a planning fallback
or fails with `missing_split_eligibility` if fallback is off. The existing
whole-query replay checks still apply. The SDK-off build keeps the existing
planning path and rejects attempts to enable the setting.

## Reproduce

Run from the repository root with the standard GPU test environment. Use
separate build directories to check both configurations. For the ON build
use the [SDK prerequisites](paimon-append-planning.md#run-the-component-tests)
and set `PAIMON_PREFIX`. The signed SQL case requires the matching DuckDB
Community Paimon extension already installed for the test user. Run that
case alone so the extension is loaded only into its own process. It checks
the checked-in append table at snapshots 1 and 2, a filter-only amount
column and a two-scan join. It also checks the identical join with GPU
execution disabled. Neither case installs extensions.

```sh
set -eu
for sdk in OFF ON; do
  build="build/paimon-policy-$sdk"
  if [ "$sdk" = ON ]; then
    export LD_LIBRARY_PATH="$PAIMON_PREFIX/lib:${LD_LIBRARY_PATH:-}"
    export CMAKE_PREFIX_PATH="$PAIMON_PREFIX:${CMAKE_PREFIX_PATH:-}"
  fi
  pixi run cmake --preset release -B "$build" -DSIRIUS_BUILD_TESTS=ON \
    -DSIRIUS_ENABLE_PAIMON_SDK="$sdk"
  pixi run cmake --build "$build" --target sirius_unittest
  pixi run "$build/test/cpp/sirius_unittest" '[paimon_sql_policy]'
  pixi run "$build/test/cpp/sirius_unittest" '[paimon_signed_sql]'
done
```

These are refusal and CPU result checks. Native execution and GPU decoding
still require independent split eligibility, provider and footer verification.

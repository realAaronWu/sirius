/*
 * Copyright 2026, Sirius Contributors.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * See the LICENSE file at the repo root for the full text.
 */
#pragma once
#include <utils/isolated_test_process.hpp>
#include <utils/sirius_test_env.hpp>

namespace sirius::test {
inline child_result run_test_child(std::string const& test_name, std::string const& variant = {})
{
  // The child owns its own runtime. Release the parent's idle GPU pools first.
  // There is no live query/fixture when this helper is entered.
  struct paused_environments {
    std::vector<shared_test_env*> active;
    paused_environments()
    {
      for (auto* env : {g_shared_env, g_integration_env, g_integration_env_2gpu}) {
        if (env && env->is_active()) {
          active.push_back(env);
          env->pause();
        }
      }
    }
    ~paused_environments()
    {
      for (auto* env : active) {
        env->resume();
      }
    }
  } paused;
  child_process_environment environment({{"SIRIUS_NATIVE_LEASE_UNAVAILABLE_VARIANT", variant},
                                         {"SIRIUS_NATIVE_LEASE_CHILD_CASE", test_name}});
  return run_test_child(test_name, environment);
}

// Concurrency regressions must fail within a bounded time even when std::future destruction joins
// a deadlocked worker. The parent kills/reaps the whole isolated child after the deadline.
inline bool run_isolated(std::string const& variant = {})
{
  auto const name   = Catch::getResultCapture().getCurrentTestName();
  auto const* child = std::getenv("SIRIUS_NATIVE_LEASE_CHILD_CASE");
  if (child && name == child) { return false; }
  require_test_child(run_test_child(name, variant));
  return true;
}

}  // namespace sirius::test

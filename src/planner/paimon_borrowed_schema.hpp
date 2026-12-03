/* Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include "planner/paimon_metadata_schema.hpp"

#include <duckdb/common/column_index.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/identifier.hpp>
#include <duckdb/common/projection_index.hpp>

#include <span>
#include <type_traits>

namespace sirius::planner {
namespace detail {
inline bool bounded_paimon_scalar(duckdb::LogicalType const& type)
{
  using duckdb::LogicalTypeId;
  using duckdb::LogicalTypeInfoType;
  // DuckDB type equality can ignore extension info that serialization writes.
  if (type.HasAlias() || type.HasExtensionInfo()) return false;
  auto const info = type.GetTypeInfo().type;
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
      return info == LogicalTypeInfoType::INVALID_TYPE_INFO ||
             info == LogicalTypeInfoType::GENERIC_TYPE_INFO;
    case LogicalTypeId::DECIMAL: {
      if (info != LogicalTypeInfoType::DECIMAL_TYPE_INFO) return false;
      auto const width = duckdb::DecimalType::GetWidth(type);
      return width > 0 && width <= duckdb::DecimalType::MaxWidth() &&
             duckdb::DecimalType::GetScale(type) <= width;
    }
    default: return false;
  }
}
}  // namespace detail

// Inspect full bound schema spans before copying names or serializing types.
// Decoded JSON correspondence and retained backing remain separate checks.
template <class Name>
void validate_paimon_borrowed_schema(std::span<duckdb::LogicalType const> types,
                                     std::span<Name const> names)
{
  if (types.empty() || types.size() != names.size() || types.size() > paimon_max_schema_fields)
    throw duckdb::NotImplementedException("Paimon borrowed schema field count is unsupported");
  auto remaining = paimon_max_schema_json_bytes;
  for (auto const& name : names) {
    auto const bytes = [&] {
      if constexpr (std::is_same_v<Name, duckdb::Identifier>) {
        return name.GetIdentifierName().size();
      } else {
        return name.size();
      }
    }();
    if (bytes > remaining)
      throw duckdb::NotImplementedException(
        "Paimon borrowed schema names exceed the supported text bound");
    remaining -= bytes;
  }
  for (auto const& type : types) {
    if (!detail::bounded_paimon_scalar(type))
      throw duckdb::NotImplementedException(
        "Paimon borrowed schema type is outside the supported flat profile");
  }
}

// Bound raw scan slots and emitted slots independently. A projected column may
// occur more than once, while filters can still need unprojected raw slots.
inline void validate_paimon_borrowed_projection(
  std::span<duckdb::ColumnIndex const> columns,
  std::span<duckdb::ProjectionIndex const> projections,
  std::size_t field_count)
{
  if (columns.size() > paimon_max_schema_fields || projections.size() > paimon_max_schema_fields)
    throw duckdb::NotImplementedException(
      "Paimon borrowed projection exceeds the supported column bound");
  for (auto const& column : columns) {
    if (!column.HasPrimaryIndex() || column.HasChildren() || column.IsPushdownExtract())
      throw duckdb::NotImplementedException(
        "Paimon borrowed scan column is outside the flat profile");
    auto const primary = column.GetPrimaryIndex();
    if (primary >= field_count && primary != duckdb::COLUMN_IDENTIFIER_ROW_ID &&
        primary != duckdb::COLUMN_IDENTIFIER_EMPTY)
      throw duckdb::NotImplementedException(
        "Paimon borrowed scan column is outside the bound schema");
    // HasType only checks the ID. A non-default INVALID (for example with an
    // alias) can still serialize a payload. ColumnIndex equality also checks
    // the type against the same default used by ColumnIndex::Serialize.
    if (column.HasType() ? !detail::bounded_paimon_scalar(column.GetType())
                         : column != duckdb::ColumnIndex(primary))
      throw duckdb::NotImplementedException("Paimon borrowed scan column type is unsupported");
  }
  for (auto const projection : projections) {
    if (!projection.IsValid() || projection.GetIndex() >= columns.size())
      throw duckdb::NotImplementedException(
        "Paimon borrowed projection references a missing column");
  }
}
}  // namespace sirius::planner

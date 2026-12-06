/*
 * Copyright 2026, Sirius Contributors.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Regenerates the planning stop fixture using stock Apache Paimon C++.
 */
#include <arrow/c/abi.h>
#include <dlfcn.h>
#include <paimon/api.h>
#include <paimon/catalog/catalog.h>
#include <paimon/table/source/data_split.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
template <typename T>
T checked(paimon::Result<T> result)
{
  if (!result.ok()) throw std::runtime_error(result.status().ToString());
  return std::move(result).value();
}

void require_ok(paimon::Status status)
{
  if (!status.ok()) throw std::runtime_error(status.ToString());
}

std::map<std::string, std::string> const options = {
  {"file-system", "local"},
  {"file.format", "parquet"},
  {"manifest.format", "avro"},
  {"manifest.merge-min-count", "100"},
  {"bucket", "1"},
  {"bucket-key", "id"},
  {"write-only", "true"},
};

std::unique_ptr<paimon::TableScan> scan(std::string const& table, int64_t snapshot)
{
  auto settings                = options;
  settings["scan.mode"]        = "from-snapshot-full";
  settings["scan.snapshot-id"] = std::to_string(snapshot);
  paimon::ScanContextBuilder context(table);
  return checked(paimon::TableScan::Create(checked(context.SetOptions(settings).Finish())));
}

void generate(std::string const& warehouse)
{
  if (std::filesystem::exists(warehouse)) throw std::runtime_error("Use a new warehouse");
  auto catalog = checked(paimon::Catalog::Create(warehouse, options));
  require_ok(catalog->CreateDatabase("reference", options, false));
  ArrowSchema column{};
  column.format          = "l";
  column.name            = "id";
  column.release         = [](ArrowSchema* value) { value->release = nullptr; };
  ArrowSchema* columns[] = {&column};
  ArrowSchema schema{};
  schema.format     = "+s";
  schema.n_children = 1;
  schema.children   = columns;
  schema.release    = [](ArrowSchema* value) { value->release = nullptr; };
  require_ok(catalog->CreateTable(
    paimon::Identifier("reference", "append_many_manifests"), &schema, {}, {}, options, false));

  auto const table = warehouse + "/reference.db/append_many_manifests";
  for (int64_t id = 1; id <= 4; ++id) {
    auto const commit = "sirius-append-manifests-" + std::to_string(id);
    paimon::WriteContextBuilder write_context(table, commit);
    auto writer =
      checked(paimon::FileStoreWrite::Create(checked(write_context.SetOptions(options).Finish())));

    void const* child_buffers[] = {nullptr, &id};
    ArrowArray child{};
    child.length               = 1;
    child.n_buffers            = 2;
    child.buffers              = child_buffers;
    child.release              = [](ArrowArray* value) { value->release = nullptr; };
    ArrowArray* children[]     = {&child};
    void const* root_buffers[] = {nullptr};
    ArrowArray array{};
    array.length     = 1;
    array.n_children = 1;
    array.children   = children;
    array.n_buffers  = 1;
    array.buffers    = root_buffers;
    array.release    = [](ArrowArray* value) { value->release = nullptr; };
    paimon::RecordBatchBuilder batch(&array);
    batch.SetBucket(0);
    batch.SetRowKinds({paimon::RecordBatch::RowKind::INSERT});
    require_ok(writer->Write(checked(batch.Finish())));
    auto messages = checked(writer->PrepareCommit());
    paimon::CommitContextBuilder commit_context(table, commit);
    auto committer = checked(
      paimon::FileStoreCommit::Create(checked(commit_context.SetOptions(options).Finish())));
    require_ok(committer->Commit(messages));
    require_ok(writer->Close());
    if (checked(scan(table, id)->CreatePlan())->SnapshotId() != id)
      throw std::runtime_error("Wrong committed snapshot");
    std::cout << "commit snapshot " << id << '\n';
  }
}

void verify(std::string const& table)
{
  auto scanner = scan(table, 4);
  auto plan    = checked(scanner->CreatePlan());
  if (plan->SnapshotId() != 4) throw std::runtime_error("Wrong final snapshot");
  std::set<std::string> files;
  for (auto const& base : plan->Splits()) {
    auto split = std::dynamic_pointer_cast<paimon::DataSplit>(base);
    if (!split) throw std::runtime_error("Expected a data split");
    for (auto const& file : split->GetFileList())
      files.insert(file.file_path);
  }
  if (files.size() != 4) throw std::runtime_error("Expected four live Parquet files");
  paimon::ReadContextBuilder read_context(table);
  auto read =
    checked(paimon::TableRead::Create(checked(read_context.SetOptions(options).Finish())));
  auto reader = checked(read->CreateReader(plan->Splits()));
  std::vector<int64_t> ids;
  for (;;) {
    auto batch = checked(reader->NextBatch());
    if (paimon::BatchReader::IsEofBatch(batch)) break;
    auto& [array, schema] = batch;
    if (!array || !schema || array->n_children != 2 || !array->children[1]->buffers[1])
      throw std::runtime_error("Unexpected native Arrow layout");
    auto const* column = array->children[1];
    auto const* data   = static_cast<int64_t const*>(column->buffers[1]) + column->offset;
    ids.insert(ids.end(), data, data + array->length);
    if (array->release) array->release(array.get());
    if (schema->release) schema->release(schema.get());
  }
  reader->Close();
  std::sort(ids.begin(), ids.end());
  if (ids != std::vector<int64_t>{1, 2, 3, 4}) throw std::runtime_error("Wrong fixture rows");
  std::cout << "snapshot 4, four live Parquet files, ids 1 2 3 4\n";
}
}  // namespace

int main(int argc, char** argv)
{
  try {
    if (argc != 4) throw std::runtime_error("Usage: generator SDK_LIB generate|verify path");
    for (auto const* module : {"local_file_system", "avro_file_format", "parquet_file_format"}) {
      auto const path = std::string(argv[1]) + "/libpaimon_" + module + ".so";
      if (!dlopen(path.c_str(), RTLD_NOW | RTLD_LOCAL)) throw std::runtime_error(dlerror());
    }
    if (std::string(argv[2]) == "generate") {
      generate(argv[3]);
    } else if (std::string(argv[2]) == "verify") {
      verify(argv[3]);
    } else {
      throw std::runtime_error("Expected generate or verify");
    }
  } catch (std::exception const& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}

/*
 *   Copyright (C) 2020 Nippon Telegraph and Telephone Corporation.

 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at

 *   http://www.apache.org/licenses/LICENSE-2.0

 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */

// Modified for Helios.

/**
 * @file server/storage/src/database.cc
 * Database operations and the startup and shutdown order of its epoch
 * framework, WAL, checkpoint worker and reaper.
 */

#include "helios/database.h"

#include <xmmintrin.h>

#include <algorithm>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "helios/config.h"

#include "index/masstree_index.h"
#include "index/secondary_index.h"
#include "pax/catalog.h"
#include "util/spdlog.h"
#include "wal/flush_trace.h"
namespace helios::storage {

namespace {

// Orders TID words by epoch and tid, leaving out the status bits.
uint64_t tid_order(Tidword tid) { return tid.obj >> 3; }

// What one recovery worker replayed. Workers fill theirs at the same time, so
// each has its own cache lines.
struct alignas(64) Replayed {
  EpochNumber highest_epoch = 1;
  // Live rows added minus removed; another worker may have added a row that
  // this one removes.
  std::unordered_map<Table *, int64_t> rows;
  // Records to remove after the join, if their word is still absent.
  std::vector<std::pair<index::MasstreeIndex *, std::string>> tombstones;
};

// Takes the record's lock bit and returns the word it held before.
Tidword lock_record(IndexRecord &item) {
  for (;;) {
    Tidword current = item.transaction_id.load();
    if (current.lock) {
      _mm_pause();
      continue;
    }
    Tidword locked = current;
    locked.lock = true;
    if (item.transaction_id.compare_exchange_weak(current, locked)) {
      return current;
    }
  }
}

// Throws when the table has no PAX schema: the recovery worker reports it
// and recovery fails.
Table &replay_table(TableDictionary &tables, uint32_t table_id) {
  Table *table = tables.get_table(table_id);
  if (table == nullptr || table->GetPaxTable() == nullptr) {
    throw std::runtime_error("PAX schema for table " +
                             std::to_string(table_id) + " is missing");
  }
  return *table;
}

// The secondary index of catalog id `id`, or null when the table does not
// hold it.
index::SecondaryIndex *secondary_index(Table &table, uint32_t id) {
  index::SecondaryIndex *index = nullptr;
  table.ForEachSecondaryIndex(
      [&](const std::string &, index::SecondaryIndex &candidate) {
        if (candidate.id == id) index = &candidate;
      });
  return index;
}

/**
 * @brief Applies one primary write if its TID is newer than the record's.
 *
 * @details A delete detaches the row and leaves the record as a tombstone. A
 * record's TID only grows, so a write that is not newer than an unlocked look
 * at it loses without the lock. Throws when `bytes` do not fit the schema or
 * no PAX slot is left.
 */
void replay_row(Table &table, std::string_view key, std::string_view bytes,
                Tidword tid, Replayed &out) {
  auto &tree = table.GetPrimaryIndex();
  auto &item = *static_cast<RowRecord *>(tree.GetOrInsert(key));
  if (tid_order(tid) <= tid_order(item.transaction_id.load())) return;
  pax::PaxTable &store = *table.GetPaxTable();
  pax::Row row;
  if (!tid.absent &&
      !pax::unpack_row(store.schema(),
                       reinterpret_cast<const std::byte *>(bytes.data()),
                       bytes.size(), row)) {
    throw std::runtime_error("value of " + std::string(key) + " in " +
                             table.Name() + " does not fit PAX");
  }

  const Tidword held = lock_record(item);
  if (tid_order(tid) <= tid_order(held)) {
    item.transaction_id.store(held);
    return;
  }
  const bool live = item.IsLive();
  if (tid.absent) {
    if (live) {
      item.DeleteRow(tid.epoch);
      --out.rows[&table];
    }
    out.tombstones.emplace_back(&tree, std::string(key));
  } else {
    if (!item.AllocateSlot(store, row, tid.epoch)) {
      item.transaction_id.store(held);
      throw std::runtime_error("no PAX slot for " + std::string(key) + " in " +
                               table.Name());
    }
    item.InstallRow(row, tid.epoch);
    if (!live) ++out.rows[&table];
  }
  tid.lock = false;
  item.transaction_id.store(tid);
}

/**
 * @brief Applies one primary key joining or leaving a secondary entry if its
 *        TID is not older than the entry's.
 *
 * @details The deltas of one commit share a TID and apply in log order. A
 * detach leaves the record, created if missing, as a tombstone.
 */
void replay_secondary(index::SecondaryIndex &index, std::string_view key,
                      std::string_view primary_key, Tidword tid, bool insert,
                      Replayed &out) {
  const bool unique = index.constraint == IndexConstraint::kUnique;
  std::string tree_key;
  if (!unique) tree_key = index::join_entry(index, key, primary_key);
  const std::string_view at = unique ? key : std::string_view(tree_key);
  IndexRecord &item = *index.tree.GetOrInsert(at);
  if (tid_order(tid) < tid_order(item.transaction_id.load())) return;

  const Tidword held = lock_record(item);
  if (tid_order(tid) < tid_order(held)) {
    item.transaction_id.store(held);
    return;
  }
  if (unique) {
    static_cast<UniqueRecord &>(item).set_primary_key(
        insert ? std::optional<std::string_view>(primary_key) : std::nullopt);
  } else if (insert) {
    static_cast<NonUniqueRecord &>(item).set_pk_len(tree_key.size() -
                                                    key.size());
  }
  if (!insert) out.tombstones.emplace_back(&index.tree, std::string(at));
  tid.absent = !insert;
  tid.lock = false;
  item.transaction_id.store(tid);
}

void replay_checkpoint(TableDictionary &tables,
                       const wal::CheckpointChunk &chunk, Replayed &out) {
  Table &table = replay_table(tables, chunk.table_id);
  index::SecondaryIndex *index = nullptr;
  if (chunk.index_id != 0) {
    index = secondary_index(table, chunk.index_id);
    if (index == nullptr) return;
  }
  for (const auto &entry : chunk.entries) {
    const Tidword tid = entry.transaction_id;
    out.highest_epoch = std::max<EpochNumber>(out.highest_epoch, tid.epoch);
    if (index == nullptr) {
      replay_row(table, entry.key, entry.value, tid, out);
    } else {
      replay_secondary(*index, entry.key, entry.value, tid, true, out);
    }
  }
}

void replay_log(TableDictionary &tables, const wal::LogRecords &records,
                Replayed &out) {
  for (const auto &record : records) {
    for (const auto &write : record.writes) {
      Table &table = replay_table(tables, write.table_id);
      const Tidword tid = write.transaction_id;
      out.highest_epoch = std::max<EpochNumber>(out.highest_epoch, tid.epoch);
      if (write.secondary_op == wal::SecondaryIndexOp::kNone) {
        replay_row(table, write.key, write.buffer, tid, out);
        continue;
      }
      index::SecondaryIndex *index = secondary_index(table, write.index_id);
      if (index == nullptr) continue;
      replay_secondary(*index, write.key, write.secondary_primary_key, tid,
                       write.secondary_op == wal::SecondaryIndexOp::kInsert,
                       out);
    }
  }
}

}  // namespace

Database::Database() : Database(Config()) {}

void Database::ReleaseThreadEpoch() { index::release_thread_epoch(); }

EpochNumber Database::await_durable(EpochNumber epoch) {
  logger_.AwaitCommitDurability(epoch, true);
  return logger_.GetDurableEpoch();
}

bool Database::HasTable(const std::string_view table_name) {
  return GetTable(table_name) != nullptr;
}

EpochNumber Database::ResumeEpochAbove(EpochNumber durable_epoch) {
  if (durable_epoch >= epoch::Framework::kEpochHighWater - 1) {
    SPDLOG_CRITICAL(
        "Startup failed: resuming above the recovered epoch {0} would reach "
        "the epoch high-water mark {1}",
        durable_epoch, epoch::Framework::kEpochHighWater);
    exit(EXIT_FAILURE);
  }
  return durable_epoch + 1;
}

Database::Database(const Config &config)
    : config_(config),
      logger_(config_),
      epoch_framework_(config_.epoch_duration_ms, MakeEpochHook()),
      scan_checkpoint_(config_, table_dictionary_, epoch_framework_, logger_) {
  SPDLOG_INFO("Storage instance has been constructed.");

  // Restore column and index definitions before any recovered value is
  // installed.
  auto catalog = pax::LoadCatalog(config_.work_dir);
  if (catalog.status == pax::Catalog::Status::kUnusable) {
    SPDLOG_CRITICAL("Cannot recover the PAX schema catalog: {}",
                    catalog.detail);
    exit(EXIT_FAILURE);
  }
  next_index_id_ = catalog.next_index_id;
  for (auto &[name, definition] : catalog.entries) {
    table_dictionary_.CreateTable(name, definition.id);
    Table *table = GetTable(name);
    if (!table->InstallPaxSchema(std::move(definition.schema))) {
      SPDLOG_CRITICAL("Cannot restore PAX schema for table {}", name);
      exit(EXIT_FAILURE);
    }
    // Declare the indexes before replay: one with no surviving record has to
    // carry its constraint too.
    for (const auto &index : definition.indexes) {
      if (!table->CreateSecondaryIndex(index.name, index.constraint, index.id,
                                       index.pk_slices)) {
        SPDLOG_CRITICAL("Cannot restore secondary index {} of table {}",
                        index.name, name);
        exit(EXIT_FAILURE);
      }
    }
  }
  Recover();

  // Restoring the indexes enrolled this thread in the Masstree epoch;
  // leaving it lets other threads reclaim what they retire.
  index::release_thread_epoch();

  // Abort the process if the running logger cannot persist its records.
  logger_.SetFailStop();

  // Initialise optional WAL timing before the logger can record events.
  wal::FlushTrace::Instance();

  // Checkpointing needs both WAL persistence and epoch advancement running.
  logger_.Start(&epoch_framework_);
  epoch_framework_.Start();
  scan_checkpoint_.Start();
}

Database::~Database() noexcept {
  // Wait for two epoch advances before shutting down background work.
  epoch_framework_.Sync();

  // Finish checkpoint work while its epoch and WAL waits can still complete.
  scan_checkpoint_.Stop();

  // Stop epoch notifications, then drain closed epochs and join the logger.
  epoch_framework_.Stop();
  logger_.Stop();

  // Report final epochs and write the optional WAL timing output.
  SPDLOG_DEBUG(
      "Epoch number and Durable epoch number are ended at {0}, and {1}, "
      "respectively.",
      epoch_framework_.GetGlobalEpoch(), logger_.GetDurableEpoch());
  wal::FlushTrace::Instance().Dump();

  SPDLOG_INFO("Storage instance has been destructed.");
}

const Config &Database::GetConfig() const noexcept { return config_; }

const std::unordered_map<std::string, uint64_t> &
Database::recovered_row_counts() const noexcept {
  return recovered_row_counts_;
}

std::function<void(EpochNumber)> Database::MakeEpochHook() {
  // The epoch thread calls this with the global epoch it just published.
  const auto interval = std::chrono::milliseconds(config_.epoch_duration_ms);
  return [this, interval, last_tick = std::chrono::steady_clock::time_point()](
             const EpochNumber global_epoch) mutable {
    // Workers lag E by at most one epoch, so none remain in epochs <= E - 2.
    // Commit epochs are positive, so E - 2 must be at least 1.
    if (global_epoch >= 3) {
      const EpochNumber closed_epoch = global_epoch - 2;
      logger_.RequestFlush(closed_epoch);
      // A purged key reads as never written, so a delete also waits for `D`.
      reaper_.Purge(std::min(closed_epoch, logger_.GetDurableEpoch()));
    }

    // Tick masstree's epoch, which paces only RCU frees of retired leaves,
    // index records and UNIQUE key blocks, at most once per epoch duration
    // however often requests advance E; workers leave via ReleaseThreadEpoch.
    const auto now = std::chrono::steady_clock::now();
    if (now - last_tick >= interval) {
      last_tick = now;
      index::advance_epoch();
    }
  };
}

bool Database::CreateTable(const std::string_view table_name) {
  return table_dictionary_.CreateTable(table_name);
}

bool Database::CreateSecondaryIndex(const std::string_view table_name,
                                    const std::string_view index_name,
                                    IndexConstraint index_type,
                                    std::vector<uint32_t> pk_slices) {
  // A value the wire carried that is neither of the declared ones names a
  // promise this storage does not know how to keep.
  if (index_type != IndexConstraint::kNone &&
      index_type != IndexConstraint::kUnique) {
    return false;
  }
  // Only a non-unique record's key holds slices, each an offset and a length.
  if (!pk_slices.empty() &&
      (index_type == IndexConstraint::kUnique || pk_slices.size() % 2 != 0)) {
    return false;
  }
  // An empty name addresses the primary index.
  if (index_name.empty()) return false;
  // Serialized with the other definition changes.
  std::lock_guard<std::mutex> lk(ddl_mutex_);
  Table *table = GetTable(table_name);
  if (table == nullptr) return false;
  // A query node that declares an index the storage already holds gets the
  // answer the declaration deserves: the same constraint, or a refusal.
  if (auto *existing = table->GetSecondaryIndex(index_name)) {
    return existing->constraint == index_type &&
           existing->pk_slices == pk_slices;
  }
  // The catalog holds the index before it takes a write, since recovery
  // replays only the writes of indexes the catalog holds.
  const uint32_t id = next_index_id_;
  auto entries = CatalogSnapshot();
  if (auto it = entries.find(table->Name()); it != entries.end()) {
    it->second.indexes.push_back(
        {std::string(index_name), index_type, id, pk_slices});
  }
  if (!pax::StoreCatalog(config_.work_dir, entries, id + 1)) return false;
  next_index_id_ = id + 1;
  return table->CreateSecondaryIndex(index_name, index_type, id,
                                     std::move(pk_slices));
}

bool Database::DropSecondaryIndexes(
    const std::string_view table_name,
    const std::vector<std::string> &index_names) {
  std::vector<std::unique_ptr<Table::IndexNode>> dropped;
  {
    std::lock_guard<std::mutex> lk(ddl_mutex_);
    Table *table = GetTable(table_name);
    if (table == nullptr) return false;
    // The catalog loses every named index before lookups stop finding them.
    auto entries = CatalogSnapshot();
    if (auto it = entries.find(table->Name()); it != entries.end()) {
      auto &indexes = it->second.indexes;
      indexes.erase(std::remove_if(indexes.begin(), indexes.end(),
                                   [&index_names](const auto &index) {
                                     return std::count(index_names.begin(),
                                                       index_names.end(),
                                                       index.name) != 0;
                                   }),
                    indexes.end());
    }
    if (!pax::StoreCatalog(config_.work_dir, entries, next_index_id_))
      return false;
    for (const auto &name : index_names) {
      if (auto node = table->UnlinkSecondaryIndex(name))
        dropped.push_back(std::move(node));
    }
  }
  if (dropped.empty()) return true;

  // A thread finds an index only inside its Masstree epoch, and a commit
  // queues its tombstones before leaving it.
  index::synchronize_rcu();
  for (auto &node : dropped) {
    reaper_.Forget(node->index.tree);
    node->index.tree.Destroy();
  }
  return true;
}

Table *Database::GetTable(const std::string_view table_name) const {
  return table_dictionary_.GetTable(table_name);
}

pax::CatalogEntries Database::CatalogSnapshot() {
  pax::CatalogEntries entries;
  table_dictionary_.ForEachTable([&entries](Table &table) {
    const auto *store = table.GetPaxTable();
    if (store == nullptr) return;
    auto &definition = entries[table.Name()];
    definition.id = table.id();
    definition.schema = store->schema();
    definition.indexes = table.IndexDefinitions();
  });
  return entries;
}

bool Database::WriteCheckpoint(uint64_t *out_version_retries) {
  wal::EpochScanCheckpoint::Stats stats;
  const bool published = scan_checkpoint_.RunOnce(&stats);
  if (out_version_retries != nullptr)
    *out_version_retries = stats.version_retries;
  return published;
}

void Database::Recover() {
  SPDLOG_INFO("Start recovery process");
  wal::Recovery recovery;
  recovery.threads = std::max(1u, std::thread::hardware_concurrency());

  std::vector<Replayed> replayed(recovery.threads);
  recovery.checkpoint = [this, &replayed](const wal::CheckpointChunk &chunk,
                                          unsigned w) {
    replay_checkpoint(table_dictionary_, chunk, replayed[w]);
  };
  recovery.log = [this, &replayed](const wal::LogRecords &records, unsigned w) {
    replay_log(table_dictionary_, records, replayed[w]);
  };
  const wal::Logger::RecoveryResult recovered = logger_.Recover(recovery);
  if (recovered.status != wal::Logger::RecoveryStatus::kOk) {
    SPDLOG_CRITICAL(
        "Recovery failed: the write-ahead log could not be read; refusing to "
        "start with an unknown durable state");
    exit(EXIT_FAILURE);
  }
  SPDLOG_DEBUG("  Durable epoch is resumed from {0}", recovered.durable_epoch);

  // Remove the records whose word is absent once the workers have joined.
  for (const auto &worker : replayed) {
    for (const auto &[tree, key] : worker.tombstones) {
      IndexRecord *item = tree->Get(key);
      if (item != nullptr && item->transaction_id.load().absent) {
        tree->Remove(key);
      }
    }
  }

  EpochNumber highest_epoch = 1;
  std::unordered_map<Table *, int64_t> rows;
  for (const auto &worker : replayed) {
    highest_epoch = std::max(highest_epoch, worker.highest_epoch);
    for (const auto &[table, n] : worker.rows) rows[table] += n;
  }

  const EpochNumber resumed_epoch =
      ResumeEpochAbove(std::max(highest_epoch, recovered.durable_epoch));
  SPDLOG_DEBUG("  Global epoch is resumed from {0}", resumed_epoch);
  epoch_framework_.SetGlobalEpoch(resumed_epoch);
  uint64_t live = 0;
  for (const auto &[table, n] : rows) {
    if (n <= 0) continue;
    recovered_row_counts_.emplace(table->Name(), n);
    live += n;
  }
  SPDLOG_INFO("Finish recovery process: {} rows in {} tables", live,
              recovered_row_counts_.size());
}

}  // namespace helios::storage

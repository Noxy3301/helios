/**
 * @file server/storage/tests/parallel_recovery_test.cc
 * That recovery on a pool of threads rebuilds the rows and secondary entries
 * a random history left.
 */

#include <gtest/gtest.h>

#include <filesystem>
#include <map>
#include <random>
#include <set>
#include <string>
#include <tuple>
#include <vector>

#include "helios/config.h"
#include "helios/database.h"

#include "db_helper.h"

namespace {

using helios::storage::CommitDurability;
using helios::storage::Database;
using helios::storage::RowOp;

constexpr const char *kTable = "t";
constexpr int kKeys = 24;
constexpr int kUniqueKeys = 8;
constexpr int kCommits = 3000;

// Every live row and secondary entry, as the scans return them.
using State = std::map<std::string, std::string>;

State Capture(Database &db) {
  State state;
  for (const auto &[key, value] :
       TestHelper::Scan(db, kTable, "", TestHelper::kMaxKey)) {
    state["row|" + key] = value;
  }
  for (const char *index : {"u", "n"}) {
    for (const auto &[secondary_key, primary_key] :
         TestHelper::ScanIndex(db, kTable, index, "", TestHelper::kMaxKey)) {
      state[std::string(index) + "|" + secondary_key + "|" + primary_key] = "";
    }
  }
  return state;
}

std::string Key(int i) { return "k" + std::to_string(i); }

int pick(std::mt19937 &rng, int n) {
  return std::uniform_int_distribution<int>(0, n - 1)(rng);
}

// Seed, and whether a checkpoint is taken halfway.
class ParallelRecoveryTest
    : public ::testing::TestWithParam<std::tuple<unsigned, bool>> {
 protected:
  std::mt19937 rng_;
  std::set<int> live_;
  std::map<int, int> unique_;

  void run(Database &db, int begin, int end) {
    for (int c = begin; c < end; ++c) {
      std::vector<TestHelper::RowWrite> writes;
      std::vector<TestHelper::IndexOp> ops;
      std::set<int> written;
      for (int w = 1 + pick(rng_, 3); w > 0; --w) {
        const int k = pick(rng_, kKeys);
        if (!written.insert(k).second) continue;
        if (!live_.count(k)) {
          // Rows of varied width, so that a replaced row may move its slot.
          writes.push_back(
              {kTable, Key(k),
               TestHelper::Row(std::string(1 + pick(rng_, 200), 'a' + c % 26)),
               RowOp::kInsert});
          live_.insert(k);
        } else if (pick(rng_, 3) == 0) {
          writes.push_back({kTable, Key(k), "", RowOp::kDelete});
          live_.erase(k);
        } else {
          writes.push_back(
              {kTable, Key(k),
               TestHelper::Row(std::string(1 + pick(rng_, 200), 'A' + c % 26)),
               RowOp::kUpdate});
        }
      }

      // Non-unique deltas: either one, or a detach and insert pair (in either
      // order) of one entry; a detach may name an entry that is missing.
      for (int d = pick(rng_, 3); d > 0; --d) {
        const std::string sk = "n" + std::to_string(pick(rng_, 4));
        const std::string pk = Key(pick(rng_, kKeys));
        const int kind = pick(rng_, 4);
        const bool remove = kind % 2 == 0;
        ops.push_back({kTable, "n", sk, pk, remove});
        if (kind < 2) ops.push_back({kTable, "n", sk, pk, !remove});
      }

      // UNIQUE deltas the commit accepts: a detach of the held key, maybe
      // followed by an insert of another; a detach of a key not held; an
      // insert into a free entry or of the held key again.
      for (int d = pick(rng_, 3); d > 0; --d) {
        const int s = pick(rng_, kUniqueKeys);
        const std::string sk = "u" + std::to_string(s);
        const int pk = pick(rng_, kKeys);
        auto held = unique_.find(s);
        if (held == unique_.end()) {
          ops.push_back({kTable, "u", sk, Key(pk), pick(rng_, 4) == 0});
          if (!ops.back().remove) unique_[s] = pk;
          continue;
        }
        switch (pick(rng_, 4)) {
          case 0:
            ops.push_back({kTable, "u", sk, Key(held->second), true});
            unique_.erase(held);
            break;
          case 1:
            ops.push_back({kTable, "u", sk, Key(held->second), true});
            ops.push_back({kTable, "u", sk, Key(pk), false});
            held->second = pk;
            break;
          case 2:
            if (pk != held->second) {
              ops.push_back({kTable, "u", sk, Key(pk), true});
            }
            break;
          default:
            ops.push_back({kTable, "u", sk, Key(held->second), false});
        }
      }

      // Bound the size of an epoch so it fits a 64 KiB segment.
      auto durability = CommitDurability::kAsync;
      if ((c + 1) % 32 == 0) durability = CommitDurability::kSync;
      // The reaper can unlink a tombstone between lookup and locking.
      std::string reason;
      size_t detached = 0;
      while (!TestHelper::CommitRows(db, {}, writes, ops, {}, reason,
                                     durability)) {
        ASSERT_EQ(reason, "write_target_detached") << c;
        ASSERT_LE(++detached, writes.size() + ops.size());
      }
    }
  }
};

TEST_P(ParallelRecoveryTest, RecoveryRebuildsTheCommittedState) {
  const auto [seed, checkpoint] = GetParam();
  rng_.seed(seed);

  TestHelper::TempDir dir;
  auto config = dir.config();
  config.epoch_duration_ms = 5;
  config.wal_segment_bytes = 64 * 1024;
  State captured;
  uint64_t live_rows = 0;
  {
    Database db(config);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable, 256));
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, "u", helios::storage::IndexConstraint::kUnique));
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, "n", helios::storage::IndexConstraint::kNone));

    ASSERT_NO_FATAL_FAILURE(run(db, 0, kCommits / 2));
    if (checkpoint) {
      ASSERT_TRUE(db.WriteCheckpoint());
    }
    ASSERT_NO_FATAL_FAILURE(run(db, kCommits / 2, kCommits));
    captured = Capture(db);
    live_rows = live_.size();
  }

  size_t segments = 0;
  for (const auto &entry :
       std::filesystem::directory_iterator(config.work_dir)) {
    if (entry.path().extension() == ".log") ++segments;
  }
  EXPECT_GT(segments, 8u);

  Database db(config);
  EXPECT_EQ(captured, Capture(db));
  const auto &counts = db.recovered_row_counts();
  const auto it = counts.find(kTable);
  EXPECT_EQ(live_rows, it == counts.end() ? 0u : it->second);
  EXPECT_TRUE(
      TestHelper::CommitWrites(db, {{kTable, "after", "v", RowOp::kInsert}}));
}

INSTANTIATE_TEST_SUITE_P(Seeds, ParallelRecoveryTest,
                         ::testing::Combine(::testing::Values(1u, 2u, 3u),
                                            ::testing::Bool()));

}  // namespace

/**
 * @file server/storage/tests/parallel_recovery_test.cc
 * That recovery on a pool of threads rebuilds the rows and secondary entries
 * a random history left.
 */

#include <gtest/gtest.h>
#include <unistd.h>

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
  void SetUp() override {
    std::string pattern =
        (std::filesystem::temp_directory_path() / "helios_parallel_XXXXXX")
            .string();
    std::vector<char> buffer(pattern.begin(), pattern.end());
    buffer.push_back('\0');
    ASSERT_NE(::mkdtemp(buffer.data()), nullptr);
    root_ = buffer.data();
  }

  void TearDown() override {
    std::error_code ec;
    std::filesystem::remove_all(root_, ec);
  }

  helios::storage::Config MakeConfig() const {
    helios::storage::Config config;
    config.epoch_duration_ms = 5;
    config.work_dir = root_;
    config.wal_segment_bytes = 64 * 1024;
    return config;
  }

  std::string root_;
};

TEST_P(ParallelRecoveryTest, RecoveryRebuildsTheCommittedState) {
  const auto [seed, checkpoint] = GetParam();
  std::mt19937 rng(seed);

  State captured;
  uint64_t live_rows = 0;
  {
    auto db = std::make_unique<Database>(MakeConfig());
    ASSERT_TRUE(TestHelper::CreateTable(*db, kTable, 256));
    ASSERT_TRUE(db->CreateSecondaryIndex(
        kTable, "u", helios::storage::IndexConstraint::kUnique));
    ASSERT_TRUE(db->CreateSecondaryIndex(
        kTable, "n", helios::storage::IndexConstraint::kNone));

    std::set<int> live;
    std::map<int, int> unique;
    for (int c = 0; c < kCommits; ++c) {
      if (checkpoint && c == kCommits / 2) {
        ASSERT_TRUE(db->WriteCheckpoint());
      }
      std::vector<TestHelper::RowWrite> writes;
      std::vector<TestHelper::IndexOp> ops;
      std::set<int> written;
      std::set<int> now_live = live;
      for (int w = 1 + pick(rng, 3); w > 0; --w) {
        const int k = pick(rng, kKeys);
        if (!written.insert(k).second) continue;
        if (!live.count(k)) {
          // Rows of varied width, so that a replaced row may move its slot.
          writes.push_back(
              {kTable, Key(k),
               TestHelper::Row(std::string(1 + pick(rng, 200), 'a' + c % 26)),
               RowOp::kInsert});
          now_live.insert(k);
        } else if (pick(rng, 3) == 0) {
          writes.push_back({kTable, Key(k), "", RowOp::kDelete});
          now_live.erase(k);
        } else {
          writes.push_back(
              {kTable, Key(k),
               TestHelper::Row(std::string(1 + pick(rng, 200), 'A' + c % 26)),
               RowOp::kUpdate});
        }
      }

      // Non-unique deltas: either one, or a detach and insert pair (in either
      // order) of one entry; a detach may name an entry that is missing.
      for (int d = pick(rng, 3); d > 0; --d) {
        const std::string sk = "n" + std::to_string(pick(rng, 4));
        const std::string pk = Key(pick(rng, kKeys));
        const int kind = pick(rng, 4);
        if (kind == 0) {
          ops.push_back({kTable, "n", sk, pk, true});
          ops.push_back({kTable, "n", sk, pk, false});
        } else if (kind == 1) {
          ops.push_back({kTable, "n", sk, pk, false});
          ops.push_back({kTable, "n", sk, pk, true});
        } else {
          ops.push_back({kTable, "n", sk, pk, kind == 2});
        }
      }

      // UNIQUE deltas the commit accepts: a detach of the held key, maybe
      // followed by an insert of another; a detach of a key not held; an
      // insert into a free entry or of the held key again.
      std::map<int, int> now_unique = unique;
      for (int d = pick(rng, 3); d > 0; --d) {
        const int s = pick(rng, kUniqueKeys);
        const std::string sk = "u" + std::to_string(s);
        const int pk = pick(rng, kKeys);
        auto held = now_unique.find(s);
        if (held == now_unique.end()) {
          ops.push_back({kTable, "u", sk, Key(pk), pick(rng, 4) == 0});
          if (!ops.back().remove) now_unique[s] = pk;
          continue;
        }
        switch (pick(rng, 4)) {
          case 0:
            ops.push_back({kTable, "u", sk, Key(held->second), true});
            now_unique.erase(held);
            break;
          case 1:
            ops.push_back({kTable, "u", sk, Key(held->second), true});
            ops.push_back({kTable, "u", sk, Key(pk), false});
            held->second = pk;
            break;
          case 2:
            if (pk != held->second)
              ops.push_back({kTable, "u", sk, Key(pk), true});
            break;
          default:
            ops.push_back({kTable, "u", sk, Key(held->second), false});
        }
      }

      std::string reason;
      if (TestHelper::CommitRows(*db, {}, writes, ops, {}, reason)) {
        live = now_live;
        unique = now_unique;
      }
    }
    captured = Capture(*db);
    live_rows = live.size();
    db.reset();
  }

  size_t segments = 0;
  for (const auto &entry : std::filesystem::directory_iterator(root_)) {
    if (entry.path().extension() == ".log") ++segments;
  }
  EXPECT_GT(segments, 8u);

  Database db(MakeConfig());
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

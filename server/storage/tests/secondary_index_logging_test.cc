/*
 *   Copyright (C) 2020 Nippon Telegraph and Telephone Corporation
 *   All rights reserved.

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
 * @file server/storage/tests/secondary_index_logging_test.cc
 * Secondary deltas in the WAL and the entries recovered from them.
 */

#include <map>
#include <string>
#include <vector>

#include "helios/config.h"
#include "helios/database.h"

#include "db_helper.h"
#include "gtest/gtest.h"
#include "wal/wal.h"

namespace {

// The secondary deltas the log holds for `key`, one list per commit in TID
// order, each "+pk" for an insert and "-pk" for a detach.
std::vector<std::vector<std::string>> LoggedDeltas(
    const helios::storage::Config &conf, const std::string &key) {
  helios::storage::wal::Wal wal(conf.work_dir,
                                helios::storage::wal::WalIo::Posix(),
                                conf.wal_segment_bytes);
  std::map<uint64_t, std::vector<std::string>> commits;
  const auto scan =
      wal.Scan(0, [&](const helios::storage::wal::LogRecords &batch) {
        for (const auto &record : batch) {
          for (const auto &write : record.writes) {
            if (write.key != key ||
                write.secondary_op ==
                    helios::storage::wal::SecondaryIndexOp::kNone) {
              continue;
            }
            const bool insert = write.secondary_op ==
                                helios::storage::wal::SecondaryIndexOp::kInsert;
            commits[write.transaction_id.obj >> 3].push_back(
                (insert ? "+" : "-") + write.secondary_primary_key);
          }
        }
      });
  EXPECT_EQ(scan.status, helios::storage::wal::WalScanResult::Status::kOk);
  std::vector<std::vector<std::string>> out;
  for (auto &[tid, deltas] : commits) out.push_back(std::move(deltas));
  return out;
}

using SecondaryIndexLoggingTest = TestHelper::UsersTest;

TEST_F(SecondaryIndexLoggingTest, RecoveryKeepsLastSecondaryDeltaWithSameTid) {
  ASSERT_TRUE(db_->CreateSecondaryIndex(
      "users", "idx", helios::storage::IndexConstraint::kNone));
  ASSERT_TRUE(TestHelper::CommitWrites(
      *db_, {{"users", "a", "value_a"}, {"users", "b", "value_b"}},
      {{"users", "idx", "keep", "a", false},
       {"users", "idx", "drop", "b", false}}));

  // Changes to the same secondary entry in one commit share a TID.
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {},
                                       {{"users", "idx", "drop", "a", false},
                                        {"users", "idx", "drop", "a", true},
                                        {"users", "idx", "keep", "a", true},
                                        {"users", "idx", "keep", "a", false}}));
  EXPECT_EQ(std::vector<std::string>({"b"}),
            TestHelper::ReadIndex(*db_, "users", "idx", "drop"));
  EXPECT_EQ(std::vector<std::string>({"a"}),
            TestHelper::ReadIndex(*db_, "users", "idx", "keep"));

  restart();
  EXPECT_EQ(std::vector<std::string>({"b"}),
            TestHelper::ReadIndex(*db_, "users", "idx", "drop"));
  EXPECT_EQ(std::vector<std::string>({"a"}),
            TestHelper::ReadIndex(*db_, "users", "idx", "keep"));
}

TEST_F(SecondaryIndexLoggingTest, UniqueLogsOnlyDeltasThatChangeTheEntry) {
  ASSERT_TRUE(db_->CreateSecondaryIndex(
      "users", "u", helios::storage::IndexConstraint::kUnique));
  ASSERT_TRUE(
      TestHelper::CommitWrites(*db_, {{"users", "A", "a"}, {"users", "B", "b"}},
                               {{"users", "u", "k", "A"}}));
  ASSERT_TRUE(
      TestHelper::CommitWrites(*db_, {}, {{"users", "u", "k", "A", true}}));
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {}, {{"users", "u", "k", "B"}}));
  ASSERT_TRUE(
      TestHelper::CommitWrites(*db_, {}, {{"users", "u", "k", "A", true}}));
  // Within one commit: a repeated insert, a detach of a key not held, a
  // detach and insert pair, and an insert of the held key before its detach.
  ASSERT_TRUE(TestHelper::CommitWrites(
      *db_, {}, {{"users", "u", "p", "A"}, {"users", "u", "p", "A"}}));
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {},
                                       {{"users", "u", "p", "X", true},
                                        {"users", "u", "p", "A", true},
                                        {"users", "u", "p", "B"}}));
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {},
                                       {{"users", "u", "p", "B"},
                                        {"users", "u", "p", "B", true},
                                        {"users", "u", "p", "B", true}}));
  db_.reset();

  using Deltas = std::vector<std::vector<std::string>>;
  EXPECT_EQ((Deltas{{"+A"}, {"-A"}, {"+B"}}), LoggedDeltas(config_, "k"));
  EXPECT_EQ((Deltas{{"+A"}, {"-A", "+B"}, {"-B"}}), LoggedDeltas(config_, "p"));

  restart();
  EXPECT_EQ(std::vector<std::string>({"B"}),
            TestHelper::ReadIndex(*db_, "users", "u", "k"));
  EXPECT_TRUE(TestHelper::ReadIndex(*db_, "users", "u", "p").empty());
}

TEST_F(SecondaryIndexLoggingTest, RecoveryKeepsADeltaForAnEmptyPrimaryKey) {
  ASSERT_TRUE(db_->CreateSecondaryIndex(
      "users", "idx", helios::storage::IndexConstraint::kNone));
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {{"users", "", "value"}},
                                       {{"users", "idx", "k", "", false}}));
  EXPECT_EQ(std::vector<std::string>({""}),
            TestHelper::ReadIndex(*db_, "users", "idx", "k"));

  restart();
  EXPECT_EQ(std::vector<std::string>({""}),
            TestHelper::ReadIndex(*db_, "users", "idx", "k"));

  // A dropped delete would bring the key back after the restart.
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {{"users", "", "value"}},
                                       {{"users", "idx", "k", "", true}}));
  restart();
  EXPECT_TRUE(TestHelper::ReadIndex(*db_, "users", "idx", "k").empty());
}

TEST_F(SecondaryIndexLoggingTest, RecoverySkipsTheDroppedIndexId) {
  ASSERT_TRUE(db_->CreateSecondaryIndex(
      "users", "idx", helios::storage::IndexConstraint::kNone));
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {{"users", "a", "value_a"}},
                                       {{"users", "idx", "old", "a", false}}));
  ASSERT_TRUE(db_->WriteCheckpoint());
  ASSERT_TRUE(db_->DropSecondaryIndexes("users", {"idx"}));
  ASSERT_TRUE(db_->CreateSecondaryIndex(
      "users", "idx", helios::storage::IndexConstraint::kNone));
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {},
                                       {{"users", "idx", "new", "a", false}}));

  restart();
  EXPECT_TRUE(TestHelper::ReadIndex(*db_, "users", "idx", "old").empty());
  EXPECT_EQ(std::vector<std::string>({"a"}),
            TestHelper::ReadIndex(*db_, "users", "idx", "new"));
}

TEST_F(SecondaryIndexLoggingTest, ReplaysEveryKeyUnderOneValue) {
  ASSERT_TRUE(db_->CreateSecondaryIndex(
      "users", "age", helios::storage::IndexConstraint::kNone));
  std::vector<TestHelper::RowWrite> writes;
  std::vector<TestHelper::IndexOp> ops;
  std::vector<std::string> keys;
  for (int i = 1000; i < 1300; ++i) {
    const auto key = std::to_string(i);
    keys.push_back(key);
    writes.push_back({"users", key, key});
    ops.push_back({"users", "age", "30", key});
  }
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, writes, ops));
  restart();
  EXPECT_EQ(TestHelper::ReadIndex(*db_, "users", "age", "30"), keys);
}

}  // namespace

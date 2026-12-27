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
 * @file server/storage/tests/database_test.cc
 * Table isolation, primary scans and concurrent writes.
 */

#include "helios/database.h"

#include <atomic>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "helios/config.h"

#include "db_helper.h"
#include "gtest/gtest.h"

namespace {
constexpr const char *kTable = "users";
using DatabaseTest = TestHelper::UsersTest;
using Rows = std::vector<std::pair<std::string, std::string>>;

TEST_F(DatabaseTest, OneCreatorPerTableName) {
  std::atomic<int> created[100]{};
  std::atomic<int> ready{0};
  std::vector<std::thread> workers;
  for (int i = 0; i < 4; ++i) {
    workers.emplace_back([&] {
      ++ready;
      while (ready != 4) std::this_thread::yield();
      for (int j = 0; j < 100; ++j) {
        if (db_->CreateTable(std::to_string(j))) ++created[j];
      }
    });
  }
  for (auto &worker : workers) worker.join();
  for (int j = 0; j < 100; ++j) {
    EXPECT_EQ(created[j].load(), 1) << j;
    EXPECT_TRUE(db_->HasTable(std::to_string(j))) << j;
  }
}

TEST_F(DatabaseTest, SameKeyInTwoTables) {
  ASSERT_FALSE(db_->CreateTable(kTable));
  ASSERT_TRUE(TestHelper::CreateTable(*db_, "accounts"));
  ASSERT_TRUE(TestHelper::CommitWrites(
      *db_,
      {{kTable, "a", "Alice"}, {kTable, "b", "Bob"}, {"accounts", "a", "42"}}));
  EXPECT_EQ(TestHelper::Read(*db_, kTable, "a"), "Alice");
  EXPECT_EQ(TestHelper::Read(*db_, "accounts", "a"), "42");
  EXPECT_FALSE(TestHelper::Read(*db_, "accounts", "b"));
}

TEST_F(DatabaseTest, IndexDeclarationMustMatch) {
  using helios::storage::IndexConstraint;
  EXPECT_FALSE(
      db_->CreateSecondaryIndex("missing", "age", IndexConstraint::kNone));
  EXPECT_FALSE(db_->CreateSecondaryIndex(kTable, "", IndexConstraint::kNone));
  ASSERT_TRUE(db_->CreateSecondaryIndex(kTable, "age", IndexConstraint::kNone));
  EXPECT_TRUE(db_->CreateSecondaryIndex(kTable, "age", IndexConstraint::kNone));
  EXPECT_FALSE(
      db_->CreateSecondaryIndex(kTable, "age", IndexConstraint::kUnique));
}

TEST_F(DatabaseTest, Scan) {
  ASSERT_TRUE(TestHelper::CommitWrites(
      *db_,
      {{kTable, "a", "Alice"}, {kTable, "b", "Bob"}, {kTable, "c", "Carol"}}));
  EXPECT_EQ(TestHelper::Scan(*db_, kTable, "a", "c"),
            (Rows{{"a", "Alice"}, {"b", "Bob"}}));
  EXPECT_EQ(TestHelper::Scan(*db_, kTable, "a", "c", 1),
            (Rows{{"a", "Alice"}}));
  EXPECT_TRUE(TestHelper::Scan(*db_, kTable, "c", "a").empty());
  EXPECT_EQ(TestHelper::Scan(*db_, kTable, "c", TestHelper::kMaxKey),
            (Rows{{"c", "Carol"}}));

  ASSERT_TRUE(TestHelper::Delete(*db_, kTable, "b"));
  EXPECT_FALSE(TestHelper::Read(*db_, kTable, "b"));
  EXPECT_EQ(TestHelper::Scan(*db_, kTable, "a", TestHelper::kMaxKey),
            (Rows{{"a", "Alice"}, {"c", "Carol"}}));
}

void check_epoch_released(helios::storage::Database &db) {
  const auto view =
      db.OpenPaxView(1000, helios::storage::CommitDurability::kAsync);
  EXPECT_TRUE(view.valid) << view.error;
  db.ClosePaxView(view);
}

TEST_F(DatabaseTest, FailedCommitLeavesItsEpoch) {
  using helios::storage::CommitDurability;
  using helios::storage::RowOp;
  const std::vector<TestHelper::RowWrite> writes = {
      {kTable, "new", TestHelper::Row("value")}};
  TestHelper::Range invalid_range;
  invalid_range.table_name = kTable;
  std::string reason;
  EXPECT_FALSE(TestHelper::CommitRows(*db_, {}, writes, {}, {invalid_range},
                                      reason, CommitDurability::kAsync));
  EXPECT_EQ("range_end_key_missing", reason);
  check_epoch_released(*db_);

  EXPECT_FALSE(TestHelper::CommitRows(*db_, {}, writes,
                                      {{kTable, "missing_index", "s", "new"}},
                                      {}, reason, CommitDurability::kAsync));
  EXPECT_EQ("secondary_index_missing", reason);
  check_epoch_released(*db_);
  EXPECT_FALSE(TestHelper::ReadRow(*db_, kTable, "new").has_value());
  EXPECT_TRUE(
      TestHelper::WriteRow(*db_, kTable, "new", TestHelper::Row("next")));

  EXPECT_FALSE(TestHelper::CommitRows(
      *db_, {}, {{kTable, "new", TestHelper::Row("duplicate"), RowOp::kInsert}},
      {}, {}, reason, CommitDurability::kAsync));
  EXPECT_EQ("duplicate_primary_key", reason);
  check_epoch_released(*db_);
  EXPECT_EQ(TestHelper::Row("next"),
            TestHelper::ReadRow(*db_, kTable, "new").value());
}

TEST_F(DatabaseTest, ThreadSafetyWrites) {
  std::vector<std::thread> threads;
  for (int i = 0; i < 4; ++i) {
    threads.emplace_back([&, i] {
      const std::string value = std::to_string(i);
      EXPECT_TRUE(TestHelper::CommitWrites(
          *db_, {{kTable, "a", value}, {kTable, "b", value}}));
    });
  }
  for (auto &thread : threads) thread.join();
  const auto value = TestHelper::Read(*db_, kTable, "a");
  ASSERT_TRUE(value);
  EXPECT_EQ(TestHelper::Read(*db_, kTable, "b"), value);
}

TEST_F(DatabaseTest, PaxReadsReturnRowAndRejectOversizedField) {
  std::string commit_reason;
  const char *kTable = "projected";
  ASSERT_TRUE(db_->CreateTable(kTable));
  ASSERT_TRUE(db_->InstallPaxSchema(kTable, {1, 3, 3}));
  ASSERT_TRUE(db_->CreateSecondaryIndex(
      kTable, "name", helios::storage::IndexConstraint::kNone));

  // Row format: null flags, then two length-prefixed three-byte fields.
  const std::string null_flags("\1\1\0", 3);
  const std::string row = null_flags + "\1\3abc\1\3def";
  ASSERT_TRUE(TestHelper::CommitRows(*db_, {}, {{kTable, "alice", row}},
                                     {{kTable, "name", "a", "alice"}}, {},
                                     commit_reason));

  const auto point = db_->Read(kTable, "alice");
  const auto primary = db_->Scan(kTable, "alice", "bob", 0, false);
  const auto secondary = db_->ScanIndex(kTable, "name", "a", "b", 0, false);
  db_->ReleaseThreadEpoch();

  ASSERT_TRUE(point.found);
  EXPECT_EQ(point.value, row);
  ASSERT_TRUE(primary.ok);
  ASSERT_EQ(primary.rows.size(), 1u);
  EXPECT_EQ(primary.rows[0].value, row);
  EXPECT_EQ(primary.rows[0].tid, point.tid);
  ASSERT_TRUE(secondary.ok);
  ASSERT_EQ(secondary.rows.size(), 1u);
  EXPECT_EQ(secondary.rows[0].value, row);
  EXPECT_EQ(secondary.rows[0].tid, point.tid);

  // An oversized field is rejected; the earlier value remains in PAX.
  const std::string oversized = null_flags + "\1\4abcd\1\3def";
  EXPECT_FALSE(TestHelper::WriteRow(*db_, kTable, "alice", oversized));
  EXPECT_EQ(TestHelper::ReadRow(*db_, kTable, "alice").value(), row);
}

}  // namespace

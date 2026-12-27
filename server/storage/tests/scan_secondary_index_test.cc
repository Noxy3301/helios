// Modified for Helios.

/**
 * @file server/storage/tests/scan_secondary_index_test.cc
 * Scanning a secondary index: order, bounds, and the keys an insert or a
 * delete adds or removes.
 */

#include <algorithm>
#include <string>
#include <utility>
#include <vector>

#include "helios/config.h"
#include "helios/database.h"
#include "helios/index.h"

#include "db_helper.h"
#include "gtest/gtest.h"

namespace {
using helios::storage::IndexConstraint;
using SecondaryScanRows = std::vector<std::pair<std::string, std::string>>;
}  // namespace

using ScanSecondaryIndexTest = TestHelper::UsersTest;

TEST_F(ScanSecondaryIndexTest, ManyRowsPerValue) {
  ASSERT_TRUE(db_->CreateSecondaryIndex("users", "group_index",
                                        IndexConstraint::kNone));

  // Four values of 100 rows each, interleaved by primary key and fed in
  // descending order. Fixed-width keys keep one value's non-unique index
  // records apart.
  SecondaryScanRows all;
  std::vector<TestHelper::RowWrite> rows;
  std::vector<TestHelper::IndexOp> ops;
  for (int i = 399; i >= 0; --i) {
    const std::string pk = "u" + std::to_string(1000 + i);
    const std::string sk = "g" + std::to_string(i % 4);
    rows.push_back({"users", pk, pk});
    ops.push_back({"users", "group_index", sk, pk});
    all.emplace_back(sk, pk);
  }
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, rows, ops));
  std::sort(all.begin(), all.end());
  const SecondaryScanRows g1_g2(all.begin() + 100, all.begin() + 300);
  const SecondaryScanRows g2(all.begin() + 200, all.begin() + 300);

  EXPECT_EQ(TestHelper::ScanIndex(*db_, "users", "group_index", "g1",
                                  TestHelper::prefix_end("g2")),
            g1_g2);
  // A start above g1 leaves every non-unique index record of g1 out.
  EXPECT_EQ(TestHelper::ScanIndex(*db_, "users", "group_index",
                                  TestHelper::prefix_end("g1"), "g3"),
            g2);
  EXPECT_EQ(
      TestHelper::ScanIndex(*db_, "users", "group_index", "g1", "g3", 0, true),
      SecondaryScanRows(g1_g2.rbegin(), g1_g2.rend()));

  // A limit counts non-unique index records, not values, in either direction.
  EXPECT_EQ(
      TestHelper::ScanIndex(*db_, "users", "group_index", "g1", "g3", 150),
      SecondaryScanRows(g1_g2.begin(), g1_g2.begin() + 150));
  EXPECT_EQ(TestHelper::ScanIndex(*db_, "users", "group_index", "g1", "g3", 150,
                                  true),
            SecondaryScanRows(g1_g2.rbegin(), g1_g2.rbegin() + 150));

  // Removing half of g2's non-unique index records leaves the other half and
  // the other values.
  std::vector<TestHelper::IndexOp> removals;
  std::vector<std::string> kept;
  for (size_t i = 0; i < g2.size(); ++i) {
    if (i % 2 == 0) {
      removals.push_back({"users", "group_index", "g2", g2[i].second, true});
    } else {
      kept.push_back(g2[i].second);
    }
  }
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {}, removals));
  EXPECT_EQ(TestHelper::ReadIndex(*db_, "users", "group_index", "g2"), kept);
  EXPECT_EQ(TestHelper::ReadIndex(*db_, "users", "group_index", "g1").size(),
            100u);
}

TEST_F(ScanSecondaryIndexTest, ANonUniqueRecordPastTheKeyLimitIsRefused) {
  ASSERT_TRUE(
      db_->CreateSecondaryIndex("users", "name_index", IndexConstraint::kNone));

  // The record's key is both keys; a scan copies at most 255 bytes.
  const std::string secondary_key(200, 'a');
  const std::string primary_key(55, 'p');
  std::string reason;
  EXPECT_FALSE(TestHelper::Commit(
      *db_, {}, {}, {{"users", "name_index", secondary_key, primary_key + "p"}},
      {}, reason));
  EXPECT_EQ(reason, "secondary_key_too_long");

  // A secondary key and primary key of exactly 255 bytes in all are stored
  // and scanned back.
  ASSERT_TRUE(TestHelper::CommitWrites(
      *db_, {{"users", primary_key, "v"}},
      {{"users", "name_index", secondary_key, primary_key}}));
  EXPECT_EQ(TestHelper::ReadIndex(*db_, "users", "name_index", secondary_key),
            std::vector<std::string>{primary_key});
}

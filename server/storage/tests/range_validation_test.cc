/**
 * @file server/storage/tests/range_validation_test.cc
 * Which changes inside a validated range abort the transaction that read
 * it, and which fall outside its row limit.
 */

#include <string>
#include <utility>
#include <vector>

#include "helios/config.h"
#include "helios/database.h"
#include "helios/read.h"

#include "db_helper.h"
#include "gtest/gtest.h"

namespace {

constexpr const char *kTable = "range_validation_test";

// Scans the range and assembles the range read set a caller submits at commit.
TestHelper::Range ScanRange(helios::storage::Database &db,
                            const std::string &start_key,
                            const std::string &end_key, uint64_t row_limit = 0,
                            bool reverse_scan = false) {
  auto scan = db.Scan(kTable, start_key, end_key, row_limit, reverse_scan);
  db.ReleaseThreadEpoch();
  EXPECT_TRUE(scan.ok) << "scan [" << start_key << ", " << end_key << ")";

  return {kTable,
          "",
          start_key,
          end_key,
          row_limit,
          reverse_scan,
          TestHelper::records(scan.rows),
          TestHelper::records(scan.visited)};
}

std::vector<std::string> keys(const std::vector<TestHelper::Record> &records) {
  std::vector<std::string> out;
  for (const auto &record : records) out.push_back(record.key);
  return out;
}

bool Revalidate(helios::storage::Database &db, const TestHelper::Range &range,
                std::string &reason) {
  return TestHelper::CommitRows(db, {}, {}, {}, {range}, reason);
}

class RangeValidationTest : public ::testing::Test {
 protected:
  TestHelper::TempDir dir_;
  helios::storage::Database db_{dir_.config()};
  std::string reason_;

  void SetUp() override {
    ASSERT_TRUE(TestHelper::CreateTable(db_, kTable));
    // Two commits, so that the rows do not all share one transaction id.
    ASSERT_TRUE(TestHelper::CommitWrites(
        db_, {{kTable, "k1", "v"}, {kTable, "k2", "v"}}));
    ASSERT_TRUE(TestHelper::CommitWrites(
        db_, {{kTable, "k3", "v"}, {kTable, "k4", "v"}}));
  }
};

constexpr const char *kIndex = "idx";

class IndexRangeTest : public RangeValidationTest {
 protected:
  void SetUp() override {
    ASSERT_NO_FATAL_FAILURE(RangeValidationTest::SetUp());
    ASSERT_TRUE(db_.CreateSecondaryIndex(
        kTable, kIndex, helios::storage::IndexConstraint::kNone));
    ASSERT_TRUE(TestHelper::CommitWrites(db_, {},
                                         {{kTable, kIndex, "v1", "k1"},
                                          {kTable, kIndex, "v1", "k2"},
                                          {kTable, kIndex, "v2", "k3"},
                                          {kTable, kIndex, "v2", "k4"}}));
  }

  bool insert_between() {
    return TestHelper::CommitWrites(db_, {{kTable, "k15", "v"}},
                                    {{kTable, kIndex, "v1", "k15"}});
  }
};

// Scans a non-unique index and assembles the range read set a caller
// submits: the rows by primary key and the records visited.
TestHelper::Range scan_index_range(helios::storage::Database &db,
                                   const std::string &start_key,
                                   const std::string &end_key,
                                   uint64_t row_limit = 0,
                                   bool reverse_scan = false) {
  auto scan =
      db.ScanIndex(kTable, kIndex, start_key, end_key, row_limit, reverse_scan);
  db.ReleaseThreadEpoch();
  EXPECT_TRUE(scan.ok) << "scan [" << start_key << ", " << end_key << ")";

  TestHelper::Range range{
      kTable,    kIndex,       start_key, end_key,
      row_limit, reverse_scan, {},        TestHelper::records(scan.visited)};
  for (const auto &row : scan.rows) {
    range.rows.push_back({row.primary_key, row.tid});
  }
  return range;
}

TEST_F(RangeValidationTest, AnUnchangedRangeCommits) {
  const auto range = ScanRange(db_, "k1", "k5");
  ASSERT_EQ(keys(range.rows),
            (std::vector<std::string>{"k1", "k2", "k3", "k4"}));

  EXPECT_TRUE(Revalidate(db_, range, reason_)) << reason_;
}

TEST_F(RangeValidationTest, ARowDeletedInsideTheRangeAborts) {
  const auto range = ScanRange(db_, "k1", "k5");
  ASSERT_TRUE(TestHelper::Delete(db_, kTable, "k2"));

  EXPECT_FALSE(Revalidate(db_, range, reason_));
  EXPECT_EQ(reason_, "primary_range_result_changed");
}

TEST_F(RangeValidationTest, ARowDeletedAtTheEndOfTheRangeAborts) {
  // The re-scan reaches k4's tombstone where the scan read the live row.
  const auto range = ScanRange(db_, "k1", "k5");
  ASSERT_TRUE(TestHelper::Delete(db_, kTable, "k4"));

  EXPECT_FALSE(Revalidate(db_, range, reason_));
  EXPECT_EQ(reason_, "primary_range_result_changed");
}

TEST_F(RangeValidationTest, ARowInsertedInsideTheRangeAborts) {
  const auto range = ScanRange(db_, "k1", "k5");
  ASSERT_TRUE(TestHelper::Write(db_, kTable, "k25", "v"));

  EXPECT_FALSE(Revalidate(db_, range, reason_));
  EXPECT_EQ(reason_, "primary_range_result_changed");
}

TEST_F(RangeValidationTest, ARowInsertedAtTheEndOfTheRangeAborts) {
  // The recorded keys are a strict prefix of the re-scan, so the divergence is
  // the first live row past them.
  const auto range = ScanRange(db_, "k1", "k5");
  ASSERT_TRUE(TestHelper::Write(db_, kTable, "k45", "v"));

  EXPECT_FALSE(Revalidate(db_, range, reason_));
  EXPECT_EQ(reason_, "primary_range_result_changed");
}

TEST_F(RangeValidationTest, ALimitedRangeIgnoresChangesPastItsRowLimit) {
  const auto range = ScanRange(db_, "k1", "k5", 2);
  ASSERT_EQ(keys(range.rows), (std::vector<std::string>{"k1", "k2"}));
  ASSERT_TRUE(TestHelper::Write(db_, kTable, "k45", "v"));

  EXPECT_TRUE(Revalidate(db_, range, reason_)) << reason_;
}

TEST_F(RangeValidationTest, ABlankRecordDoesNotConsumeTheRowLimit) {
  // The row limit counts live rows. A blank record between the first two of
  // them must leave the re-scan room to reach the second.
  // A write whose read set is stale inserts its blank record before
  // validation runs, and the abort leaves the record behind.
  std::string blank_reason;
  ASSERT_FALSE(TestHelper::CommitRows(db_, {{kTable, "k1", 0}},
                                      {{kTable, "k15", TestHelper::Row("v")}},
                                      {}, {}, blank_reason));
  EXPECT_EQ(blank_reason, "exact_read_tid_moved");

  const auto range = ScanRange(db_, "k1", "k5", 2);
  ASSERT_EQ(keys(range.rows), (std::vector<std::string>{"k1", "k2"}));

  EXPECT_TRUE(Revalidate(db_, range, reason_)) << reason_;
}

TEST_F(RangeValidationTest, ARowAppearingInAnEmptyRangeAborts) {
  const auto range = ScanRange(db_, "m1", "m9");
  ASSERT_TRUE(range.rows.empty() && range.visited.empty());
  ASSERT_TRUE(Revalidate(db_, range, reason_)) << reason_;
  ASSERT_TRUE(TestHelper::Write(db_, kTable, "m5", "v"));

  EXPECT_FALSE(Revalidate(db_, range, reason_));
  EXPECT_EQ(reason_, "primary_range_result_changed");
}

TEST_F(RangeValidationTest, ARangeReadSetRepeatingAKeyAborts) {
  // A primary index cannot return the same key twice, so a range read set
  // that repeats one is rejected rather than matched by the positional walk.
  auto range = ScanRange(db_, "k1", "k5");
  ASSERT_FALSE(range.rows.empty());
  range.rows.insert(range.rows.begin(), range.rows.front());

  EXPECT_FALSE(Revalidate(db_, range, reason_));
  EXPECT_EQ(reason_, "primary_range_result_changed");
}

TEST_F(RangeValidationTest, AReverseRangeAbortsOnTheSameChange) {
  const auto range = ScanRange(db_, "k1", "k5", 0, true);
  ASSERT_EQ(keys(range.rows),
            (std::vector<std::string>{"k4", "k3", "k2", "k1"}));
  EXPECT_TRUE(Revalidate(db_, range, reason_)) << reason_;
  ASSERT_TRUE(TestHelper::Delete(db_, kTable, "k2"));

  EXPECT_FALSE(Revalidate(db_, range, reason_));
  EXPECT_EQ(reason_, "primary_range_result_changed");
}

TEST(PaxRangeTest, APaxScanListsTheRecordsARowScanVisits) {
  // The parallel scan must return the rows and list the tombstone a row scan
  // does.
  TestHelper::TempDir dir;
  auto config = dir.config();
  // A long epoch keeps the reaper away from the tombstone.
  config.epoch_duration_ms = 1000;
  helios::storage::Database db(config);
  ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
  std::string reason;
  ASSERT_TRUE(TestHelper::CommitRows(db, {},
                                     {{kTable, "k1", TestHelper::Row("v")},
                                      {kTable, "k2", TestHelper::Row("v")},
                                      {kTable, "k3", TestHelper::Row("v")}},
                                     {}, {}, reason,
                                     helios::storage::CommitDurability::kAsync))
      << reason;
  ASSERT_TRUE(TestHelper::CommitRows(
      db, {}, {{kTable, "k2", "", helios::storage::RowOp::kDelete}}, {}, {},
      reason, helios::storage::CommitDurability::kAsync))
      << reason;

  const auto scan = db.Scan(kTable, "k1", "k5", 0, false);
  db.ReleaseThreadEpoch();
  const auto pax = db.ScanPax(kTable, "k1", "k5", 0, false);
  db.ReleaseThreadEpoch();
  ASSERT_TRUE(scan.ok);
  ASSERT_TRUE(pax.ok);
  ASSERT_EQ(scan.visited.size(), 1u);
  EXPECT_EQ(scan.visited[0].key, "k2");
  EXPECT_EQ(TestHelper::records(pax.rows), TestHelper::records(scan.rows));
  EXPECT_EQ(TestHelper::records(pax.visited),
            TestHelper::records(scan.visited));
}

TEST_F(IndexRangeTest, ANonUniqueRecordInsertedUnderAScannedValueAborts) {
  const auto range = scan_index_range(db_, "v1", TestHelper::prefix_end("v2"));
  ASSERT_TRUE(Revalidate(db_, range, reason_)) << reason_;

  // The new record sits between v1's two non-unique index records.
  ASSERT_TRUE(insert_between());
  EXPECT_FALSE(Revalidate(db_, range, reason_));
  EXPECT_EQ(reason_, "secondary_range_result_changed");
}

TEST_F(IndexRangeTest, ANonUniqueRecordDeletedUnderAScannedValueAborts) {
  // The base row stays; only the non-unique index record leaves the index.
  const auto range =
      scan_index_range(db_, "v1", TestHelper::prefix_end("v2"), 0, true);
  ASSERT_TRUE(Revalidate(db_, range, reason_)) << reason_;

  ASSERT_TRUE(
      TestHelper::CommitWrites(db_, {}, {{kTable, kIndex, "v2", "k3", true}}));
  EXPECT_FALSE(Revalidate(db_, range, reason_));
  EXPECT_EQ(reason_, "secondary_range_result_changed");
}

TEST_F(IndexRangeTest, ALimitedIndexRangeIgnoresRecordsPastItsLimit) {
  // The limit stops the scan at (v1, k1); a non-unique index record added
  // under v1 after it lies past the limit.
  const auto range =
      scan_index_range(db_, "v1", TestHelper::prefix_end("v2"), 1);
  ASSERT_TRUE(insert_between());

  EXPECT_TRUE(Revalidate(db_, range, reason_)) << reason_;
}

}  // namespace

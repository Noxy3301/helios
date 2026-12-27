/**
 * @file server/storage/tests/recovery_test.cc
 * What a commit leaves in the log, and that a row recovered from it carries
 * an unlocked transaction id and accepts a further write.
 */

#include <gtest/gtest.h>
#include <unistd.h>

#include <chrono>
#include <future>
#include <string>
#include <vector>

#include "helios/config.h"
#include "helios/database.h"
#include "helios/read.h"

#include "db_helper.h"
#include "sync_point.h"
#include "wal/wal.h"
#include "wal_helper.h"

namespace {

constexpr const char *kTable = "recovery_test";
constexpr const char *kIndex = "idx";
constexpr auto kTestTimeout = std::chrono::seconds(10);

using helios::storage::wal::Wal;
using helios::storage::wal::WalScanResult;

class RecoveryTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() { keep_sync_facility_armed(); }

  TestHelper::TempDir dir_;
  const helios::storage::Config config_ = dir_.config();
  ArmedSyncPoints points_;

  // Two primary keys under one secondary key: refused only by a UNIQUE index.
  static std::string DuplicateSecondaryKeyReason(
      helios::storage::Database &db) {
    std::string reason;
    EXPECT_FALSE(TestHelper::Commit(
        db, {}, {{kTable, "k1", "v1"}, {kTable, "k2", "v2"}},
        {{kTable, kIndex, "s", "k1"}, {kTable, kIndex, "s", "k2"}}, {},
        reason));
    return reason;
  }
};

TEST_F(RecoveryTest, ALoggedWriteCarriesTheUnlockedTid) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, kIndex, helios::storage::IndexConstraint::kNone));
    ASSERT_TRUE(TestHelper::CommitWrites(db, {{kTable, "k", "v1"}},
                                         {{kTable, kIndex, "s", "k"}}));
  }

  Wal wal(config_.work_dir, helios::storage::wal::WalIo::Posix(),
          config_.wal_segment_bytes);
  auto scan = TestHelper::scan_records(wal);
  ASSERT_EQ(scan.status, WalScanResult::Status::kOk);

  ASSERT_EQ(scan.records.size(), 1u);
  const auto &record = scan.records.front();
  ASSERT_EQ(record.writes.size(), 2u);
  for (const auto &write : record.writes) {
    EXPECT_FALSE(write.transaction_id.lock);
    EXPECT_TRUE(write.transaction_id.latest);
    EXPECT_EQ(write.transaction_id.epoch, record.epoch);
  }

  const auto &first = record.writes.front();
  const auto &last = record.writes.back();
  const auto &row = first.key == "k" ? first : last;
  const auto &entry = first.key == "k" ? last : first;
  EXPECT_EQ(row.key, "k");
  EXPECT_EQ(row.buffer, TestHelper::Row("v1"));
  EXPECT_EQ(row.secondary_op, helios::storage::wal::SecondaryIndexOp::kNone);
  EXPECT_EQ(entry.key, "s");
  EXPECT_EQ(entry.secondary_op,
            helios::storage::wal::SecondaryIndexOp::kInsert);
  EXPECT_EQ(entry.secondary_primary_key, "k");
}

TEST_F(RecoveryTest, ARecoveredKeyAcceptsAFurtherWrite) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "k", "v1"));
  }

  helios::storage::Database db(config_);
  const auto recovered = db.Read(kTable, "k");
  db.ReleaseThreadEpoch();
  ASSERT_TRUE(recovered.found);
  EXPECT_FALSE(helios::storage::Tidword(recovered.tid).lock);
  EXPECT_EQ(recovered.value, TestHelper::Row("v1"));
  ASSERT_TRUE(TestHelper::Write(db, kTable, "k", "v2"));
  EXPECT_EQ(TestHelper::Read(db, kTable, "k"), "v2");
}

TEST_F(RecoveryTest, AnIndexWithoutARecordKeepsItsConstraint) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, kIndex, helios::storage::IndexConstraint::kUnique));
  }

  // Nothing was written under the index, so only the catalog can restore it.
  helios::storage::Database db(config_);
  const std::string reason = DuplicateSecondaryKeyReason(db);
  EXPECT_EQ(reason.rfind(helios::storage::kDuplicateSecondaryKeyAbortPrefix, 0),
            0u)
      << "abort reason: " << reason;
}

TEST_F(RecoveryTest, AnIndexDeclaredBeforeTheSchemaSurvives) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(db.CreateTable(kTable));
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, kIndex, helios::storage::IndexConstraint::kUnique));
    ASSERT_TRUE(db.InstallPaxSchema(kTable, {1, 4096}));
    db.ReleaseThreadEpoch();
  }

  // The install is what writes the table's first catalog entry.
  helios::storage::Database db(config_);
  const std::string reason = DuplicateSecondaryKeyReason(db);
  EXPECT_EQ(reason.rfind(helios::storage::kDuplicateSecondaryKeyAbortPrefix, 0),
            0u)
      << "abort reason: " << reason;
}

TEST_F(RecoveryTest, EarlyPublicationKeepsTheOriginalWalValue) {
  using namespace helios::storage;
  Pipe arrived;
  Pipe release;
  std::string first_key;
  Tidword first_commit_tid;
  {
    Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(TestHelper::CommitWrites(
        db, {{kTable, "alice", "old"}, {kTable, "bob", "old"}}));
    const auto rows = db.ScanPax(kTable, "", "\xff", 0, false);
    db.ReleaseThreadEpoch();
    ASSERT_TRUE(rows.ok);
    ASSERT_EQ(2u, rows.rows.size());

    points_.arm("HELIOS_DEBUG_SYNC_SILO_COMMIT_BETWEEN_ROW_INSTALLS",
                arrive_and_wait(arrived, release));
    auto writer = std::async(std::launch::async, [&] {
      std::string reason;
      return TestHelper::CommitRows(
          db, {},
          {{kTable, "alice", TestHelper::Row("batch")},
           {kTable, "bob", TestHelper::Row("batch")}},
          {}, {}, reason);
    });
    ReleaseOnExit release_writer{release.write_fd()};
    char announcement;
    ASSERT_TRUE(wait_readable(arrived.read_fd(), kTestTimeout));
    ASSERT_EQ(::read(arrived.read_fd(), &announcement, 1), 1);

    // The map's pointer order is unspecified; locate the published row by its
    // lock.
    const Tidword left(CurrentTid(rows.rows[0]));
    const Tidword right(CurrentTid(rows.rows[1]));
    ASSERT_NE(left.lock, right.lock);
    const auto &published = left.lock ? rows.rows[1] : rows.rows[0];
    first_key = published.key;
    first_commit_tid = Tidword(CurrentTid(published));

    auto overwrite = std::async(std::launch::async, [&] {
      std::string reason;
      return TestHelper::CommitRows(
          db, {}, {{kTable, first_key, TestHelper::Row("later")}}, {}, {},
          reason, CommitDurability::kAsync);
    });
    ReleaseOnExit release_before_overwrite_join{release.write_fd()};
    ASSERT_EQ(overwrite.wait_for(kTestTimeout), std::future_status::ready);
    EXPECT_TRUE(overwrite.get());
    EXPECT_EQ(TestHelper::Read(db, kTable, first_key), "later");

    ASSERT_EQ(::write(release.write_fd(), "r", 1), 1);
    ASSERT_EQ(writer.wait_for(kTestTimeout), std::future_status::ready);
    EXPECT_TRUE(writer.get());
  }

  Wal wal(config_.work_dir, helios::storage::wal::WalIo::Posix(),
          config_.wal_segment_bytes);
  const auto scan = TestHelper::scan_records(wal);
  ASSERT_EQ(scan.status, WalScanResult::Status::kOk);
  size_t batch_values = 0;
  bool found_later = false;
  for (const auto &record : scan.records) {
    for (const auto &write : record.writes) {
      if (write.transaction_id == first_commit_tid) {
        EXPECT_EQ(write.buffer, TestHelper::Row("batch"));
        ++batch_values;
      }
      if (write.key == first_key && write.buffer == TestHelper::Row("later"))
        found_later = true;
    }
  }
  EXPECT_EQ(batch_values, 2u);
  EXPECT_TRUE(found_later);
}

// The server seeds its per-table row counts from this, so it has to be the
// number of live rows, whatever mix of checkpoint and log they came from.
TEST_F(RecoveryTest, RecoveredRowCountsAreTheLiveRows) {
  constexpr const char *kOther = "recovery_test_other";
  constexpr const char *kEmptied = "recovery_test_emptied";
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(TestHelper::CreateTable(db, kOther));
    ASSERT_TRUE(TestHelper::CreateTable(db, kEmptied));
    // No table was replayed, so none has a count.
    EXPECT_TRUE(db.recovered_row_counts().empty());
    for (const char *key : {"k1", "k2", "k3", "k4", "k5"})
      ASSERT_TRUE(TestHelper::Write(db, kTable, key, "v1"));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "k2", "v2"));
    ASSERT_TRUE(TestHelper::Delete(db, kTable, "k3"));
    ASSERT_TRUE(TestHelper::Write(db, kOther, "a", "x"));
    ASSERT_TRUE(TestHelper::Write(db, kEmptied, "a", "x"));
    ASSERT_TRUE(db.WriteCheckpoint());
    // After the checkpoint: one insert, one delete of a checkpointed row, an
    // update of one, and a row inserted and deleted again.
    ASSERT_TRUE(TestHelper::Write(db, kTable, "k6", "v1"));
    ASSERT_TRUE(TestHelper::Delete(db, kTable, "k1"));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "k4", "v2"));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "k7", "v1"));
    ASSERT_TRUE(TestHelper::Delete(db, kTable, "k7"));
    ASSERT_TRUE(TestHelper::Write(db, kOther, "b", "y"));
    ASSERT_TRUE(TestHelper::Delete(db, kEmptied, "a"));
  }

  {
    helios::storage::Database db(config_);
    const auto &counts = db.recovered_row_counts();
    // k2, k4, k5, k6
    ASSERT_EQ(counts.count(kTable), 1u);
    EXPECT_EQ(counts.at(kTable), 4u);
    ASSERT_EQ(counts.count(kOther), 1u);
    EXPECT_EQ(counts.at(kOther), 2u);
    EXPECT_EQ(counts.count(kEmptied), 0u);
    EXPECT_EQ(TestHelper::Scan(db, kTable, "", TestHelper::kMaxKey).size(), 4u);
    // The counts are what recovery found; commits after it do not move them.
    ASSERT_TRUE(TestHelper::Write(db, kTable, "k8", "v1"));
    EXPECT_EQ(db.recovered_row_counts().at(kTable), 4u);
  }
}

}  // namespace

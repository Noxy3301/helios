/**
 * @file server/storage/tests/commit_fixture.h
 * Commit tests control the global epoch and the reaper directly.
 */

#ifndef HELIOS_STORAGE_TESTS_COMMIT_FIXTURE_H
#define HELIOS_STORAGE_TESTS_COMMIT_FIXTURE_H

#include <memory>
#include <string>
#include <vector>

#include "db_helper.h"
#include "helios/transaction.h"
#include "index/reaper.h"
#include "pax/epoch_image_buffer.h"
#include "sync_point.h"
#include "table/table_dictionary.h"
#include "util/epoch_framework.h"
#include "wal/logger.h"

namespace helios::storage::test {

constexpr const char *kTable = "rows";

inline Tidword Version(EpochNumber epoch, uint32_t tid) {
  Tidword word;
  word.epoch = epoch;
  word.tid = tid;
  word.latest = true;
  return word;
}

inline Tidword Deleted(EpochNumber epoch, uint32_t tid) {
  Tidword word = Version(epoch, tid);
  word.absent = true;
  return word;
}

class CommitTest : public ::testing::Test {
 protected:
  TestHelper::TempDir dir_;
  Config config_ = dir_.config();
  TableDictionary tables_;
  epoch::Framework epoch_;
  index::Reaper reaper_;
  std::unique_ptr<wal::Logger> logger_;
  Tidword last_tid_;
  std::string reason_;

  static void SetUpTestSuite() { keep_sync_facility_armed(); }

  void SetUp() override {
    ASSERT_TRUE(tables_.CreateTable(kTable));
    pax::TableSchema schema;
    schema.field_max_bytes = {1, 64};
    ASSERT_TRUE(tables_.GetTable(kTable)->InstallPaxSchema(schema));
    ASSERT_TRUE(tables_.GetTable(kTable)->CreateSecondaryIndex(
        "idx", IndexConstraint::kNone, 1));
    logger_ = std::make_unique<wal::Logger>(config_);
    ASSERT_EQ(wal::Logger::RecoveryStatus::kOk, logger_->Recover().status);
    logger_->Start();
    // Leave the epoch thread parked so tests control epoch boundaries exactly.
    SetEpoch(10);
  }

  // Moves E and lets the logger publish D = E - 2, as the epoch hook does.
  void SetEpoch(EpochNumber epoch) {
    epoch_.SetGlobalEpoch(epoch);
    logger_->RequestFlush(epoch - 2);
    ASSERT_EQ(
        wal::Logger::WaitResult::kDurable,
        logger_->WaitUntilDurable(epoch - 2, wal::Logger::Deadline::max()));
  }

  void TearDown() override {
    EXPECT_FALSE(pax::EpochImageBuffer::Global().HasOpenView());
    if (logger_) {
      logger_->RequestFlush(epoch_.GetGlobalEpoch());
      logger_.reset();
    }
    index::release_thread_epoch();
  }

  RowRecord *SeedRow(const std::string &key, Tidword tid) {
    auto *table = tables_.GetTable(kTable);
    auto *item =
        static_cast<RowRecord *>(table->GetPrimaryIndex().GetOrInsert(key));
    const std::string bytes = TestHelper::Row(key);
    pax::Row row;
    EXPECT_TRUE(pax::unpack_row(
        table->GetPaxTable()->schema(),
        reinterpret_cast<const std::byte *>(bytes.data()), bytes.size(), row));
    EXPECT_TRUE(item->AllocateSlot(*table->GetPaxTable(), row, tid.epoch));
    item->InstallRow(row, tid.epoch);
    item->transaction_id.store(tid);
    return item;
  }

  bool Commit(const std::vector<TestHelper::PointRead> &reads,
              const std::vector<TestHelper::RowWrite> &writes,
              const std::vector<TestHelper::IndexOp> &index_ops = {},
              const std::vector<TestHelper::Range> &ranges = {}) {
    return commit_as(last_tid_, reason_, reads, writes, index_ops, ranges);
  }

  // Commits as the worker that owns `last_tid` and `reason`.
  bool commit_as(Tidword &last_tid, std::string &reason,
                 const std::vector<TestHelper::PointRead> &reads,
                 const std::vector<TestHelper::RowWrite> &writes,
                 const std::vector<TestHelper::IndexOp> &index_ops,
                 const std::vector<TestHelper::Range> &ranges) {
    reason.clear();
    // The packed rows outlive the attempt; the transaction borrows their bytes.
    std::vector<TestHelper::RowWrite> rows = writes;
    for (auto &row : rows) row.value = TestHelper::Row(row.value);
    silo::Transaction tx(tables_, epoch_, reaper_, *logger_, last_tid);
    const bool committed =
        TestHelper::Feed(tx, reads, ranges, rows, index_ops, reason) &&
        tx.Commit(CommitDurability::kAsync, reason);
    index::release_thread_epoch();
    return committed;
  }
};

}  // namespace helios::storage::test

#endif  // HELIOS_STORAGE_TESTS_COMMIT_FIXTURE_H

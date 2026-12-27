/**
 * @file server/storage/tests/commit_tid_test.cc
 * Transaction-wide TIDs and worker ordering.
 */

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <thread>

#include "commit_fixture.h"
#include "silo/stable_read.h"
#include "wal_helper.h"

namespace helios::storage::test {
namespace {

class CommitTidTest : public CommitTest {
 protected:
  // Commits as Sync and returns the epoch Commit leaves the caller to await.
  EpochNumber sync_await(const std::vector<TestHelper::PointRead> &reads,
                         const std::vector<TestHelper::RowWrite> &writes,
                         const std::vector<TestHelper::Range> &ranges = {}) {
    std::vector<TestHelper::RowWrite> rows = writes;
    for (auto &row : rows) row.value = TestHelper::Row(row.value);
    silo::Transaction tx(tables_, epoch_, reaper_, *logger_, last_tid_);
    EpochNumber epoch = 99;
    EXPECT_TRUE(TestHelper::Feed(tx, reads, ranges, rows, {}, reason_) &&
                tx.Commit(CommitDurability::kSync, reason_, &epoch))
        << reason_;
    index::release_thread_epoch();
    return epoch;
  }

  TestHelper::RecordScan flushed_records(EpochNumber epoch) {
    logger_->RequestFlush(epoch);
    logger_.reset();
    wal::Wal log(config_.work_dir, wal::WalIo::Posix(),
                 config_.wal_segment_bytes);
    return TestHelper::scan_records(log);
  }
};

TEST_F(CommitTidTest, CommitReadsTheEpochAfterTheWriteSetIsFed) {
  auto *item = SeedRow("key", Version(10, 5));
  const std::string bytes = TestHelper::Row("next");

  silo::Transaction tx(tables_, epoch_, reaper_, *logger_, last_tid_);
  ASSERT_TRUE(tx.Write(kTable, "key", bytes, RowOp::kUpdate, reason_))
      << reason_;
  SetEpoch(11);
  ASSERT_TRUE(tx.Commit(CommitDurability::kAsync, reason_)) << reason_;
  EXPECT_EQ(11u, last_tid_.epoch);
  EXPECT_EQ(epoch::Framework::kThreadOffline, epoch_.ThreadEpoch());
  EXPECT_EQ(last_tid_, item->transaction_id.load());
  EXPECT_EQ(bytes, item->CopyValue());

  // A worker TID from a later epoch cannot be ordered by this one.
  const auto published = last_tid_;
  last_tid_ = Version(12, 0);
  silo::Transaction stale(tables_, epoch_, reaper_, *logger_, last_tid_);
  ASSERT_TRUE(stale.Write(kTable, "key", bytes, RowOp::kUpdate, reason_))
      << reason_;
  EXPECT_FALSE(stale.Commit(CommitDurability::kAsync, reason_));
  EXPECT_EQ("commit_epoch_stale", reason_);
  EXPECT_EQ(Version(12, 0), last_tid_);
  EXPECT_EQ(epoch::Framework::kThreadOffline, epoch_.ThreadEpoch());
  EXPECT_EQ(published, item->transaction_id.load());
  EXPECT_FALSE(item->transaction_id.load().lock);
  index::release_thread_epoch();

  // Only the first commit reached the log; the stale attempt logged nothing.
  const auto scan = flushed_records(11);
  ASSERT_EQ(wal::WalScanResult::Status::kOk, scan.status);
  ASSERT_EQ(1u, scan.records.size());
  ASSERT_EQ(1u, scan.records.front().writes.size());
  EXPECT_EQ(published, scan.records.front().writes.front().transaction_id);
}

TEST_F(CommitTidTest, CommitJoinsTheEpochAfterItsLocksAreHeld) {
  auto *a = SeedRow("a", Version(10, 5));
  auto *b = SeedRow("b", Version(10, 5));
  const std::string bytes_a = TestHelper::Row("next_a");
  const std::string bytes_b = TestHelper::Row("next_b");
  // The write set locks in record pointer order, so the committer takes
  // this one first and then waits for the other.
  RowRecord *first = std::less<RowRecord *>{}(a, b) ? a : b;
  RowRecord *second = first == a ? b : a;

  // Another committer holds the record this attempt locks second.
  Tidword held = Version(10, 5);
  held.lock = true;
  second->transaction_id.store(held);

  bool committed = false;
  std::thread committer([&] {
    silo::Transaction tx(tables_, epoch_, reaper_, *logger_, last_tid_);
    EXPECT_TRUE(tx.Write(kTable, "a", bytes_a, RowOp::kUpdate, reason_))
        << reason_;
    EXPECT_TRUE(tx.Write(kTable, "b", bytes_b, RowOp::kUpdate, reason_))
        << reason_;
    EXPECT_EQ(epoch::Framework::kThreadOffline, epoch_.ThreadEpoch());
    committed = tx.Commit(CommitDurability::kAsync, reason_);
    EXPECT_EQ(epoch::Framework::kThreadOffline, epoch_.ThreadEpoch());
    index::release_thread_epoch();
  });

  // The committer holds the first record and is waiting on the second
  while (!first->transaction_id.load().lock) std::this_thread::yield();
  SetEpoch(11);
  second->transaction_id.store(Version(10, 5));
  committer.join();

  ASSERT_TRUE(committed) << reason_;
  EXPECT_EQ(11u, last_tid_.epoch);
  EXPECT_EQ(last_tid_, a->transaction_id.load());
  EXPECT_EQ(last_tid_, b->transaction_id.load());
  EXPECT_FALSE(a->transaction_id.load().lock);
  EXPECT_FALSE(b->transaction_id.load().lock);
}

TEST_F(CommitTidTest, CommitWithWritesWaitsForTheDurableEpoch) {
  auto *item = SeedRow("key", Version(10, 5));
  // A raw move puts E exactly kMaxLagEpochs + 1 epochs ahead of D.
  const EpochNumber durable = logger_->GetDurableEpoch();
  epoch_.SetGlobalEpoch(durable + wal::Logger::kMaxLagEpochs + 1);

  // The sleep gives the commit time to reach the wait; the durable epoch it
  // sees on return shows it completed only once the flush closed the lag.
  std::atomic<bool> entered{false};
  std::atomic<int> result{-1};
  std::atomic<EpochNumber> durable_at_return{0};
  std::thread committer([&] {
    entered = true;
    result = Commit({}, {{kTable, "key", "next"}}) ? 1 : 0;
    durable_at_return = logger_->GetDurableEpoch();
  });
  while (!entered.load()) std::this_thread::yield();
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  logger_->RequestFlush(durable + 1);
  committer.join();
  EXPECT_EQ(1, result.load());
  EXPECT_GE(durable_at_return.load(), durable + 1);
  EXPECT_EQ(TestHelper::Row("next"), item->CopyValue());

  // A read-only commit runs at a lag above the bound without waiting.
  epoch_.SetGlobalEpoch(logger_->GetDurableEpoch() +
                        wal::Logger::kMaxLagEpochs + 1);
  EXPECT_TRUE(Commit({{kTable, "key", item->transaction_id.load().obj}}, {}))
      << reason_;
}

TEST_F(CommitTidTest, FinalRowKeepsTheFirstInsertRequirement) {
  auto *item = SeedRow("key", Version(10, 5));
  EXPECT_FALSE(Commit({}, {{kTable, "key", "new", RowOp::kInsert},
                           {kTable, "key", "", RowOp::kDelete}}));
  EXPECT_EQ(kDuplicatePrimaryKeyAbortReason, reason_);
  EXPECT_EQ(Tidword{}, last_tid_);
  EXPECT_EQ(Version(10, 5), item->transaction_id.load());
  EXPECT_EQ(TestHelper::Row("key"), item->CopyValue());

  ASSERT_TRUE(Commit({}, {{kTable, "key", "", RowOp::kDelete},
                          {kTable, "key", "final", RowOp::kInsert}}))
      << reason_;
  EXPECT_EQ(TestHelper::Row("final"), item->CopyValue());
}

TEST_F(CommitTidTest, RacingInsertsOfOneKeyLeaveOneRecord) {
  const std::string bytes = TestHelper::Row("value");
  std::atomic<int> ready{0};
  bool committed[2] = {};
  std::string reasons[2];
  Tidword last_tids[2];
  std::vector<std::thread> threads;
  for (int i = 0; i < 2; ++i) {
    threads.emplace_back([&, i] {
      silo::Transaction tx(tables_, epoch_, reaper_, *logger_, last_tids[i]);
      ready.fetch_add(1);
      while (ready.load() != 2) std::this_thread::yield();
      committed[i] =
          tx.Write(kTable, "key", bytes, RowOp::kInsert, reasons[i]) &&
          tx.Commit(CommitDurability::kAsync, reasons[i]);
      index::release_thread_epoch();
    });
  }
  for (auto &thread : threads) thread.join();

  // Both writes find one record; the later lock sees the first row there.
  ASSERT_NE(committed[0], committed[1]);
  EXPECT_EQ(kDuplicatePrimaryKeyAbortReason, reasons[committed[0] ? 1 : 0]);
  size_t records = 0;
  tables_.GetTable(kTable)->GetPrimaryIndex().Scan(
      "", std::nullopt, [&](std::string_view, IndexRecord &item) {
        EXPECT_TRUE(static_cast<RowRecord &>(item).IsLive());
        ++records;
        return false;
      });
  EXPECT_EQ(1u, records);
}

TEST_F(CommitTidTest, RepeatedRowWritesLogOnlyTheFinalValue) {
  ASSERT_TRUE(Commit({}, {{kTable, "a", "first"},
                          {kTable, "b", "second"},
                          {kTable, "a", "", RowOp::kDelete},
                          {kTable, "a", "last", RowOp::kInsert}}))
      << reason_;
  const auto scan = flushed_records(10);
  ASSERT_EQ(wal::WalScanResult::Status::kOk, scan.status);
  ASSERT_EQ(1u, scan.records.size());
  ASSERT_EQ(2u, scan.records.front().writes.size());
  const auto &writes = scan.records.front().writes;
  for (const auto &key : {"a", "b"}) {
    const auto write =
        std::find_if(writes.begin(), writes.end(),
                     [&](const auto &entry) { return entry.key == key; });
    ASSERT_NE(writes.end(), write);
    EXPECT_EQ(TestHelper::Row(std::string(key) == "a" ? "last" : "second"),
              write->buffer);
  }
}

TEST_F(CommitTidTest, FinalDeleteDoesNotAllocateAnIntermediateRow) {
  const auto *store = tables_.GetTable(kTable)->GetPaxTable();
  const auto allocated = pax::SlotsAllocated(store);
  ASSERT_TRUE(Commit(
      {}, {{kTable, "new", "temporary"}, {kTable, "new", "", RowOp::kDelete}}))
      << reason_;
  EXPECT_EQ(allocated, pax::SlotsAllocated(store));
  auto *item = tables_.GetTable(kTable)->GetPrimaryIndex().Get("new");
  ASSERT_NE(nullptr, item);
  EXPECT_TRUE(item->transaction_id.load().absent);
  EXPECT_FALSE(item->transaction_id.load().lock);
}

TEST_F(CommitTidTest, OneTidCoversReadsRowsIndexesAndTheWorker) {
  auto *a = SeedRow("a", Version(10, 8));
  auto *b = SeedRow("b", Version(10, 24));
  auto *read = SeedRow("read", Version(10, 80));
  // The commit adds back a secondary key and primary key removed before;
  // their record keeps the word.
  auto *index = tables_.GetTable(kTable)->GetSecondaryIndex("idx");
  auto *posting = index->tree.GetOrInsert("groupb");
  posting->transaction_id.store(Deleted(10, 40));
  last_tid_ = Version(10, 60);

  ASSERT_TRUE(Commit({{kTable, "read", Version(10, 80).obj}},
                     {{kTable, "a", "first"}, {kTable, "b", "second"}},
                     {{kTable, "idx", "group", "b", false}}))
      << reason_;
  EXPECT_EQ(Version(10, 81), last_tid_);
  EXPECT_EQ(last_tid_, a->transaction_id.load());
  EXPECT_EQ(last_tid_, b->transaction_id.load());
  EXPECT_EQ(last_tid_, posting->transaction_id.load());
  EXPECT_EQ(Version(10, 80), read->transaction_id.load());

  // New records must still advance this worker's previous commit TID.
  ASSERT_TRUE(Commit({}, {{kTable, "next", "third"}})) << reason_;
  EXPECT_EQ(Version(10, 82), last_tid_);

  const auto scan = flushed_records(10);
  ASSERT_EQ(wal::WalScanResult::Status::kOk, scan.status);
  ASSERT_EQ(2u, scan.records.size());
  ASSERT_EQ(3u, scan.records[0].writes.size());
  for (const auto &write : scan.records[0].writes) {
    EXPECT_EQ(Version(10, 81), write.transaction_id);
  }
  ASSERT_EQ(1u, scan.records[1].writes.size());
  EXPECT_EQ(last_tid_, scan.records[1].writes[0].transaction_id);
}

TEST_F(CommitTidTest, WrittenRowsAndIndexesContributeTheirPreviousVersions) {
  auto *row = SeedRow("a", Version(10, 500));
  ASSERT_TRUE(Commit({}, {{kTable, "a", "value"}})) << reason_;
  EXPECT_EQ(Version(10, 501), row->transaction_id.load());

  auto *index = tables_.GetTable(kTable)->GetSecondaryIndex("idx");
  auto *posting = index->tree.GetOrInsert("groupb");
  posting->transaction_id.store(Deleted(10, 700));
  ASSERT_TRUE(Commit({}, {{kTable, "b", "value"}},
                     {{kTable, "idx", "group", "b", false}}))
      << reason_;
  EXPECT_EQ(Version(10, 701), last_tid_);
  EXPECT_EQ(last_tid_, posting->transaction_id.load());
}

TEST_F(CommitTidTest, UniqueIndexTakesASecondAdditionThatFollowsARemoval) {
  ASSERT_TRUE(tables_.GetTable(kTable)->CreateSecondaryIndex(
      "uidx", IndexConstraint::kUnique, 2));
  SeedRow("a", Version(10, 2));
  SeedRow("b", Version(10, 3));

  // The deltas apply in order under the record lock, so the removal makes
  // room for the addition that follows it.
  ASSERT_TRUE(Commit({}, {},
                     {{kTable, "uidx", "s", "a", false},
                      {kTable, "uidx", "s", "a", true},
                      {kTable, "uidx", "s", "b", false}}))
      << reason_;

  auto *index = tables_.GetTable(kTable)->GetSecondaryIndex("uidx");
  auto *posting = index->tree.Get("s");
  ASSERT_NE(nullptr, posting);
  const auto keys = silo::StableReadKeys(*index, "s", *posting);
  EXPECT_TRUE(keys.found);
  EXPECT_EQ("b", keys.primary_key);
  index::release_thread_epoch();
}

TEST_F(CommitTidTest, PointReadFailureUsesFixedReasonForBinaryKey) {
  const std::string key("a\0\xff", 3);
  auto *item = SeedRow(key, Version(10, 20));
  EXPECT_FALSE(
      Commit({{kTable, key, Version(10, 19).obj}}, {{kTable, key, "next"}}));
  EXPECT_EQ("exact_read_tid_moved", reason_);
  EXPECT_EQ(Version(10, 20), item->transaction_id.load());
  EXPECT_EQ(TestHelper::Row(key), item->CopyValue());
}

TEST_F(CommitTidTest, MissingTableReadAcceptsOnlyZeroTid) {
  EXPECT_TRUE(Commit({{"missing", "key", 0}}, {})) << reason_;
  EXPECT_FALSE(Commit({{"missing", "key", Tidword::Absent().obj}}, {}));
  EXPECT_EQ(reason_, "read_table_missing");
  auto *item = SeedRow("key", Version(10, 20));
  EXPECT_FALSE(Commit({{"missing", "key", Tidword::Absent().obj}},
                      {{kTable, "key", "next"}}));
  EXPECT_EQ(reason_, "read_table_missing");
  EXPECT_EQ(Version(10, 20), item->transaction_id.load());
  EXPECT_EQ(TestHelper::Row("key"), item->CopyValue());
}

TEST_F(CommitTidTest, MissingTableReadAbortsAfterTableCreation) {
  ASSERT_TRUE(tables_.CreateTable("created"));
  EXPECT_FALSE(Commit({{"created", "key", 0}}, {}));
  EXPECT_EQ(reason_, "exact_read_tid_moved");
}

TEST_F(CommitTidTest, DuplicateReadsOfTheSameVersionValidate) {
  const auto tid = Version(10, 20);
  SeedRow("key", tid);
  EXPECT_TRUE(Commit({{kTable, "key", tid.obj}, {kTable, "key", tid.obj}}, {}))
      << reason_;
}

TEST_F(CommitTidTest, DuplicateReadsValidateThroughOwnWriteLock) {
  const auto tid = Version(10, 20);
  auto *item = SeedRow("key", tid);
  ASSERT_TRUE(Commit({{kTable, "key", tid.obj}, {kTable, "key", tid.obj}},
                     {{kTable, "key", "next"}}))
      << reason_;
  EXPECT_EQ(TestHelper::Row("next"), item->CopyValue());
  EXPECT_FALSE(item->transaction_id.load().lock);
}

TEST_F(CommitTidTest, DifferentReadVersionsAbortInEitherInputOrder) {
  const auto old_tid = Version(10, 19);
  const auto current_tid = Version(10, 20);
  auto *item = SeedRow("key", current_tid);
  for (bool reverse : {false, true}) {
    const auto first = reverse ? current_tid : old_tid;
    const auto second = reverse ? old_tid : current_tid;
    const std::vector<TestHelper::PointRead> reads = {
        {kTable, "key", first.obj}, {kTable, "key", second.obj}};
    EXPECT_FALSE(Commit(reads, {}));
    EXPECT_FALSE(Commit(reads, {{kTable, "key", "next"}}));
    EXPECT_EQ(current_tid, item->transaction_id.load());
    EXPECT_EQ(TestHelper::Row("key"), item->CopyValue());
  }
}

TEST_F(CommitTidTest, ReadOnlyCommitAdvancesWorkerOrdering) {
  SeedRow("high", Version(10, 200));
  ASSERT_TRUE(Commit({{kTable, "high", Version(10, 200).obj}}, {})) << reason_;
  EXPECT_EQ(Version(10, 201), last_tid_);
  ASSERT_TRUE(Commit({}, {{kTable, "new", "value"}})) << reason_;
  EXPECT_EQ(Version(10, 202), last_tid_);

  // The read-only commit buffered nothing; only the write reached the log.
  const auto scan = flushed_records(10);
  ASSERT_EQ(wal::WalScanResult::Status::kOk, scan.status);
  ASSERT_EQ(1u, scan.records.size());
  EXPECT_EQ(1u, scan.records.front().writes.size());
}

// D is 8 and the commit epoch 10: a read-only Sync commit of durable words,
// a missing key among them, has nothing to wait for.
TEST_F(CommitTidTest, ReadOnlySyncCommitOfDurableWordsAwaitsNothing) {
  SeedRow("old", Version(8, 3));
  TestHelper::Range range;
  range.table_name = kTable;
  range.start_key = "old";
  range.end_key = "olf";
  range.rows = {{"old", Version(8, 3).obj}};
  EXPECT_EQ(0u, sync_await({{kTable, "old", Version(8, 3).obj},
                            {kTable, "none", Tidword::Absent().obj}},
                           {}, {range}));

  // Without an await epoch it returns although the commit epoch never closes.
  auto commit = std::async(std::launch::async, [this] {
    Tidword last_tid;
    std::string reason;
    silo::Transaction tx(tables_, epoch_, reaper_, *logger_, last_tid);
    tx.Read(kTable, "old", Version(8, 3), 0);
    const bool committed = tx.Commit(CommitDurability::kSync, reason);
    index::release_thread_epoch();
    return committed;
  });
  const bool prompt =
      commit.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
  if (!prompt) SetEpoch(12);
  EXPECT_TRUE(prompt) << "a read-only Sync commit waited for its commit epoch";
  EXPECT_TRUE(commit.get());
}

TEST_F(CommitTidTest, ReadOnlySyncCommitAwaitsTheNewestEpochItRead) {
  SeedRow("old", Version(8, 3));
  SeedRow("new", Version(9, 1));
  EXPECT_EQ(9u, sync_await({{kTable, "old", Version(8, 3).obj},
                            {kTable, "new", Version(9, 1).obj}},
                           {}));

  TestHelper::Range range;
  range.table_name = kTable;
  range.start_key = "n";
  range.end_key = "p";
  range.rows = {{"new", Version(9, 1).obj}, {"old", Version(8, 3).obj}};
  EXPECT_EQ(9u, sync_await({}, {}, {range}));
}

// A delete that is not durable yet leaves its record, whose word a point read
// or a scan observes; the commit waits for that delete.
TEST_F(CommitTidTest, ReadOnlySyncCommitAwaitsTheDeleteItObserved) {
  auto &tree = tables_.GetTable(kTable)->GetPrimaryIndex();
  tree.GetOrInsert("gone")->transaction_id.store(Deleted(9, 2));
  EXPECT_EQ(9u, sync_await({{kTable, "gone", Deleted(9, 2).obj}}, {}));

  TestHelper::Range range;
  range.table_name = kTable;
  range.start_key = "g";
  range.end_key = "h";
  range.visited = {{"gone", Deleted(9, 2).obj}};
  EXPECT_EQ(9u, sync_await({}, {}, {range}));
}

TEST_F(CommitTidTest, SyncCommitWithWritesAwaitsItsCommitEpoch) {
  SeedRow("old", Version(8, 3));
  EXPECT_EQ(10u, sync_await({{kTable, "old", Version(8, 3).obj}},
                            {{kTable, "other", "value"}}));
}

TEST_F(CommitTidTest, FullTidRangeAllowsPurgeAndRejectsCommitWrap) {
  constexpr uint32_t max_commit = silo::kMaxTid;
  last_tid_ = Version(10, max_commit - 1);
  auto *item = SeedRow("key", Version(10, 2));
  ASSERT_TRUE(Commit({}, {{kTable, "key", "", RowOp::kDelete}})) << reason_;
  EXPECT_EQ(Deleted(10, max_commit), item->transaction_id.load());

  EXPECT_FALSE(Commit({}, {{kTable, "blocked", "value"}}));
  EXPECT_EQ("commit_tid_exhausted", reason_);
  auto &tree = tables_.GetTable(kTable)->GetPrimaryIndex();
  auto *blocked = tree.Get("blocked");
  ASSERT_NE(nullptr, blocked);
  EXPECT_EQ(Tidword::Absent(), blocked->transaction_id.load());

  // This thread pins the old item while another thread purges it.
  auto *retained = tree.Get("key");
  ASSERT_EQ(item, retained);
  std::thread reap([&] { reaper_.Purge(10); });
  reap.join();

  Tidword retired = Deleted(10, max_commit);
  retired.latest = false;
  EXPECT_EQ(retired, retained->transaction_id.load());
  ASSERT_FALSE(retained->transaction_id.load().lock);
  const auto read = silo::StableRead(*static_cast<RowRecord *>(retained));
  EXPECT_FALSE(read.found);
  EXPECT_EQ(retired, read.tid);
  EXPECT_EQ(nullptr, tree.Get("key"));
  SetEpoch(12);
  ASSERT_TRUE(Commit({}, {{kTable, "blocked", "value"}})) << reason_;
  EXPECT_EQ(Version(12, 0), last_tid_);
}

TEST_F(CommitTidTest, FutureEpochAbortsAndReleasesTheWriteLock) {
  auto *item = SeedRow("key", Version(11, 50));
  EXPECT_FALSE(Commit({}, {{kTable, "key", "value"}}));
  EXPECT_EQ("commit_epoch_stale", reason_);
  EXPECT_EQ(Version(11, 50), item->transaction_id.load());
  EXPECT_EQ(Tidword(), last_tid_);
  SetEpoch(11);
  ASSERT_TRUE(Commit({}, {{kTable, "key", "value"}})) << reason_;
  EXPECT_EQ(Version(11, 51), last_tid_);
}

TEST_F(CommitTidTest, AbsentReadAcceptsABlankRecordAnotherTransactionLeft) {
  auto &tree = tables_.GetTable(kTable)->GetPrimaryIndex();
  // An aborted attempt leaves the key a blank record, still absent.
  ASSERT_NE(nullptr, tree.GetOrInsert("blank"));
  ASSERT_TRUE(Commit({{kTable, "blank", Tidword::Absent().obj}},
                     {{kTable, "other", "value"}}))
      << reason_;
}

TEST_F(CommitTidTest, AbsentReadAbortsWhileAnotherCommitterHoldsTheRecord) {
  auto &tree = tables_.GetTable(kTable)->GetPrimaryIndex();
  IndexRecord *claimed = tree.GetOrInsert("claimed");
  // Another committer is midway through inserting the key.
  Tidword held = Tidword::Absent();
  held.lock = true;
  claimed->transaction_id.store(held);

  EXPECT_FALSE(Commit({{kTable, "claimed", Tidword::Absent().obj}},
                      {{kTable, "other", "value"}}));
  EXPECT_EQ(0u, reason_.rfind("exact_read_tid_moved", 0)) << reason_;
  IndexRecord *other = tree.Get("other");
  ASSERT_NE(nullptr, other);
  EXPECT_FALSE(other->transaction_id.load().lock);

  claimed->transaction_id.store(Tidword::Absent());
}

TEST_F(CommitTidTest, AbsentReadThenInsertOfTheSameKeyValidatesThroughOwnLock) {
  ASSERT_TRUE(Commit({{kTable, "fresh", Tidword::Absent().obj}},
                     {{kTable, "fresh", "value", RowOp::kInsert}}))
      << reason_;
  auto *item = tables_.GetTable(kTable)->GetPrimaryIndex().Get("fresh");
  ASSERT_NE(nullptr, item);
  EXPECT_EQ(last_tid_, item->transaction_id.load());
  EXPECT_FALSE(item->transaction_id.load().absent);
}

TEST_F(CommitTidTest, ReadThenWriteOfOneKeyValidatesThroughOwnLock) {
  auto *item = SeedRow("k", Version(10, 20));
  ASSERT_TRUE(
      Commit({{kTable, "k", Version(10, 20).obj}}, {{kTable, "k", "next"}}))
      << reason_;
  EXPECT_EQ(Version(10, 21), item->transaction_id.load());
}

TEST_F(CommitTidTest, WriteTargetReplacedAfterTheWriteAbortsAtItsLock) {
  SeedRow("k", Version(10, 20));
  const std::string row = TestHelper::Row("next");
  silo::Transaction tx(tables_, epoch_, reaper_, *logger_, last_tid_);
  tx.Read(kTable, "k", Version(10, 20));
  ASSERT_TRUE(tx.Write(kTable, "k", row, RowOp::kUpdate, reason_)) << reason_;

  // Another thread deletes the row, purges its record and inserts the key
  // again; this thread's epoch keeps the old record allocated.
  std::thread other([&] {
    ASSERT_TRUE(Commit({}, {{kTable, "k", "", RowOp::kDelete}})) << reason_;
    reaper_.Purge(10);
    ASSERT_TRUE(Commit({}, {{kTable, "k", "again", RowOp::kInsert}}))
        << reason_;
  });
  other.join();

  EXPECT_FALSE(tx.Commit(CommitDurability::kAsync, reason_));
  EXPECT_EQ("write_target_detached", reason_);
  index::release_thread_epoch();
}

TEST_F(CommitTidTest, AbsentReadAbortsWhenTheKeyWasDeletedMeanwhile) {
  // Deleting a key with no row still publishes a word on its blank record.
  ASSERT_TRUE(Commit({}, {{kTable, "gone", "", RowOp::kDelete}})) << reason_;

  EXPECT_FALSE(Commit({{kTable, "gone", Tidword::Absent().obj}},
                      {{kTable, "other", "value"}}));
  EXPECT_EQ(0u, reason_.rfind("exact_read_tid_moved", 0)) << reason_;
}

TEST_F(CommitTidTest, AbsentReadAbortsAfterThePurge) {
  auto *item = SeedRow("k", Version(10, 4));
  ASSERT_TRUE(Commit({}, {{kTable, "k", "", RowOp::kDelete}})) << reason_;
  const uint64_t deleted = item->transaction_id.load().obj;

  auto &tree = tables_.GetTable(kTable)->GetPrimaryIndex();
  reaper_.Purge(10);
  ASSERT_EQ(nullptr, tree.Get("k"));

  // The purged key reads as the absent word, not the delete's.
  EXPECT_FALSE(Commit({{kTable, "k", deleted}}, {{kTable, "other", "value"}}));
  EXPECT_EQ(0u, reason_.rfind("exact_read_tid_moved", 0)) << reason_;
}

TEST(TidWordTest, BitPositionsMatchLayout) {
  EXPECT_EQ(6u, Tidword::Absent().obj);
  EXPECT_EQ((10ull << 32) | (8u << 3) | 2u, Version(10, 8).obj);
}

TEST(CommonTidWorkerTest, LastTidBelongsToEachWorkerAndDatabase) {
  for (int instance = 0; instance < 2; ++instance) {
    TestHelper::TempDir dir;
    auto config = dir.config();
    config.epoch_duration_ms = 1000;
    Database db(config);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    std::string reason;
    for (int n = 0; n < 3; ++n) {
      ASSERT_TRUE(TestHelper::CommitRows(
          db, {}, {{kTable, std::to_string(n), TestHelper::Row("v")}}, {}, {},
          reason, CommitDurability::kAsync))
          << reason;
      const auto row = db.Read(kTable, std::to_string(n));
      db.ReleaseThreadEpoch();
      if (n == 0) {
        EXPECT_EQ(0u, Tidword(row.tid).tid);
        EXPECT_TRUE(Tidword(row.tid).latest);
      }
    }
    // A different worker starts its own tid, even in the same database.
    bool worker_committed = false;
    std::thread worker([&]() {
      std::string worker_reason;
      worker_committed = TestHelper::CommitRows(
          db, {}, {{kTable, "worker", TestHelper::Row("v")}}, {}, {},
          worker_reason, CommitDurability::kAsync);
    });
    worker.join();
    ASSERT_TRUE(worker_committed);
    const auto row = db.Read(kTable, "worker");
    db.ReleaseThreadEpoch();
    EXPECT_EQ(0u, Tidword(row.tid).tid);
    EXPECT_TRUE(Tidword(row.tid).latest);
  }
}

}  // namespace
}  // namespace helios::storage::test

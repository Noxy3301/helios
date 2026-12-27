/**
 * @file server/storage/tests/deferred_purge_test.cc
 * Point read validation before and after physical deletion.
 */

#include "commit_fixture.h"
#include "silo/stable_read.h"

namespace helios::storage::test {
namespace {

using DeferredPurgeTest = CommitTest;

TEST_F(DeferredPurgeTest, SameEpochDeleteReinsertInvalidatesStaleRead) {
  auto *item = SeedRow("k", Version(10, 1));
  const auto stale = silo::StableRead(*item);
  ASSERT_TRUE(stale.found);
  ASSERT_TRUE(Commit({}, {{kTable, "k", "", RowOp::kDelete}})) << reason_;
  const auto deleted = silo::StableRead(*item);
  EXPECT_FALSE(deleted.found);
  EXPECT_EQ(deleted.tid, Deleted(10, 2));

  ASSERT_TRUE(Commit({}, {{kTable, "k", "new", RowOp::kInsert}})) << reason_;
  reaper_.Purge(10);
  auto *live = tables_.GetTable(kTable)->GetPrimaryIndex().Get("k");
  ASSERT_NE(live, nullptr);
  EXPECT_EQ(live->transaction_id.load(), Version(10, 3));
  EXPECT_EQ(static_cast<RowRecord *>(live)->CopyValue(),
            TestHelper::Row("new"));
  EXPECT_FALSE(Commit({{kTable, "k", stale.tid.obj}}, {}));
  EXPECT_EQ(reason_, "exact_read_tid_moved");
}

TEST_F(DeferredPurgeTest, PurgeInvalidatesTheOldReadAndAllowsReinsertion) {
  const auto old = Version(10, 1);
  SeedRow("k", old);
  ASSERT_TRUE(Commit({}, {{kTable, "k", "", RowOp::kDelete}})) << reason_;
  reaper_.Purge(10);
  auto &tree = tables_.GetTable(kTable)->GetPrimaryIndex();
  ASSERT_EQ(tree.Get("k"), nullptr);
  EXPECT_FALSE(Commit({{kTable, "k", old.obj}}, {}));
  EXPECT_EQ(reason_, "exact_read_tid_moved");

  ASSERT_TRUE(Commit({}, {{kTable, "k", "new", RowOp::kInsert}})) << reason_;
  ASSERT_NE(tree.Get("k"), nullptr);
  EXPECT_EQ(static_cast<RowRecord *>(tree.Get("k"))->CopyValue(),
            TestHelper::Row("new"));
  EXPECT_FALSE(Commit({{kTable, "k", Tidword::Absent().obj}}, {}));
  EXPECT_EQ(reason_, "exact_read_tid_moved");
}

TEST_F(DeferredPurgeTest, DuplicateInsertRequiresAnInterveningDelete) {
  const TestHelper::RowWrite first{kTable, "k", "first", RowOp::kInsert};
  const TestHelper::RowWrite second{kTable, "k", "second", RowOp::kInsert};
  const TestHelper::RowWrite erase{kTable, "k", "", RowOp::kDelete};
  EXPECT_FALSE(Commit({}, {first, second}));
  EXPECT_EQ(reason_, kDuplicatePrimaryKeyAbortReason);
  auto &tree = tables_.GetTable(kTable)->GetPrimaryIndex();
  auto *item = tree.Get("k");
  EXPECT_TRUE(item == nullptr || item->transaction_id.load().absent);

  ASSERT_TRUE(Commit({}, {first, erase, second})) << reason_;
  EXPECT_FALSE(Commit({}, {first}));
  EXPECT_EQ(reason_, kDuplicatePrimaryKeyAbortReason);
  ASSERT_NE(tree.Get("k"), nullptr);
  EXPECT_EQ(static_cast<RowRecord *>(tree.Get("k"))->CopyValue(),
            TestHelper::Row("second"));
}

}  // namespace
}  // namespace helios::storage::test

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
 * @file server/storage/tests/durability_test.cc
 * Recovery from the WAL, and the difference the commit durability makes to
 * when a commit or a read view returns.
 */

#include <chrono>
#include <fstream>
#include <future>
#include <iterator>
#include <string>

#include "helios/config.h"
#include "helios/database.h"

#include "db_helper.h"
#include "gtest/gtest.h"
#include "sync_point.h"
#include "wal/wal.h"

namespace {
constexpr const char *kTable = "users";

bool logged(const std::string &work_dir, const std::string &key) {
  std::ifstream file(
      work_dir + "/" + helios::storage::wal::Wal::SegmentFileName(1),
      std::ios::binary);
  const std::string bytes((std::istreambuf_iterator<char>(file)),
                          std::istreambuf_iterator<char>());
  return bytes.find(key) != std::string::npos;
}

// The Debug Sync facility decides at its first point whether anything is
// armed, and every case of this binary flushes the WAL, so the sentinel is set
// at static initialization, before any case runs.
[[maybe_unused]] const bool kSyncFacilityArmed =
    (keep_sync_facility_armed(), true);

// Commits one write, or nothing when `key` is empty, and returns the await
// epoch Commit stored; 99 marks an attempt that left it unset.
helios::storage::EpochNumber await_epoch_of(
    helios::storage::Database &db, const std::string &key,
    helios::storage::RowOp op, helios::storage::CommitDurability durability,
    bool committed) {
  helios::storage::silo::Transaction tx(db);
  std::string reason;
  const auto value = TestHelper::Row("v");
  if (!key.empty()) {
    EXPECT_TRUE(tx.Write(kTable, key, value, op, reason));
  }
  helios::storage::EpochNumber epoch = 99;
  EXPECT_EQ(tx.Commit(durability, reason, &epoch), committed) << reason;
  db.ReleaseThreadEpoch();
  return epoch;
}
}  // namespace

using DurabilityTest = TestHelper::UsersTest;

TEST_F(DurabilityTest, RepeatedRecoveryKeepsLiveRowsAndDeletes) {
  const std::string large(4096, 'x');
  ASSERT_TRUE(TestHelper::CreateTable(*db_, "accounts"));
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {{kTable, "a", large},
                                              {kTable, "b", "gone"},
                                              {"accounts", "a", "other"}}));
  ASSERT_TRUE(TestHelper::Delete(*db_, kTable, "b"));

  for (int i = 0; i < 3; ++i) {
    restart();
    EXPECT_EQ(TestHelper::Read(*db_, kTable, "a"), large);
    EXPECT_FALSE(TestHelper::Read(*db_, kTable, "b"));
    EXPECT_EQ(TestHelper::Read(*db_, "accounts", "a"), "other");
  }
}

TEST(CommitDurabilityTest, SyncCommitClosesItsOwnEpoch) {
  using helios::storage::CommitDurability;
  TestHelper::TempDir dir;
  auto config = dir.config();
  config.epoch_duration_ms = 10000;
  helios::storage::Database db(config);
  ASSERT_TRUE(TestHelper::CreateTable(db, kTable));

  const auto start = std::chrono::steady_clock::now();
  std::string reason;
  ASSERT_TRUE(TestHelper::CommitRows(
      db, {}, {{kTable, "lazy_key", TestHelper::Row("v")}}, {}, {}, reason,
      CommitDurability::kAsync))
      << reason;
  const auto lazy = db.Read(kTable, "lazy_key");
  db.ReleaseThreadEpoch();
  ASSERT_TRUE(lazy.found);
  EXPECT_FALSE(logged(config.work_dir, "lazy_key"));

  ASSERT_TRUE(TestHelper::CommitRows(db, {{kTable, "lazy_key", lazy.tid}}, {},
                                     {}, {}, reason))
      << reason;
  EXPECT_TRUE(logged(config.work_dir, "lazy_key"));
  ASSERT_TRUE(TestHelper::Write(db, kTable, "durable_key", "v"));
  EXPECT_TRUE(logged(config.work_dir, "durable_key"));
  // A forced close advances two epochs before the first timer tick is due.
  EXPECT_LT(std::chrono::steady_clock::now() - start,
            std::chrono::milliseconds(config.epoch_duration_ms));
}

// With the WAL flush of the snapshot epoch held before fdatasync, a Sync read
// view does not return until the flush completes.
TEST(CommitDurabilityTest, SyncReadViewWaitsForTheSnapshotEpoch) {
  TestHelper::TempDir dir;
  auto config = dir.config();
  config.epoch_duration_ms = 10000;

  {
    helios::storage::Database db(config);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    std::string commit_reason;
    ASSERT_TRUE(TestHelper::CommitRows(
        db, {}, {{kTable, "key", TestHelper::Row("v")}}, {}, {}, commit_reason,
        helios::storage::CommitDurability::kAsync));

    Pipe arrived;
    Pipe release;
    ArmedSyncPoints points;
    points.arm("HELIOS_DEBUG_SYNC_WAL_BEFORE_FDATASYNC",
               arrive_and_wait(arrived, release));
    auto view = std::async(std::launch::async, [&db] {
      return db.OpenPaxView(5000, helios::storage::CommitDurability::kSync);
    });
    ReleaseOnExit always_release{release.write_fd()};

    ASSERT_TRUE(wait_readable(arrived.read_fd(), std::chrono::seconds(5)));
    EXPECT_EQ(view.wait_for(std::chrono::milliseconds(200)),
              std::future_status::timeout)
        << "a Sync read view returned before its snapshot epoch was durable";
    ASSERT_EQ(::write(release.write_fd(), "r", 1), 1);
    const auto opened = view.get();
    EXPECT_TRUE(opened.valid) << opened.error;
    if (opened.valid) db.ClosePaxView(opened);
  }
}

// With an await epoch a Sync write, or a commit that read and wrote nothing,
// returns before its epoch is durable and names it for await_durable to wait
// on. An Async commit and an abort name 0.
TEST(CommitDurabilityTest, AwaitEpochLeavesTheWaitToTheCaller) {
  using helios::storage::CommitDurability;
  using helios::storage::EpochNumber;
  using helios::storage::RowOp;
  TestHelper::TempDir dir;
  auto config = dir.config();
  // Long epochs: the flush starts within the wait only because Commit asked
  // for its epoch's close.
  config.epoch_duration_ms = 10000;

  {
    // The pipes outlive db: its logger may read release after the scope below.
    Pipe arrived;
    Pipe release;
    helios::storage::Database db(config);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));

    EpochNumber epoch = 0;
    {
      // Declared before the points, which are unset first, so no later flush
      // stops at the point.
      ReleaseOnExit always_release{release.write_fd()};
      ArmedSyncPoints points;
      points.arm("HELIOS_DEBUG_SYNC_WAL_BEFORE_FDATASYNC",
                 arrive_and_wait(arrived, release));
      epoch = await_epoch_of(db, "sync_key", RowOp::kInsert,
                             CommitDurability::kSync, true);
      ASSERT_NE(epoch, 0u);
      ASSERT_TRUE(wait_readable(arrived.read_fd(), std::chrono::seconds(5)));
      EXPECT_LT(db.await_durable(0), epoch) << "Commit waited for durability";
    }
    EXPECT_GE(db.await_durable(epoch), epoch);

    EXPECT_EQ(await_epoch_of(db, "async_key", RowOp::kUpdate,
                             CommitDurability::kAsync, true),
              0u);
    EXPECT_NE(
        await_epoch_of(db, "", RowOp::kUpdate, CommitDurability::kSync, true),
        0u);
    EXPECT_EQ(await_epoch_of(db, "sync_key", RowOp::kInsert,
                             CommitDurability::kSync, false),
              0u);
  }
}

// With the flush of a delete held before fdatasync, the epoch hook keeps the
// tombstone past E - 2, so a read-only Sync commit still observes the delete;
// once it is durable, the record goes.
TEST(CommitDurabilityTest, ReaperKeepsADeleteUntilItIsDurable) {
  using helios::storage::CommitDurability;
  using helios::storage::EpochNumber;
  using helios::storage::RowOp;
  using helios::storage::Tidword;
  TestHelper::TempDir dir;
  auto config = dir.config();
  // Short enough for three epochs, long enough to stay under the lag bound.
  config.epoch_duration_ms = 20;

  {
    Pipe arrived;
    Pipe release;
    helios::storage::Database db(config);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(TestHelper::WriteRow(db, kTable, "k", TestHelper::Row("v")));

    Tidword deleted;
    {
      ReleaseOnExit always_release{release.write_fd()};
      ArmedSyncPoints points;
      points.arm("HELIOS_DEBUG_SYNC_WAL_BEFORE_FDATASYNC",
                 arrive_and_wait(arrived, release));
      std::string reason;
      ASSERT_TRUE(
          TestHelper::CommitRows(db, {}, {{kTable, "k", "", RowOp::kDelete}},
                                 {}, {}, reason, CommitDurability::kAsync))
          << reason;
      deleted = Tidword(db.Read(kTable, "k").tid);
      db.ReleaseThreadEpoch();
      ASSERT_TRUE(deleted.absent);
      ASSERT_TRUE(wait_readable(arrived.read_fd(), std::chrono::seconds(5)));

      // A probe committed in the delete's epoch + 3 shows the hook for + 2,
      // which may reclaim that epoch, has returned.
      EpochNumber probe_epoch = 0;
      while (probe_epoch < deleted.epoch + 3) {
        ASSERT_TRUE(TestHelper::CommitRows(
            db, {}, {{kTable, "probe", TestHelper::Row("v")}}, {}, {}, reason,
            CommitDurability::kAsync))
            << reason;
        probe_epoch = Tidword(db.Read(kTable, "probe").tid).epoch;
        db.ReleaseThreadEpoch();
        // Keeps one epoch's probes well inside a log segment.
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      EXPECT_EQ(deleted.obj, db.Read(kTable, "k").tid)
          << "the reaper purged a delete that is not durable";
      db.ReleaseThreadEpoch();

      helios::storage::silo::Transaction tx(db);
      tx.Read(kTable, "k", deleted, 0);
      EpochNumber epoch = 99;
      EXPECT_TRUE(tx.Commit(CommitDurability::kSync, reason, &epoch)) << reason;
      db.ReleaseThreadEpoch();
      EXPECT_EQ(deleted.epoch, epoch);
    }
    EXPECT_GE(db.await_durable(deleted.epoch), deleted.epoch);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    uint64_t word = deleted.obj;
    while (word != Tidword::Absent().obj &&
           std::chrono::steady_clock::now() < deadline) {
      word = db.Read(kTable, "k").tid;
      db.ReleaseThreadEpoch();
    }
    EXPECT_EQ(Tidword::Absent().obj, word) << "a durable delete was not purged";
  }
}

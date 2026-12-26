/**
 * @file server/storage/tests/epoch_scan_checkpoint_test.cc
 * The checkpoint: what a scan captures, what recovery does with a damaged
 * or absent one, and that the log tail wins over it.
 */

#include "wal/epoch_scan_checkpoint.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "helios/config.h"
#include "helios/database.h"
#include "helios/read.h"

#include "db_helper.h"
#include "sync_point.h"
#include "wal/logger.h"
#include "wal/wal.h"

namespace {

constexpr const char *kTable = "checkpoint_test";
constexpr const char *kIndex = "idx";
constexpr auto kTestTimeout = std::chrono::seconds(10);

// Closes the write end on scope exit. Declared after the future whose read
// loop owns the other end, so an early return delivers the EOF that ends it
// before that future's destructor would otherwise block joining it.
struct CloseWriteOnExit {
  Pipe &pipe;
  ~CloseWriteOnExit() { pipe.close_write(); }
};

using helios::storage::wal::CheckpointChunk;
using helios::storage::wal::EpochScanCheckpoint;
using helios::storage::wal::LogRecords;
using helios::storage::wal::Wal;
using helios::storage::wal::WalScanResult;

class EpochScanCheckpointTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() { keep_sync_facility_armed(); }

  void SetUp() override {
    std::string pattern =
        (std::filesystem::temp_directory_path() / "helios_ckpt_XXXXXX")
            .string();
    std::vector<char> buffer(pattern.begin(), pattern.end());
    buffer.push_back('\0');
    ASSERT_NE(::mkdtemp(buffer.data()), nullptr);
    root_ = buffer.data();
    work_dir_ = root_ + "/logs";
  }

  void TearDown() override {
    std::error_code ec;
    std::filesystem::remove_all(root_, ec);
  }

  helios::storage::Config MakeConfig() const {
    helios::storage::Config config;
    config.epoch_duration_ms = 10;
    config.work_dir = work_dir_;
    config.wal_segment_bytes = 1ull << 20;
    return config;
  }

  static bool CommitWrite(helios::storage::Database &db, const std::string &key,
                          const std::string &value) {
    std::string commit_reason;
    return TestHelper::CommitRows(
        db, {}, {{kTable, key, TestHelper::Row(value)}}, {}, {}, commit_reason);
  }

  static bool CommitDelete(helios::storage::Database &db,
                           const std::string &key) {
    std::string commit_reason;
    return TestHelper::CommitRows(
        db, {}, {{kTable, key, "", helios::storage::RowOp::kDelete}}, {}, {},
        commit_reason);
  }

  static bool CommitIndexedWrite(helios::storage::Database &db,
                                 const std::string &key,
                                 const std::string &value,
                                 const std::string &secondary_key) {
    std::string commit_reason;
    return TestHelper::CommitRows(
        db, {}, {{kTable, key, TestHelper::Row(value)}},
        {{kTable, kIndex, secondary_key, key}}, {}, commit_reason);
  }

  static helios::storage::ReadResult Read(helios::storage::Database &db,
                                          const std::string &key) {
    auto result = db.Read(kTable, key);
    db.ReleaseThreadEpoch();
    if (result.found) result.value = TestHelper::RowPayload(result.value);
    return result;
  }

  // Every key's value, in key order, as the database currently holds it.
  static std::vector<std::string> ReadAliceBobCarol(
      helios::storage::Database &db) {
    std::vector<std::string> rows;
    for (const char *key : {"alice", "bob", "carol"}) {
      const auto row = Read(db, key);
      rows.emplace_back(std::string(key) + "=" + (row.found ? row.value : ""));
    }
    return rows;
  }

  // Every secondary-index hit, as `secondary_key/primary_key=value`.
  static std::vector<std::string> ReadIndex(helios::storage::Database &db) {
    auto result = db.ScanIndex(kTable, kIndex, "", "\xff", 0, false);
    db.ReleaseThreadEpoch();
    std::vector<std::string> hits;
    for (const auto &row : result.rows) {
      hits.emplace_back(row.secondary_key + "/" + row.primary_key + "=" +
                        TestHelper::RowPayload(row.value));
    }
    std::sort(hits.begin(), hits.end());
    return hits;
  }

  // One record of the published checkpoint, copied out of its chunk.
  struct Entry {
    uint32_t index_id;
    std::string key;
    std::string value;
  };
  using Chunks = std::vector<std::vector<Entry>>;

  Chunks CheckpointRecords() const {
    Chunks chunks;
    const auto checkpoint = EpochScanCheckpoint::Load(work_dir_);
    EXPECT_EQ(checkpoint.status, EpochScanCheckpoint::LoadResult::Status::kOk);
    std::string detail;
    std::vector<EpochScanCheckpoint::Run> runs;
    EXPECT_TRUE(EpochScanCheckpoint::plan_chunks(work_dir_, runs, &detail))
        << detail;
    for (const auto &run : runs) {
      EXPECT_TRUE(EpochScanCheckpoint::apply_run(
          work_dir_, run,
          [&chunks](const CheckpointChunk &chunk) {
            auto &copy = chunks.emplace_back();
            for (const auto &entry : chunk.entries) {
              copy.push_back({chunk.index_id, std::string(entry.key),
                              std::string(entry.value)});
            }
          },
          &detail))
          << detail;
    }
    return chunks;
  }

  // The row value the checkpoint holds for `key`, if it holds one.
  static std::optional<std::string> RowInCheckpoint(const Chunks &chunks,
                                                    const std::string &key) {
    for (const auto &chunk : chunks) {
      for (const auto &entry : chunk) {
        if (entry.index_id == 0 && entry.key == key)
          return TestHelper::RowPayload(entry.value);
      }
    }
    return std::nullopt;
  }

  // The primary keys the checkpoint holds under a secondary key.
  static std::vector<std::string> IndexEntryInCheckpoint(
      const Chunks &chunks, const std::string &key) {
    std::vector<std::string> primary_keys;
    for (const auto &chunk : chunks) {
      for (const auto &entry : chunk) {
        if (entry.index_id != 0 && entry.key == key)
          primary_keys.push_back(entry.value);
      }
    }
    return primary_keys;
  }

  std::string checkpoint_path() const {
    return (std::filesystem::path(work_dir_) /
            EpochScanCheckpoint::CheckpointFileName())
        .string();
  }

  // Inverts one byte of the published checkpoint.
  void FlipByte(std::streamoff offset) const {
    std::fstream file(checkpoint_path(),
                      std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(file.is_open());
    file.seekg(offset);
    char byte = 0;
    file.read(&byte, 1);
    byte = static_cast<char>(~byte);
    file.seekp(offset);
    file.write(&byte, 1);
  }

  std::string working_path() const {
    return (std::filesystem::path(work_dir_) /
            EpochScanCheckpoint::WorkingFileName())
        .string();
  }

  std::string root_;
  std::string work_dir_;
  helios::storage::EpochNumber last_epoch_ = 0;
  ArmedSyncPoints points_;
};

TEST_F(EpochScanCheckpointTest, ACheckpointHoldsWhatTheScanFound) {
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, kIndex, helios::storage::IndexConstraint::kNone));
    ASSERT_TRUE(CommitIndexedWrite(db, "alice", "one", "s"));
    ASSERT_TRUE(CommitIndexedWrite(db, "bob", "two", "s"));
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  auto checkpoint = EpochScanCheckpoint::Load(work_dir_);
  ASSERT_EQ(checkpoint.status, EpochScanCheckpoint::LoadResult::Status::kOk);
  const auto records = CheckpointRecords();
  EXPECT_EQ(RowInCheckpoint(records, "alice"), "one");
  EXPECT_EQ(RowInCheckpoint(records, "bob"), "two");
  auto primary_keys = IndexEntryInCheckpoint(records, "s");
  std::sort(primary_keys.begin(), primary_keys.end());
  EXPECT_EQ(primary_keys, (std::vector<std::string>{"alice", "bob"}));
  EXPECT_NE(checkpoint.start_epoch, 0u);
  EXPECT_GE(checkpoint.end_epoch, checkpoint.start_epoch);
  // The working file is renamed rather than left behind.
  EXPECT_FALSE(std::filesystem::exists(working_path()));
}

TEST_F(EpochScanCheckpointTest, ADeletedRowLeavesNoEntry) {
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(CommitWrite(db, "alice", "one"));
    ASSERT_TRUE(CommitWrite(db, "bob", "two"));
    ASSERT_TRUE(CommitDelete(db, "alice"));
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  const auto records = CheckpointRecords();
  EXPECT_EQ(RowInCheckpoint(records, "alice"), std::nullopt);
  EXPECT_EQ(RowInCheckpoint(records, "bob"), "two");
}

TEST_F(EpochScanCheckpointTest, AnAbsentCheckpointIsNotAFailure) {
  auto checkpoint = EpochScanCheckpoint::Load(work_dir_ + "/nowhere");
  EXPECT_EQ(checkpoint.status,
            EpochScanCheckpoint::LoadResult::Status::kAbsent);
}

TEST_F(EpochScanCheckpointTest, ADamagedCheckpointIsRefused) {
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(CommitWrite(db, "alice", "one"));
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  // One byte of the first chunk's payload: the header still holds, and the
  // chunk's own checksum does not.
  FlipByte(EpochScanCheckpoint::kHeaderSize + 8);
  EXPECT_EQ(EpochScanCheckpoint::Load(work_dir_).status,
            EpochScanCheckpoint::LoadResult::Status::kOk);
  std::string detail;
  std::vector<EpochScanCheckpoint::Run> runs;
  ASSERT_TRUE(EpochScanCheckpoint::plan_chunks(work_dir_, runs, &detail));
  ASSERT_EQ(runs.size(), 1u);
  EXPECT_FALSE(EpochScanCheckpoint::apply_run(
      work_dir_, runs[0], [](const CheckpointChunk &) {}, &detail));
  EXPECT_NE(detail.find("checksum"), std::string::npos) << detail;

  // One byte of the header, which its own checksum covers.
  FlipByte(6);
  EXPECT_EQ(EpochScanCheckpoint::Load(work_dir_).status,
            EpochScanCheckpoint::LoadResult::Status::kUnusable);
}

TEST_F(EpochScanCheckpointTest, ACheckpointOverSeveralChunksHoldsEveryRow) {
  const std::string value(32 * 1024, 'v');
  const size_t rows = EpochScanCheckpoint::kChunkBytes / value.size() + 8;
  const size_t rows_per_commit = 16;
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable, value.size());
    for (size_t i = 0; i < rows; i += rows_per_commit) {
      std::vector<TestHelper::RowWrite> writes;
      for (size_t j = i; j < std::min(i + rows_per_commit, rows); ++j) {
        writes.push_back({kTable, "key" + std::to_string(j),
                          TestHelper::Row(value)});
      }
      std::string commit_reason;
      ASSERT_TRUE(TestHelper::CommitRows(db, {}, writes, {}, {}, commit_reason))
          << commit_reason;
    }
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  const auto records = CheckpointRecords();
  EXPECT_GT(records.size(), 1u);
  size_t entries = 0;
  for (const auto &chunk : records) entries += chunk.size();
  EXPECT_EQ(entries, rows);
  for (size_t i = 0; i < rows; ++i) {
    EXPECT_EQ(RowInCheckpoint(records, "key" + std::to_string(i)), value) << i;
  }
}

TEST_F(EpochScanCheckpointTest, OneThreadAppliesEachIndexOfTheCheckpoint) {
  const std::vector<std::string> tables{kTable, "checkpoint_test_b"};
  const std::string value(32 * 1024, 'v');
  const size_t rows = EpochScanCheckpoint::kChunkBytes / value.size() + 8;
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    for (const auto &table : tables) {
      TestHelper::CreateTable(db, table, value.size());
      ASSERT_TRUE(db.CreateSecondaryIndex(
          table, kIndex, helios::storage::IndexConstraint::kNone));
      for (size_t i = 0; i < rows; i += 16) {
        std::vector<TestHelper::RowWrite> writes;
        std::vector<TestHelper::IndexOp> index_ops;
        for (size_t j = i; j < std::min(i + 16, rows); ++j) {
          const std::string key = "key" + std::to_string(j);
          writes.push_back({table, key, TestHelper::Row(value)});
          index_ops.push_back({table, kIndex, "s" + std::to_string(j), key});
        }
        std::string reason;
        ASSERT_TRUE(
            TestHelper::CommitRows(db, {}, writes, index_ops, {}, reason))
            << reason;
      }
    }
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  std::mutex mutex;
  size_t chunks = 0;
  std::map<std::string, std::set<unsigned>> appliers;
  helios::storage::wal::Recovery recovery;
  recovery.threads = 4;
  recovery.checkpoint = [&](const CheckpointChunk &chunk, unsigned worker) {
    std::lock_guard<std::mutex> lock(mutex);
    ++chunks;
    appliers[std::to_string(chunk.table_id) + "/" +
             std::to_string(chunk.index_id)]
        .insert(worker);
  };
  helios::storage::wal::Logger logger(MakeConfig());
  ASSERT_EQ(logger.Recover(recovery).status,
            helios::storage::wal::Logger::RecoveryStatus::kOk);
  EXPECT_EQ(appliers.size(), 2 * tables.size());
  EXPECT_GT(chunks, appliers.size());
  for (const auto &[scope, threads] : appliers)
    EXPECT_EQ(threads.size(), 1u) << scope;
}

TEST_F(EpochScanCheckpointTest, ATruncatedCheckpointIsRefused) {
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(CommitWrite(db, "alice", "one"));
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  // The last chunk loses its end while the header still promises all of it.
  std::filesystem::copy_file(checkpoint_path(), working_path());
  std::filesystem::resize_file(working_path(),
                               std::filesystem::file_size(working_path()) - 3);
  std::filesystem::rename(working_path(), checkpoint_path());

  EXPECT_EQ(EpochScanCheckpoint::Load(work_dir_).status,
            EpochScanCheckpoint::LoadResult::Status::kUnusable);
}

TEST_F(EpochScanCheckpointTest, TheLogTailWinsOverTheCheckpoint) {
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(CommitWrite(db, "alice", "one"));
    ASSERT_TRUE(CommitWrite(db, "bob", "one"));
    ASSERT_TRUE(CommitWrite(db, "carol", "one"));
    ASSERT_TRUE(db.WriteCheckpoint());
    // Written after the start epoch: the checkpoint holds the old version of
    // alice and no version of dave, and the tail has to supply both.
    ASSERT_TRUE(CommitWrite(db, "alice", "two"));
    ASSERT_TRUE(CommitDelete(db, "carol"));
    ASSERT_TRUE(CommitWrite(db, "dave", "two"));
  }

  auto config = MakeConfig();
  helios::storage::Database db(config);
  TestHelper::CreateTable(db, kTable);
  EXPECT_EQ(Read(db, "alice").value, "two");
  // Only the checkpoint holds this one: its record is in a frame the replay
  // skips.
  EXPECT_EQ(Read(db, "bob").value, "one");
  EXPECT_FALSE(Read(db, "carol").found);
  EXPECT_EQ(Read(db, "dave").value, "two");
}

TEST_F(EpochScanCheckpointTest,
       RecoveryWithTheCheckpointMatchesRecoveryWithout) {
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, kIndex, helios::storage::IndexConstraint::kNone));
    ASSERT_TRUE(CommitIndexedWrite(db, "alice", "one", "s"));
    ASSERT_TRUE(CommitIndexedWrite(db, "bob", "one", "t"));
    ASSERT_TRUE(db.WriteCheckpoint());
    ASSERT_TRUE(CommitWrite(db, "alice", "two"));
    ASSERT_TRUE(CommitDelete(db, "bob"));
    ASSERT_TRUE(CommitIndexedWrite(db, "carol", "two", "s"));
  }

  const auto checkpoint = EpochScanCheckpoint::Load(work_dir_);
  ASSERT_EQ(checkpoint.status, EpochScanCheckpoint::LoadResult::Status::kOk);

  // What the replay leaves out, and that it leaves out something at all.
  {
    Wal wal(work_dir_, helios::storage::wal::WalIo::Posix(), 1ull << 20);
    auto full = wal.Scan(0);
    ASSERT_EQ(full.status, WalScanResult::Status::kOk);
    EXPECT_EQ(full.frames_skipped, 0u);
    last_epoch_ = full.last_epoch;
  }
  {
    Wal wal(work_dir_, helios::storage::wal::WalIo::Posix(), 1ull << 20);
    auto filtered =
        wal.Scan(checkpoint.start_epoch,
                 [&checkpoint](const helios::storage::wal::LogRecords &batch) {
                   for (const auto &record : batch) {
                     EXPECT_GT(record.epoch, checkpoint.start_epoch);
                   }
                 });
    ASSERT_EQ(filtered.status, WalScanResult::Status::kOk);
    EXPECT_GT(filtered.frames_skipped, 0u);
    EXPECT_GT(filtered.bytes_skipped, 0u);
    // The end of the log and how far it is durable come from every frame.
    EXPECT_EQ(filtered.last_epoch, last_epoch_);
  }

  std::vector<std::string> with_checkpoint;
  std::vector<std::string> index_with_checkpoint;
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    with_checkpoint = ReadAliceBobCarol(db);
    index_with_checkpoint = ReadIndex(db);
  }

  std::error_code ec;
  ASSERT_TRUE(std::filesystem::remove(checkpoint_path(), ec)) << ec.message();
  std::vector<std::string> without_checkpoint;
  std::vector<std::string> index_without_checkpoint;
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    without_checkpoint = ReadAliceBobCarol(db);
    index_without_checkpoint = ReadIndex(db);
  }

  EXPECT_EQ(with_checkpoint, without_checkpoint);
  EXPECT_EQ(with_checkpoint,
            (std::vector<std::string>{"alice=two", "bob=", "carol=two"}));
  EXPECT_EQ(index_with_checkpoint, index_without_checkpoint);
  // The index reaches the row the tail rewrote and the one it added, and no
  // longer reaches the row the tail deleted.
  EXPECT_EQ(index_with_checkpoint,
            (std::vector<std::string>{"s/alice=two", "s/carol=two"}));
}

// The checkpoint keys a non-unique index record by its secondary key, as the
// log does, so a removal in the tail cancels the non-unique index record the
// checkpoint holds.
TEST_F(EpochScanCheckpointTest, ANonUniqueRecordTheTailRemovesStaysRemoved) {
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, kIndex, helios::storage::IndexConstraint::kNone));
    ASSERT_TRUE(CommitIndexedWrite(db, "alice", "one", "s"));
    ASSERT_TRUE(CommitIndexedWrite(db, "bob", "two", "s"));
    ASSERT_TRUE(CommitIndexedWrite(db, "carol", "three", "t"));
    ASSERT_TRUE(db.WriteCheckpoint());
    std::string reason;
    ASSERT_TRUE(TestHelper::CommitRows(
        db, {}, {}, {{kTable, kIndex, "s", "bob", true}}, {}, reason))
        << reason;
    ASSERT_TRUE(CommitIndexedWrite(db, "dave", "four", "s"));
  }

  const std::vector<std::string> expected{"s/alice=one", "s/dave=four",
                                          "t/carol=three"};
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    EXPECT_EQ(ReadIndex(db), expected);
  }
  // The log alone recovers the same non-unique index records.
  std::error_code ec;
  ASSERT_TRUE(std::filesystem::remove(checkpoint_path(), ec)) << ec.message();
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    EXPECT_EQ(ReadIndex(db), expected);
  }
}

// A non-unique index record's key is its two keys run together, and recovery
// restores where the primary key starts, from the checkpoint and from the log
// alike. Keys of differing lengths make a wrong split yield different keys.
TEST_F(EpochScanCheckpointTest,
       ARestoredNonUniqueRecordKeepsItsPrimaryKeyLength) {
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, kIndex, helios::storage::IndexConstraint::kNone));
    ASSERT_TRUE(CommitIndexedWrite(db, "a", "one", "sss"));
    ASSERT_TRUE(CommitIndexedWrite(db, "bbb", "two", "s"));
    ASSERT_TRUE(db.WriteCheckpoint());
    ASSERT_TRUE(CommitIndexedWrite(db, "cc", "three", "ss"));
  }

  const std::vector<std::string> expected{"s/bbb=two", "ss/cc=three",
                                          "sss/a=one"};
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    EXPECT_EQ(ReadIndex(db), expected);

    // A restored non-unique index record is removed by its two keys and
    // returns when added again.
    std::string reason;
    ASSERT_TRUE(TestHelper::CommitRows(
        db, {}, {}, {{kTable, kIndex, "s", "bbb", true}}, {}, reason))
        << reason;
    EXPECT_EQ(ReadIndex(db),
              (std::vector<std::string>{"ss/cc=three", "sss/a=one"}));
    ASSERT_TRUE(TestHelper::CommitRows(
        db, {}, {}, {{kTable, kIndex, "s", "bbb", false}}, {}, reason))
        << reason;
    EXPECT_EQ(ReadIndex(db), expected);
  }
  // The log alone restores the same split.
  std::error_code ec;
  ASSERT_TRUE(std::filesystem::remove(checkpoint_path(), ec)) << ec.message();
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    EXPECT_EQ(ReadIndex(db), expected);
  }
}

TEST_F(EpochScanCheckpointTest, AQuietTailAfterTheCheckpointIsAccepted) {
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(CommitWrite(db, "alice", "one"));
    ASSERT_TRUE(CommitWrite(db, "bob", "one"));
    // Nothing is written afterwards, so the scan ends past the epoch of the
    // last frame the log holds: the database went quiet before the checkpoint
    // did.
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  const auto checkpoint = EpochScanCheckpoint::Load(work_dir_);
  ASSERT_EQ(checkpoint.status, EpochScanCheckpoint::LoadResult::Status::kOk);
  {
    Wal wal(work_dir_, helios::storage::wal::WalIo::Posix(), 1ull << 20);
    auto scan = wal.Scan(0);
    ASSERT_EQ(scan.status, WalScanResult::Status::kOk);
    // Closed epochs with no writes need no frames of their own.
    ASSERT_LT(scan.last_epoch, checkpoint.end_epoch);
  }

  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    EXPECT_EQ(Read(db, "alice").value, "one");
    EXPECT_EQ(Read(db, "bob").value, "one");
    ASSERT_TRUE(CommitWrite(db, "alice", "two"));
  }

  // The new write must be newer than the recovered checkpoint, so its next
  // replay cannot skip it as a frame the checkpoint already covers.
  auto config = MakeConfig();
  helios::storage::Database db(config);
  EXPECT_EQ(Read(db, "alice").value, "two");
  EXPECT_EQ(Read(db, "bob").value, "one");
}

// A log that ends below the checkpoint's end epoch still resumes above it:
// publication waited for that epoch to become durable, so resuming below it
// would hand later commits epochs a replay treats as covered.
TEST_F(EpochScanCheckpointTest, RecoveryTakesTheCheckpointEndEpoch) {
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(CommitWrite(db, "alice", "one"));
    // The database goes quiet before the checkpoint does, so the checkpoint
    // ends above the epoch of the log's last frame.
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  const auto checkpoint = EpochScanCheckpoint::Load(work_dir_);
  ASSERT_EQ(checkpoint.status, EpochScanCheckpoint::LoadResult::Status::kOk);
  {
    Wal wal(work_dir_, helios::storage::wal::WalIo::Posix(), 1ull << 20);
    auto scan = wal.Scan(0);
    ASSERT_EQ(scan.status, WalScanResult::Status::kOk);
    ASSERT_LT(scan.last_epoch, checkpoint.end_epoch);
  }

  helios::storage::wal::Logger logger(MakeConfig());
  const auto recovery = logger.Recover();
  ASSERT_EQ(recovery.status, helios::storage::wal::Logger::RecoveryStatus::kOk);
  EXPECT_EQ(recovery.durable_epoch, checkpoint.end_epoch);
}

TEST_F(EpochScanCheckpointTest, ARowLockedDuringTheScanIsRetried) {
  Pipe scan_arrived;
  Pipe scan_release;
  Pipe write_arrived;
  Pipe write_release;

  auto config = MakeConfig();
  helios::storage::Database db(config);
  TestHelper::CreateTable(db, kTable);
  ASSERT_TRUE(CommitWrite(db, "alice", std::string(64, 'a')));
  ASSERT_TRUE(CommitWrite(db, "bob", std::string(64, 'a')));

  points_.arm("HELIOS_DEBUG_SYNC_CHECKPOINT_BEFORE_ROW_COPY",
              "arrive_and_wait:" + std::to_string(scan_arrived.write_fd()) +
                  ":" + std::to_string(scan_release.read_fd()));
  points_.arm("HELIOS_DEBUG_SYNC_SILO_COMMIT_BETWEEN_ROW_INSTALLS",
              "arrive_and_wait:" + std::to_string(write_arrived.write_fd()) +
                  ":" + std::to_string(write_release.read_fd()));

  uint64_t version_retries = 0;
  auto scan = std::async(std::launch::async, [&db, &version_retries] {
    return db.WriteCheckpoint(&version_retries);
  });
  // See ReleaseOnExit: unblocks a scan parked at its current wait before
  // `scan`'s own destructor would otherwise join it forever.
  ReleaseOnExit release_scan_on_exit{scan_release.write_fd()};
  // Reverse destruction must close before the release byte fires below, or a
  // scan released back into an open pipe just re-arrives and parks again;
  // this guard covers the window before the releaser exists.
  CloseWriteOnExit close_scan_arrived_early{scan_arrived};

  // The scan has loaded a version and is about to copy the bytes it belongs
  // to; nothing has locked that row yet.
  char announcement = 0;
  ASSERT_TRUE(wait_readable(scan_arrived.read_fd(), kTestTimeout));
  ASSERT_EQ(::read(scan_arrived.read_fd(), &announcement, 1), 1);

  auto writer = std::async(std::launch::async, [&db] {
    std::string commit_reason;
    return TestHelper::CommitRows(
        db, {},
        {{kTable, "alice", TestHelper::Row(std::string(64, 'b'))},
         {kTable, "bob", TestHelper::Row(std::string(64, 'b'))}},
        {}, {}, commit_reason);
  });
  ReleaseOnExit release_write_on_exit{write_release.write_fd()};

  // One row is installed and published; the other remains locked.
  ASSERT_TRUE(wait_readable(write_arrived.read_fd(), kTestTimeout));
  ASSERT_EQ(::read(write_arrived.read_fd(), &announcement, 1), 1);
  // Releasing the scan here makes it copy bytes the writer is changing, which
  // its second version read has to reject.
  ASSERT_EQ(::write(scan_release.write_fd(), "r", 1), 1);

  // From here the scan may reach the point again on any retry, so arrivals are
  // answered by a thread of their own.
  auto releaser = std::async(std::launch::async, [&] {
    for (;;) {
      char arrived = 0;
      if (::read(scan_arrived.read_fd(), &arrived, 1) != 1) return;
      if (::write(scan_release.write_fd(), "r", 1) != 1) return;
    }
  });
  // See CloseWriteOnExit: an early return still delivers the EOF the
  // releaser's read loop above is waiting on.
  CloseWriteOnExit close_scan_arrived_on_exit{scan_arrived};

  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  ASSERT_EQ(::write(write_release.write_fd(), "r", 1), 1);
  ASSERT_EQ(writer.wait_for(kTestTimeout), std::future_status::ready);
  EXPECT_TRUE(writer.get());

  ASSERT_EQ(scan.wait_for(kTestTimeout), std::future_status::ready);
  EXPECT_TRUE(scan.get());
  // The scan's old version must be rejected whether the row is already
  // published or is still locked by the writer.
  EXPECT_GT(version_retries, 0u);
  scan_arrived.close_write();
  ASSERT_EQ(releaser.wait_for(kTestTimeout), std::future_status::ready);
  releaser.get();

  const auto records = CheckpointRecords();
  for (const char *key : {"alice", "bob"}) {
    const auto value = RowInCheckpoint(records, key);
    EXPECT_FALSE(value.has_value()) << key << " holds " << *value;
  }
}

TEST_F(EpochScanCheckpointTest, VersionsAboveTheStartEpochAreLeftToTheLog) {
  constexpr const char *kUnique = "uniq";
  Pipe scan_arrived;
  Pipe scan_release;
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, kIndex, helios::storage::IndexConstraint::kNone));
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, kUnique, helios::storage::IndexConstraint::kUnique));
    std::string reason;
    for (const char *key : {"alice", "bob", "carol"}) {
      ASSERT_TRUE(TestHelper::CommitRows(
          db, {}, {{kTable, key, TestHelper::Row("one")}},
          {{kTable, kIndex, "s", key}, {kTable, kUnique, key, key}}, {},
          reason))
          << reason;
    }

    points_.arm("HELIOS_DEBUG_SYNC_CHECKPOINT_BEFORE_ROW_COPY",
                "arrive_and_wait:" + std::to_string(scan_arrived.write_fd()) +
                    ":" + std::to_string(scan_release.read_fd()));
    auto scan =
        std::async(std::launch::async, [&db] { return db.WriteCheckpoint(); });
    ReleaseOnExit release_scan_on_exit{scan_release.write_fd()};
    CloseWriteOnExit close_scan_arrived_early{scan_arrived};
    char announcement = 0;
    ASSERT_TRUE(wait_readable(scan_arrived.read_fd(), kTestTimeout));
    ASSERT_EQ(::read(scan_arrived.read_fd(), &announcement, 1), 1);

    ASSERT_TRUE(CommitWrite(db, "alice", "two"));
    ASSERT_TRUE(TestHelper::CommitRows(
        db, {}, {{kTable, "carol", "", helios::storage::RowOp::kDelete}},
        {{kTable, kIndex, "s", "carol", true},
         {kTable, kUnique, "carol", "carol", true}},
        {}, reason))
        << reason;
    ASSERT_TRUE(CommitIndexedWrite(db, "dave", "two", "s"));
    ASSERT_TRUE(TestHelper::CommitRows(
        db, {}, {}, {{kTable, kUnique, "bob", "nobody", true}}, {}, reason))
        << reason;

    auto releaser = std::async(std::launch::async, [&] {
      for (;;) {
        if (::write(scan_release.write_fd(), "r", 1) != 1) return;
        char arrived = 0;
        if (::read(scan_arrived.read_fd(), &arrived, 1) != 1) return;
      }
    });
    CloseWriteOnExit close_scan_arrived_on_exit{scan_arrived};
    ASSERT_EQ(scan.wait_for(kTestTimeout), std::future_status::ready);
    ASSERT_TRUE(scan.get());
    scan_arrived.close_write();
    ASSERT_EQ(releaser.wait_for(kTestTimeout), std::future_status::ready);
  }

  const auto records = CheckpointRecords();
  EXPECT_FALSE(RowInCheckpoint(records, "alice").has_value());
  EXPECT_EQ(RowInCheckpoint(records, "bob"), "one");
  EXPECT_FALSE(RowInCheckpoint(records, "carol").has_value());
  EXPECT_FALSE(RowInCheckpoint(records, "dave").has_value());
  auto primary_keys = IndexEntryInCheckpoint(records, "s");
  std::sort(primary_keys.begin(), primary_keys.end());
  EXPECT_EQ(primary_keys, (std::vector<std::string>{"alice", "bob"}));

  const std::vector<std::string> rows{"alice=two", "bob=one", "carol="};
  const std::vector<std::string> index{"s/alice=two", "s/bob=one",
                                       "s/dave=two"};
  const std::vector<std::string> unique{"alice/alice=two", "bob/bob=one"};
  for (bool with_checkpoint : {true, false}) {
    if (!with_checkpoint) {
      std::error_code ec;
      ASSERT_TRUE(std::filesystem::remove(checkpoint_path(), ec))
          << ec.message();
    }
    auto config = MakeConfig();
    helios::storage::Database db(config);
    EXPECT_EQ(ReadAliceBobCarol(db), rows) << with_checkpoint;
    EXPECT_EQ(Read(db, "dave").value, "two") << with_checkpoint;
    EXPECT_EQ(ReadIndex(db), index) << with_checkpoint;
    auto result = db.ScanIndex(kTable, kUnique, "", "\xff", 0, false);
    db.ReleaseThreadEpoch();
    std::vector<std::string> hits;
    for (const auto &row : result.rows) {
      hits.emplace_back(row.secondary_key + "/" + row.primary_key + "=" +
                        TestHelper::RowPayload(row.value));
    }
    EXPECT_EQ(hits, unique) << with_checkpoint;
  }
}

// Polls `done` until it holds or `timeout` passes.
bool WaitUntil(const std::function<bool()> &done,
               std::chrono::milliseconds timeout) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (!done()) {
    if (std::chrono::steady_clock::now() >= deadline) return false;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

// Rewrites the same 16 rows of `table` with `value` in one commit.
bool CommitTraffic(helios::storage::Database &db, const char *table,
                   const std::string &value) {
  std::vector<TestHelper::RowWrite> writes;
  for (int j = 0; j < 16; ++j) {
    writes.push_back({table, "t" + std::to_string(j), TestHelper::Row(value)});
  }
  std::string commit_reason;
  return TestHelper::CommitRows(db, {}, writes, {}, {}, commit_reason);
}

// While the worker captures, the logger prepares a segment only on a miss, and
// the worker's walk over a secondary index keeps the pool served too.
TEST_F(EpochScanCheckpointTest, TheSecondaryWalkServesTheSegmentPool) {
  // Longer than two of the walk's pauses, so the secondary walk pauses too, and
  // not a multiple of one, so the primary walk does not pause at its last row.
  constexpr uint64_t kRows = 2 * 4096 + 1024;
  constexpr const char *kTraffic = "traffic";
  const std::string value(32 * 1024, 't');

  Pipe scan_arrived;
  Pipe scan_release;
  Pipe prepare_arrived;
  Pipe prepare_release;
  // Row copies are numbered from 1 and answered while at or below
  // `release_through`; every preparation is counted and answered at once.
  std::atomic<uint64_t> row_copies{0};
  std::atomic<uint64_t> release_through{kRows - 1};
  std::atomic<uint64_t> preparations{0};
  auto scan_releaser = std::async(std::launch::async, [&] {
    char arrived = 0;
    while (::read(scan_arrived.read_fd(), &arrived, 1) == 1) {
      const uint64_t copy = ++row_copies;
      while (copy > release_through.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      if (::write(scan_release.write_fd(), "r", 1) != 1) return;
    }
  });
  auto prepare_releaser = std::async(std::launch::async, [&] {
    char arrived = 0;
    while (::read(prepare_arrived.read_fd(), &arrived, 1) == 1) {
      ++preparations;
      if (::write(prepare_release.write_fd(), "r", 1) != 1) return;
    }
  });
  // See CloseWriteOnExit: runs after the database is gone and before the
  // releasers are joined.
  CloseWriteOnExit close_scan_arrived{scan_arrived};
  CloseWriteOnExit close_prepare_arrived{prepare_arrived};

  auto config = MakeConfig();
  config.wal_segment_bytes = 4ull << 20;
  config.wal_budget_bytes = 2 * config.wal_segment_bytes;
  helios::storage::Database db(config);
  // Tables are walked newest first: the indexed table, then the traffic.
  TestHelper::CreateTable(db, kTraffic, value.size());
  TestHelper::CreateTable(db, kTable);
  ASSERT_TRUE(db.CreateSecondaryIndex(kTable, kIndex,
                                      helios::storage::IndexConstraint::kNone));
  for (uint64_t i = 0; i < kRows; i += 1024) {
    std::vector<TestHelper::RowWrite> writes;
    std::vector<TestHelper::IndexOp> index_ops;
    for (uint64_t j = i; j < i + 1024; ++j) {
      const std::string key = "key" + std::to_string(j);
      writes.push_back({kTable, key, TestHelper::Row("v")});
      index_ops.push_back({kTable, kIndex, "s" + std::to_string(j), key});
    }
    std::string commit_reason;
    ASSERT_TRUE(
        TestHelper::CommitRows(db, {}, writes, index_ops, {}, commit_reason))
        << commit_reason;
  }

  points_.arm("HELIOS_DEBUG_SYNC_CHECKPOINT_BEFORE_ROW_COPY",
              "arrive_and_wait:" + std::to_string(scan_arrived.write_fd()) +
                  ":" + std::to_string(scan_release.read_fd()));
  points_.arm("HELIOS_DEBUG_SYNC_WAL_PREPARE_AFTER_DIRECTORY_SYNC",
              "arrive_and_wait:" + std::to_string(prepare_arrived.write_fd()) +
                  ":" + std::to_string(prepare_release.read_fd()));

  std::atomic<bool> stop_traffic{false};
  std::future<bool> traffic;
  // Declared after `traffic` so an early return lets the capture and the
  // traffic finish before that future is joined.
  struct Unblock {
    std::atomic<bool> &stop_traffic;
    std::atomic<uint64_t> &release_through;
    ~Unblock() {
      stop_traffic = true;
      release_through = UINT64_MAX;
    }
  } unblock{stop_traffic, release_through};

  // Grow the log until the worker's own capture starts. One segment holds
  // eight commits, so the few that may land after the start do not empty the
  // pool.
  for (int i = 0; row_copies.load() == 0; ++i) {
    ASSERT_LT(i, 64) << "no capture started";
    ASSERT_TRUE(CommitTraffic(db, kTraffic, value));
    WaitUntil([&] { return row_copies.load() != 0; },
               std::chrono::milliseconds(250));
  }
  // The capture parks on the last primary row of the indexed table, with the
  // pool topped up by its primary walk.
  ASSERT_TRUE(
      WaitUntil([&] { return row_copies.load() == kRows; }, kTestTimeout));

  // The logger uses the ready segments, misses and prepares one itself, which
  // leaves the pool empty. Commits keep completing.
  const uint64_t prepared_at_park = preparations.load();
  traffic = std::async(std::launch::async, [&] {
    while (!stop_traffic.load()) {
      if (!CommitTraffic(db, kTraffic, value)) return false;
    }
    return true;
  });
  ASSERT_TRUE(WaitUntil([&] { return preparations.load() > prepared_at_park; },
                        kTestTimeout));
  stop_traffic = true;
  ASSERT_EQ(traffic.wait_for(kTestTimeout), std::future_status::ready);
  EXPECT_TRUE(traffic.get());

  // The capture walks the secondary index and parks again on the first row of
  // the traffic table; with the log idle, only that walk can have prepared.
  const uint64_t prepared_by_logger = preparations.load();
  release_through = kRows;
  ASSERT_TRUE(
      WaitUntil([&] { return row_copies.load() == kRows + 1; }, kTestTimeout));
  EXPECT_GT(preparations.load(), prepared_by_logger);
}

TEST_F(EpochScanCheckpointTest, KeysInsertedAboveTheWalkDoNotExtendIt) {
  constexpr int kRows = 64;
  Pipe scan_arrived;
  Pipe scan_release;
  auto config = MakeConfig();
  helios::storage::Database db(config);
  TestHelper::CreateTable(db, kTable);
  for (int i = 0; i < kRows; ++i) {
    ASSERT_TRUE(CommitWrite(db, "k" + std::to_string(100 + i), "one"));
  }

  // The inserts are capped, so an unbounded walk ends too.
  std::atomic<int> copies{0};
  auto releaser = std::async(std::launch::async, [&] {
    char arrived = 0;
    while (::read(scan_arrived.read_fd(), &arrived, 1) == 1) {
      const int copy = ++copies;
      if (copy <= 4 * kRows &&
          !CommitWrite(db, "z" + std::to_string(1000 + copy), "two")) {
        return false;
      }
      if (::write(scan_release.write_fd(), "r", 1) != 1) return false;
    }
    return true;
  });
  CloseWriteOnExit close_scan_arrived{scan_arrived};
  points_.arm("HELIOS_DEBUG_SYNC_CHECKPOINT_BEFORE_ROW_COPY",
              "arrive_and_wait:" + std::to_string(scan_arrived.write_fd()) +
                  ":" + std::to_string(scan_release.read_fd()));

  auto scan =
      std::async(std::launch::async, [&db] { return db.WriteCheckpoint(); });
  ReleaseOnExit release_scan_on_exit{scan_release.write_fd()};
  ASSERT_EQ(scan.wait_for(kTestTimeout), std::future_status::ready);
  EXPECT_TRUE(scan.get());
  EXPECT_EQ(copies.load(), kRows);
  scan_arrived.close_write();
  ASSERT_EQ(releaser.wait_for(kTestTimeout), std::future_status::ready);
  EXPECT_TRUE(releaser.get());
}

TEST_F(EpochScanCheckpointTest, ALeftoverWorkingFileIsNotRead) {
  {
    auto config = MakeConfig();
    helios::storage::Database db(config);
    TestHelper::CreateTable(db, kTable);
    ASSERT_TRUE(CommitWrite(db, "alice", "one"));
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  // What a crash between the write and the rename leaves behind.
  {
    std::ofstream file(working_path(), std::ios::binary);
    ASSERT_TRUE(file.is_open());
    file << "half of a checkpoint";
  }

  EXPECT_EQ(RowInCheckpoint(CheckpointRecords(), "alice"), "one");
}

}  // namespace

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
#include <cstdlib>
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

  TestHelper::TempDir dir_;
  helios::storage::Config config_ = dir_.config();
  ArmedSyncPoints points_;

  void SetUp() override { config_.epoch_duration_ms = 10; }

  static void write_chunks(helios::storage::Database &db,
                           const std::string &table, const std::string &value,
                           size_t rows, bool indexed) {
    ASSERT_TRUE(TestHelper::CreateTable(db, table, value.size()));
    if (indexed) {
      ASSERT_TRUE(db.CreateSecondaryIndex(
          table, kIndex, helios::storage::IndexConstraint::kNone));
    }
    for (size_t i = 0; i < rows; i += 16) {
      std::vector<TestHelper::RowWrite> writes;
      std::vector<TestHelper::IndexOp> ops;
      for (size_t j = i; j < std::min(i + 16, rows); ++j) {
        const std::string key = "key" + std::to_string(j);
        writes.push_back({table, key, value});
        if (indexed) {
          ops.push_back({table, kIndex, "s" + std::to_string(j), key});
        }
      }
      ASSERT_TRUE(TestHelper::CommitWrites(db, writes, ops));
    }
  }

  // Later copies and retries must pass without another release byte.
  static void release_later_copies(const Pipe &arrived) {
    const bool reached = wait_readable(arrived.read_fd(), kTestTimeout);
    ASSERT_EQ(::unsetenv("HELIOS_DEBUG_SYNC_CHECKPOINT_BEFORE_ROW_COPY"), 0);
    ASSERT_TRUE(reached);
    char announcement = 0;
    ASSERT_EQ(::read(arrived.read_fd(), &announcement, 1), 1);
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

  // Every secondary-index hit, as `secondary_key/primary_key=value`.
  static std::vector<std::string> ReadIndex(helios::storage::Database &db,
                                            const char *index = kIndex) {
    auto result = db.ScanIndex(kTable, index, "", "\xff", 0, false);
    db.ReleaseThreadEpoch();
    EXPECT_TRUE(result.ok);
    std::vector<std::string> hits;
    for (const auto &row : result.rows) {
      hits.emplace_back(row.secondary_key + "/" + row.primary_key + "=" +
                        TestHelper::RowPayload(row.value));
    }
    std::sort(hits.begin(), hits.end());
    return hits;
  }

  // Chunk views expire when the callback returns.
  struct Entry {
    uint32_t index_id;
    std::string key;
    std::string value;
  };
  using Chunks = std::vector<std::vector<Entry>>;

  Chunks CheckpointRecords() const {
    Chunks chunks;
    const auto checkpoint = EpochScanCheckpoint::Load(config_.work_dir);
    EXPECT_EQ(checkpoint.status, EpochScanCheckpoint::LoadResult::Status::kOk);
    std::string detail;
    std::vector<EpochScanCheckpoint::Run> runs;
    EXPECT_TRUE(
        EpochScanCheckpoint::plan_chunks(config_.work_dir, runs, &detail))
        << detail;
    for (const auto &run : runs) {
      EXPECT_TRUE(EpochScanCheckpoint::apply_run(
          config_.work_dir, run,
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
        if (entry.index_id == 0 && entry.key == key) {
          return TestHelper::RowPayload(entry.value);
        }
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
        if (entry.index_id != 0 && entry.key == key) {
          primary_keys.push_back(entry.value);
        }
      }
    }
    return primary_keys;
  }

  std::string checkpoint_path() const {
    return (std::filesystem::path(config_.work_dir) /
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
    return (std::filesystem::path(config_.work_dir) /
            EpochScanCheckpoint::WorkingFileName())
        .string();
  }
};

TEST_F(EpochScanCheckpointTest, ACheckpointHoldsWhatTheScanFound) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, kIndex, helios::storage::IndexConstraint::kNone));
    ASSERT_TRUE(CommitIndexedWrite(db, "alice", "one", "s"));
    ASSERT_TRUE(CommitIndexedWrite(db, "bob", "two", "s"));
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  auto checkpoint = EpochScanCheckpoint::Load(config_.work_dir);
  ASSERT_EQ(checkpoint.status, EpochScanCheckpoint::LoadResult::Status::kOk);
  const auto records = CheckpointRecords();
  EXPECT_EQ(RowInCheckpoint(records, "alice"), "one");
  EXPECT_EQ(RowInCheckpoint(records, "bob"), "two");
  auto primary_keys = IndexEntryInCheckpoint(records, "s");
  std::sort(primary_keys.begin(), primary_keys.end());
  EXPECT_EQ(primary_keys, (std::vector<std::string>{"alice", "bob"}));
  EXPECT_NE(checkpoint.start_epoch, 0u);
  EXPECT_GE(checkpoint.end_epoch, checkpoint.start_epoch);
  EXPECT_FALSE(std::filesystem::exists(working_path()));
}

TEST_F(EpochScanCheckpointTest, ADeletedRowLeavesNoEntry) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "alice", "one"));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "bob", "two"));
    ASSERT_TRUE(TestHelper::Delete(db, kTable, "alice"));
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  const auto records = CheckpointRecords();
  EXPECT_EQ(RowInCheckpoint(records, "alice"), std::nullopt);
  EXPECT_EQ(RowInCheckpoint(records, "bob"), "two");
}

TEST_F(EpochScanCheckpointTest, AnAbsentCheckpointIsNotAFailure) {
  auto checkpoint = EpochScanCheckpoint::Load(config_.work_dir + "/nowhere");
  EXPECT_EQ(checkpoint.status,
            EpochScanCheckpoint::LoadResult::Status::kAbsent);
}

TEST_F(EpochScanCheckpointTest, ADamagedCheckpointIsRefused) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "alice", "one"));
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  // Damage only the first chunk, leaving the header intact.
  FlipByte(EpochScanCheckpoint::kHeaderSize + 8);
  EXPECT_EQ(EpochScanCheckpoint::Load(config_.work_dir).status,
            EpochScanCheckpoint::LoadResult::Status::kOk);
  std::string detail;
  std::vector<EpochScanCheckpoint::Run> runs;
  ASSERT_TRUE(
      EpochScanCheckpoint::plan_chunks(config_.work_dir, runs, &detail));
  ASSERT_EQ(runs.size(), 1u);
  EXPECT_FALSE(EpochScanCheckpoint::apply_run(
      config_.work_dir, runs[0], [](const CheckpointChunk &) {}, &detail));
  EXPECT_NE(detail.find("checksum"), std::string::npos) << detail;

  // One byte of the header, which its own checksum covers.
  FlipByte(6);
  EXPECT_EQ(EpochScanCheckpoint::Load(config_.work_dir).status,
            EpochScanCheckpoint::LoadResult::Status::kUnusable);
}

TEST_F(EpochScanCheckpointTest, ACheckpointOverSeveralChunksHoldsEveryRow) {
  const std::string value(32 * 1024, 'v');
  const size_t rows = EpochScanCheckpoint::kChunkBytes / value.size() + 8;
  {
    helios::storage::Database db(config_);
    write_chunks(db, kTable, value, rows, false);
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
    helios::storage::Database db(config_);
    for (const auto &table : tables) write_chunks(db, table, value, rows, true);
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
  helios::storage::wal::Logger logger(config_);
  ASSERT_EQ(logger.Recover(recovery).status,
            helios::storage::wal::Logger::RecoveryStatus::kOk);
  EXPECT_EQ(appliers.size(), 2 * tables.size());
  EXPECT_GT(chunks, appliers.size());
  for (const auto &[scope, threads] : appliers) {
    EXPECT_EQ(threads.size(), 1u) << scope;
  }
}

TEST_F(EpochScanCheckpointTest, ATruncatedCheckpointIsRefused) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "alice", "one"));
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  // The last chunk loses its end while the header still promises all of it.
  std::filesystem::copy_file(checkpoint_path(), working_path());
  std::filesystem::resize_file(working_path(),
                               std::filesystem::file_size(working_path()) - 3);
  std::filesystem::rename(working_path(), checkpoint_path());

  EXPECT_EQ(EpochScanCheckpoint::Load(config_.work_dir).status,
            EpochScanCheckpoint::LoadResult::Status::kUnusable);
}

TEST_F(EpochScanCheckpointTest, TheLogTailWinsOverTheCheckpoint) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "alice", "one"));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "bob", "one"));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "carol", "one"));
    ASSERT_TRUE(db.WriteCheckpoint());
    ASSERT_TRUE(TestHelper::Write(db, kTable, "alice", "two"));
    ASSERT_TRUE(TestHelper::Delete(db, kTable, "carol"));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "dave", "two"));
  }

  helios::storage::Database db(config_);
  EXPECT_EQ(TestHelper::Read(db, kTable, "alice"), "two");
  // Only the checkpoint supplies the unchanged row.
  EXPECT_EQ(TestHelper::Read(db, kTable, "bob"), "one");
  EXPECT_FALSE(TestHelper::Read(db, kTable, "carol"));
  EXPECT_EQ(TestHelper::Read(db, kTable, "dave"), "two");
}

TEST_F(EpochScanCheckpointTest,
       RecoveryWithTheCheckpointMatchesRecoveryWithout) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(db.CreateSecondaryIndex(
        kTable, kIndex, helios::storage::IndexConstraint::kNone));
    ASSERT_TRUE(CommitIndexedWrite(db, "alice", "one", "s"));
    ASSERT_TRUE(CommitIndexedWrite(db, "bob", "one", "t"));
    ASSERT_TRUE(db.WriteCheckpoint());
    ASSERT_TRUE(TestHelper::Write(db, kTable, "alice", "two"));
    ASSERT_TRUE(TestHelper::Delete(db, kTable, "bob"));
    ASSERT_TRUE(CommitIndexedWrite(db, "carol", "two", "s"));
  }

  const auto checkpoint = EpochScanCheckpoint::Load(config_.work_dir);
  ASSERT_EQ(checkpoint.status, EpochScanCheckpoint::LoadResult::Status::kOk);

  helios::storage::EpochNumber last_epoch = 0;
  {
    Wal wal(config_.work_dir, helios::storage::wal::WalIo::Posix(),
            config_.wal_segment_bytes);
    auto full = wal.Scan(0);
    ASSERT_EQ(full.status, WalScanResult::Status::kOk);
    EXPECT_EQ(full.frames_skipped, 0u);
    last_epoch = full.last_epoch;
  }
  {
    Wal wal(config_.work_dir, helios::storage::wal::WalIo::Posix(),
            config_.wal_segment_bytes);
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
    EXPECT_EQ(filtered.last_epoch, last_epoch);
  }

  for (bool with_checkpoint : {true, false}) {
    SCOPED_TRACE(with_checkpoint);
    if (!with_checkpoint) {
      ASSERT_TRUE(std::filesystem::remove(checkpoint_path()));
    }
    helios::storage::Database db(config_);
    using Rows = std::vector<std::pair<std::string, std::string>>;
    EXPECT_EQ(TestHelper::Scan(db, kTable, "", TestHelper::kMaxKey),
              (Rows{{"alice", "two"}, {"carol", "two"}}));
    EXPECT_EQ(ReadIndex(db),
              (std::vector<std::string>{"s/alice=two", "s/carol=two"}));
  }
}

TEST_F(EpochScanCheckpointTest, ANonUniqueRecordTheTailRemovesStaysRemoved) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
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
    helios::storage::Database db(config_);
    EXPECT_EQ(ReadIndex(db), expected);
  }
  // The log alone recovers the same non-unique index records.
  std::error_code ec;
  ASSERT_TRUE(std::filesystem::remove(checkpoint_path(), ec)) << ec.message();
  {
    helios::storage::Database db(config_);
    EXPECT_EQ(ReadIndex(db), expected);
  }
}

// A non-unique index record's key is its two keys run together, and recovery
// restores where the primary key starts, from the checkpoint and from the log
// alike. Keys of differing lengths make a wrong split yield different keys.
TEST_F(EpochScanCheckpointTest,
       ARestoredNonUniqueRecordKeepsItsPrimaryKeyLength) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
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
    helios::storage::Database db(config_);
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
    helios::storage::Database db(config_);
    EXPECT_EQ(ReadIndex(db), expected);
  }
}

TEST_F(EpochScanCheckpointTest, AQuietTailAfterTheCheckpointIsAccepted) {
  {
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "alice", "one"));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "bob", "one"));
    ASSERT_TRUE(db.WriteCheckpoint());
  }

  const auto checkpoint = EpochScanCheckpoint::Load(config_.work_dir);
  ASSERT_EQ(checkpoint.status, EpochScanCheckpoint::LoadResult::Status::kOk);
  {
    Wal wal(config_.work_dir, helios::storage::wal::WalIo::Posix(),
            config_.wal_segment_bytes);
    auto scan = wal.Scan(0);
    ASSERT_EQ(scan.status, WalScanResult::Status::kOk);
    // Closed epochs with no writes need no frames of their own.
    ASSERT_LT(scan.last_epoch, checkpoint.end_epoch);
  }

  {
    helios::storage::wal::Logger logger(config_);
    const auto recovery = logger.Recover();
    ASSERT_EQ(recovery.status,
              helios::storage::wal::Logger::RecoveryStatus::kOk);
    EXPECT_EQ(recovery.durable_epoch, checkpoint.end_epoch);
  }
  {
    helios::storage::Database db(config_);
    EXPECT_EQ(TestHelper::Read(db, kTable, "alice"), "one");
    EXPECT_EQ(TestHelper::Read(db, kTable, "bob"), "one");
    ASSERT_TRUE(TestHelper::Write(db, kTable, "alice", "two"));
  }

  // The second restart must replay the new write above the checkpoint.
  helios::storage::Database db(config_);
  EXPECT_EQ(TestHelper::Read(db, kTable, "alice"), "two");
  EXPECT_EQ(TestHelper::Read(db, kTable, "bob"), "one");
}

TEST_F(EpochScanCheckpointTest, ARowChangedDuringItsCopyIsRetried) {
  Pipe scan_arrived;
  Pipe scan_release;
  Pipe write_arrived;
  Pipe write_release;

  helios::storage::Database db(config_);
  ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
  ASSERT_TRUE(TestHelper::Write(db, kTable, "alice", std::string(64, 'a')));
  ASSERT_TRUE(TestHelper::Write(db, kTable, "bob", std::string(64, 'a')));

  points_.arm("HELIOS_DEBUG_SYNC_CHECKPOINT_BEFORE_ROW_COPY",
              arrive_and_wait(scan_arrived, scan_release));
  points_.arm("HELIOS_DEBUG_SYNC_SILO_COMMIT_BETWEEN_ROW_INSTALLS",
              arrive_and_wait(write_arrived, write_release));

  uint64_t version_retries = 0;
  auto scan = std::async(std::launch::async, [&db, &version_retries] {
    return db.WriteCheckpoint(&version_retries);
  });
  ReleaseOnExit release_scan_on_exit{scan_release.write_fd()};
  // Pause between the version read and the copy.
  ASSERT_NO_FATAL_FAILURE(release_later_copies(scan_arrived));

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
  char announcement = 0;
  ASSERT_TRUE(wait_readable(write_arrived.read_fd(), kTestTimeout));
  ASSERT_EQ(::read(write_arrived.read_fd(), &announcement, 1), 1);
  // The change between version reads must invalidate the copy.
  ASSERT_EQ(::write(scan_release.write_fd(), "r", 1), 1);

  ASSERT_EQ(::write(write_release.write_fd(), "r", 1), 1);
  ASSERT_EQ(writer.wait_for(kTestTimeout), std::future_status::ready);
  EXPECT_TRUE(writer.get());

  ASSERT_EQ(scan.wait_for(kTestTimeout), std::future_status::ready);
  EXPECT_TRUE(scan.get());
  EXPECT_GT(version_retries, 0u);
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
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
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
                arrive_and_wait(scan_arrived, scan_release));
    auto scan =
        std::async(std::launch::async, [&db] { return db.WriteCheckpoint(); });
    ReleaseOnExit release_scan_on_exit{scan_release.write_fd()};
    ASSERT_NO_FATAL_FAILURE(release_later_copies(scan_arrived));

    ASSERT_TRUE(TestHelper::Write(db, kTable, "alice", "two"));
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

    ASSERT_EQ(::write(scan_release.write_fd(), "r", 1), 1);
    ASSERT_EQ(scan.wait_for(kTestTimeout), std::future_status::ready);
    ASSERT_TRUE(scan.get());
  }

  const auto records = CheckpointRecords();
  EXPECT_FALSE(RowInCheckpoint(records, "alice").has_value());
  EXPECT_EQ(RowInCheckpoint(records, "bob"), "one");
  EXPECT_FALSE(RowInCheckpoint(records, "carol").has_value());
  EXPECT_FALSE(RowInCheckpoint(records, "dave").has_value());
  auto primary_keys = IndexEntryInCheckpoint(records, "s");
  std::sort(primary_keys.begin(), primary_keys.end());
  EXPECT_EQ(primary_keys, (std::vector<std::string>{"alice", "bob"}));

  const std::vector<std::string> index{"s/alice=two", "s/bob=one",
                                       "s/dave=two"};
  const std::vector<std::string> unique{"alice/alice=two", "bob/bob=one"};
  for (bool with_checkpoint : {true, false}) {
    if (!with_checkpoint) {
      std::error_code ec;
      ASSERT_TRUE(std::filesystem::remove(checkpoint_path(), ec))
          << ec.message();
    }
    helios::storage::Database db(config_);
    using Rows = std::vector<std::pair<std::string, std::string>>;
    EXPECT_EQ(TestHelper::Scan(db, kTable, "", TestHelper::kMaxKey),
              (Rows{{"alice", "two"}, {"bob", "one"}, {"dave", "two"}}))
        << with_checkpoint;
    EXPECT_EQ(ReadIndex(db), index) << with_checkpoint;
    EXPECT_EQ(ReadIndex(db, kUnique), unique) << with_checkpoint;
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

  config_.wal_segment_bytes = 4ull << 20;
  config_.wal_budget_bytes = 2 * config_.wal_segment_bytes;
  helios::storage::Database db(config_);
  // Tables are walked newest first: the indexed table, then the traffic.
  ASSERT_TRUE(TestHelper::CreateTable(db, kTraffic, value.size()));
  ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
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
              arrive_and_wait(scan_arrived, scan_release));
  points_.arm("HELIOS_DEBUG_SYNC_WAL_PREPARE_AFTER_DIRECTORY_SYNC",
              arrive_and_wait(prepare_arrived, prepare_release));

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
  helios::storage::Database db(config_);
  ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
  std::vector<TestHelper::RowWrite> rows;
  for (int i = 0; i < kRows; ++i) {
    rows.push_back({kTable, "k" + std::to_string(100 + i), "one"});
  }
  ASSERT_TRUE(TestHelper::CommitWrites(db, rows));

  // The inserts are capped, so an unbounded walk ends too.
  std::atomic<int> copies{0};
  auto releaser = std::async(std::launch::async, [&] {
    char arrived = 0;
    while (::read(scan_arrived.read_fd(), &arrived, 1) == 1) {
      const int copy = ++copies;
      if (copy <= 4 * kRows &&
          !TestHelper::Write(db, kTable, "z" + std::to_string(1000 + copy),
                             "two")) {
        return false;
      }
      if (::write(scan_release.write_fd(), "r", 1) != 1) return false;
    }
    return true;
  });
  CloseWriteOnExit close_scan_arrived{scan_arrived};
  points_.arm("HELIOS_DEBUG_SYNC_CHECKPOINT_BEFORE_ROW_COPY",
              arrive_and_wait(scan_arrived, scan_release));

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
    helios::storage::Database db(config_);
    ASSERT_TRUE(TestHelper::CreateTable(db, kTable));
    ASSERT_TRUE(TestHelper::Write(db, kTable, "alice", "one"));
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

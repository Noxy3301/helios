/**
 * @file server/storage/tests/wal_frame_test.cc
 * The log file itself: frame layout, group writes, and what the startup
 * scan makes of a corrupted or truncated tail.
 */

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <msgpack.hpp>
#include <string>
#include <vector>

#include "temp_dir.h"
#include "wal/crc32c.h"
#include "wal/wal.h"
#include "wal_helper.h"

namespace {

// Offsets inside a record header (magic, type, segment, offset, payload length,
// epoch, checksum).
constexpr off_t kTypeOffset = 4;
constexpr off_t kLengthOffset = 22;
constexpr off_t kEpochOffset = 26;
constexpr uint16_t kFrameType = 1;

using helios::storage::EpochNumber;
using helios::storage::wal::Crc32c;
using helios::storage::wal::LogRecord;
using helios::storage::wal::LogRecords;
using helios::storage::wal::PackedLogRecord;
using helios::storage::wal::PackedLogRecords;
using helios::storage::wal::Wal;
using helios::storage::wal::WalIo;
using helios::storage::wal::WalPosition;
using helios::storage::wal::WalScanResult;

LogRecords MakeRecords(EpochNumber epoch, const std::string &key) {
  LogRecord record;
  record.epoch = epoch;
  LogRecord::Write write;
  write.key = key;
  write.buffer = "value-of-" + key;
  write.table_id = 1;
  record.writes.emplace_back(std::move(write));
  return LogRecords{std::move(record)};
}

PackedLogRecord pack_record(const LogRecord &record) {
  PackedLogRecord packed{record.epoch, {}};
  msgpack::pack(packed, record);
  return packed;
}

PackedLogRecords MakePacked(EpochNumber epoch, const std::string &key) {
  return PackedLogRecords{pack_record(MakeRecords(epoch, key).front())};
}

class WalFrameTest : public ::testing::Test {
 protected:
  std::string WalPath() const {
    return work_dir_ + "/" + Wal::SegmentFileName(1);
  }

  off_t FileSize() const {
    struct stat file_stat {};
    EXPECT_EQ(::stat(WalPath().c_str(), &file_stat), 0);
    return file_stat.st_size;
  }

  /**
   * @brief Returns where the log ends, which is not where the file ends.
   *
   * @details This reopens the log, as a restart does.
   */
  uint64_t EndOfLog() {
    Wal wal(work_dir_, WalIo::Posix(), kSegment);
    EXPECT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
    return wal.write_offset();
  }

  // Flips a bit at an absolute offset, standing in for a torn or damaged
  // write.
  void FlipByteAt(off_t offset) {
    const int fd = ::open(WalPath().c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    uint8_t byte = 0;
    const bool read_ok = ::pread(fd, &byte, 1, offset) == 1;
    byte = static_cast<uint8_t>(byte ^ 0xffu);
    const bool write_ok = read_ok && ::pwrite(fd, &byte, 1, offset) == 1;
    ::close(fd);
    ASSERT_TRUE(read_ok);
    ASSERT_TRUE(write_ok);
  }

  void AssertRangeIsZero(off_t from, off_t to) {
    std::ifstream file(WalPath(), std::ios::binary);
    file.seekg(from);
    std::vector<char> bytes(to - from);
    ASSERT_TRUE(file.read(bytes.data(), bytes.size()));
    const auto nonzero = std::find_if(bytes.begin(), bytes.end(),
                                      [](char byte) { return byte != 0; });
    EXPECT_EQ(nonzero, bytes.end())
        << "offset " << from + (nonzero - bytes.begin());
  }

  /** Offset one past the record at `offset`, taken from its own length. */
  off_t RecordEnd(off_t offset) {
    uint8_t header[Wal::kHeaderSize];
    const int fd = ::open(WalPath().c_str(), O_RDONLY);
    EXPECT_GE(fd, 0);
    EXPECT_EQ(::pread(fd, header, sizeof(header), offset),
              static_cast<ssize_t>(sizeof(header)));
    EXPECT_EQ(::close(fd), 0);
    const uint32_t length =
        static_cast<uint32_t>(header[kLengthOffset]) |
        (static_cast<uint32_t>(header[kLengthOffset + 1]) << 8) |
        (static_cast<uint32_t>(header[kLengthOffset + 2]) << 16) |
        (static_cast<uint32_t>(header[kLengthOffset + 3]) << 24);
    return offset + static_cast<off_t>(Wal::kHeaderSize) + length;
  }

  void AppendEpochs(const std::vector<EpochNumber> &epochs) {
    Wal wal(work_dir_, WalIo::Posix(), kSegment);
    ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
    std::map<EpochNumber, PackedLogRecords> buckets;
    for (const auto epoch : epochs) {
      buckets[epoch] = MakePacked(epoch, "k" + std::to_string(epoch));
    }
    const auto result = wal.AppendGroup(buckets, epochs.back());
    ASSERT_TRUE(result.ok) << "errno " << result.error_number;
  }

  // Writes raw bytes at an absolute offset, standing in for the on-disk
  // state a torn or corrupted group write leaves behind.
  void WriteRawBytesAt(off_t offset, const std::vector<uint8_t> &bytes) {
    const int fd = ::open(WalPath().c_str(), O_WRONLY);
    ASSERT_GE(fd, 0);
    const bool write_ok = ::pwrite(fd, bytes.data(), bytes.size(), offset) ==
                          static_cast<ssize_t>(bytes.size());
    ::close(fd);
    ASSERT_TRUE(write_ok);
  }

  static void PutLe16(std::vector<uint8_t> &out, uint16_t value) {
    out.push_back(static_cast<uint8_t>(value & 0xffu));
    out.push_back(static_cast<uint8_t>((value >> 8) & 0xffu));
  }

  static void PutLe32(std::vector<uint8_t> &out, uint32_t value) {
    out.push_back(static_cast<uint8_t>(value & 0xffu));
    out.push_back(static_cast<uint8_t>((value >> 8) & 0xffu));
    out.push_back(static_cast<uint8_t>((value >> 16) & 0xffu));
    out.push_back(static_cast<uint8_t>((value >> 24) & 0xffu));
  }

  static void PutLe64(std::vector<uint8_t> &out, uint64_t value) {
    PutLe32(out, static_cast<uint32_t>(value));
    PutLe32(out, static_cast<uint32_t>(value >> 32));
  }

  // A frame header naming segment 1 and `offset`, without its checksum.
  std::vector<uint8_t> MakeFrameHeader(uint64_t offset, EpochNumber epoch,
                                       uint32_t payload_len) {
    std::vector<uint8_t> header;
    PutLe32(header, Wal::kMagic);
    PutLe16(header, kFrameType);
    PutLe64(header, 1);
    PutLe64(header, offset);
    PutLe32(header, payload_len);
    PutLe32(header, epoch);
    return header;
  }

  // A torn frame still claims its full payload length.
  std::vector<uint8_t> MakeHeaderClaimingPayload(uint64_t offset,
                                                 EpochNumber epoch,
                                                 uint32_t payload_len) {
    std::vector<uint8_t> header = MakeFrameHeader(offset, epoch, payload_len);
    PutLe32(header, 0);  // A placeholder; the real payload was never written.
    return header;
  }

  // A complete frame with a correct checksum over an arbitrary payload.
  std::vector<uint8_t> MakeFrame(uint64_t offset, EpochNumber epoch,
                                 const std::vector<uint8_t> &payload,
                                 uint8_t type = kFrameType) {
    std::vector<uint8_t> frame =
        MakeFrameHeader(offset, epoch, static_cast<uint32_t>(payload.size()));
    frame[kTypeOffset] = type;
    Crc32c crc;
    crc.Update(frame.data(), frame.size());
    crc.Update(payload.data(), payload.size());
    PutLe32(frame, crc.Finish());
    frame.insert(frame.end(), payload.begin(), payload.end());
    return frame;
  }

  static std::vector<uint8_t> PackRecords(const LogRecords &records) {
    msgpack::sbuffer buffer;
    msgpack::pack(buffer, records);
    const auto *data = reinterpret_cast<const uint8_t *>(buffer.data());
    return std::vector<uint8_t>(data, data + buffer.size());
  }

  static constexpr uint64_t kSegment = 1ull << 20;
  // Where the first frame of a segment lands: after the header block.
  static constexpr uint64_t kFirstFrame = 4096;
  static constexpr size_t kBlock = 4096;

  TestHelper::TempDir dir_;
  const std::string work_dir_ = dir_.path() + "/logs";
};

TEST_F(WalFrameTest, ScanOfAFreshLogHasNoLastEpoch) {
  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  const auto result = TestHelper::scan_records(wal);
  EXPECT_EQ(result.status, WalScanResult::Status::kOk);
  EXPECT_EQ(result.last_epoch, 0u);
  EXPECT_TRUE(result.records.empty());
  EXPECT_FALSE(result.tail_zeroed);
}

TEST_F(WalFrameTest, ScanReturnsTheLastCompleteEpoch) {
  // Empty epochs leave gaps in the log.
  AppendEpochs({1, 3});
  AppendEpochs({5});

  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  const auto result = TestHelper::scan_records(wal);
  ASSERT_EQ(result.status, WalScanResult::Status::kOk);
  EXPECT_EQ(result.last_epoch, 5u);
  ASSERT_EQ(result.records.size(), 3u);
  EXPECT_EQ(result.records[0].epoch, 1u);
  EXPECT_EQ(result.records[1].epoch, 3u);
  EXPECT_EQ(result.records[2].epoch, 5u);
  EXPECT_EQ(result.records[0].writes.at(0).key, "k1");
  EXPECT_EQ(result.records[2].writes.at(0).key, "k5");
}

TEST_F(WalFrameTest, GroupSkipsBucketsAboveTheTarget) {
  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
  std::map<EpochNumber, PackedLogRecords> buckets;
  buckets[1] = MakePacked(1, "k1");
  buckets[2] = MakePacked(2, "k2");
  buckets[3] = MakePacked(3, "k3");
  ASSERT_TRUE(wal.AppendGroup(buckets, 2).ok);

  const auto result = TestHelper::scan_records(wal);
  ASSERT_EQ(result.status, WalScanResult::Status::kOk);
  EXPECT_EQ(result.last_epoch, 2u);
  EXPECT_EQ(result.records.size(), 2u);
}

TEST_F(WalFrameTest, TheFirstInvalidFrameEndsThePrefixAndAppendResumesThere) {
  AppendEpochs({1, 2, 3});
  const off_t damaged = RecordEnd(kFirstFrame);
  const off_t file_size = FileSize();

  // A complete third frame does not license reading past the broken second.
  FlipByteAt(damaged + static_cast<off_t>(Wal::kHeaderSize) + 1);
  uint64_t resumed = 0;
  {
    Wal wal(work_dir_, WalIo::Posix(), kSegment);
    const auto result = TestHelper::scan_records(wal);
    ASSERT_EQ(result.status, WalScanResult::Status::kOk) << result.detail;
    EXPECT_TRUE(result.tail_zeroed);
    EXPECT_EQ(result.last_epoch, 1u);
    ASSERT_EQ(result.records.size(), 1u);
    EXPECT_EQ(result.records[0].writes.at(0).key, "k1");
    // The prefix ended mid-block, and the next group starts on a block of its
    // own.
    resumed = wal.write_offset();
    EXPECT_GT(resumed, static_cast<uint64_t>(damaged));
    EXPECT_EQ(resumed % kFirstFrame, 0u);
  }
  AssertRangeIsZero(resumed, file_size);
  EXPECT_EQ(FileSize(), file_size);

  // Repair restores the offset used by the next process, even when its new
  // group is shorter than the discarded suffix.
  {
    Wal wal(work_dir_, WalIo::Posix(), kSegment);
    const auto result = wal.Scan();
    ASSERT_EQ(result.status, WalScanResult::Status::kOk);
    EXPECT_FALSE(result.tail_zeroed);
    ASSERT_EQ(wal.write_offset(), resumed);
    std::map<EpochNumber, PackedLogRecords> buckets;
    buckets[4] = MakePacked(4, "k4");
    ASSERT_TRUE(wal.AppendGroup(buckets, 4).ok);
    EXPECT_EQ(FileSize(), file_size);
  }
  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  const auto result = TestHelper::scan_records(wal);
  ASSERT_EQ(result.status, WalScanResult::Status::kOk) << result.detail;
  EXPECT_FALSE(result.tail_zeroed);
  EXPECT_EQ(result.last_epoch, 4u);
  ASSERT_EQ(result.records.size(), 2u);
  EXPECT_EQ(result.records[0].writes.at(0).key, "k1");
  EXPECT_EQ(result.records[1].writes.at(0).key, "k4");
}

TEST_F(WalFrameTest, RepairStopsAtTheFirstInvalidRecord) {
  AppendEpochs({3});
  const auto end = EndOfLog();
  const auto size = FileSize();
  const auto payload = PackRecords(MakeRecords(4, "k4"));
  auto trailing = payload;
  trailing.push_back(0);

  auto truncated = MakeHeaderClaimingPayload(end, 4, 50);
  truncated.insert(truncated.end(), 10, 0xab);
  auto embedded = MakeHeaderClaimingPayload(end, 5, kBlock);
  const auto frame = MakeFrame(end + embedded.size(), 4, payload);
  embedded.insert(embedded.end(), frame.begin(), frame.end());
  std::vector<uint8_t> gap(128);
  const auto later = MakeFrame(end + gap.size(), 4, payload);
  gap.insert(gap.end(), later.begin(), later.end());

  struct Tail {
    const char *name;
    std::vector<uint8_t> bytes;
  };
  const Tail tails[] = {
      {"partial magic", {0x4c, 0x41, 0x57}},
      {"unknown type with valid checksum", MakeFrame(end, 4, payload, 7)},
      {"partial payload", truncated},
      {"past segment", MakeHeaderClaimingPayload(end, 4, kSegment)},
      {"frame inside torn payload", embedded},
      {"zero header before a frame", gap},
      {"invalid MessagePack", MakeFrame(end, 4, {0xc1})},
      {"trailing bytes", MakeFrame(end, 4, trailing)},
      {"empty list", MakeFrame(end, 4, PackRecords({}))},
      {"record older than its frame", MakeFrame(end, 5, payload)},
      {"record newer than its frame",
       MakeFrame(end, 4, PackRecords(MakeRecords(5, "k")))},
      {"zero epoch", MakeFrame(end, 0, PackRecords(MakeRecords(0, "k")))},
      {"older epoch", MakeFrame(end, 2, PackRecords(MakeRecords(2, "k")))},
      {"same epoch", MakeFrame(end, 3, PackRecords(MakeRecords(3, "k")))},
  };

  for (const auto &tail : tails) {
    SCOPED_TRACE(tail.name);
    WriteRawBytesAt(end, tail.bytes);
    Wal wal(work_dir_, WalIo::Posix(), kSegment);
    const auto result = TestHelper::scan_records(wal);
    ASSERT_EQ(result.status, WalScanResult::Status::kOk) << result.detail;
    EXPECT_TRUE(result.tail_zeroed);
    EXPECT_EQ(result.last_epoch, 3u);
    ASSERT_EQ(result.records.size(), 1u);
    EXPECT_EQ(result.records.front().writes.at(0).key, "k3");
    ASSERT_EQ(wal.write_offset(), end);
    ASSERT_EQ(FileSize(), size);
    AssertRangeIsZero(end, size);
  }
  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  const auto repaired = wal.Scan();
  ASSERT_EQ(repaired.status, WalScanResult::Status::kOk);
  EXPECT_FALSE(repaired.tail_zeroed);
  EXPECT_EQ(wal.write_offset(), end);
}

TEST_F(WalFrameTest, AMappingFailureDoesNotRepairTheLog) {
  AppendEpochs({1, 2});
  const uint64_t log_end = EndOfLog();
  const off_t file_size = FileSize();
  auto io = WalIo::Posix();
  io.mmap = [](void *, size_t, int, int, int, off_t) -> void * {
    errno = EIO;
    return MAP_FAILED;
  };
  {
    Wal wal(work_dir_, io, kSegment);
    const auto result = wal.Scan();
    EXPECT_EQ(result.status, WalScanResult::Status::kIoError);
    EXPECT_EQ(result.error_number, EIO);
    EXPECT_FALSE(result.tail_zeroed);
    EXPECT_EQ(wal.write_offset(), 0u);
  }
  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  const auto result = TestHelper::scan_records(wal);
  ASSERT_EQ(result.status, WalScanResult::Status::kOk);
  EXPECT_FALSE(result.tail_zeroed);
  EXPECT_EQ(result.records.size(), 2u);
  EXPECT_EQ(result.last_epoch, 2u);
  EXPECT_EQ(wal.write_offset(), log_end);
  EXPECT_EQ(FileSize(), file_size);
}

TEST_F(WalFrameTest, ARepairWriteFailureDoesNotReturnARecoveredPrefix) {
  AppendEpochs({1, 2});
  const off_t damaged = RecordEnd(kFirstFrame);
  FlipByteAt(damaged + Wal::kHeaderSize + 1);
  auto io = WalIo::Posix();
  io.initialise_pwrite = [](int, const void *, size_t, off_t) -> ssize_t {
    errno = ENOSPC;
    return -1;
  };

  Wal wal(work_dir_, io, kSegment);
  const auto result = wal.Scan();
  EXPECT_EQ(result.status, WalScanResult::Status::kIoError);
  EXPECT_EQ(result.error_number, ENOSPC);
  EXPECT_FALSE(result.tail_zeroed);
  EXPECT_EQ(wal.write_offset(), 0u);
}

TEST_F(WalFrameTest, AnAppendAtOrBelowTheLastEpochIsRefused) {
  AppendEpochs({3});

  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
  for (const EpochNumber epoch : {2u, 3u}) {
    std::map<EpochNumber, PackedLogRecords> buckets;
    buckets[epoch] = MakePacked(epoch, "k");
    const auto result = wal.AppendGroup(buckets, epoch);
    EXPECT_FALSE(result.ok);
    EXPECT_EQ(result.error_number, EINVAL);
  }
}

TEST_F(WalFrameTest, AnAppendBeforeTheScanIsRefused) {
  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  std::map<EpochNumber, PackedLogRecords> buckets;
  buckets[1] = MakePacked(1, "k1");
  EXPECT_DEATH(wal.AppendGroup(buckets, 1), "");
}

TEST_F(WalFrameTest, ShortWritesAreRetriedUntilTheGroupIsComplete) {
  {
    WalIo io = WalIo::Posix();
    io.pwritev = [](int fd, const iovec *iov, int, off_t offset) -> ssize_t {
      return ::pwrite(fd, iov[0].iov_base, kBlock, offset);
    };

    Wal wal(work_dir_, io, kSegment);
    ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
    std::map<EpochNumber, PackedLogRecords> buckets;
    buckets[1] = MakePacked(1, std::string(2 * kBlock, 'k'));
    ASSERT_TRUE(wal.AppendGroup(buckets, 1).ok);
  }

  Wal reader(work_dir_, WalIo::Posix(), kSegment);
  const auto result = TestHelper::scan_records(reader);
  ASSERT_EQ(result.status, WalScanResult::Status::kOk) << result.detail;
  EXPECT_EQ(result.last_epoch, 1u);
  ASSERT_EQ(result.records.size(), 1u);
  EXPECT_EQ(result.records.front().writes.at(0).key,
            std::string(2 * kBlock, 'k'));
}

TEST_F(WalFrameTest, AGroupIsTheFramesOfItsBucketsByteForByte) {
  // Record lists under and over the msgpack fixarray and array16 limits.
  const std::map<EpochNumber, size_t> counts = {
      {1, 1}, {2, 16}, {3, 2000}, {4, 70000}};
  std::map<EpochNumber, PackedLogRecords> buckets;
  std::vector<uint8_t> expected;
  for (const auto &[epoch, count] : counts) {
    LogRecords records;
    for (size_t i = 0; i != count; ++i) {
      records.push_back(MakeRecords(epoch, "k" + std::to_string(i)).front());
      buckets[epoch].push_back(pack_record(records.back()));
    }
    const std::vector<uint8_t> frame =
        MakeFrame(kFirstFrame + expected.size(), epoch, PackRecords(records));
    expected.insert(expected.end(), frame.begin(), frame.end());
  }

  {
    Wal wal(work_dir_, WalIo::Posix(), 16 * kSegment);
    ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
    ASSERT_TRUE(wal.AppendGroup(buckets, 4).ok);
  }

  std::vector<uint8_t> written(expected.size());
  const int fd = ::open(WalPath().c_str(), O_RDONLY);
  ASSERT_GE(fd, 0);
  const ssize_t got = ::pread(fd, written.data(), written.size(), kFirstFrame);
  ::close(fd);
  ASSERT_EQ(got, static_cast<ssize_t>(written.size()));
  EXPECT_TRUE(written == expected);
}

TEST_F(WalFrameTest, WriteFailurePropagatesWithoutSyncing) {
  WalIo io = WalIo::Posix();
  bool synced = false;
  io.pwritev = [](int, const iovec *, int, off_t) -> ssize_t {
    errno = EIO;
    return -1;
  };
  io.fdatasync = [&synced](int) {
    synced = true;
    return 0;
  };

  Wal wal(work_dir_, io, kSegment);
  ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
  std::map<EpochNumber, PackedLogRecords> buckets;
  buckets[1] = MakePacked(1, "k1");
  const auto result = wal.AppendGroup(buckets, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_EQ(result.error_number, EIO);
  EXPECT_FALSE(synced);
}

TEST_F(WalFrameTest, AFailedAppendRefusesEveryLaterAppend) {
  WalIo io = WalIo::Posix();
  io.fdatasync = [](int) {
    errno = EIO;
    return -1;
  };

  Wal wal(work_dir_, io, kSegment);
  ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
  std::map<EpochNumber, PackedLogRecords> first;
  first[1] = MakePacked(1, "k1");
  const auto failed = wal.AppendGroup(first, 1);
  ASSERT_FALSE(failed.ok);
  EXPECT_EQ(failed.error_number, EIO);

  std::map<EpochNumber, PackedLogRecords> second;
  second[2] = MakePacked(2, "k2");
  EXPECT_DEATH(wal.AppendGroup(second, 2), "");
}

TEST_F(WalFrameTest, ABucketTheScanWouldRejectIsRefused) {
  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
  {
    std::map<EpochNumber, PackedLogRecords> buckets;
    buckets[1] = PackedLogRecords{};  // empty
    const auto result = wal.AppendGroup(buckets, 1);
    EXPECT_FALSE(result.ok);
    EXPECT_EQ(result.error_number, EINVAL);
  }
  {
    std::map<EpochNumber, PackedLogRecords> buckets;
    buckets[2] = MakePacked(7, "k7");  // record epoch disagrees
    const auto result = wal.AppendGroup(buckets, 2);
    EXPECT_FALSE(result.ok);
    EXPECT_EQ(result.error_number, EINVAL);
  }
  {
    std::map<EpochNumber, PackedLogRecords> buckets;
    buckets[3] = MakePacked(3, std::string(kSegment, 'x'));  // over a segment
    const auto result = wal.AppendGroup(buckets, 3);
    EXPECT_FALSE(result.ok);
    EXPECT_EQ(result.error_number, EOVERFLOW);
  }
  EXPECT_EQ(wal.write_offset(), kFirstFrame);
}

TEST_F(WalFrameTest, ScanAcceptsTheMaximumEpoch) {
  // Startup checks for epoch overflow after the WAL scan.
  AppendEpochs({UINT32_MAX});
  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  const auto result = wal.Scan();
  ASSERT_EQ(result.status, WalScanResult::Status::kOk);
  EXPECT_EQ(result.last_epoch, UINT32_MAX);
}

TEST_F(WalFrameTest, ASegmentIsWrittenOutAndGroupsEndOnABlockBoundary) {
  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
  ASSERT_EQ(FileSize(), static_cast<off_t>(kSegment));

  uint64_t previous_end = 0;
  for (EpochNumber epoch = 1; epoch <= 4; ++epoch) {
    std::map<EpochNumber, PackedLogRecords> buckets;
    buckets[epoch] = MakePacked(epoch, "k" + std::to_string(epoch));
    ASSERT_TRUE(wal.AppendGroup(buckets, epoch).ok);
    EXPECT_EQ(FileSize(), static_cast<off_t>(kSegment));
    EXPECT_GT(wal.write_offset(), previous_end);
    EXPECT_EQ(wal.write_offset() % kFirstFrame, 0u);
    previous_end = wal.write_offset();
  }
}

TEST_F(WalFrameTest, ASecondHolderIsRefused) {
  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
  EXPECT_THROW(Wal(work_dir_, WalIo::Posix(), kSegment), std::system_error);
}

TEST_F(WalFrameTest, AFailureToPrepareASegmentIsReported) {
  WalIo io = WalIo::Posix();
  io.initialise_pwrite = [](int, const void *, size_t, off_t) -> ssize_t {
    errno = ENOSPC;
    return -1;
  };

  Wal wal(work_dir_, io, kSegment);
  const auto result = wal.Scan();
  EXPECT_EQ(result.status, WalScanResult::Status::kIoError);
  EXPECT_EQ(result.error_number, ENOSPC);
  EXPECT_EQ(wal.write_offset(), 0u);
}

TEST_F(WalFrameTest, EmptyGroupNeitherWritesNorSyncs) {
  WalIo io = WalIo::Posix();
  bool wrote = false;
  bool synced = false;
  io.pwritev = [&wrote](int fd, const iovec *iov, int iovcnt, off_t offset) {
    wrote = true;
    return ::pwritev(fd, iov, iovcnt, offset);
  };
  io.fdatasync = [&synced](int fd) {
    synced = true;
    return ::fdatasync(fd);
  };

  Wal wal(work_dir_, io, kSegment);
  ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
  std::map<EpochNumber, PackedLogRecords> buckets;
  buckets[5] = MakePacked(5, "k5");
  // Target below every bucket: nothing is eligible.
  const auto result = wal.AppendGroup(buckets, 4);
  EXPECT_TRUE(result.ok);
  EXPECT_FALSE(wrote);
  EXPECT_FALSE(synced);
  EXPECT_EQ(wal.write_offset(), kFirstFrame);
}

TEST_F(WalFrameTest, FramesAtOrBelowMinEpochAreCountedAndNotReplayed) {
  AppendEpochs({1, 2, 3, 4, 5});

  TestHelper::RecordScan skipped;
  {
    Wal wal(work_dir_, WalIo::Posix(), kSegment);
    skipped = TestHelper::scan_records(wal, 3);
  }
  ASSERT_EQ(skipped.status, WalScanResult::Status::kOk) << skipped.detail;
  EXPECT_EQ(skipped.frames_skipped, 3u);
  EXPECT_FALSE(skipped.tail_zeroed);
  ASSERT_EQ(skipped.records.size(), 2u);
  EXPECT_EQ(skipped.records[0].epoch, 4u);
  EXPECT_EQ(skipped.records[1].epoch, 5u);
  EXPECT_EQ(skipped.last_epoch, 5u);
  const off_t third_frame_end = RecordEnd(RecordEnd(RecordEnd(kFirstFrame)));
  EXPECT_EQ(skipped.bytes_skipped,
            static_cast<uint64_t>(third_frame_end) - kFirstFrame);
}

TEST_F(WalFrameTest, ATornEpochAtTheCheckpointBoundaryEndsThePrefix) {
  AppendEpochs({1, 2, 4});
  const off_t third = RecordEnd(RecordEnd(kFirstFrame));
  // Epoch 4 now looks covered by the checkpoint and still increases, so only
  // its stale checksum gives it away.
  WriteRawBytesAt(third + kEpochOffset, {3, 0, 0, 0});
  uint64_t resumed = 0;
  {
    Wal wal(work_dir_, WalIo::Posix(), kSegment);
    const auto result = TestHelper::scan_records(wal, 3);
    ASSERT_EQ(result.status, WalScanResult::Status::kOk) << result.detail;
    EXPECT_EQ(result.last_epoch, 2u);
    EXPECT_EQ(result.frames_skipped, 2u);
    EXPECT_TRUE(result.records.empty());
    EXPECT_TRUE(result.tail_zeroed);
    resumed = wal.write_offset();
    EXPECT_GT(resumed, static_cast<uint64_t>(third));
  }
  AssertRangeIsZero(resumed, FileSize());

  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  const auto result = TestHelper::scan_records(wal);
  ASSERT_EQ(result.status, WalScanResult::Status::kOk) << result.detail;
  EXPECT_FALSE(result.tail_zeroed);
  EXPECT_EQ(result.last_epoch, 2u);
  ASSERT_EQ(result.records.size(), 2u);
  EXPECT_EQ(result.records[0].writes.at(0).key, "k1");
  EXPECT_EQ(result.records[1].writes.at(0).key, "k2");
  EXPECT_EQ(wal.write_offset(), resumed);
}

TEST_F(WalFrameTest, ACorruptedLengthInTheCoveredRegionEndsThePrefix) {
  for (const uint8_t length : {4, 200}) {
    SCOPED_TRACE(static_cast<int>(length));
    std::error_code ec;
    std::filesystem::remove_all(work_dir_, ec);
    AppendEpochs({1, 2, 3, 4, 5});
    WriteRawBytesAt(kFirstFrame + kLengthOffset, {length, 0, 0, 0});

    TestHelper::RecordScan skip_result;
    {
      Wal wal(work_dir_, WalIo::Posix(), kSegment);
      skip_result = TestHelper::scan_records(wal, 4);
    }
    TestHelper::RecordScan full_result;
    {
      Wal wal(work_dir_, WalIo::Posix(), kSegment);
      full_result = TestHelper::scan_records(wal, 0);
    }

    ASSERT_EQ(skip_result.status, WalScanResult::Status::kOk)
        << skip_result.detail;
    EXPECT_TRUE(skip_result.tail_zeroed);
    EXPECT_EQ(skip_result.last_epoch, 0u);
    EXPECT_TRUE(skip_result.records.empty());
    ASSERT_EQ(full_result.status, WalScanResult::Status::kOk)
        << full_result.detail;
    EXPECT_FALSE(full_result.tail_zeroed);
    EXPECT_EQ(full_result.last_epoch, 0u);
    EXPECT_TRUE(full_result.records.empty());
    AssertRangeIsZero(kFirstFrame, FileSize());
  }
}

TEST_F(WalFrameTest, ADamagedFrameAtTheRedoStartEndsTheLog) {
  for (const off_t field : {kEpochOffset, kLengthOffset}) {
    SCOPED_TRACE(field);
    std::error_code ec;
    std::filesystem::remove_all(work_dir_, ec);
    AppendEpochs({1, 2, 3});
    const off_t second = RecordEnd(kFirstFrame);
    FlipByteAt(second + field);

    const WalPosition start{1, static_cast<uint64_t>(second)};
    Wal wal(work_dir_, WalIo::Posix(), kSegment);
    const auto result = TestHelper::scan_records(wal, 2, start);
    ASSERT_EQ(result.status, WalScanResult::Status::kOk) << result.detail;
    EXPECT_TRUE(result.tail_zeroed);
    EXPECT_EQ(result.last_epoch, 0u);
    EXPECT_EQ(result.frames_skipped, 0u);
    EXPECT_TRUE(result.records.empty());
    AssertRangeIsZero(wal.write_offset(), FileSize());
  }
}

TEST_F(WalFrameTest, ADamagedFrameBeforeTheRedoStartIsNotRead) {
  AppendEpochs({1, 2, 3});
  const off_t second = RecordEnd(kFirstFrame);
  FlipByteAt(kFirstFrame + Wal::kHeaderSize + 1);

  const WalPosition start{1, static_cast<uint64_t>(second)};
  Wal wal(work_dir_, WalIo::Posix(), kSegment);
  const auto result = TestHelper::scan_records(wal, 2, start);
  ASSERT_EQ(result.status, WalScanResult::Status::kOk) << result.detail;
  EXPECT_FALSE(result.tail_zeroed);
  EXPECT_EQ(result.last_epoch, 3u);
  EXPECT_EQ(result.frames_skipped, 1u);
  ASSERT_EQ(result.records.size(), 1u);
  EXPECT_EQ(result.records[0].writes.at(0).key, "k3");
}

TEST_F(WalFrameTest, InjectedFdatasyncFailsAfterTheAllowedCalls) {
  ASSERT_EQ(::setenv("HELIOS_WAL_FDATASYNC_FAIL_AFTER", "2", 1), 0);
  WalIo io = WalIo::Posix();
  // The factory captured the count; the variable must not leak to later
  // tests.
  ASSERT_EQ(::unsetenv("HELIOS_WAL_FDATASYNC_FAIL_AFTER"), 0);

  Wal wal(work_dir_, io, kSegment);
  ASSERT_EQ(wal.Scan().status, WalScanResult::Status::kOk);
  std::map<EpochNumber, PackedLogRecords> buckets;
  buckets[1] = MakePacked(1, "k1");
  ASSERT_TRUE(wal.AppendGroup(buckets, 1).ok);
  buckets.clear();
  buckets[2] = MakePacked(2, "k2");
  ASSERT_TRUE(wal.AppendGroup(buckets, 2).ok);
  buckets.clear();
  buckets[3] = MakePacked(3, "k3");
  const auto result = wal.AppendGroup(buckets, 3);
  EXPECT_FALSE(result.ok);
  EXPECT_EQ(result.error_number, EIO);
}

TEST_F(WalFrameTest, AnUnparsableInjectionCountStopsStartup) {
  const char *const malformed[] = {
      "",                      // armed with nothing
      "abc",                   // not a number
      "1junk",                 // trailing garbage
      "-1",                    // sign
      "+1",                    // sign
      " 1",                    // leading whitespace
      "99999999999999999999",  // out of long range
  };
  for (const char *value : malformed) {
    ASSERT_EQ(::setenv("HELIOS_WAL_FDATASYNC_FAIL_AFTER", value, 1), 0);
    EXPECT_EXIT(WalIo::Posix(), ::testing::ExitedWithCode(EXIT_FAILURE), "")
        << "value: " << value;
  }
  ASSERT_EQ(::unsetenv("HELIOS_WAL_FDATASYNC_FAIL_AFTER"), 0);
}

}  // namespace

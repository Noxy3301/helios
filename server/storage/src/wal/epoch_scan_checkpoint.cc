/**
 * @file server/storage/src/wal/epoch_scan_checkpoint.cc
 * The checkpoint of the live rows, scanned while transactions keep running and
 * merged with the log at recovery, and the worker that takes it and keeps the
 * log's segment pool filled.
 */

#include "wal/epoch_scan_checkpoint.h"

#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <xmmintrin.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "index/index_record.h"
#include "index/masstree_index.h"
#include "index/secondary_index.h"
#include "table/table.h"
#include "table/table_dictionary.h"
#include "util/debug_sync.h"
#include "util/epoch_framework.h"
#include "util/spdlog.h"
#include "wal/crc32c.h"
#include "wal/logger.h"

namespace helios::storage {
namespace wal {

namespace {

using Clock = std::chrono::steady_clock;

// How many times one row is re-read before it is set aside for the retry
// pass: a short spin covers a writer's install, and a longer wait belongs to
// the pass that runs without holding up the rest of the index.
constexpr unsigned kSpinAttempts = 64;
// The retry pass gives up eventually rather than scanning forever, because a
// row that never settles means the checkpoint cannot be written at all.
constexpr unsigned kRetryRounds = 200;
constexpr auto kRetryPause = std::chrono::milliseconds(25);
// The durable epoch advances once per epoch, so a wait beyond this means the
// logger is not running rather than that the epoch is slow.
constexpr auto kDurabilityWait = std::chrono::seconds(60);
// How soon a durability wait looks at the segment pool again.
constexpr auto kPoolPoll = std::chrono::milliseconds(1);
// How many records a walk visits before it pauses.
constexpr uint64_t kRowsPerPause = 4096;

// Checkpoint header fields, in bytes from the start of the file. The magic word
// opens it at offset 0 and the header checksum closes it at `kHeaderSize - 4`.
// The chunks follow, and the payload size counts them with their prefixes.
constexpr size_t kOffFlags = 4;
constexpr size_t kOffGeneration = 6;
constexpr size_t kOffStartEpoch = 14;
constexpr size_t kOffEndEpoch = 18;
constexpr size_t kOffPrimaryRows = 22;
constexpr size_t kOffSecondaryEntries = 30;
constexpr size_t kOffPayloadSize = 38;
constexpr size_t kOffRedoSegment = 46;
constexpr size_t kOffRedoOffset = 54;
constexpr size_t kChunkPrefixSize = 8;
// A chunk's payload opens with `[u32 table_id][u32 index_id]`, index 0 for the
// primary rows, and holds records `[u16 len][key][u64 tid][u32 len][value]`.
constexpr size_t kChunkScopeSize = 8;

void PutLe16(uint8_t *out, uint16_t value) {
  out[0] = static_cast<uint8_t>(value & 0xffu);
  out[1] = static_cast<uint8_t>((value >> 8) & 0xffu);
}

void PutLe32(uint8_t *out, uint32_t value) {
  for (size_t i = 0; i < 4; ++i) {
    out[i] = static_cast<uint8_t>((value >> (8 * i)) & 0xffu);
  }
}

void PutLe64(uint8_t *out, uint64_t value) {
  for (size_t i = 0; i < 8; ++i) {
    out[i] = static_cast<uint8_t>((value >> (8 * i)) & 0xffu);
  }
}

uint16_t GetLe16(const uint8_t *in) {
  return static_cast<uint16_t>(static_cast<uint16_t>(in[0]) |
                               static_cast<uint16_t>(in[1] << 8));
}

uint32_t GetLe32(const uint8_t *in) {
  uint32_t value = 0;
  for (size_t i = 0; i < 4; ++i) {
    value |= static_cast<uint32_t>(in[i]) << (8 * i);
  }
  return value;
}

uint64_t GetLe64(const uint8_t *in) {
  uint64_t value = 0;
  for (size_t i = 0; i < 8; ++i) {
    value |= static_cast<uint64_t>(in[i]) << (8 * i);
  }
  return value;
}

int64_t ElapsedMs(Clock::time_point from) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() -
                                                               from)
      .count();
}

bool WriteAll(int fd, const void *data, size_t size, off_t offset) {
  const auto *bytes = static_cast<const uint8_t *>(data);
  while (size != 0) {
    const ssize_t written = ::pwrite(fd, bytes, size, offset);
    if (written > 0) {
      bytes += written;
      offset += written;
      size -= static_cast<size_t>(written);
      continue;
    }
    if (written < 0 && errno == EINTR) continue;
    return false;
  }
  return true;
}

bool ReadAll(int fd, void *data, size_t size, off_t offset) {
  auto *bytes = static_cast<uint8_t *>(data);
  while (size != 0) {
    const ssize_t got = ::pread(fd, bytes, size, offset);
    if (got > 0) {
      bytes += got;
      offset += got;
      size -= static_cast<size_t>(got);
      continue;
    }
    if (got < 0 && errno == EINTR) continue;
    return false;
  }
  return true;
}

/**
 * @brief Closes a descriptor on every path out of a function, including the
 *        one an allocation throws through.
 */
struct ScopedFd {
  explicit ScopedFd(int descriptor) : fd(descriptor) {}
  ~ScopedFd() {
    if (fd >= 0) ::close(fd);
  }
  ScopedFd(const ScopedFd &) = delete;
  ScopedFd &operator=(const ScopedFd &) = delete;
  int fd;
};

int Fsync(int fd) {
  int rc;
  do {
    rc = ::fsync(fd);
  } while (rc < 0 && errno == EINTR);
  return rc;
}

// A file's own fsync does not make its name durable, and the name is what the
// rename publishes.
bool FsyncDirectory(const std::string &directory) {
  const int fd = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd < 0) return false;
  const bool ok = Fsync(fd) == 0;
  const int fsync_errno = errno;
  ::close(fd);
  // The caller reports errno, and close is free to overwrite it.
  if (!ok) errno = fsync_errno;
  return ok;
}

// A checkpoint that is present but cannot be trusted.
EpochScanCheckpoint::LoadResult unusable(const std::string &detail) {
  EpochScanCheckpoint::LoadResult checkpoint;
  checkpoint.status = EpochScanCheckpoint::LoadResult::Status::kUnusable;
  checkpoint.detail = detail;
  return checkpoint;
}

bool refuse(std::string *detail, const std::string &reason) {
  *detail = reason;
  return false;
}

// The bound a walk of `tree` stops before: just above the largest key it
// holds at the call, or nullopt when it holds none.
std::optional<std::string> scan_end(index::MasstreeIndex &tree) {
  std::optional<std::string> end;
  tree.ScanReverse({}, std::nullopt,
                   [&end](std::string_view key, IndexRecord &) {
                     end.emplace(key);
                     end->push_back('\0');
                     return true;
                   });
  return end;
}

// Scans `tree` from `from` to below `end` until `visit` returns true, and
// moves `from` just above the key it stopped at. Returns whether it stopped.
bool scan_from(
    index::MasstreeIndex &tree, std::string &from, const std::string &end,
    const std::function<bool(std::string_view, IndexRecord &)> &visit) {
  bool stopped = false;
  tree.Scan(from, end, [&](std::string_view key, IndexRecord &item) {
    if (!visit(key, item)) return false;
    from.assign(key.data(), key.size());
    from.push_back('\0');
    stopped = true;
    return true;
  });
  return stopped;
}

// Reads a chunk's payload front to back; a read past its end clears ok.
struct ChunkReader {
  const uint8_t *p;
  const uint8_t *end;
  bool ok = true;

  const uint8_t *take(size_t n) {
    if (!ok || static_cast<size_t>(end - p) < n) {
      ok = false;
      return nullptr;
    }
    const uint8_t *at = p;
    p += n;
    return at;
  }
  uint16_t u16() {
    const uint8_t *at = take(2);
    return at ? GetLe16(at) : 0;
  }
  uint32_t u32() {
    const uint8_t *at = take(4);
    return at ? GetLe32(at) : 0;
  }
  uint64_t u64() {
    const uint8_t *at = take(8);
    return at ? GetLe64(at) : 0;
  }
  std::string_view bytes(size_t n) {
    const uint8_t *at = take(n);
    if (at == nullptr) return {};
    return {reinterpret_cast<const char *>(at), n};
  }
};

// Reads one chunk back as views into `payload`.
bool parse_chunk(const std::vector<uint8_t> &payload, CheckpointChunk &chunk) {
  ChunkReader in{payload.data(), payload.data() + payload.size()};
  chunk.table_id = in.u32();
  chunk.index_id = in.u32();
  chunk.entries.clear();
  while (in.ok && in.p != in.end) {
    CheckpointChunk::Entry &entry = chunk.entries.emplace_back();
    entry.key = in.bytes(in.u16());
    entry.transaction_id = Tidword(in.u64());
    entry.value = in.bytes(in.u32());
  }
  return in.ok;
}

}  // namespace

/**
 * @brief Gathers a capture's records into chunks of the working file, each
 *        `[u32 payload_len][u32 crc32c of payload][payload]`.
 *
 * @details Each chunk holds the records of one index. A record holds a row's
 * key and bytes, or a secondary key and its primary key. The descriptor stays
 * owned by the caller, and `off` is where the next chunk goes.
 */
struct EpochScanCheckpoint::ChunkWriter {
  int fd;
  std::string buf = std::string(kChunkPrefixSize + kChunkScopeSize, '\0');
  uint32_t table_id{0};
  uint32_t index_id{0};
  size_t mark{0};
  size_t value_at{0};
  uint64_t off{kHeaderSize};
  bool failed{false};
  int error{0};

  // Names the index the next records belong to; index id 0 is primary.
  // The records gathered for another index are written out first.
  bool set_scope(uint32_t table, uint32_t index) {
    if (table == table_id && index == index_id) return true;
    if (!flush()) return false;
    table_id = table;
    index_id = index;
    auto *scope = reinterpret_cast<uint8_t *>(&buf[kChunkPrefixSize]);
    PutLe32(scope, table);
    PutLe32(scope + sizeof(uint32_t), index);
    return true;
  }

  // Opens a record with room for `len` bytes of value at the pointer it
  // returns, which stays valid until finish or drop.
  std::byte *start(std::string_view key, Tidword tid, size_t len) {
    mark = buf.size();
    buf.resize(mark + sizeof(uint16_t));
    PutLe16(reinterpret_cast<uint8_t *>(&buf[mark]),
            static_cast<uint16_t>(key.size()));
    buf.append(key);
    const size_t at = buf.size();
    value_at = at + sizeof(uint64_t) + sizeof(uint32_t);
    buf.resize(value_at + len);
    PutLe64(reinterpret_cast<uint8_t *>(&buf[at]), tid.obj);
    return reinterpret_cast<std::byte *>(&buf[value_at]);
  }
  // Keeps the open record with the first `len` bytes of its room.
  void finish(size_t len) {
    PutLe32(reinterpret_cast<uint8_t *>(&buf[value_at - sizeof(uint32_t)]),
            static_cast<uint32_t>(len));
    buf.resize(value_at + len);
  }
  void drop() { buf.resize(mark); }
  bool full() const { return buf.size() >= kChunkBytes; }

  bool flush() {
    if (buf.size() == kChunkPrefixSize + kChunkScopeSize) return true;
    auto *prefix = reinterpret_cast<uint8_t *>(buf.data());
    const size_t payload = buf.size() - kChunkPrefixSize;
    Crc32c crc;
    crc.Update(prefix + kChunkPrefixSize, payload);
    PutLe32(prefix, static_cast<uint32_t>(payload));
    PutLe32(prefix + sizeof(uint32_t), crc.Finish());

    bool written = WriteAll(fd, buf.data(), buf.size(), off);
    // Sync per chunk: a single sync of the whole file stalls the log on the
    // same device.
    while (written && ::fdatasync(fd) != 0) {
      if (errno != EINTR) written = false;
    }
    if (!written) {
      failed = true;
      error = errno;
      return false;
    }

    off += buf.size();
    buf.resize(kChunkPrefixSize + kChunkScopeSize);
    return true;
  }
};

// One index of a table; `secondary` is null for the primary.
struct EpochScanCheckpoint::IndexRef {
  index::MasstreeIndex *tree;
  const index::SecondaryIndex *secondary;
};

// Looks an index up; `tree` is null when a secondary index is gone. DROP INDEX
// may free a secondary index once this thread releases its Masstree epoch, so
// callers look it up again after that.
EpochScanCheckpoint::IndexRef EpochScanCheckpoint::find_index(
    Table &table, const pax::IndexDefinition *secondary) {
  if (secondary == nullptr) return {&table.GetPrimaryIndex(), nullptr};
  index::SecondaryIndex *index = table.GetSecondaryIndex(secondary->name);
  if (index == nullptr || index->id != secondary->id) return {nullptr, nullptr};
  return {&index->tree, index};
}

const char *EpochScanCheckpoint::CheckpointFileName() { return "checkpoint"; }
const char *EpochScanCheckpoint::WorkingFileName() {
  return "checkpoint.working";
}

/**
 * @brief Copies one row's bytes together with the version they belong to.
 *
 * @details Follows the read path's protocol: refuse a locked version, copy,
 * then confirm the version did not move. A row locked for the whole budget is
 * unstable rather than skipped, since its holder may abort and leave no record
 * of the value.
 *
 * A version above the start epoch is skipped. Only Commit publishes one, and
 * it logs the whole row under the same word in a frame of that epoch, which
 * recovery replays and the publish waits for.
 *
 * @return False when no stable version was seen, so the caller retries the key.
 */
bool EpochScanCheckpoint::CapturePrimaryRow(std::string_view key,
                                            const RowRecord &item,
                                            ChunkWriter &writer, Stats &stats) {
  for (unsigned attempt = 0; attempt < kSpinAttempts; ++attempt) {
    const Tidword observed = item.transaction_id.load();
    if (observed.lock) {
      ++stats.version_retries;
      _mm_pause();
      continue;
    }
    HELIOS_DEBUG_SYNC("checkpoint.before_row_copy");
    if (observed.absent || observed.epoch > stats.start_epoch) return true;
    const size_t len = item.size();
    const size_t got = item.GatherInto(writer.start(key, observed, len), len);
    if (item.transaction_id.load() != observed) {
      writer.drop();
      ++stats.version_retries;
      continue;
    }
    writer.finish(got);
    ++stats.primary_rows;
    return true;
  }
  return false;
}

/**
 * @brief Copies one secondary record's primary key under the same protocol.
 *
 * @details Records the entry's one primary key under the entry's TID;
 * recovery applies it as an insert under the log's TID rule.
 *
 * A non-unique record above the start epoch is skipped as a row is: its last
 * logged delta decides it. A live UNIQUE one is taken at any epoch, since a
 * commit whose deltas are all no-ops republishes it without logging a
 * delta.
 *
 * @return False when no stable version was seen, so the caller retries the key.
 */
bool EpochScanCheckpoint::CaptureSecondaryEntry(
    const index::SecondaryIndex &index, std::string_view key,
    const IndexRecord &item, ChunkWriter &writer, Stats &stats) {
  for (unsigned attempt = 0; attempt < kSpinAttempts; ++attempt) {
    const Tidword observed = item.transaction_id.load();
    if (observed.lock) {
      ++stats.version_retries;
      _mm_pause();
      continue;
    }
    if (observed.absent) return true;
    if (index.constraint != IndexConstraint::kUnique &&
        observed.epoch > stats.start_epoch) {
      return true;
    }
    const auto [secondary_key, primary_key] =
        index::split_entry(index, key, item);
    if (item.transaction_id.load() != observed) {
      ++stats.version_retries;
      continue;
    }
    // The log keys a secondary write by the secondary key alone.
    std::memcpy(writer.start(secondary_key, observed, primary_key.size()),
                primary_key.data(), primary_key.size());
    writer.finish(primary_key.size());
    ++stats.secondary_entries;
    return true;
  }
  return false;
}

// Copies one record of `index`. True when the key needs no retry: its record
// was copied, is absent, or is left to the log.
bool EpochScanCheckpoint::Capture(const IndexRef &index, std::string_view key,
                                  const IndexRecord &item, ChunkWriter &writer,
                                  Stats &stats) {
  if (index.secondary == nullptr) {
    return CapturePrimaryRow(key, static_cast<const RowRecord &>(item), writer,
                             stats);
  }
  return CaptureSecondaryEntry(*index.secondary, key, item, writer, stats);
}

EpochScanCheckpoint::EpochScanCheckpoint(const Config &config,
                                         TableDictionary &tables,
                                         epoch::Framework &epoch_framework,
                                         Logger &logger)
    : config_(config),
      tables_(tables),
      epoch_framework_(epoch_framework),
      logger_(logger),
      checkpoint_path_(
          (std::filesystem::path(config.work_dir) / CheckpointFileName())
              .string()),
      working_path_((std::filesystem::path(config.work_dir) / WorkingFileName())
                        .string()) {
  logger_.wal().set_checkpoint_threshold(config.wal_budget_bytes / 2);
}

EpochScanCheckpoint::~EpochScanCheckpoint() { Stop(); }

void EpochScanCheckpoint::Start() {
  thread_ = std::thread(&EpochScanCheckpoint::Loop, this);
}

void EpochScanCheckpoint::Stop() {
  {
    std::lock_guard<std::mutex> lock(stop_mutex_);
    stop_ = true;
  }
  logger_.wal().StopWorker();
  if (thread_.joinable()) thread_.join();
}

bool EpochScanCheckpoint::stopping() {
  std::lock_guard<std::mutex> lock(stop_mutex_);
  return stop_;
}

void EpochScanCheckpoint::Loop() {
  Wal &wal = logger_.wal();
  for (;;) {
    const Wal::WorkerTask task = wal.WaitForWork();
    if (task == Wal::WorkerTask::kStop) return;
    if (task == Wal::WorkerTask::kPrepare) {
      wal.PrepareSegment();
      continue;
    }
    RunOnce();
  }
}

bool EpochScanCheckpoint::RunOnce(Stats *out_stats) {
  Wal &wal = logger_.wal();
  std::unique_lock<std::mutex> guard(capture_mutex_, std::try_to_lock);
  if (!guard.owns_lock()) {
    SPDLOG_WARN("A checkpoint is already being written");
    wal.set_checkpoint_threshold(wal.appended_bytes() + wal.segment_bytes());
    return false;
  }

  Stats stats;
  stats.generation = ++generation_;

  // Sample the start epoch, then barrier until every commit at or below it has
  // installed.
  const auto barrier_begin = Clock::now();
  // Read before the start epoch: a frame before this position was flushed
  // below the global epoch of that moment, so it is at or below the start
  // epoch. The byte count read first is at most the one at the redo start.
  const uint64_t appended_at_start = wal.appended_bytes();
  stats.redo_start = wal.durable_end();
  // The start epoch is read before the barrier: once Sync returns, every commit
  // at or below it has installed its values. A start epoch taken after the scan
  // started would drop the commits still in flight at that moment.
  stats.start_epoch = epoch_framework_.GetGlobalEpoch();
  epoch_framework_.Sync();
  stats.barrier_ms = ElapsedMs(barrier_begin);

  // The walk streams its chunks into the working file; the header goes in the
  // space left before them once the walk is over.
  const ScopedFd file(::open(working_path_.c_str(),
                             O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644));
  if (file.fd < 0) {
    SPDLOG_WARN("Checkpoint {0} could not open {1} (errno {2})",
                stats.generation, working_path_, errno);
    wal.set_checkpoint_threshold(wal.appended_bytes() + wal.segment_bytes());
    if (out_stats != nullptr) *out_stats = stats;
    return false;
  }
  ChunkWriter writer{file.fd};

  // Walk every table.
  const auto scan_begin = Clock::now();
  bool abandoned = false;
  tables_.ForEachTable([&](Table &table) {
    if (abandoned) return;
    if (!CaptureTable(table, writer, stats)) abandoned = true;
  });

  index::release_thread_epoch();

  if (!abandoned && !writer.flush()) abandoned = true;
  stats.scan_ms = ElapsedMs(scan_begin);
  // Every version in the checkpoint was published at or below this epoch, which
  // is what the durability gate below is asked about.
  stats.end_epoch = epoch_framework_.GetGlobalEpoch();

  // Keep the previous checkpoint when the scan could not settle or could not
  // be written out.
  if (abandoned) {
    ::unlink(working_path_.c_str());
    if (writer.failed) {
      SPDLOG_WARN("Checkpoint {0} abandoned: writing {1} failed (errno {2})",
                  stats.generation, working_path_, writer.error);
    } else if (stopping()) {
      SPDLOG_INFO("Checkpoint {0} abandoned: the capture thread is stopping",
                  stats.generation);
    } else {
      SPDLOG_WARN(
          "Checkpoint {0} abandoned: a row did not present a stable version",
          stats.generation);
    }
    wal.set_checkpoint_threshold(wal.appended_bytes() + wal.segment_bytes());
    if (out_stats != nullptr) *out_stats = stats;
    return false;
  }

  // Finish the file, wait for durability, and rename.
  const bool published = Publish(writer, stats);
  if (out_stats != nullptr) *out_stats = stats;
  if (!published) {
    wal.set_checkpoint_threshold(wal.appended_bytes() + wal.segment_bytes());
    return false;
  }
  // A published checkpoint leaves recovery only the log from its redo start,
  // so half the budget is counted from there.
  wal.set_checkpoint_threshold(appended_at_start +
                               config_.wal_budget_bytes / 2);

  SPDLOG_INFO(
      "Checkpoint {0} written: {1} rows, {2} index entries, {3} bytes, start "
      "epoch {4}, end epoch {5}, {6} ms at the barrier, {7} ms scanning, {8} "
      "ms writing, {9} ms waiting for the log, {10} version retries",
      stats.generation, stats.primary_rows, stats.secondary_entries,
      stats.checkpoint_bytes, stats.start_epoch, stats.end_epoch,
      stats.barrier_ms, stats.scan_ms, stats.write_ms, stats.durability_ms,
      stats.version_retries);
  return true;
}

bool EpochScanCheckpoint::CaptureTable(Table &table, ChunkWriter &writer,
                                       Stats &stats) {
  if (!CaptureIndex(table, nullptr, writer, stats)) return false;
  // The epoch keeps the index list alive while the definitions are copied.
  index::enter_thread_epoch();
  const std::vector<pax::IndexDefinition> definitions =
      table.IndexDefinitions();
  for (const auto &definition : definitions) {
    if (!CaptureIndex(table, &definition, writer, stats)) return false;
  }
  return true;
}

/**
 * @brief Captures one index of `table`: walks it once, then retries the keys
 * that gave no stable version.
 *
 * @param secondary The secondary index to capture, or null for the primary.
 * @return False when the capture must be abandoned.
 */
bool EpochScanCheckpoint::CaptureIndex(Table &table,
                                       const pax::IndexDefinition *secondary,
                                       ChunkWriter &writer, Stats &stats) {
  // set_scope may write a chunk.
  index::release_thread_epoch();
  if (!writer.set_scope(table.id(), secondary ? secondary->id : 0)) {
    return false;
  }

  std::vector<std::string> unsettled;
  if (!WalkIndex(table, secondary, writer, stats, unsettled)) return false;
  for (unsigned round = 0; !unsettled.empty() && round < kRetryRounds;
       ++round) {
    if (stopping()) return false;
    index::release_thread_epoch();
    std::this_thread::sleep_for(kRetryPause);
    logger_.wal().PrepareSegment();
    if (!RetryKeys(table, secondary, writer, stats, unsettled)) return false;
  }
  return unsettled.empty();
}

// Captures every key up to the largest one the index holds now, and adds the
// keys that gave no stable version to `unsettled`. A key above that bound was
// inserted after the barrier, so its version is above the start epoch.
bool EpochScanCheckpoint::WalkIndex(Table &table,
                                    const pax::IndexDefinition *secondary,
                                    ChunkWriter &writer, Stats &stats,
                                    std::vector<std::string> &unsettled) {
  std::optional<std::string> end;
  std::string from;
  for (;;) {
    const IndexRef index = find_index(table, secondary);
    if (index.tree == nullptr) return true;
    if (!end) end = scan_end(*index.tree);
    if (!end) return true;

    const bool paused = scan_from(
        *index.tree, from, *end, [&](std::string_view key, IndexRecord &item) {
          if (!Capture(index, key, item, writer, stats)) {
            unsettled.emplace_back(key);
          }
          ++stats.walked;
          return writer.full() || stats.walked % kRowsPerPause == 0;
        });
    if (!paused) return true;

    // Paused outside the Masstree epoch, so that retired objects can be freed:
    // write a full chunk, fill the segment pool, and look for a stop request.
    index::release_thread_epoch();
    if (writer.full() && !writer.flush()) return false;
    logger_.wal().PrepareSegment();
    if (stopping()) return false;
  }
}

// Captures the `unsettled` keys that now give a stable version and leaves the
// rest in it. Each key is looked up again, since its record may have been
// purged and replaced.
bool EpochScanCheckpoint::RetryKeys(Table &table,
                                    const pax::IndexDefinition *secondary,
                                    ChunkWriter &writer, Stats &stats,
                                    std::vector<std::string> &unsettled) {
  std::vector<std::string> left;
  for (const auto &key : unsettled) {
    const IndexRef index = find_index(table, secondary);
    IndexRecord *item = index.tree ? index.tree->Get(key) : nullptr;
    if (item == nullptr) continue;
    if (!Capture(index, key, *item, writer, stats)) left.emplace_back(key);
    if (writer.full()) {
      index::release_thread_epoch();
      if (!writer.flush() || stopping()) return false;
    }
  }
  unsettled.swap(left);
  return true;
}

bool EpochScanCheckpoint::Publish(const ChunkWriter &writer, Stats &stats) {
  const auto write_begin = Clock::now();
  uint8_t header[kHeaderSize];
  std::memset(header, 0, sizeof(header));
  PutLe32(header, kMagic);
  PutLe16(header + kOffFlags, kFlags);
  PutLe64(header + kOffGeneration, stats.generation);
  PutLe32(header + kOffStartEpoch, stats.start_epoch);
  PutLe32(header + kOffEndEpoch, stats.end_epoch);
  PutLe64(header + kOffPrimaryRows, stats.primary_rows);
  PutLe64(header + kOffSecondaryEntries, stats.secondary_entries);
  PutLe64(header + kOffPayloadSize, writer.off - kHeaderSize);
  PutLe64(header + kOffRedoSegment, stats.redo_start.segment_number);
  PutLe64(header + kOffRedoOffset, stats.redo_start.offset);
  Crc32c crc;
  crc.Update(header, kHeaderSize - sizeof(uint32_t));
  PutLe32(header + kHeaderSize - sizeof(uint32_t), crc.Finish());

  if (!WriteAll(writer.fd, header, sizeof(header), 0) ||
      Fsync(writer.fd) != 0) {
    const int write_errno = errno;
    ::unlink(working_path_.c_str());
    SPDLOG_WARN("Checkpoint {0} could not be written to {1} (errno {2})",
                stats.generation, working_path_, write_errno);
    return false;
  }
  stats.write_ms = ElapsedMs(write_begin);

  // Publishing before the log covers the capture's end epoch would let a
  // version come back without its transaction. Recovery skips the working
  // file, so only the rename waits, and the wait keeps serving the pool.
  const auto gate_begin = Clock::now();
  auto result = Logger::WaitResult::kTimedOut;
  while (result == Logger::WaitResult::kTimedOut &&
         Clock::now() - gate_begin < kDurabilityWait) {
    result =
        logger_.WaitUntilDurable(stats.end_epoch, Clock::now() + kPoolPoll);
    if (result == Logger::WaitResult::kTimedOut) logger_.wal().PrepareSegment();
  }
  if (result != Logger::WaitResult::kDurable) {
    ::unlink(working_path_.c_str());
    SPDLOG_WARN(
        "Checkpoint {0} discarded: the log did not become durable through "
        "epoch {1}",
        stats.generation, stats.end_epoch);
    return false;
  }
  stats.durability_ms = ElapsedMs(gate_begin);
  stats.checkpoint_bytes = writer.off;

  if (::rename(working_path_.c_str(), checkpoint_path_.c_str()) != 0) {
    const int rename_errno = errno;
    ::unlink(working_path_.c_str());
    SPDLOG_WARN("Checkpoint {0} could not be published as {1} (errno {2})",
                stats.generation, checkpoint_path_, rename_errno);
    return false;
  }
  if (!FsyncDirectory(config_.work_dir)) {
    SPDLOG_WARN(
        "Checkpoint {0} was renamed but its directory entry is not durable "
        "(errno {1})",
        stats.generation, errno);
    return false;
  }
  logger_.wal().MarkCovered(stats.redo_start.segment_number);
  return true;
}

EpochScanCheckpoint::LoadResult EpochScanCheckpoint::Load(
    const std::string &work_dir) {
  LoadResult checkpoint;
  const std::string path =
      (std::filesystem::path(work_dir) / CheckpointFileName()).string();
  const ScopedFd file(::open(path.c_str(), O_RDONLY | O_CLOEXEC));
  if (file.fd < 0) {
    checkpoint.status = errno == ENOENT ? LoadResult::Status::kAbsent
                                        : LoadResult::Status::kUnusable;
    checkpoint.detail =
        "open " + path + " (errno " + std::to_string(errno) + ")";
    return checkpoint;
  }
  const int fd = file.fd;

  struct stat file_stat {};
  if (::fstat(fd, &file_stat) < 0)
    return unusable("the checkpoint cannot be sized");
  if (file_stat.st_size < static_cast<off_t>(kHeaderSize)) {
    return unusable("the checkpoint is shorter than its header");
  }

  uint8_t header[kHeaderSize];
  if (!ReadAll(fd, header, sizeof(header), 0)) {
    return unusable("the checkpoint header cannot be read");
  }
  if (GetLe32(header) != kMagic)
    return unusable("the checkpoint magic disagrees");
  if (GetLe16(header + kOffFlags) != kFlags) {
    return unusable("the checkpoint carries unknown flags");
  }
  Crc32c crc;
  crc.Update(header, kHeaderSize - sizeof(uint32_t));
  if (crc.Finish() != GetLe32(header + kHeaderSize - sizeof(uint32_t))) {
    return unusable("the checkpoint checksum does not hold");
  }
  const uint64_t payload_size = GetLe64(header + kOffPayloadSize);
  if (payload_size != static_cast<uint64_t>(file_stat.st_size) - kHeaderSize) {
    return unusable("the checkpoint length disagrees with its header");
  }

  const EpochNumber start_epoch = GetLe32(header + kOffStartEpoch);
  const EpochNumber end_epoch = GetLe32(header + kOffEndEpoch);
  const WalPosition redo_start{GetLe64(header + kOffRedoSegment),
                               GetLe64(header + kOffRedoOffset)};
  // Epoch 0 is not a start epoch any writer produces, and a scan never ends
  // before its start.
  if (start_epoch == 0 || end_epoch < start_epoch) {
    return unusable("the checkpoint epochs are not in order");
  }

  checkpoint.status = LoadResult::Status::kOk;
  checkpoint.redo_start = redo_start;
  checkpoint.start_epoch = start_epoch;
  checkpoint.end_epoch = end_epoch;
  return checkpoint;
}

bool EpochScanCheckpoint::plan_chunks(const std::string &work_dir,
                                      std::vector<Run> &runs,
                                      std::string *detail) {
  const std::string path =
      (std::filesystem::path(work_dir) / CheckpointFileName()).string();
  const ScopedFd file(::open(path.c_str(), O_RDONLY | O_CLOEXEC));
  if (file.fd < 0) {
    return refuse(detail,
                  "open " + path + " (errno " + std::to_string(errno) + ")");
  }

  uint8_t size_field[sizeof(uint64_t)];
  if (!ReadAll(file.fd, size_field, sizeof(size_field), kOffPayloadSize)) {
    return refuse(detail, "the checkpoint header cannot be read");
  }
  uint64_t remaining = GetLe64(size_field);
  off_t off = kHeaderSize;

  // Group the chunks of one index into a run by their prefix and scope; the
  // checksum is checked when the run is applied.
  std::unordered_map<uint64_t, size_t> run_of;
  while (remaining != 0) {
    uint8_t head[kChunkPrefixSize + kChunkScopeSize];
    if (remaining < sizeof(head)) {
      return refuse(detail, "the checkpoint ends inside a chunk head");
    }
    if (!ReadAll(file.fd, head, sizeof(head), off)) {
      return refuse(detail, "a checkpoint chunk head cannot be read");
    }
    remaining -= kChunkPrefixSize;
    off += kChunkPrefixSize;

    const uint32_t payload_len = GetLe32(head);
    if (payload_len < kChunkScopeSize || payload_len > remaining) {
      return refuse(detail, "a checkpoint chunk runs past the payload");
    }
    const uint64_t scope = uint64_t{GetLe32(head + kChunkPrefixSize)} << 32 |
                           GetLe32(head + kChunkPrefixSize + sizeof(uint32_t));
    const auto [it, fresh] = run_of.try_emplace(scope, runs.size());
    if (fresh) runs.emplace_back();
    runs[it->second].chunks.push_back(
        {off, payload_len, GetLe32(head + sizeof(uint32_t))});
    runs[it->second].bytes += payload_len;
    remaining -= payload_len;
    off += payload_len;
  }
  std::stable_sort(runs.begin(), runs.end(), [](const Run &a, const Run &b) {
    return a.bytes > b.bytes;
  });
  return true;
}

bool EpochScanCheckpoint::apply_run(
    const std::string &work_dir, const Run &run,
    const std::function<void(const CheckpointChunk &)> &apply,
    std::string *detail) {
  const std::string path =
      (std::filesystem::path(work_dir) / CheckpointFileName()).string();
  const ScopedFd file(::open(path.c_str(), O_RDONLY | O_CLOEXEC));
  if (file.fd < 0) {
    return refuse(detail,
                  "open " + path + " (errno " + std::to_string(errno) + ")");
  }
  std::vector<uint8_t> payload;
  CheckpointChunk chunk;
  for (const auto &at : run.chunks) {
    payload.resize(at.len);
    if (!ReadAll(file.fd, payload.data(), payload.size(), at.off)) {
      return refuse(detail, "a checkpoint chunk cannot be read");
    }
    Crc32c crc;
    crc.Update(payload.data(), payload.size());
    if (crc.Finish() != at.crc) {
      return refuse(detail, "a checkpoint chunk checksum does not hold");
    }
    if (!parse_chunk(payload, chunk)) {
      return refuse(detail, "a checkpoint chunk does not parse");
    }
    apply(chunk);
  }
  return true;
}

}  // namespace wal
}  // namespace helios::storage

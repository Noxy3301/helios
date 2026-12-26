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
 * @file server/storage/src/wal/logger.h
 * Producer log buffers, the logger thread that persists them and the durable
 * epoch.
 */

#ifndef HELIOS_STORAGE_SRC_WAL_LOGGER_H
#define HELIOS_STORAGE_SRC_WAL_LOGGER_H

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "helios/config.h"

#include "util/epoch.h"
#include "util/thread_key_storage.h"
#include "wal/log_record.h"
#include "wal/wal.h"

namespace helios::storage {

namespace epoch {
class Framework;
}

namespace wal {

/**
 * @brief What recovery applies and on how many threads.
 *
 * @details Each callback gets the index, below `threads`, of the worker
 * calling it. A worker applies a checkpoint run's chunks in file order and
 * a segment's frames in log order; nothing orders one task against
 * another. An empty `log` callback only reads the segments, and an empty
 * `checkpoint` callback skips the checkpoint's chunks.
 */
struct Recovery {
  std::function<void(const CheckpointChunk &, unsigned)> checkpoint;
  std::function<void(const LogRecords &, unsigned)> log;
  unsigned threads{1};
};

/**
 * @brief Owns the WAL, per-producer buffers and the logger thread that
 * persists them.
 *
 * @details Each producer appends to its own buffer. The logger thread collects
 * the
 * records and writes closed epochs, then publishes durable epoch `D` to
 * waiting commits. An epoch with no records advances without a file write.
 * A producer with writes waits at the start of its commit while `D` trails
 * `E` by more than kMaxLagEpochs.
 * The destructor joins the logger thread before destroying the WAL and
 * buffers.
 */
class Logger {
 public:
  using Deadline = std::chrono::steady_clock::time_point;

  enum class WaitResult {
    kDurable,   // the durable epoch reached the requested one
    kTimedOut,  // the deadline passed first
    kStopped,   // the logger shut down before reaching it
    kFailed,    // the log could not be written
  };

  enum class RecoveryStatus { kOk, kFailed };

  struct RecoveryResult {
    RecoveryStatus status{RecoveryStatus::kOk};
    // Durable through the log's last frame and the checkpoint's end epoch.
    EpochNumber durable_epoch{0};
  };

  explicit Logger(const Config &config, WalIo io = WalIo::Posix());
  ~Logger();

  /**
   * @brief Buffers one committed transaction's record.
   * @note The caller passes only records that hold writes.
   */
  void Enqueue(PackedLogRecord record);

  /**
   * @brief Loads the checkpoint, reads it and the log from its redo start on
   * up to `recovery.threads` threads, none when there is no task, then checks
   * the log's segments and zeroes the tail at the first invalid record.
   * @details The checkpoint is read when it was loaded and `checkpoint` is
   * set. Each segment from the redo start is read once unless a task fails,
   * and frames above the checkpoint's start epoch are handed to `log`. The
   * threads exist only during the call. On success it sets the durable epoch
   * from the log and any published checkpoint, and returns it. On kFailed,
   * durable_epoch is 0. A checkpoint that fails to load fails recovery, as does
   * a damaged chunk when `checkpoint` is set: the log it covered may be gone.
   * So do a callback that throws and a log Wal::finish_scans refuses; frames of
   * such a log may already have been applied.
   * @note Runs before the logger thread starts and before the database
   * accepts work.
   */
  RecoveryResult Recover(const Recovery &recovery = Recovery());

  /**
   * @brief Starts the logger thread after recovery, before epoch
   * notifications.
   * @param epoch The framework asked to close the epochs durability waiters
   * need. Without one, a durability wait asks for no epoch advance.
   */
  void Start(epoch::Framework *epoch = nullptr);

  /**
   * @brief Requests WAL persistence without waiting for I/O.
   * @param max_epoch Highest epoch to persist, inclusive.
   * @note The caller must ensure no producer can add records at or below
   * max_epoch. Durable epoch `D` advances only after those records are synced.
   */
  void RequestFlush(EpochNumber max_epoch);

  EpochNumber GetDurableEpoch() const {
    return durable_epoch_.load(std::memory_order_seq_cst);
  }

  /**
   * @brief Blocks until the durable epoch reaches `commit_epoch`.
   * @details A wait that cannot return at once asks for `commit_epoch` to
   * close instead of waiting for the epoch timer.
   * Pass Deadline::max() to wait without a timeout; shutdown and an
   * I/O failure still end the wait, as Stopped and Failed respectively. An
   * epoch that is already durable is reported as such even after a terminal
   * state.
   * @note The caller must have left its epoch first: waiting while online
   * would hold the epoch that has to close before the wait can end.
   */
  WaitResult WaitUntilDurable(EpochNumber commit_epoch, Deadline deadline);

  // Epochs a producer may run ahead of the durable epoch, Silo's
  // g_max_lag_epochs. The flush trails E by two.
  static constexpr EpochNumber kMaxLagEpochs = 128;

  /**
   * @brief Blocks while the durable epoch trails the global epoch by more
   * than kMaxLagEpochs.
   * @details An admission check: the lag can grow again after it returns.
   * Shutdown and a log failure end the wait, as in WaitUntilDurable.
   * @note The caller must have left the storage epoch: a producer that waits
   * online holds the epoch the logger has to close.
   */
  void WaitMaxLag(epoch::Framework &epoch);

  /**
   * @brief Returns once the transaction that committed in `commit_epoch` may
   * be reported: at once when `awaits_durability` is false, and after
   * `commit_epoch` is durable when it is true.
   * @details The decision is the caller's, not this method's, so a switch of
   * the setting cannot land between the caller's enqueue and this wait and
   * make the two disagree. A commit whose record cannot be made
   * durable stops the process: it has passed its serialization point, so an
   * abort would be a lie and a report would be the lie the contract
   * exists to prevent.
   * @note The caller must have left its epoch, as WaitUntilDurable requires.
   */
  void AwaitCommitDurability(EpochNumber commit_epoch, bool awaits_durability);

  /**
   * @brief Drains closed epochs, joins the logger thread and wakes remaining
   * waiters.
   * @details After a write failure, no further records are written. Calling
   * Stop again, or before Start, is safe.
   */
  void Stop();

  /**
   * @brief Makes a later log I/O failure terminate the process.
   * @details Without it a write failure only wakes waiters as Failed, and
   * under Async nobody waits: the process would keep reporting commits that
   * exist only in memory.
   * @note Left unarmed when a test constructs a Logger directly, so Failed
   * can be observed.
   */
  void SetFailStop();

  Wal &wal() { return wal_; }

 private:
  struct LogBuffer {
    std::mutex mutex;
    PackedLogRecords records;
    // Touched only by the logger thread; swapped with records to keep both
    // capacities.
    PackedLogRecords drained;
  };

  const std::string work_dir_;
  Wal wal_;

  // One buffer per producer, also retained after that producer exits.
  ThreadKeyStorage<LogBuffer> buffers_;
  // Owned by the logger thread; records beyond the requested flush epoch stay
  // here.
  std::map<EpochNumber, PackedLogRecords> pending_records_;

  // Protects the flush request and the request to stop the logger thread.
  std::mutex work_mutex_;
  std::condition_variable work_cv_;
  EpochNumber flush_epoch_{0};
  bool stop_requested_{false};

  // Serializes publishers; waiters read the result without this mutex.
  enum class State { kRunning, kStopped, kFailed };
  // `D`: the highest epoch known to be durable.
  std::atomic<EpochNumber> durable_epoch_{0};
  std::mutex durability_mutex_;
  std::atomic<State> state_{State::kRunning};
  std::atomic<uint32_t> durability_wake_{0};
  bool process_fail_stop_{false};

  // Set by Start before any durability wait runs.
  epoch::Framework *epoch_{nullptr};
  std::thread logger_thread_;

  /**
   * @brief Reports whether `D` is within kMaxLagEpochs of `E`.
   */
  bool within_max_lag(epoch::Framework &epoch) const;

  /**
   * @brief Collects producer buffers and persists records through target.
   * @note Called only by the logger thread, without holding work_mutex_.
   */
  WalAppendResult FlushThrough(EpochNumber target);

  /**
   * @brief Writes closed epochs until stopped or a batch fails.
   */
  void LoggerThread();

  RecoveryResult FailRecovery(const std::string &detail, int error_number);
  void PublishDurable(EpochNumber durable_epoch);
  void PublishFailure(int error_number);
  void PublishStopped();
  void wake_durability_waiters();
  void wait_for_durability_change(uint32_t observed, Deadline deadline);
};

}  // namespace wal
}  // namespace helios::storage
#endif  // HELIOS_STORAGE_SRC_WAL_LOGGER_H

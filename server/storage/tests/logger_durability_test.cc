/**
 * @file server/storage/tests/logger_durability_test.cc
 * What the log reports as persisted, when a waiter wakes, and what a Sync
 * commit waits for.
 */

#include <errno.h>
#include <gtest/gtest.h>
#include <signal.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "helios/database.h"
#include "util/epoch_framework.h"
#include "wal/log_record.h"
#include "wal/logger.h"
#include "wal/wal.h"

namespace {

using helios::storage::EpochNumber;
using helios::storage::wal::Logger;
using helios::storage::wal::LogRecord;
using helios::storage::wal::LogRecords;
using helios::storage::wal::PackedLogRecord;
using helios::storage::wal::WalIo;

constexpr auto kTestTimeout = std::chrono::seconds(5);

// Exercises the logger without constructing a Database: the WAL and the
// durable epoch are the units under test here, and a Database would
// drag in the epoch framework.
class LoggerDurabilityTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern =
        (std::filesystem::temp_directory_path() / "helios_walger_XXXXXX")
            .string();
    std::vector<char> buffer(pattern.begin(), pattern.end());
    buffer.push_back('\0');
    ASSERT_NE(::mkdtemp(buffer.data()), nullptr);
    root_ = buffer.data();
    config_.work_dir = root_ + "/logs";
    // Every fixture writes out two segments before its first group; these logs
    // hold a handful of frames.
    config_.wal_segment_bytes = 1ull << 20;
  }

  void TearDown() override {
    std::error_code ec;
    std::filesystem::remove_all(root_, ec);
  }

  static PackedLogRecord MakePrimaryRecord(const std::string &key,
                                           EpochNumber epoch) {
    LogRecord record;
    record.epoch = epoch;
    LogRecord::Write write;
    write.key = key;
    write.table_id = 1;
    record.writes.emplace_back(std::move(write));
    PackedLogRecord packed{epoch, {}};
    msgpack::pack(packed, record);
    return packed;
  }

  std::string root_;
  helios::storage::Config config_;
};

TEST_F(LoggerDurabilityTest, AlreadyDurableReturnsImmediately) {
  Logger logger(config_);
  ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
  logger.Start();

  logger.Enqueue(MakePrimaryRecord("alice", 5));
  logger.RequestFlush(5);

  EXPECT_EQ(logger.WaitUntilDurable(5, Logger::Deadline::max()),
            Logger::WaitResult::kDurable);
  EXPECT_EQ(logger.GetDurableEpoch(), 5u);
  // A second wait on an epoch already durable must not block at all.
  EXPECT_EQ(logger.WaitUntilDurable(5, std::chrono::steady_clock::now()),
            Logger::WaitResult::kDurable);
  logger.Stop();
}

TEST_F(LoggerDurabilityTest, WaitMaxLagReturnsWhenTheDurableEpochIsClose) {
  Logger logger(config_);
  ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
  logger.Start();
  // The epoch thread stays parked; SetGlobalEpoch moves E by hand.
  helios::storage::epoch::Framework framework;

  // An epoch below the bound is the guard against unsigned underflow.
  framework.SetGlobalEpoch(1);
  logger.WaitMaxLag(framework);

  // D is 0 and the lag equals the bound: nothing is waited for.
  framework.SetGlobalEpoch(Logger::kMaxLagEpochs);
  logger.WaitMaxLag(framework);

  logger.RequestFlush(5);
  ASSERT_EQ(logger.WaitUntilDurable(5, Logger::Deadline::max()),
            Logger::WaitResult::kDurable);
  framework.SetGlobalEpoch(5 + Logger::kMaxLagEpochs);
  logger.WaitMaxLag(framework);

  logger.Stop();
  // A stopped logger ends the wait, as it does in WaitUntilDurable.
  framework.SetGlobalEpoch(1000);
  logger.WaitMaxLag(framework);
}

TEST_F(LoggerDurabilityTest, WaitMaxLagFollowsTheGlobalEpochWhileWaiting) {
  Logger logger(config_);
  ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
  logger.Start();
  // The epoch thread stays parked; SetGlobalEpoch moves E by hand.
  helios::storage::epoch::Framework framework;

  // D is 0 and the lag is one epoch over the bound.
  framework.SetGlobalEpoch(Logger::kMaxLagEpochs + 1);
  std::atomic<bool> entered{false};
  std::atomic<EpochNumber> durable_at_return{0};
  std::thread waiter([&] {
    entered = true;
    logger.WaitMaxLag(framework);
    durable_at_return = logger.GetDurableEpoch();
  });

  // E moves only once the waiter is parked, which is what the sleep buys.
  while (!entered.load()) std::this_thread::yield();
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  // The floor the waiter entered on no longer releases it: D reaches 1 while
  // the bound now asks for 3.
  framework.SetGlobalEpoch(Logger::kMaxLagEpochs + 3);
  logger.RequestFlush(1);
  ASSERT_EQ(logger.WaitUntilDurable(1, Logger::Deadline::max()),
            Logger::WaitResult::kDurable);
  logger.RequestFlush(3);
  waiter.join();
  EXPECT_GE(durable_at_return.load(), 3u);

  logger.Stop();
}

TEST_F(LoggerDurabilityTest, WaitMaxLagEndsWhenTheLoggerStops) {
  Logger logger(config_);
  ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
  logger.Start();
  // The epoch thread stays parked; SetGlobalEpoch moves E by hand.
  helios::storage::epoch::Framework framework;

  // D is 0 and the lag is one epoch over the bound: the waiter blocks.
  framework.SetGlobalEpoch(Logger::kMaxLagEpochs + 1);
  std::thread waiter([&] { logger.WaitMaxLag(framework); });
  logger.Stop();
  waiter.join();

  // A later wait on a stopped logger does not block either.
  logger.WaitMaxLag(framework);
}

TEST_F(LoggerDurabilityTest, WaitersWakeAtEpochGranularity) {
  Logger logger(config_);
  ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
  logger.Start();

  logger.Enqueue(MakePrimaryRecord("alice", 5));
  logger.Enqueue(MakePrimaryRecord("bob", 7));

  // A waiter on another thread takes a deadline: an unbounded one would turn
  // a failed assertion below into a test that never ends, because the
  // future's destructor joins it.
  auto spawn_waiter = [&logger](EpochNumber epoch) {
    return std::async(std::launch::async, [&logger, epoch] {
      return logger.WaitUntilDurable(
          epoch, std::chrono::steady_clock::now() + kTestTimeout);
    });
  };
  auto first = spawn_waiter(5);
  auto second = spawn_waiter(5);
  auto later = spawn_waiter(7);

  logger.RequestFlush(5);
  ASSERT_EQ(first.wait_for(kTestTimeout), std::future_status::ready);
  ASSERT_EQ(second.wait_for(kTestTimeout), std::future_status::ready);
  EXPECT_EQ(first.get(), Logger::WaitResult::kDurable);
  EXPECT_EQ(second.get(), Logger::WaitResult::kDurable);
  // Epoch 7 is not covered by a flush through 5.
  EXPECT_EQ(later.wait_for(std::chrono::milliseconds(200)),
            std::future_status::timeout);

  logger.RequestFlush(7);
  ASSERT_EQ(later.wait_for(kTestTimeout), std::future_status::ready);
  EXPECT_EQ(later.get(), Logger::WaitResult::kDurable);
  logger.Stop();
}

// The report a Sync commit waits for cannot be given while the
// fdatasync that would earn it is still running. Holding the syscall makes the
// order observable rather than merely likely.
TEST_F(LoggerDurabilityTest, SyncReportFollowsTheFdatasync) {
  std::mutex mutex;
  std::condition_variable held;
  bool inside_fdatasync = false;
  bool released = false;

  WalIo io = WalIo::Posix();
  auto posix_fdatasync = io.fdatasync;
  io.fdatasync = [&](int fd) {
    std::unique_lock<std::mutex> lock(mutex);
    inside_fdatasync = true;
    held.notify_all();
    held.wait(lock, [&] { return released; });
    lock.unlock();
    return posix_fdatasync(fd);
  };

  Logger logger(config_, io);
  std::atomic<bool> committer_started{false};
  std::future<void> committer;

  // Releases a held fdatasync and drains the logger thread on every exit:
  // an assertion failure would otherwise leave the committer waiting forever,
  // and the future's destructor would block before ~Logger could wake it.
  // Declared after the future so unwinding runs the guard first; the drain
  // wakes the committer with either the durable epoch or the stopped state.
  struct ReleaseOnExit {
    Logger &logger;
    std::mutex &mutex;
    std::condition_variable &held;
    bool &released;
    ~ReleaseOnExit() {
      {
        std::lock_guard<std::mutex> lock(mutex);
        released = true;
      }
      held.notify_all();
      logger.Stop();
    }
  } release_on_exit{logger, mutex, held, released};

  ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
  logger.Start();

  logger.Enqueue(MakePrimaryRecord("alice", 3));
  committer = std::async(std::launch::async, [&logger, &committer_started] {
    committer_started.store(true);
    logger.AwaitCommitDurability(3, true);
  });
  // The timeout probe below measures the wait, not thread startup: flush only
  // once the committer thread is provably running.
  while (!committer_started.load()) std::this_thread::yield();
  logger.RequestFlush(3);

  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(
        held.wait_for(lock, kTestTimeout, [&] { return inside_fdatasync; }));
  }
  EXPECT_EQ(committer.wait_for(std::chrono::milliseconds(200)),
            std::future_status::timeout);
  EXPECT_EQ(logger.GetDurableEpoch(), 0u);

  {
    std::lock_guard<std::mutex> lock(mutex);
    released = true;
  }
  held.notify_all();

  ASSERT_EQ(committer.wait_for(kTestTimeout), std::future_status::ready);
  committer.get();
  EXPECT_EQ(logger.GetDurableEpoch(), 3u);
  logger.Stop();
}

// With the fail-stop armed, a write failure ends the process by abort: under
// Async nobody waits on the durable epoch, and a process that carried on would
// keep reporting commits that exist only in memory. The rest of this file
// constructs loggers without arming: there an I/O failure surfaces as
// WaitResult::kFailed instead of ending the process.
TEST_F(LoggerDurabilityTest, ArmedFailStopEndsTheProcessOnFdatasyncFailure) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";

  WalIo io = WalIo::Posix();
  io.fdatasync = [](int) {
    errno = EIO;
    return -1;
  };

  // A logger thread started in the parent would not survive the death-test
  // fork.
  // Create and arm the logger in the child, as Database does before Start.
  EXPECT_EXIT(
      {
        Logger logger(config_, io);
        // Leaving early ends the child with an exit status the death test
        // reports, rather than passing on a failure of the setup.
        if (logger.Recover().status != Logger::RecoveryStatus::kOk) return;
        logger.SetFailStop();
        logger.Start();
        logger.Enqueue(MakePrimaryRecord("alice", 3));
        logger.RequestFlush(3);
        std::this_thread::sleep_for(kTestTimeout);
      },
      ::testing::KilledBySignal(SIGABRT), "");
}

TEST_F(LoggerDurabilityTest, RecordsAboveTheTargetAreCarriedForward) {
  {
    Logger logger(config_);
    ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
    logger.Start();
    logger.Enqueue(MakePrimaryRecord("alice", 4));
    logger.Enqueue(MakePrimaryRecord("bob", 9));
    logger.RequestFlush(4);
    ASSERT_EQ(logger.WaitUntilDurable(4, Logger::Deadline::max()),
              Logger::WaitResult::kDurable);
    logger.RequestFlush(9);
    ASSERT_EQ(logger.WaitUntilDurable(9, Logger::Deadline::max()),
              Logger::WaitResult::kDurable);
    logger.Stop();
  }

  // Both epochs must be present, in order, after reopening.
  helios::storage::wal::Wal wal(config_.work_dir,
                                helios::storage::wal::WalIo::Posix(),
                                config_.wal_segment_bytes);
  LogRecords records;
  const auto scan = wal.Scan(0, [&records](const LogRecords &batch) {
    records.insert(records.end(), batch.begin(), batch.end());
  });
  ASSERT_EQ(scan.status, helios::storage::wal::WalScanResult::Status::kOk);
  EXPECT_EQ(scan.last_epoch, 9u);
  ASSERT_EQ(records.size(), 2u);
  EXPECT_EQ(records[0].epoch, 4u);
  EXPECT_EQ(records[1].epoch, 9u);
}

TEST_F(LoggerDurabilityTest, StopWakesEveryWaiter) {
  Logger logger(config_);
  ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
  logger.Start();

  auto first = std::async(std::launch::async, [&logger] {
    return logger.WaitUntilDurable(
        11, std::chrono::steady_clock::now() + kTestTimeout);
  });
  auto second = std::async(std::launch::async, [&logger] {
    return logger.WaitUntilDurable(
        12, std::chrono::steady_clock::now() + kTestTimeout);
  });
  // Both are inside the wait, rather than merely started, when the stop
  // arrives: neither epoch is durable, so neither may be ready.
  ASSERT_EQ(first.wait_for(std::chrono::milliseconds(50)),
            std::future_status::timeout);
  ASSERT_EQ(second.wait_for(std::chrono::milliseconds(50)),
            std::future_status::timeout);

  logger.Stop();
  ASSERT_EQ(first.wait_for(kTestTimeout), std::future_status::ready);
  ASSERT_EQ(second.wait_for(kTestTimeout), std::future_status::ready);
  EXPECT_EQ(first.get(), Logger::WaitResult::kStopped);
  EXPECT_EQ(second.get(), Logger::WaitResult::kStopped);
}

TEST_F(LoggerDurabilityTest,
       FdatasyncFailureHoldsTheDurableEpochAndFailsWaiters) {
  WalIo io = WalIo::Posix();
  io.fdatasync = [](int) {
    errno = EIO;
    return -1;
  };

  Logger logger(config_, io);
  ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
  logger.Start();

  logger.Enqueue(MakePrimaryRecord("alice", 3));
  auto waiting = std::async(std::launch::async, [&logger] {
    return logger.WaitUntilDurable(
        3, std::chrono::steady_clock::now() + kTestTimeout);
  });
  ASSERT_EQ(waiting.wait_for(std::chrono::milliseconds(50)),
            std::future_status::timeout);

  logger.RequestFlush(3);
  ASSERT_EQ(waiting.wait_for(kTestTimeout), std::future_status::ready);
  EXPECT_EQ(waiting.get(), Logger::WaitResult::kFailed);
  // The durable epoch must not move: durability was never confirmed, whatever
  // bytes may have landed.
  EXPECT_EQ(logger.GetDurableEpoch(), 0u);

  // A waiter arriving after the failure learns of it rather than blocking.
  EXPECT_EQ(logger.WaitUntilDurable(3, Logger::Deadline::max()),
            Logger::WaitResult::kFailed);
  logger.Stop();
}

TEST_F(LoggerDurabilityTest, WriteFailureFailsWaiters) {
  WalIo io = WalIo::Posix();
  io.pwritev = [](int, const iovec *, int, off_t) -> ssize_t {
    errno = EIO;
    return -1;
  };

  Logger logger(config_, io);
  ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
  logger.Start();

  logger.Enqueue(MakePrimaryRecord("alice", 3));
  logger.RequestFlush(3);
  EXPECT_EQ(logger.WaitUntilDurable(3, Logger::Deadline::max()),
            Logger::WaitResult::kFailed);
  EXPECT_EQ(logger.GetDurableEpoch(), 0u);
  logger.Stop();
}

TEST_F(LoggerDurabilityTest, TimeoutIsReportedWhenNothingIsScheduled) {
  Logger logger(config_);
  ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
  logger.Start();

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
  EXPECT_EQ(logger.WaitUntilDurable(42, deadline),
            Logger::WaitResult::kTimedOut);
  logger.Stop();
}

TEST_F(LoggerDurabilityTest, StopDrainsWhatWasAlreadyClosed) {
  {
    Logger logger(config_);
    ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
    logger.Start();
    logger.Enqueue(MakePrimaryRecord("alice", 6));
    logger.RequestFlush(6);
    // Stop without waiting: the drain must still write epoch 6.
    logger.Stop();
    EXPECT_EQ(logger.GetDurableEpoch(), 6u);
  }

  helios::storage::wal::Wal wal(config_.work_dir,
                                helios::storage::wal::WalIo::Posix(),
                                config_.wal_segment_bytes);
  const auto scan = wal.Scan();
  ASSERT_EQ(scan.status, helios::storage::wal::WalScanResult::Status::kOk);
  EXPECT_EQ(scan.last_epoch, 6u);
}

TEST_F(LoggerDurabilityTest, RecoverReportsTheDurableEpochOfAnExistingLog) {
  {
    Logger logger(config_);
    ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
    logger.Start();
    logger.Enqueue(MakePrimaryRecord("alice", 8));
    logger.RequestFlush(8);
    ASSERT_EQ(logger.WaitUntilDurable(8, Logger::Deadline::max()),
              Logger::WaitResult::kDurable);
    logger.Stop();
  }

  Logger reopened(config_);
  std::vector<std::string> keys;
  helios::storage::wal::Recovery recovery;
  recovery.log = [&keys](const LogRecords &batch, unsigned) {
    for (const auto &record : batch) {
      for (const auto &write : record.writes) keys.push_back(write.key);
    }
  };
  const auto recovered = reopened.Recover(recovery);
  ASSERT_EQ(recovered.status, Logger::RecoveryStatus::kOk);
  EXPECT_EQ(recovered.durable_epoch, 8u);
  EXPECT_EQ(reopened.GetDurableEpoch(), 8u);
  ASSERT_EQ(keys.size(), 1u);
  EXPECT_EQ(keys[0], "alice");
}

// The epoch a server resumes at must stay below the high-water mark, past which
// epochs would wrap and compare in the wrong order.
TEST_F(LoggerDurabilityTest, DatabaseRefusesALogThatEndsAtTheHighWaterMark) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  // A record without writes, so that nothing else stops the recovery.
  LogRecord record;
  record.epoch = helios::storage::epoch::Framework::kEpochHighWater - 1;
  PackedLogRecord packed{record.epoch, {}};
  msgpack::pack(packed, record);
  {
    Logger logger(config_);
    ASSERT_EQ(logger.Recover().status, Logger::RecoveryStatus::kOk);
    logger.Start();
    logger.Enqueue(std::move(packed));
    logger.RequestFlush(record.epoch);
    logger.Stop();
  }
  ASSERT_EQ(Logger(config_).Recover().durable_epoch, record.epoch);
  EXPECT_EXIT(
      {
        helios::storage::Database db(config_);
        _exit(0);
      },
      ::testing::ExitedWithCode(EXIT_FAILURE), "");
}

}  // namespace

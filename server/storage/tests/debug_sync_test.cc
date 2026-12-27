/**
 * @file server/storage/tests/debug_sync_test.cc
 * The synchronization points: an armed point blocks until released, an
 * unarmed one falls through, and a broken pipe is a failure.
 */

#include "util/debug_sync.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <chrono>
#include <future>
#include <string>

#include "sync_point.h"

namespace {

constexpr auto kTestTimeout = std::chrono::seconds(5);

class DebugSyncTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() { keep_sync_facility_armed(); }

  ArmedSyncPoints points_;
};

TEST_F(DebugSyncTest, ArriveAndWaitBlocksUntilReleased) {
  Pipe arrived;
  Pipe release;
  points_.arm("HELIOS_DEBUG_SYNC_TEST_HANDSHAKE",
              arrive_and_wait(arrived, release));

  auto reached = std::async(std::launch::async,
                            [] { HELIOS_DEBUG_SYNC("test.handshake"); });
  ReleaseOnExit always_release{release.write_fd()};

  ASSERT_TRUE(wait_readable(arrived.read_fd(), kTestTimeout));
  char announcement = 0;
  ASSERT_EQ(::read(arrived.read_fd(), &announcement, 1), 1);
  EXPECT_EQ(reached.wait_for(std::chrono::milliseconds(200)),
            std::future_status::timeout);

  ASSERT_EQ(::write(release.write_fd(), "r", 1), 1);
  ASSERT_EQ(reached.wait_for(kTestTimeout), std::future_status::ready);
  reached.get();
}

TEST_F(DebugSyncTest, LookupMissFallsThrough) {
  points_.arm("HELIOS_DEBUG_SYNC_TEST_NOT_ARMED_SUFFIX", "invalid");
  HELIOS_DEBUG_SYNC("test.not_armed");
}

TEST_F(DebugSyncTest, SleepWaitsTheConfiguredMs) {
  points_.arm("HELIOS_DEBUG_SYNC_TEST_SLEEP", "sleep:120");
  auto start = std::chrono::steady_clock::now();
  HELIOS_DEBUG_SYNC("test.sleep");
  EXPECT_GE(std::chrono::steady_clock::now() - start,
            std::chrono::milliseconds(100));
}

TEST_F(DebugSyncTest, ClosedReleasePipeIsAFailure) {
  Pipe arrived;
  Pipe release;
  points_.arm("HELIOS_DEBUG_SYNC_TEST_EOF", arrive_and_wait(arrived, release));
  release.close_write();

  // Read of a pipe with no writer returns 0. Continuing would run the code
  // after the point as if the observer had released it.
  EXPECT_DEATH(HELIOS_DEBUG_SYNC("test.eof"), "was never released");
}

TEST_F(DebugSyncTest, BrokenArrivalPipeIsAFailure) {
  Pipe arrived;
  Pipe release;
  points_.arm("HELIOS_DEBUG_SYNC_TEST_NO_READER",
              arrive_and_wait(arrived, release));
  arrived.close_read();

  // With no reader, write raises SIGPIPE; the point must still die through
  // its own diagnostic rather than the signal's default action.
  EXPECT_DEATH(HELIOS_DEBUG_SYNC("test.no_reader"),
               "could not announce arrival");
}

TEST_F(DebugSyncTest, AnUnusableDescriptorIsAFailure) {
  // The descriptors must not exist in this process, or the death would be
  // about something other than announcement failure.
  ASSERT_EQ(::fcntl(987654, F_GETFD), -1);
  ASSERT_EQ(::fcntl(987655, F_GETFD), -1);
  points_.arm("HELIOS_DEBUG_SYNC_TEST_BAD_FD", "arrive_and_wait:987654:987655");
  EXPECT_DEATH(HELIOS_DEBUG_SYNC("test.bad_fd"), "could not announce arrival");
}

TEST_F(DebugSyncTest, MalformedActivationsAreFailures) {
  const std::string variable = "HELIOS_DEBUG_SYNC_TEST_MALFORMED";
  // A bad descriptor may also fail during I/O. Require the parser's error.
  struct InvalidAction {
    const char *action;
    const char *error;
  };
  const InvalidAction malformed[] = {
      {"arrive_and_wait:", "expected arrive_and_wait"},
      {"arrive_and_wait:3", "expected arrive_and_wait"},
      {"arrive_and_wait:3:4:5", "expected arrive_and_wait"},
      {"arrive_and_wait:-0:4", "expected arrive_and_wait"},
      {"arrive_and_wait:3:+4", "expected arrive_and_wait"},
      {"arrive_and_wait:2147483648:4", "expected arrive_and_wait"},
      {"arrive_and_wait:3:2147483648", "expected arrive_and_wait"},
      {"sleep:", "expected sleep"},
      {"sleep: 5", "expected sleep"},
      {"sleep:-5", "expected sleep"},
      {"sleep:1junk", "expected sleep"},
      {"sleep:99999999999999999999", "expected sleep"},
      {"hold_forever", "unknown action"},
      {"", "unknown action"},
  };
  for (const auto &[action, error] : malformed) {
    points_.arm(variable, action);
    EXPECT_DEATH(HELIOS_DEBUG_SYNC("test.malformed"), error) << action;
  }
}

}  // namespace

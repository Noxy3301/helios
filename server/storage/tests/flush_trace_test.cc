/**
 * @file server/storage/tests/flush_trace_test.cc
 * The flush census: what a dump writes, and how a second dump and an
 * unusable generation are handled.
 */

#include "wal/flush_trace.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/file.h>
#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "temp_dir.h"

namespace {

using helios::storage::wal::FlushTrace;

// The one data row of "<prefix>_meta.csv".
struct Meta {
  uint64_t generation = 0;
  uint64_t groups = 0;
  uint64_t closes = 0;
  uint64_t commits = 0;
};

Meta ReadMeta(const std::string &prefix) {
  Meta meta;
  const std::string path = prefix + "_meta.csv";
  std::ifstream file(path);
  EXPECT_TRUE(file.is_open()) << path;
  std::string header;
  std::getline(file, header);
  std::string line;
  if (!std::getline(file, line)) {
    ADD_FAILURE() << path << ": no data row";
    return meta;
  }
  std::istringstream row(line);
  std::vector<std::string> fields;
  for (std::string field; std::getline(row, field, ',');) {
    fields.emplace_back(std::move(field));
  }
  // generation, groups, group_drops, closes, close_drops, commits.
  if (fields.size() < 6) {
    ADD_FAILURE() << path << ": " << line;
    return meta;
  }
  meta.generation = std::stoull(fields[0]);
  meta.groups = std::stoull(fields[1]);
  meta.closes = std::stoull(fields[3]);
  meta.commits = std::stoull(fields[5]);
  return meta;
}

std::string ReadWholeFile(const std::string &path) {
  std::ifstream file(path, std::ios::binary);
  EXPECT_TRUE(file.is_open()) << path;
  std::ostringstream contents;
  contents << file.rdbuf();
  return contents.str();
}

// Records two flush groups and one epoch closure, then dumps them and exits.
// Runs inside a death-test child only: FlushTrace reads its enable switch at
// the first Instance() call, so the parent must never construct it.
void RecordAndDump(const std::string &prefix) {
  ASSERT_EQ(::setenv("HELIOS_FLUSH_TRACE", prefix.c_str(), 1), 0);
  auto &trace = FlushTrace::Instance();
  ASSERT_TRUE(trace.Enabled());

  trace.GroupCollectBegin(/*durable_before=*/0);
  trace.GroupCollectEnd();
  trace.GroupPack(/*begin=*/1, /*end=*/2, /*bytes=*/128, /*epochs=*/1);
  trace.GroupWrite(/*begin=*/2, /*end=*/3);
  trace.GroupSync(/*begin=*/3, /*end=*/4);
  trace.GroupPublish(/*target=*/1, /*enter=*/4, /*exit=*/5);

  trace.GroupCollectBegin(/*durable_before=*/1);
  trace.GroupCollectEnd();
  trace.GroupPack(/*begin=*/5, /*end=*/6, /*bytes=*/64, /*epochs=*/1);
  trace.GroupWrite(/*begin=*/6, /*end=*/7);
  trace.GroupSync(/*begin=*/7, /*end=*/8);
  trace.GroupPublish(/*target=*/2, /*enter=*/8, /*exit=*/9);

  trace.EpochClosed(/*closed=*/2, /*enter=*/0, /*exit=*/1);

  trace.Dump();
  _exit(0);
}

}  // namespace

TEST(FlushTraceTest, DumpWritesAManifestNamingExistingDataFiles) {
  TestHelper::TempDir dir;
  const std::string prefix = dir.path() + "/trace";
  EXPECT_EXIT(RecordAndDump(prefix), ::testing::ExitedWithCode(0), "");

  const Meta meta = ReadMeta(prefix);
  EXPECT_EQ(meta.groups, 2u);
  EXPECT_EQ(meta.closes, 1u);

  const std::string stem = prefix + "_g" + std::to_string(meta.generation);
  EXPECT_TRUE(std::filesystem::exists(stem + "_groups.csv"));
  EXPECT_TRUE(std::filesystem::exists(stem + "_closes.csv"));
  EXPECT_TRUE(std::filesystem::exists(stem + "_commits.csv"));
}

TEST(FlushTraceTest, ASecondDumpDoesNotReplaceTheFirstGeneration) {
  TestHelper::TempDir dir;
  const std::string prefix = dir.path() + "/trace";
  EXPECT_EXIT(RecordAndDump(prefix), ::testing::ExitedWithCode(0), "");

  const Meta first = ReadMeta(prefix);
  const std::string first_stem =
      prefix + "_g" + std::to_string(first.generation);
  const std::string first_groups = ReadWholeFile(first_stem + "_groups.csv");
  ASSERT_FALSE(first_groups.empty());

  // A second process, same prefix: its own FlushTrace claims the next
  // generation the filesystem does not already hold.
  EXPECT_EXIT(RecordAndDump(prefix), ::testing::ExitedWithCode(0), "");

  const Meta second = ReadMeta(prefix);
  EXPECT_GT(second.generation, first.generation);

  // The first generation's files are untouched by the second dump.
  EXPECT_TRUE(std::filesystem::exists(first_stem + "_groups.csv"));
  EXPECT_EQ(ReadWholeFile(first_stem + "_groups.csv"), first_groups);
}

TEST(FlushTraceTest, ALockedPrefixLeavesTracingDisabled) {
  TestHelper::TempDir dir;
  const std::string prefix = dir.path() + "/trace";

  // Stand in for another process already holding the prefix: the parent
  // takes the lock itself but still never constructs FlushTrace.
  const int lock_fd =
      ::open((prefix + ".lock").c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
  ASSERT_GE(lock_fd, 0);
  ASSERT_EQ(::flock(lock_fd, LOCK_EX | LOCK_NB), 0);

  EXPECT_EXIT(
      {
        ASSERT_EQ(::setenv("HELIOS_FLUSH_TRACE", prefix.c_str(), 1), 0);
        ASSERT_FALSE(FlushTrace::Instance().Enabled());
        _exit(0);
      },
      ::testing::ExitedWithCode(0), "");

  EXPECT_FALSE(std::filesystem::exists(prefix + "_meta.csv"));
  ::close(lock_fd);
}

TEST(FlushTraceTest, AnUnusableGenerationScanReleasesTheLock) {
  TestHelper::TempDir dir;
  const std::string prefix = dir.path() + "/trace";

  // A generation file that is a symlink to itself makes stat fail with
  // ELOOP: not ENOENT, so the scan reports the prefix unusable while the
  // lock file itself stays lockable.
  const std::string g0 = prefix + "_g0_groups.csv";
  ASSERT_EQ(::symlink(g0.c_str(), g0.c_str()), 0);

  EXPECT_EXIT(
      {
        ASSERT_EQ(::setenv("HELIOS_FLUSH_TRACE", prefix.c_str(), 1), 0);
        if (FlushTrace::Instance().Enabled()) _exit(1);
        // flock is per open file description, so a leaked construction-time
        // lock would still block this second descriptor in the same process.
        const int fd = ::open((prefix + ".lock").c_str(), O_RDWR);
        if (fd < 0) _exit(2);
        if (::flock(fd, LOCK_EX | LOCK_NB) != 0) _exit(3);
        _exit(0);
      },
      ::testing::ExitedWithCode(0), "");
}

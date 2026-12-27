/**
 * @file server/storage/tests/temp_dir.h
 * Private working directory for one test, shared across its restarts.
 */

#ifndef HELIOS_STORAGE_TESTS_TEMP_DIR_H
#define HELIOS_STORAGE_TESTS_TEMP_DIR_H

#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <string>

#include "helios/config.h"

namespace TestHelper {

class TempDir {
 public:
  TempDir() {
    path_ = std::filesystem::temp_directory_path() / "helios_XXXXXX";
    if (!::mkdtemp(path_.data())) throw std::runtime_error("mkdtemp failed");
  }
  ~TempDir() {
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
  }
  TempDir(const TempDir &) = delete;
  TempDir &operator=(const TempDir &) = delete;

  const std::string &path() const { return path_; }

  helios::storage::Config config() const {
    helios::storage::Config config;
    config.work_dir = path_ + "/logs";
    config.wal_segment_bytes = 1u << 20;
    return config;
  }

 private:
  std::string path_;
};

}  // namespace TestHelper

#endif  // HELIOS_STORAGE_TESTS_TEMP_DIR_H

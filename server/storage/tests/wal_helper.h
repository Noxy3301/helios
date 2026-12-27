/**
 * @file server/storage/tests/wal_helper.h
 * Collects the records replayed by a WAL scan.
 */

#ifndef HELIOS_STORAGE_TESTS_WAL_HELPER_H
#define HELIOS_STORAGE_TESTS_WAL_HELPER_H

#include "wal/wal.h"

namespace TestHelper {

struct RecordScan : helios::storage::wal::WalScanResult {
  helios::storage::wal::LogRecords records;
};

inline RecordScan scan_records(helios::storage::wal::Wal &wal,
                               helios::storage::EpochNumber min_epoch = 0,
                               helios::storage::wal::WalPosition start = {}) {
  RecordScan scan;
  helios::storage::wal::WalScanResult &result = scan;
  result = wal.Scan(
      min_epoch,
      [&scan](const helios::storage::wal::LogRecords &batch) {
        scan.records.insert(scan.records.end(), batch.begin(), batch.end());
      },
      start);
  return scan;
}

}  // namespace TestHelper

#endif  // HELIOS_STORAGE_TESTS_WAL_HELPER_H

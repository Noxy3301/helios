// Modified for Helios.

/**
 * @file server/storage/src/wal/log_record.h
 * The epoch-tagged group of writes persisted on the log.
 */

#ifndef HELIOS_STORAGE_SRC_WAL_LOG_RECORD_H
#define HELIOS_STORAGE_SRC_WAL_LOG_RECORD_H

#include <cstdint>
#include <msgpack.hpp>
#include <string>
#include <string_view>
#include <vector>

#include "silo/tidword.h"
#include "util/epoch.h"

namespace helios::storage {
namespace wal {

enum class SecondaryIndexOp : uint8_t {
  kNone = 0,    // a primary row, which names no secondary index
  kInsert = 1,  // one primary key joins the key's list
  kDelete = 2,  // one primary key leaves it
};

/**
 * @brief An epoch-tagged group of writes, as it is persisted.
 *
 * @details A commit emits one when it has writes to log, tagged with its
 * commit epoch.
 *
 * @note Lives at namespace scope rather than inside Logger so that
 * persistence code can name it without depending on the logger interface.
 */
struct LogRecord {
  /**
   * @brief One recorded write, primary or secondary.
   *
   * @details `table_id` is the table's catalog id. A `secondary_op` of kNone
   * marks a primary row, whose payload is `buffer`. Otherwise the write
   * belongs to the secondary index of catalog id `index_id`, and
   * `secondary_op` says how to read it: kInsert and kDelete carry one key in
   * `secondary_primary_key`.
   */
  struct Write {
    std::string key;
    std::string buffer;
    Tidword transaction_id;
    uint32_t table_id = 0;
    uint32_t index_id = 0;
    SecondaryIndexOp secondary_op = SecondaryIndexOp::kNone;
    std::string secondary_primary_key;
    MSGPACK_DEFINE(key, buffer, transaction_id, table_id, index_id,
                   secondary_op, secondary_primary_key);
  };

  EpochNumber epoch = 0;
  std::vector<Write> writes;
  MSGPACK_DEFINE(epoch, writes);
};

using LogRecords = std::vector<LogRecord>;

/**
 * @brief One checkpoint chunk, as views into it.
 *
 * @details `table_id` is the table's catalog id. An `index_id` of 0 marks
 * primary rows, whose bytes are each entry's `value`. Otherwise each `value` is
 * the one primary key that an entry of the secondary index of catalog id
 * `index_id` holds under `key`.
 */
struct CheckpointChunk {
  struct Entry {
    std::string_view key;
    Tidword transaction_id;
    std::string_view value;
  };

  uint32_t table_id = 0;
  uint32_t index_id = 0;
  std::vector<Entry> entries;
};

/**
 * @brief One LogRecord as msgpack packs it, and its epoch.
 */
struct PackedLogRecord {
  EpochNumber epoch = 0;
  std::string bytes;

  // The msgpack stream interface: packing into a record appends to `bytes`.
  void write(const char *buf, size_t len) { bytes.append(buf, len); }
};

using PackedLogRecords = std::vector<PackedLogRecord>;

}  // namespace wal
}  // namespace helios::storage

MSGPACK_ADD_ENUM(helios::storage::wal::SecondaryIndexOp);

#endif  // HELIOS_STORAGE_SRC_WAL_LOG_RECORD_H

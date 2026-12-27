// key_pack.cc
// Helios Storage Engine: MySQL index key <-> Helios key/range packing.
// Handler members delegate to the free functions in this module.

#include "storage/helios/ha_helios.hh"

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <limits>
#include <mutex>
#include <optional>
#include <sstream>
#include <string_view>
#include <vector>

#include "helios_field_types.h"
#include "helios.pb.h"
#include "my_base.h"
#include "my_dbug.h"
#include "mysql/plugin.h"
#include "mysqld_error.h"
#include "sql/field.h"
#include "sql/item.h"
#include "sql/item_cmpfunc.h"
#include "sql/item_func.h"
#include "sql/sql_class.h"
#include "key_pack.hh"

namespace key_pack {

size_t raw_part_width(const KEY_PART_INFO &kp) {
  if (kp.null_bit != 0) return 0;
  switch (kp.field->real_type()) {
    case MYSQL_TYPE_TINY:
    case MYSQL_TYPE_SHORT:
    case MYSQL_TYPE_INT24:
    case MYSQL_TYPE_LONG:
    case MYSQL_TYPE_LONGLONG:
    case MYSQL_TYPE_FLOAT:
    case MYSQL_TYPE_DOUBLE:
    case MYSQL_TYPE_NEWDECIMAL:
    case MYSQL_TYPE_YEAR:
    case MYSQL_TYPE_NEWDATE:
    case MYSQL_TYPE_TIME2:
    case MYSQL_TYPE_DATETIME2:
    case MYSQL_TYPE_TIMESTAMP2:
    case MYSQL_TYPE_ENUM:
    case MYSQL_TYPE_SET:
      return kp.field->pack_length();
    default:
      return 0;
  }
}

/// The bytes of a part with a raw_part_width, which sort as its values do.
static std::string sort_key(Field *field, const uchar *data) {
  std::string key(field->pack_length(), '\0');
  uchar *const row = field->field_ptr();
  field->set_field_ptr(const_cast<uchar *>(data));
  field->make_sort_key(pointer_cast<uchar *>(key.data()), key.size());
  field->set_field_ptr(row);
  return key;
}

void append_key_part(std::string &out, const KEY_PART_INFO &kp, bool is_null,
                     HeliosFieldType type, const std::string &payload) {
  if (raw_part_width(kp) != 0) {
    out += payload;
    return;
  }

  const size_t max_payload_length = std::numeric_limits<uint16_t>::max();
  size_t copy_length = std::min(payload.size(), max_payload_length);

  if (payload.size() > max_payload_length) {
    std::cerr << "[Helios][pack_key] payload truncated: length="
              << payload.size() << std::endl;
  }

  out.reserve(out.size() + 5 + copy_length);
  out.push_back(
      static_cast<char>(is_null ? kKeyMarkerNull : kKeyMarkerNotNull));
  out.push_back(static_cast<char>(
      type == HeliosFieldType::HELIOS_STRING ? kKeyTypeString : kKeyTypeOther));

  if (type == HeliosFieldType::HELIOS_STRING) {
    // STRING: the payload with each 00 escaped as 00 FF, then 00 00. A part
    // ends at its first 00 00, and parts sort as their payloads do.
    for (const char c : payload) {
      out.push_back(c);
      if (c == '\0') out.push_back('\xff');
    }
    out.append(2, '\0');
  } else {
    // OTHER, which is BIT: length first, then payload
    uint16_t length_field = static_cast<uint16_t>(copy_length);
    out.push_back(static_cast<char>((length_field >> 8) & 0xFF));
    out.push_back(static_cast<char>(length_field & 0xFF));

    if (copy_length > 0) {
      out.append(payload.data(), copy_length);
    }
  }
}

/**
 * @brief The end key of the prefix range [prefix, end): the next lexicographic
 * key, or the scan-end sentinel when every byte is 0xFF and the range is
 * unbounded above.
 */
std::string build_prefix_range_end(const std::string &prefix) {
  std::string end = prefix;
  for (size_t i = end.size(); i-- > 0;) {
    unsigned char byte = static_cast<unsigned char>(end[i]);
    if (byte != 0xFF) {
      end[i] = static_cast<char>(byte + 1);
      end.resize(i + 1);
      return end;
    }
  }
  return scan_end_sentinel();
}

}  // namespace key_pack

std::string ha_helios::build_prefix_range_end(const std::string &prefix) {
  return key_pack::build_prefix_range_end(prefix);
}

std::string ha_helios::pack_key_from_field(const KEY_PART_INFO &kp,
                                           Field *field) {
  const bool is_null = field->is_null();
  const HeliosFieldType helios_type =
      convert_mysql_type_to_helios(field->type());

  std::string payload;

  if (key_pack::raw_part_width(kp) != 0) {
    payload = key_pack::sort_key(field, field->field_ptr());
  } else if (!is_null) {
    switch (helios_type) {
    case HeliosFieldType::HELIOS_STRING: {
      String buffer;
      field->val_str(&buffer, &buffer);
      payload = key_pack::string_weights(
          kp, pointer_cast<const uchar *>(buffer.ptr()), buffer.length());
      break;
    }

    case HeliosFieldType::HELIOS_OTHER:
    default: {
      String buffer;
      field->val_str(&buffer, &buffer);
      payload.assign(buffer.c_ptr(), buffer.length());
      break;
    }
    }
  }

  std::string packed;
  key_pack::append_key_part(packed, kp, is_null, helios_type, payload);
  return packed;
}

std::string ha_helios::build_secondary_key_from_row(const uchar *row_buffer,
                                                       const KEY &key_info) {
  // Temporarily set read_set to include all columns
  my_bitmap_map *org_bitmap = tmp_use_all_columns(table, table->read_set);

  // Calculate the offset between row_buffer and record[0]
  ptrdiff_t offset = row_buffer - table->record[0];

  // Construct the secondary key
  std::string secondary_key;
  for (uint part_idx = 0; part_idx < key_info.user_defined_key_parts;
       part_idx++) {
    auto key_part = key_info.key_part[part_idx];
    Field *field = table->field[key_part.fieldnr - 1];

    // Adjust the Field pointer to match row_buffer
    field->move_field_offset(offset);

    // Pack each key part and concatenate
    secondary_key += pack_key_from_field(key_part, field);

    // Restore the Field pointer back to original position
    field->move_field_offset(-offset);
  }

  // Restore the original read_set
  tmp_restore_column_map(table->read_set, org_bitmap);

  return secondary_key;
}

void ha_helios::store_primary_key_in_ref(const std::string &primary_key) {
  if (table == nullptr || table->s == nullptr || ref == nullptr) {
    return;
  }

  const size_t ref_length_local = ref_length;
  if (ref_length_local < sizeof(uint16_t)) {
    return;
  }

  if (primary_key.size() > std::numeric_limits<uint16_t>::max()) {
    std::cerr << "[Helios][position] primary key length exceeds uint16_t: "
              << primary_key.size() << std::endl;
    return;
  }

  const size_t payload_capacity = ref_length_local - sizeof(uint16_t);
  if (primary_key.size() > payload_capacity) {
    std::cerr
        << "[Helios][position] primary key length exceeds ref capacity: "
        << primary_key.size() << " > " << payload_capacity << std::endl;
    return;
  }

  const uint16_t key_length = static_cast<uint16_t>(primary_key.size());
  std::memcpy(ref, &key_length, sizeof(uint16_t));

  if (key_length > 0) {
    std::memcpy(ref + sizeof(uint16_t), primary_key.data(), key_length);
  }

  const size_t remaining = payload_capacity - key_length;
  if (remaining > 0) {
    std::memset(ref + sizeof(uint16_t) + key_length, 0, remaining);
  }
}

std::string ha_helios::extract_primary_key_from_ref(const uchar *pos) const {
  if (pos == nullptr || table == nullptr || table->s == nullptr) {
    return {};
  }

  const size_t ref_length_local = ref_length;
  if (ref_length_local < sizeof(uint16_t)) {
    return {};
  }

  uint16_t key_length = 0;
  std::memcpy(&key_length, pos, sizeof(uint16_t));

  if (key_length == 0) {
    return {};
  }

  if (sizeof(uint16_t) + key_length > ref_length_local) {
    return {};
  }

  std::string key(reinterpret_cast<const char *>(pos + sizeof(uint16_t)),
                  key_length);

  return key;
}

// Hidden primary keys are reserved a block at a time, sized to the statement
// when MySQL estimates its rows. NDB Cluster prefetches the same default.
static constexpr uint32_t kHiddenKeyRangeSize = 1000;
// Mirrors HiddenKeyAllocator::kMaxCount, which the plugin cannot include
static constexpr uint32_t kHiddenKeyMaxRange = 65536;

std::string ha_helios::pack_hidden_primary_key(uint64_t row_id) const {
  std::ostringstream oss;
  oss << std::hex << std::setw(16) << std::setfill('0') << row_id;
  return oss.str();
}

namespace {

// A rejection the storage server will repeat: retrying can only spin on it
int reject_hidden_key(THD *thd, HeliosTransaction *tx,
                      const std::string &reason) {
  // The handler layer turns the return code into ER_AUTOINC_READ_FAILED, whose
  // text has no room for the cause, so the cause rides along as a warning.
  if (thd != nullptr) {
    push_warning_printf(thd, Sql_condition::SL_WARNING, ER_AUTOINC_READ_FAILED,
                        "Helios could not reserve a hidden primary key: %s",
                        reason.c_str());
    thd_mark_transaction_to_rollback(thd, 1);
  }
  if (tx != nullptr) tx->set_status_to_abort();
  return HA_ERR_AUTOINC_READ_FAILED;
}

}  // namespace

int ha_helios::generate_hidden_primary_key(HeliosTransaction *tx,
                                              std::string *key) {
  if (share == nullptr) {
    share = get_share();
  }

  auto *proxy = get_proxy();
  std::lock_guard<std::mutex> lock(share->hidden_keys.mutex);
  // A range from an earlier server run may overlap what the restarted server
  // hands out. A session that does not know the run (token 0) or whose run
  // differs from the range's reserves again.
  const uint64_t token = proxy->storage_boot_token();
  const bool spent = share->hidden_keys.next >= share->hidden_keys.end;
  if (spent || token == 0 || token != share->hidden_keys.boot_token) {
    const uint64_t remaining = bulk_insert_rows_ > bulk_insert_generated_
                                   ? bulk_insert_rows_ - bulk_insert_generated_
                                   : 0;
    const uint32_t count = std::max<uint64_t>(
        kHiddenKeyRangeSize, std::min<uint64_t>(kHiddenKeyMaxRange, remaining));
    const auto reserved = proxy->db_allocate_hidden_keys(db_table_name, count);
    if (!reserved.ok) {
      if (reserved.permanent) {
        return reject_hidden_key(ha_thd(), tx, reserved.error);
      }
      if (tx != nullptr) {
        if (reserved.transport_error) {
          tx->mark_transport_error();
        } else {
          tx->set_status_to_abort();
        }
      }
      return abort_errno(tx);
    }
    // A live range of the same run keeps serving until it is spent: this
    // reservation was only needed to learn which run answered.
    if (share->hidden_keys.next >= share->hidden_keys.end ||
        reserved.boot_token != share->hidden_keys.boot_token) {
      share->hidden_keys.next = reserved.first_id;
      share->hidden_keys.end = reserved.first_id + count;
      share->hidden_keys.boot_token = reserved.boot_token;
    }
  }

  ++bulk_insert_generated_;
  *key = pack_hidden_primary_key(share->hidden_keys.next++);
  return 0;
}

int ha_helios::extract_key(const uchar *buf, HeliosTransaction *tx,
                              std::string *key) {
  if (is_primary_key_exists()) {
    *key = extract_key_from_mysql(buf);
    return 0;
  }
  return generate_hidden_primary_key(tx, key);
}

std::string ha_helios::extract_key_from_mysql(const uchar *row_buffer) {
  std::string complete_key;

  // Guard: return empty if no explicit primary key exists
  if (!is_primary_key_exists() || key_part == nullptr || num_key_parts == 0) {
    return complete_key;
  }

  my_bitmap_map *org_bitmap = tmp_use_all_columns(table, table->read_set);
  ptrdiff_t offset = row_buffer - table->record[0];

  for (size_t i = 0; i < num_key_parts; ++i) {
    auto field_index = key_part[i].fieldnr - 1;
    Field *field = table->field[field_index];

    field->move_field_offset(offset);
    complete_key += pack_key_from_field(key_part[i], field);
    field->move_field_offset(-offset);
  }

  tmp_restore_column_map(table->read_set, org_bitmap);

  return complete_key;
}

namespace key_pack {

/**
 * @brief Convert a MySQL composite key into the sortable key format: the key
 * parts named by keypart_map, each packed by its type, concatenated.
 */
std::string pack_key(TABLE *table, uint key_index, const uchar *key,
                     key_part_map keypart_map) {
  KEY *key_info = &table->key_info[key_index];
  std::string result;
  const uchar *key_ptr = key;

  // Process each key part sequentially
  for (uint i = 0; i < key_info->user_defined_key_parts; i++) {
    // Check if this key part is used in the query
    if (!((keypart_map >> i) & 1)) {
      break; // Remaining parts are not used (prefix scan)
    }

    KEY_PART_INFO *kp = &key_info->key_part[i];
    Field *field = kp->field;
    bool is_null = false;
    if (kp->null_bit) {
      is_null = (*key_ptr != 0);
      key_ptr++; // Skip NULL flag byte

      if (is_null) {
        key_ptr += (kp->store_length - 1);
        append_key_part(result, *kp, true,
                        convert_mysql_type_to_helios(field->type()),
                        std::string());
        continue;
      }
    }

    uint data_len = kp->length;
    const uchar *data_ptr = key_ptr;

    if (kp->key_part_flag & HA_VAR_LENGTH_PART) {
      data_len = uint2korr(data_ptr);
      data_ptr += 2; // Skip length prefix
      key_ptr = data_ptr;
    }

    const HeliosFieldType helios_type =
        convert_mysql_type_to_helios(field->type());

    std::string payload;
    if (raw_part_width(*kp) != 0) {
      payload = sort_key(field, data_ptr);
    } else if (helios_type == HeliosFieldType::HELIOS_STRING) {
      payload = string_weights(*kp, data_ptr, data_len);
    } else {
      payload.assign(reinterpret_cast<const char *>(data_ptr), data_len);
    }

    append_key_part(result, *kp, false, helios_type, payload);

    key_ptr += kp->length;
  }

  return result;
}

std::string string_weights(const KEY_PART_INFO &kp, const uchar *s,
                           size_t len) {
  const Field *field = kp.field;
  const CHARSET_INFO *cs = field->charset();
  const uint nchars = kp.length / cs->mbmaxlen;
  len = std::min(len, my_charpos(cs, s, s + len, nchars));
  if (cs->pad_attribute == NO_PAD && field->type() == MYSQL_TYPE_STRING) {
    len = cs->cset->lengthsp(cs, pointer_cast<const char *>(s), len);
  }
  const uint flags = cs->pad_attribute == NO_PAD ? 0 : MY_STRXFRM_PAD_TO_MAXLEN;

  // strnxfrm takes an even buffer.
  std::string out((cs->coll->strnxfrmlen(cs, kp.length) + 1) & ~size_t{1},
                  '\0');
  out.resize(cs->coll->strnxfrm(cs, pointer_cast<uchar *>(out.data()),
                                out.size(), nchars, s, len, flags));
  return out;
}

bool index_key_too_long(const KEY &key_info, const std::string &secondary_key,
                        const std::string &primary_key) {
  if (key_info.flags & HA_NOSAME) return secondary_key.size() > kMaxKeyLength;
  return secondary_key.size() + primary_key.size() > kMaxKeyLength;
}

std::vector<uint32_t> pk_slices(const TABLE &table, const KEY &key) {
  const uint pk = table.s->primary_key;
  if ((key.flags & HA_NOSAME) || pk == MAX_KEY) return {};
  const KEY &primary = table.key_info[pk];

  uint32_t key_len = 0;
  for (uint i = 0; i < key.user_defined_key_parts; ++i) {
    const size_t width = raw_part_width(key.key_part[i]);
    if (width == 0) return {};
    key_len += width;
  }

  // A primary-key part the secondary key holds is read in place; any other
  // follows the secondary key.
  std::vector<uint32_t> slices;
  uint32_t tail = key_len;
  bool held = false;
  for (uint i = 0; i < primary.user_defined_key_parts; ++i) {
    const KEY_PART_INFO &part = primary.key_part[i];
    const uint32_t width = raw_part_width(part);
    if (width == 0) return {};
    uint32_t off = 0;
    uint j = 0;
    while (j < key.user_defined_key_parts &&
           key.key_part[j].fieldnr != part.fieldnr) {
      off += raw_part_width(key.key_part[j]);
      ++j;
    }
    if (j == key.user_defined_key_parts) {
      off = tail;
      tail += width;
    } else {
      held = true;
    }
    slices.push_back(off);
    slices.push_back(width);
  }
  if (!held) return {};
  return slices;
}

bool same_as_primary(const TABLE_SHARE &share, uint index) {
  if (index == share.primary_key) return true;
  if (share.primary_key == MAX_KEY || index >= share.keys) return false;
  const KEY &key = share.key_info[index];
  const KEY &pk = share.key_info[share.primary_key];
  if (!(key.flags & HA_NOSAME) ||
      key.user_defined_key_parts != pk.user_defined_key_parts) {
    return false;
  }
  for (uint i = 0; i < key.user_defined_key_parts; i++) {
    const KEY_PART_INFO &a = key.key_part[i];
    const KEY_PART_INFO &b = pk.key_part[i];
    if (a.fieldnr != b.fieldnr || a.length != b.length ||
        a.key_part_flag != b.key_part_flag) {
      return false;
    }
  }
  return true;
}

}  // namespace key_pack

std::string ha_helios::pack_key(const uchar *key, key_part_map keypart_map) {
  return key_pack::pack_key(table, active_index, key, keypart_map);
}


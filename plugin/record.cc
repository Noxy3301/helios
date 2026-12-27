#include "storage/helios/ha_helios.hh"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#include "common/typed_cell.h"
#include "my_dbug.h"
#include "sql/field.h"
#include "sql/my_decimal.h"
#include "sql/sql_class.h"
#include "sql/sql_const.h"
#include "sql/sql_lex.h"
#include "sql/table.h"
#include "sql/tztime.h"

// MySQL record <-> Helios row-byte conversion helpers used by DML and scan
// paths.

namespace {

using helios::rpc::PaxType;

// Rows hold a TIMESTAMP as UTC text. While this object lives, the session
// writes and reads such text in UTC.
class TimestampTimeZone {
 public:
  explicit TimestampTimeZone(THD *thd)
      : zone_(thd->variables.time_zone), saved_(zone_) {
    zone_ = my_tz_OFFSET0;
  }
  ~TimestampTimeZone() { zone_ = saved_; }

 private:
  Time_zone *&zone_;
  Time_zone *saved_;
};

// Field objects address table->record[0]. Serving a row into another record
// buffer (record[1], which INSERT ... ON DUPLICATE KEY UPDATE reads the
// conflicting row into) means pointing them at it for the duration.
// RAII over Field::move_field_offset (sql/field.h): shift on entry, restore on exit.
class MoveFieldOffset {
 public:
  MoveFieldOffset(TABLE *table, ptrdiff_t offset)
      : table_(table), offset_(offset) {
    shift(offset_);
  }
  ~MoveFieldOffset() { shift(-offset_); }

  MoveFieldOffset(const MoveFieldOffset &) = delete;
  MoveFieldOffset &operator=(const MoveFieldOffset &) = delete;

 private:
  void shift(ptrdiff_t by) {
    if (by == 0) return;
    for (Field **field = table_->field; *field; field++) {
      (*field)->move_field_offset(by);
    }
  }

  TABLE *table_;
  ptrdiff_t offset_;
};

}  // namespace

bool ha_helios::set_write_buffer(uchar *buf) {
  TimestampTimeZone utc(ha_thd());
  write_buffer_.clear();
  HeliosField::append_field(write_buffer_, reinterpret_cast<const char *>(buf),
                            table->s->null_bytes);

  StringBuffer<STRING_BUFFER_USUAL_SIZE> buffer;
  String reference;
  bool packed = true;

  my_bitmap_map *org_bitmap = tmp_use_all_columns(table, table->read_set);
  for (Field **field = table->field; *field; field++) {
    // PAX field of this column; field 0 is the null flags.
    const size_t f = (*field)->field_index() + 1;
    const PaxType type = pax_types_[f];
    if ((*field)->is_nullable() && (*field)->is_null()) {
      HeliosField::append_field(write_buffer_, "", 0);
    } else if (type == PaxType::kUntyped) {
      buffer.length(0);
      const String *value = &buffer;
      if ((*field)->type() == MYSQL_TYPE_FLOAT) {
        // val_str rounds a FLOAT to six digits; this text keeps its value.
        buffer.set_real((*field)->val_real(), DECIMAL_NOT_SPECIFIED,
                        &my_charset_bin);
      } else {
        value = (*field)->val_str(&buffer, &reference);
      }
      HeliosField::append_field(write_buffer_, value->ptr(), value->length());
    } else {
      // A typed column travels as its cell: an integer, or a DATE as
      // YYYYMMDD, from val_int and a DECIMAL as value * 10^scale.
      int64_t cell;
      if (type == PaxType::kDecimal64) {
        // A negative zero prints a sign no cell gives back.
        my_decimal d;
        (*field)->val_decimal(&d);
        const bool neg = d.sign();
        longlong m = 0;
        if (decimal_shift(&d, pax_scales_[f]) != E_DEC_OK ||
            decimal2longlong(&d, &m) != E_DEC_OK || (neg && m == 0)) {
          packed = false;
          break;
        }
        cell = m;
      } else {
        cell = (*field)->val_int();
      }
      HeliosField::append_field(write_buffer_,
                                reinterpret_cast<const char *>(&cell),
                                helios::rpc::cell_width(type));
    }
  }
  tmp_restore_column_map(table->read_set, org_bitmap);
  return packed;
}

bool ha_helios::is_primary_key_exists() {
  return table->s->primary_key != MAX_KEY;
}

bool ha_helios::store_blob_to_field(Field **field) {
  if ((*field)->is_flag_set(BLOB_FLAG)) {
    Field_blob *blob_field = down_cast<Field_blob *>(*field);
    size_t length = blob_field->get_length();
    if (length > 0) {
      unsigned char *new_blob = new (&blobroot) unsigned char[length];
      if (new_blob == nullptr) return true;
      memcpy(new_blob, blob_field->get_blob_data(), length);
      blob_field->set_ptr(length, new_blob);
    }
  }
  return false;
}

int ha_helios::set_fields_from_helios(uchar *buf,
                                            const std::byte *const read_buf,
                                            const size_t read_buf_size) {
  MoveFieldOffset field_offset(table, buf - table->record[0]);
  TimestampTimeZone utc(ha_thd());

  // Clear BLOB data from the previous row.
  blobroot.ClearForReuse();
  field_pack_.make_mysql_table_row(read_buf, read_buf_size);
  // For each 8 potentially-null columns, buf holds 1 byte flag at the front.
  // MySQL starts these bytes at 0xff and clears one bit per non-null column.
  const auto nullFlags = field_pack_.get_null_flags();
  for (size_t i = 0; i < nullFlags.size(); i++) {
    buf[i] = static_cast<uchar>(nullFlags[i]);
  }

  // Avoid asserts in ::store() for columns that are not going to be updated.
  my_bitmap_map *org_bitmap = dbug_tmp_use_all_columns(table, table->write_set);

  THD *const thd_for_serve = ha_thd();
  const uint64_t serve_query_id =
      thd_for_serve != nullptr
          ? static_cast<uint64_t>(thd_for_serve->query_id)
          : 0;

  // Refresh once per statement.
  if (serve_memo_query_id_ != serve_query_id) {
    serve_memo_query_id_ = serve_query_id;

    // DML may rebuild rows and secondary keys from this buffer, so only a
    // plain SELECT can leave unread fields untouched.
    serve_memo_can_skip_unread_fields_ =
        thd_for_serve != nullptr && thd_for_serve->lex != nullptr &&
        thd_for_serve->lex->sql_command == SQLCOM_SELECT;
  }

  const bool can_skip_unread_fields = serve_memo_can_skip_unread_fields_;

  // Full rows map parsed column index directly to TABLE::field[].
  std::string text;
  size_t columnIndex = 0;
  for (Field **field = table->field; *field; field++) {
    if (columnIndex >= field_pack_.get_row_size()) break;
    std::string_view mysqlFieldValue =
        field_pack_.get_column_of_row(columnIndex++);
    if (can_skip_unread_fields &&
        !bitmap_is_set(table->read_set, (*field)->field_index())) {
      continue;
    }
    if ((*field)->is_nullable() && (*field)->is_null()) {
      (*field)->set_null();
    } else {
      // A typed column arrives as its cell.
      const size_t f = (*field)->field_index() + 1;
      const PaxType type = pax_types_[f];
      if (type != PaxType::kUntyped) {
        if (mysqlFieldValue.size() != helios::rpc::cell_width(type)) {
          dbug_tmp_restore_column_map(table->write_set, org_bitmap);
          return HA_ERR_WRONG_IN_RECORD;
        }
        const int64_t v = helios::rpc::load_cell(mysqlFieldValue.data(),
                                                 mysqlFieldValue.size());

        // An integer or decimal cell stores as its value.
        if (type != PaxType::kDate) {
          if (type == PaxType::kDecimal64) {
            my_decimal d;
            int2my_decimal(E_DEC_FATAL_ERROR, v, false, &d);
            decimal_shift(&d, -pax_scales_[f]);
            (*field)->store_decimal(&d);
          } else {
            (*field)->store(v, false);
          }
          continue;
        }

        // A DATE cell stores as its text.
        text.clear();
        helios::rpc::format_date(v, text);
        mysqlFieldValue = text;
      }
      (*field)->store(mysqlFieldValue.data(), mysqlFieldValue.size(),
                      &my_charset_bin, CHECK_FIELD_WARN);
      if (store_blob_to_field(field)) return HA_ERR_OUT_OF_MEM;
    }
  }
  dbug_tmp_restore_column_map(table->write_set, org_bitmap);
  return 0;
}

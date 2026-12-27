#include "storage/helios/ha_helios.hh"

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <limits>
#include <optional>
#include <sstream>
#include <string_view>
#include <vector>
// for ::strcasecmp
#include <strings.h>

#include "read_plan_compiler.hh"
#include "helios_field_types.h"
#include "key_pack.hh"
#include "log.hh"
#include "prefetch.hh"
#include "helios.pb.h"
#include "my_base.h"
#include "my_dbug.h"
#include "my_sys.h"
#include "mysqld_error.h"
#include "mysql/plugin.h"
#include "sql/field.h"
#include "sql/item.h"
#include "sql/item_cmpfunc.h"
#include "sql/item_func.h"
#include "sql/sql_base.h"
#include "sql/sql_class.h"
#include "sql/sql_lex.h"
#include "sql/sql_optimizer.h"
#include "sql/sql_plugin.h"
#include "sql/table.h"
#include "sql/table_trigger_dispatcher.h"
#include "typelib.h"

// A read plan is generated only for these statements; every other one reads
// row by row.
bool thd_can_use_prefetch(THD *thd) {
  if (thd == nullptr) return false;                  // Missing session
  if (thd->lex == nullptr) return false;             // Missing SQL state

  switch (thd->lex->sql_command) {
    case SQLCOM_SELECT:
    case SQLCOM_UPDATE:
    case SQLCOM_UPDATE_MULTI:
    case SQLCOM_DELETE:
    case SQLCOM_DELETE_MULTI:
      return true;
    default:
      return false;
  }
}

// Pack one integer DSL key part into the same bytes as a NOT NULL signed
// handler key part of that width
static std::string pack_plan_int_key_part(int64_t value, int size = 4) {
  uint64_t raw = 0;
  uint64_t sign_mask = 0;

  switch (size) {
    case 1:
      raw = static_cast<uint8_t>(static_cast<int8_t>(value));
      sign_mask = 0x80ULL;
      break;
    case 2:
      raw = static_cast<uint16_t>(static_cast<int16_t>(value));
      sign_mask = 0x8000ULL;
      break;
    case 4:
      raw = static_cast<uint32_t>(static_cast<int32_t>(value));
      sign_mask = 0x80000000ULL;
      break;
    case 8:
      raw = static_cast<uint64_t>(value);
      sign_mask = 0x8000000000000000ULL;
      break;
    default:
      raw = static_cast<uint32_t>(static_cast<int32_t>(value));
      sign_mask = 0x80000000ULL;
      size = 4;
      break;
  }

  const uint64_t packed = raw ^ sign_mask;
  std::string out;
  for (int i = size - 1; i >= 0; --i) {
    out.push_back(static_cast<char>((packed >> (i * 8)) & 0xFF));
  }
  return out;
}

// Pack a string DSL value as part `part` of the step's key, with the column
// definition from the table cache, into the same bytes as handler keys. False
// when this server has not cached the table or the key has no such part.
static bool pack_plan_string_key_part(const HeliosProxy::ReadPlanStep &step,
                                      size_t part, const std::string &value,
                                      std::string &out) {
  // table_name is "./db/table".
  const size_t slash = step.table_name.find('/', 2);
  if (slash == std::string::npos) return false;
  const std::string db = step.table_name.substr(2, slash - 2);
  const std::string name = step.table_name.substr(slash + 1);

  bool found = false;
  mysql_mutex_lock(&LOCK_open);
  const TABLE_SHARE *share = get_cached_table_share(db.c_str(), name.c_str());
  // A share still being opened fills its keys outside LOCK_open.
  if (share != nullptr && share->m_open_in_progress) share = nullptr;
  for (uint i = 0; share != nullptr && i < share->keys; i++) {
    const KEY &key = share->key_info[i];
    const bool named = step.index_name.empty() ? i == share->primary_key
                                               : step.index_name == key.name;
    if (named && part < key.user_defined_key_parts) {
      key_pack::append_key_part(
          out, key.key_part[part], false, HeliosFieldType::HELIOS_STRING,
          key_pack::string_weights(key.key_part[part],
                                   pointer_cast<const uchar *>(value.data()),
                                   value.size()));
      found = true;
      break;
    }
  }
  mysql_mutex_unlock(&LOCK_open);
  return found;
}

static bool try_parse_plan_int(const std::string& text, int64_t *value) {
  if (text.empty() || value == nullptr) return false;
  char *end = nullptr;
  *value = std::strtoll(text.c_str(), &end, 10);
  return end == text.c_str() + text.size();
}

// Pack one DSL segment: 42=INT, 42t=TINYINT, 42s=SMALLINT, 42l=BIGINT, and
// other text as string part `part` of the step's key
static bool pack_plan_key_segment(const HeliosProxy::ReadPlanStep &step,
                                  size_t part, const std::string &segment,
                                  std::string &out) {
  if (segment.empty()) return true;

  int int_size = 4;
  std::string number = segment;
  const char suffix = segment.back();
  if (suffix == 't') {
    int_size = 1;
    number = segment.substr(0, segment.size() - 1);
  } else if (suffix == 's') {
    int_size = 2;
    number = segment.substr(0, segment.size() - 1);
  } else if (suffix == 'i') {
    int_size = 4;
    number = segment.substr(0, segment.size() - 1);
  } else if (suffix == 'l') {
    int_size = 8;
    number = segment.substr(0, segment.size() - 1);
  }

  int64_t int_value = 0;
  if (try_parse_plan_int(number, &int_value)) {
    out += pack_plan_int_key_part(int_value, int_size);
    return true;
  }
  return pack_plan_string_key_part(step, part, segment, out);
}

static std::vector<std::string> split_plan_text(const std::string& text,
                                                char delimiter) {
  std::vector<std::string> parts;
  std::istringstream stream(text);
  std::string part;
  while (std::getline(stream, part, delimiter)) {
    parts.push_back(part);
  }
  return parts;
}

static std::string normalize_plan_table_name(THD *thd,
                                             const std::string& table_name) {
  if (table_name.empty()) return table_name;
  if (table_name[0] == '.') return table_name;
  if (table_name.find('/') != std::string::npos) return "./" + table_name;

  std::string prefix = "./";
  if (thd != nullptr && thd->db().str != nullptr && thd->db().length > 0) {
    prefix += std::string(thd->db().str, thd->db().length) + "/";
  }
  return prefix + table_name;
}

static HeliosProxy::ReadPlanKeyBinding parse_plan_binding(
    const std::string& spec) {
  HeliosProxy::ReadPlanKeyBinding binding;
  if (spec.size() < 2 || spec[0] != 'B') return binding;

  size_t pos = 1;
  size_t step_end = spec.find('.', pos);
  if (step_end == std::string::npos) step_end = spec.size();
  binding.source_step = static_cast<uint32_t>(
      std::strtoul(spec.substr(pos, step_end - pos).c_str(), nullptr, 10));
  if (step_end >= spec.size()) return binding;
  pos = step_end + 1;

  size_t type_end = spec.find('.', pos);
  if (type_end == std::string::npos) type_end = spec.size();
  const std::string type = spec.substr(pos, type_end - pos);
  pos = type_end + 1;

  if (type == "K") {
    binding.from_key = true;
  } else if (type == "V") {
    binding.from_key = false;
  } else if (type == "MK") {
    binding.use_midpoint = true;
    binding.from_key = true;
  } else if (type == "M") {
    binding.use_midpoint = true;
  } else if (type.rfind("MCI", 0) == 0 || type.rfind("CI", 0) == 0) {
    const bool midpoint = type.rfind("MCI", 0) == 0;
    const size_t number_pos = midpoint ? 3 : 2;
    const std::string number = type.substr(number_pos);
    char *end = nullptr;
    const long column = std::strtol(number.c_str(), &end, 10);
    binding.use_midpoint = midpoint;
    binding.source_column = static_cast<int32_t>(column + 1);
    binding.column_as_int_key = true;
    if (end != nullptr && *end != '\0') {
      binding.int_delta = std::strtoll(end, nullptr, 10);
    }
    return binding;
  }

  if (pos < spec.size()) {
    size_t offset_end = spec.find('.', pos);
    if (offset_end == std::string::npos) offset_end = spec.size();
    binding.source_offset = static_cast<uint32_t>(
        std::strtoul(spec.substr(pos, offset_end - pos).c_str(), nullptr, 10));
    pos = offset_end + 1;
  }
  if (pos < spec.size()) {
    binding.source_length =
        static_cast<uint32_t>(std::strtoul(spec.substr(pos).c_str(), nullptr, 10));
  }
  return binding;
}

static bool token_is_plan_binding(const std::string& token) {
  if (token.size() < 4 || token[0] != 'B') return false;
  size_t pos = 1;
  while (pos < token.size() &&
         std::isdigit(static_cast<unsigned char>(token[pos]))) {
    ++pos;
  }
  return pos > 1 && pos < token.size() && token[pos] == '.';
}

static bool append_plan_key_token(HeliosProxy::ReadPlanStep *step,
                                  const std::string &token, bool end_key,
                                  size_t part) {
  if (step == nullptr || token.empty()) return true;
  if (token_is_plan_binding(token)) {
    auto binding = parse_plan_binding(token);
    if (end_key) {
      step->end_bindings.push_back(std::move(binding));
    } else {
      step->bindings.push_back(std::move(binding));
    }
    return true;
  }

  if (end_key) {
    return pack_plan_key_segment(*step, part, token, step->end_key_prefix);
  }
  return pack_plan_key_segment(*step, part, token, step->key_prefix);
}

// Parse read-plan DSL: R=point, S=PK range/prefix scan, SI=secondary scan
static std::vector<HeliosProxy::ReadPlanStep> parse_plan_steps(
    THD *thd, const std::string& plan_text) {
  std::vector<HeliosProxy::ReadPlanStep> steps;

  for (const auto& step : split_plan_text(plan_text, ';')) {
    if (step.empty()) continue;
    const auto parts = split_plan_text(step, ':');
    if (parts.size() < 2) continue;

    HeliosProxy::ReadPlanStep parsed;
    parsed.table_name = normalize_plan_table_name(thd, parts[1]);
    bool end_key = false;
    size_t nparts[2] = {0, 0};  // key parts taken by the start and end keys
    size_t token_start = 2;
    if (parts[0] == "R") {
      parsed.is_scan = false;
    } else if (parts[0] == "S") {
      parsed.is_scan = true;
    } else if (parts[0] == "SI") {
      if (parts.size() < 3) continue;
      parsed.is_scan = true;
      parsed.index_name = parts[2];
      // The primary index serves PRIMARY and a UNIQUE index that packs to the
      // primary key. table_name is "./db/table".
      const size_t slash = parsed.table_name.find('/', 2);
      const TABLE_SHARE *share = nullptr;
      bool primary = false;
      if (slash != std::string::npos) {
        const std::string db = parsed.table_name.substr(2, slash - 2);
        const std::string name = parsed.table_name.substr(slash + 1);
        mysql_mutex_lock(&LOCK_open);
        share = get_cached_table_share(db.c_str(), name.c_str());
        if (share != nullptr && share->m_open_in_progress) share = nullptr;
        for (uint i = 0; share != nullptr && i < share->keys; i++) {
          if (parsed.index_name == share->key_info[i].name) {
            primary = key_pack::same_as_primary(*share, i);
            break;
          }
        }
        mysql_mutex_unlock(&LOCK_open);
      }
      if (share == nullptr) {
        LOG_WARNING("tx plan dropped: no cached table %s",
                    parsed.table_name.c_str());
        return {};
      }
      if (primary) parsed.index_name.clear();
      token_start = 3;
    } else if (parts[0] == "FE") {
      parsed.for_each = true;
    } else {
      continue;
    }

    for (size_t i = token_start; i < parts.size(); ++i) {
      const auto& token = parts[i];
      if (token == "E") {
        end_key = true;
        continue;
      }
      if (token.rfind("limit=", 0) == 0) {
        parsed.scan_limit = static_cast<uint64_t>(
            std::strtoull(token.substr(6).c_str(), nullptr, 10));
        continue;
      }
      if (token.rfind("reverse=", 0) == 0) {
        parsed.reverse_scan = token.substr(8) == "1";
        continue;
      }
      if (!append_plan_key_token(&parsed, token, end_key, nparts[end_key]++)) {
        LOG_WARNING("tx plan dropped: no cached key part %zu of %s %s",
                    nparts[end_key] - 1, parsed.table_name.c_str(),
                    parsed.index_name.c_str());
        return {};
      }
    }
    if (!parsed.table_name.empty()) {
      steps.push_back(std::move(parsed));
    }
  }

  return steps;
}

// Read @_tx_plan once and clear it so the next statement starts clean
static std::string read_and_clear_tx_plan(THD *thd) {
  std::string plan;
  if (thd == nullptr) return plan;

  auto it = thd->user_vars.find("_tx_plan");
  if (it == thd->user_vars.end()) return plan;

  auto *entry = it->second.get();
  if (entry == nullptr || entry->ptr() == nullptr || entry->length() == 0) {
    return plan;
  }

  plan.assign(entry->ptr(), entry->length());
  entry->lock();
  entry->set_null_value(STRING_RESULT);
  entry->unlock();
  return plan;
}

void maybe_prefetch_for_transaction(THD *thd,
                                    HeliosTransaction *tx) {
  if (tx == nullptr || srv_read_path != kReadPathPlan) return;

  const std::string plan_text = read_and_clear_tx_plan(thd);
  if (plan_text.empty()) return;

  const auto steps = parse_plan_steps(thd, plan_text);
  if (steps.empty()) return;
  tx->set_tx_plan_used(true);
  tx->execute_read_plan(steps);
}

// Build the read plan from the given QEP root and run it in one prefetch RPC.
static int compile_and_execute_prefetch(THD *thd, AccessPath *root,
                                        HeliosTransaction *tx,
                                        bool include_inner_units = false) {
  std::vector<HeliosProxy::ReadPlanStep> steps;
  // A cached scan carries key bounds and a LIMIT; the commit revalidates the
  // range without a filter. A shape the read-plan compiler cannot handle
  // takes the row path.
  if (!compile_read_plan_from_qep(thd, root, &steps, include_inner_units)) {
    return 0;
  }
  if (steps.empty()) return 0;

  // Loads the prefetched rows into the local cache and validation sets.
  tx->execute_read_plan(steps);
  return prefetch_abort_errno(thd, tx);
}

// Plan root of the whole statement. This can still be null while MySQL is
// evaluating an uncorrelated subquery before the outer plan exists.
static AccessPath *statement_plan_root(THD *thd) {
  if (thd == nullptr || thd->lex == nullptr || thd->lex->unit == nullptr) {
    return nullptr;
  }
  if (AccessPath *root = thd->lex->unit->root_access_path()) return root;
  Query_block *qb = thd->lex->unit->first_query_block();
  if (qb == nullptr || qb->join == nullptr) return nullptr;
  return qb->join->root_access_path();
}

// Plan root of the query expression that owns `table`: the subquery being
// evaluated when the statement-level root is not available yet.
static AccessPath *table_unit_plan_root(TABLE *table) {
  if (table == nullptr || table->pos_in_table_list == nullptr) return nullptr;
  Query_block *qb = table->pos_in_table_list->query_block;
  if (qb == nullptr) return nullptr;
  Query_expression *unit = qb->master_query_expression();
  if (unit != nullptr) {
    if (AccessPath *root = unit->root_access_path()) return root;
  }
  if (qb->join != nullptr) {
    if (AccessPath *root = qb->join->root_access_path()) return root;
  }
  return nullptr;
}

static void sync_stmt_plan(THD *thd, HeliosTransaction *tx) {
  const uint64_t query_id =
      (thd != nullptr) ? static_cast<uint64_t>(thd->query_id) : 0;
  if (tx->stmt_plan_query_id() != query_id) {
    tx->reset_stmt_plan(query_id);
  }
}

// True for a single-table UPDATE/DELETE on the pre-iterator executor, where
// no JOIN/root AccessPath exists for the read-plan compiler to read.
static bool is_single_table_dml_without_qep(THD *thd) {
  if (thd == nullptr || thd->lex == nullptr || thd->lex->unit == nullptr) {
    return false;
  }
  if (thd->lex->sql_command != SQLCOM_UPDATE &&
      thd->lex->sql_command != SQLCOM_DELETE) {
    return false;
  }

  Query_block *query_block = thd->lex->unit->first_query_block();
  if (query_block == nullptr || query_block->join == nullptr) return true;
  return query_block->join->root_access_path() == nullptr;
}

// Return why a single-table DML shape (extra tables, subquery, ORDER BY/LIMIT,
// partitioning, triggers) cannot be served by one cached range; nullptr when
// the shape is safe.
static const char *single_table_dml_shape_rejection(THD *thd, TABLE *table) {
  if (thd == nullptr || thd->lex == nullptr || thd->lex->unit == nullptr ||
      table == nullptr) {
    return "missing single-table DML metadata";
  }

  Query_block *query_block = thd->lex->unit->first_query_block();
  if (query_block == nullptr) return "missing single-table DML query block";
  if (query_block->leaf_table_count != 1 ||
      query_block->derived_table_count != 0 ||
      query_block->materialized_derived_table_count != 0) {
    return "single-table DML additional-table read";
  }
  if (query_block->first_inner_query_expression() != nullptr) {
    return "single-table DML subquery";
  }
  if (query_block->is_ordered() || query_block->has_limit()) {
    return "single-table DML ORDER BY/LIMIT";
  }
  if (query_block->partitioned_table_count != 0 ||
      table->part_info != nullptr) {
    return "single-table DML partitioned table";
  }
  if (table->triggers != nullptr) {
    if (thd->lex->sql_command == SQLCOM_UPDATE &&
        table->triggers->has_update_triggers()) {
      return "single-table DML UPDATE trigger";
    }
    if (thd->lex->sql_command == SQLCOM_DELETE &&
        table->triggers->has_delete_triggers()) {
      return "single-table DML DELETE trigger";
    }
  }
  return nullptr;
}

int maybe_prefetch_for_statement(THD *thd, HeliosTransaction *tx,
                                 TABLE *table) {
  if (tx == nullptr || srv_read_path != kReadPathPlan) return 0;
  if (tx->tx_plan_used()) return 0;  // tx-scoped plan covers it

  sync_stmt_plan(thd, tx);

  AccessPath *stmt_root = statement_plan_root(thd);
  if (stmt_root != nullptr) {
    if (tx->stmt_prefetch_done()) return 0;  // already done this statement
    tx->mark_stmt_prefetch_done();

    if (!thd_can_use_prefetch(thd)) return 0;

    // The statement's plan also sweeps Item-embedded subquery plan trees
    // that are invisible to the main-tree leaf walk.
    return compile_and_execute_prefetch(thd, stmt_root, tx,
                                        /*include_inner_units=*/true);
  }

  // No statement root yet: MySQL is evaluating a subquery before the outer
  // plan is built. Run that subquery's own plan once; the full statement is
  // still cached later when outer execution starts.
  AccessPath *unit_root = table_unit_plan_root(table);
  if (unit_root == nullptr) return 0;
  if (tx->has_stmt_plan_root(unit_root)) return 0;
  tx->note_stmt_plan_root(unit_root);

  if (!thd_can_use_prefetch(thd)) return 0;

  return compile_and_execute_prefetch(thd, unit_root, tx);
}

// Gate for the handler entry points: true when the read-plan compiler must
// defer to the handler index access, marked on the first call.
bool prefetch_needs_single_table_dml_handler(THD *thd,
                                             HeliosTransaction *tx) {
  if (tx == nullptr || srv_read_path != kReadPathPlan || tx->tx_plan_used()) {
    return false;
  }
  sync_stmt_plan(thd, tx);
  if (tx->stmt_prefetch_done()) return false;
  if (tx->single_table_dml_deferred()) return true;
  if (!is_single_table_dml_without_qep(thd)) return false;
  tx->mark_single_table_dml_deferred();
  return true;
}

// Build and run a single-table UPDATE/DELETE plan from its first
// handler index access, once per statement. A shape one cached range cannot
// cover is left to the row path.
int maybe_prefetch_for_single_table_dml_handler(
    THD *thd, HeliosTransaction *tx, TABLE *table, uint index,
    const IndexSearchPlan &search) {
  if (tx == nullptr || srv_read_path != kReadPathPlan || tx->tx_plan_used()) {
    return 0;
  }

  sync_stmt_plan(thd, tx);
  if (tx->stmt_prefetch_done()) return 0;
  tx->mark_single_table_dml_deferred();
  tx->mark_stmt_prefetch_done();

  if (!is_single_table_dml_without_qep(thd)) return 0;
  if (single_table_dml_shape_rejection(thd, table) != nullptr) return 0;

  std::vector<HeliosProxy::ReadPlanStep> steps;
  if (!compile_read_plan_for_single_table_dml(thd, table, index, search,
                                              &steps)) {
    return 0;
  }

  tx->execute_read_plan(steps);
  return prefetch_abort_errno(thd, tx);
}

int maybe_prefetch_for_index_tail(THD *thd, HeliosTransaction *tx,
                                  const std::string &table_key,
                                  uint64_t scan_limit) {
  if (tx == nullptr || srv_read_path != kReadPathPlan) return 0;
  if (tx->tx_plan_used()) return 0;

  sync_stmt_plan(thd, tx);
  if (tx->has_index_tail_fetch(table_key)) return 0;
  tx->note_index_tail_fetch(table_key);

  // One plain primary scan step: last-N of the whole range. The server echoes
  // the requested bounds as the cache entry's range, so the handler's
  // ("", sentinel, reverse, N) lookup matches it exactly.
  HeliosProxy::ReadPlanStep step;
  step.table_name = table_key;
  step.is_scan = true;
  step.reverse_scan = true;
  step.scan_limit = scan_limit;
  step.end_key_prefix = key_pack::scan_end_sentinel();

  std::vector<HeliosProxy::ReadPlanStep> steps;
  steps.push_back(std::move(step));
  tx->execute_read_plan(steps);
  return prefetch_abort_errno(thd, tx);
}

int reject_unsupported_statement(THD *thd, HeliosTransaction *tx,
                                 const char *reason) {
  std::string msg = "Helios unsupported: ";
  msg += reason != nullptr ? reason : "unsupported access shape";
  if (thd != nullptr) {
    const LEX_CSTRING query = thd->query();
    if (query.str != nullptr && query.length > 0) {
      msg += " sql=";
      msg.append(query.str, query.length);
    }
  }
  my_error(ER_NOT_SUPPORTED_YET, MYF(0), msg.c_str());
  if (tx != nullptr) tx->set_status_to_abort();
  thd_mark_transaction_to_rollback(thd, 1);
  return HA_ERR_UNSUPPORTED;
}

int prefetch_abort_errno(THD *thd, HeliosTransaction *tx) {
  if (tx == nullptr || !tx->is_aborted()) return 0;
  thd_mark_transaction_to_rollback(thd, 1);
  if (tx->has_transport_error()) return HA_ERR_NO_CONNECTION;
  return HA_ERR_LOCK_DEADLOCK;
}

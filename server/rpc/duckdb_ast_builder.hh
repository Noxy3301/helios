#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "helios.pb.h"

namespace duckdb {
class SelectStatement;
}
namespace helios::storage::pax {
class PaxTable;
}

namespace olap {

/**
 * @brief Constructs a DuckDB parsed AST from a duckdb-query request.
 *
 * @details The request is the plugin's serialization of MySQL's resolved
 * statement; no SQL text is involved and DuckDB's parser never runs. Every
 * node type is translated by an explicit rule; a request holding anything
 * without a rule is refused, never approximated. Base tables are referenced
 * through the process-lifetime helios_pax_scan(POINTER) table function; the
 * caller owns the scan handles and passes one pointer per Request.tables
 * entry.
 */
struct AstBuildResult {
    std::unique_ptr<duckdb::SelectStatement> statement;
    std::string error;  // non-empty means the request was refused
};

/**
 * @brief Builds the DuckDB statement of `request`, or the reason it refuses
 * `request`.
 *
 * @param stores The PAX store of each Request.tables entry. Column ranges
 * are read from it after the statement's read view opens, and bound every
 * value the statement can read.
 */
AstBuildResult BuildSelectStatement(
    const Helios::Protocol::TxExecuteDuckdbQuery::Request& request,
    const std::vector<uintptr_t>& table_handles,
    const std::vector<const helios::storage::pax::PaxTable*>& stores);

}  // namespace olap

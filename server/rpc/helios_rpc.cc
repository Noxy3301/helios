// Dispatch of one request: routes the flat op or the arm the envelope sets to
// its handler and releases the thread's epoch once the reply is built.

#include "helios_rpc.hh"

#include <string>

#include <google/protobuf/io/coded_stream.h>
#include <spdlog/spdlog.h>

#include "common/rpc_flat.h"

using Helios::Protocol::Request;

HeliosRpc::HeliosRpc(std::shared_ptr<DatabaseManager> db_manager,
                           std::shared_ptr<TableRowCounts> row_counts,
                           std::shared_ptr<HiddenKeyAllocator> hidden_keys)
    : db_manager_(db_manager), row_counts_(row_counts),
      hidden_keys_(hidden_keys) {
}

bool HeliosRpc::handle_rpc(std::string_view message,
                           std::string_view request_payload,
                           std::string& result, std::string& payload,
                           helios::storage::EpochNumber& await_epoch) {
    await_epoch = 0;
    if (message.size() == 1) {
        bool ok = false;
        switch (static_cast<helios::rpc::FlatOp>(message[0])) {
            case helios::rpc::FlatOp::kRead:
                ok = handleTxRead(request_payload, result, payload);
                break;
            case helios::rpc::FlatOp::kBatchRead:
                ok = handleTxBatchRead(request_payload, result);
                break;
            case helios::rpc::FlatOp::kCommit:
                ok = handleTxCommit(request_payload, result, await_epoch);
                break;
        }
        db_manager_->get_database()->ReleaseThreadEpoch();
        if (!ok) {
            SPDLOG_ERROR("Malformed flat request of op {} ({} bytes)",
                         static_cast<int>(message[0]), request_payload.size());
        }
        return ok;
    }

    Request request;
    Helios::Protocol::Response response;

    // Each joined table nests two messages, so a 61-table join, MySQL's
    // largest, exceeds protobuf's default depth of 100. The limit is the
    // default of DuckDB's max_expression_depth.
    google::protobuf::io::CodedInputStream in(
        reinterpret_cast<const uint8_t*>(message.data()),
        static_cast<int>(message.size()));
    in.SetRecursionLimit(1000);
    if (!request.ParseFromCodedStream(&in) || !in.ConsumedEntireMessage()) {
        SPDLOG_ERROR("Malformed request envelope ({} bytes)", message.size());
        response.set_error("malformed request");
    } else {
        // No default: -Wswitch reports an arm that has no handler.
        switch (request.body_case()) {
            // Reads
            case Request::kTxScan:
                handleTxScan(request.tx_scan(), response.mutable_tx_scan());
                break;
            case Request::kTxScanIndex:
                handleTxScanIndex(request.tx_scan_index(),
                                  response.mutable_tx_scan_index());
                break;
            case Request::kTxExecuteReadPlan:
                // The arm is a marker: the flat result rides raw after the
                // envelope instead of being copied into protobuf.
                response.mutable_tx_execute_read_plan();
                handleTxExecuteReadPlan(request.tx_execute_read_plan(),
                                        &payload);
                break;

            case Request::kGetTableStats:
                handleTxGetTableStats(request.get_table_stats(),
                                      response.mutable_get_table_stats());
                break;
            case Request::kTxExecuteDuckdbQuery:
                handleTxExecuteDuckdbQuery(
                    request.tx_execute_duckdb_query(),
                    response.mutable_tx_execute_duckdb_query());
                break;

            // Definitions and server state
            case Request::kDbCreateTable:
                handleDbCreateTable(request.db_create_table(),
                                    response.mutable_db_create_table());
                break;
            case Request::kDbCreateSecondaryIndex:
                handleDbCreateSecondaryIndex(
                    request.db_create_secondary_index(),
                    response.mutable_db_create_secondary_index());
                break;
            case Request::kDbAllocateHiddenKeys:
                handleDbAllocateHiddenKeys(
                    request.db_allocate_hidden_keys(),
                    response.mutable_db_allocate_hidden_keys());
                break;
            case Request::kDbSetCommitDurability:
                handleDbSetCommitDurability(
                    request.db_set_commit_durability(),
                    response.mutable_db_set_commit_durability());
                break;
            case Request::kDbDropSecondaryIndexes:
                handleDbDropSecondaryIndexes(
                    request.db_drop_secondary_indexes(),
                    response.mutable_db_drop_secondary_indexes());
                break;

            // These travel flat, so no envelope names them.
            case Request::kTxRead:
            case Request::kTxBatchRead:
            case Request::kTxCommit:
            case Request::BODY_NOT_SET:
                SPDLOG_ERROR("Request envelope carries no body");
                response.set_error("request carries no body");
                break;
        }
    }

    // A request holds nothing in the index past its reply.
    db_manager_->get_database()->ReleaseThreadEpoch();

    if (!response.SerializeToString(&result)) {
        SPDLOG_ERROR("Failed to serialize the response envelope");
        return false;
    }
    return true;
}

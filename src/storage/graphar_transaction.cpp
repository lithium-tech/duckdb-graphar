#include "storage/graphar_transaction.hpp"

#include "storage/graphar_table_set.hpp"

namespace duckdb {

GraphArTransaction::GraphArTransaction(TransactionManager& manager, ClientContext& context)
    : Transaction(manager, context) {}

GraphArTransaction::~GraphArTransaction() = default;

void GraphArTransaction::Commit() {
    if (pending_views) pending_views->FinishTransaction(*this, true);
}

void GraphArTransaction::Rollback() {
    // A transaction may be marked read-write even if an unsupported DDL statement was rejected.
    // The only actual catalog mutations are pending view creations.
    if (pending_views) pending_views->FinishTransaction(*this, false);
}

}  // namespace duckdb

#include "storage/graphar_transaction.hpp"

namespace duckdb {

GraphArTransaction::GraphArTransaction(TransactionManager& manager, ClientContext& context)
    : Transaction(manager, context) {}

GraphArTransaction::~GraphArTransaction() = default;

void GraphArTransaction::Rollback() {
    if (!IsReadOnly()) throw NotImplementedException("GraphArTransaction::Rollback");
}

}  // namespace duckdb

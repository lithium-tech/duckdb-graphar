#include "storage/graphar_transaction_manager.hpp"

#include <duckdb/common/error_data.hpp>
#include <duckdb/main/attached_database.hpp>

namespace duckdb {

GraphArTransactionManager::GraphArTransactionManager(AttachedDatabase& db_p) : TransactionManager(db_p) {}

Transaction& GraphArTransactionManager::StartTransaction(ClientContext& context) {
    auto transaction = make_uniq<GraphArTransaction>(*this, context);
    auto& result = *transaction;
    std::lock_guard<std::mutex> l(transaction_lock);
    transactions[result] = std::move(transaction);
    return result;
}

ErrorData GraphArTransactionManager::CommitTransaction(ClientContext&, Transaction& transaction) {
    std::lock_guard<std::mutex> l(transaction_lock);
    transactions.erase(transaction);
    return ErrorData();
}

void GraphArTransactionManager::RollbackTransaction(Transaction& transaction) {
    unique_ptr<GraphArTransaction> owned;
    {
        std::lock_guard<std::mutex> l(transaction_lock);
        owned = std::move(transactions.at(transaction));
        transactions.erase(transaction);
    }
    owned->Rollback();
}

void GraphArTransactionManager::Checkpoint(ClientContext& context, bool force) {
    throw NotImplementedException("GraphArTransactionManager::Checkpoint");
}

}  // namespace duckdb

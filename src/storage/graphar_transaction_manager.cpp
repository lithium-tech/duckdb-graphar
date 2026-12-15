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

unique_ptr<GraphArTransaction> GraphArTransactionManager::TakeTransaction(Transaction& transaction) {
    std::lock_guard<std::mutex> l(transaction_lock);
    auto owned = std::move(transactions.at(transaction));
    transactions.erase(transaction);
    return owned;
}

ErrorData GraphArTransactionManager::CommitTransaction(ClientContext&, Transaction& transaction) {
    auto owned = TakeTransaction(transaction);
    owned->Commit();
    return ErrorData();
}

void GraphArTransactionManager::RollbackTransaction(Transaction& transaction) {
    auto owned = TakeTransaction(transaction);
    owned->Rollback();
}

void GraphArTransactionManager::Checkpoint(ClientContext& context, bool force) {
    throw NotImplementedException("GraphArTransactionManager::Checkpoint");
}

}  // namespace duckdb

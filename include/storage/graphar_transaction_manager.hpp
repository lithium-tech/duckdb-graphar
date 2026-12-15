#pragma once

#include "storage/graphar_transaction.hpp"

#include <duckdb/common/reference_map.hpp>
#include <duckdb/transaction/transaction_manager.hpp>

#include <mutex>

namespace duckdb {

class GraphArTransactionManager : public TransactionManager {
public:
    explicit GraphArTransactionManager(AttachedDatabase& db_p);

    Transaction& StartTransaction(ClientContext& context) override;
    ErrorData CommitTransaction(ClientContext& context, Transaction& transaction) override;
    void RollbackTransaction(Transaction& transaction) override;

    void Checkpoint(ClientContext& context, bool force = false) override;

private:
    unique_ptr<GraphArTransaction> TakeTransaction(Transaction& transaction);

    std::mutex transaction_lock;
    reference_map_t<Transaction, unique_ptr<GraphArTransaction>> transactions;
};

}  // namespace duckdb

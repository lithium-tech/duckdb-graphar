#pragma once

#include <duckdb/transaction/transaction.hpp>

namespace duckdb {
class GraphArTransaction : public Transaction {
public:
    GraphArTransaction(TransactionManager& manager, ClientContext& context);
    ~GraphArTransaction() override;

    void Rollback();
};

}  // namespace duckdb

#pragma once

#include <duckdb/transaction/transaction.hpp>

namespace duckdb {
class GraphArTableSet;

class GraphArTransaction : public Transaction {
public:
    GraphArTransaction(TransactionManager& manager, ClientContext& context);
    ~GraphArTransaction() override;

    void Commit();
    void Rollback();

private:
    friend class GraphArTableSet;
    GraphArTableSet* pending_views = nullptr;
};

}  // namespace duckdb

#pragma once

#include "storage/graphar_table_entry.hpp"

#include <duckdb/catalog/catalog_entry/view_catalog_entry.hpp>
#include <duckdb/common/case_insensitive_map.hpp>

#include <mutex>
#include <unordered_map>

namespace duckdb {

class GraphArCatalog;
class GraphArSchemaEntry;
class GraphArTransaction;
struct CatalogTransaction;

class GraphArTableSet {
public:
    explicit GraphArTableSet(GraphArSchemaEntry& schema);

    optional_ptr<CatalogEntry> GetEntry(ClientContext& context, const EntryLookupInfo& lookup);
    void Scan(ClientContext& context, const std::function<void(CatalogEntry&)>& callback);
    optional_ptr<CatalogEntry> CreateNewEntry(CatalogTransaction transaction, CreateViewInfo& info);

private:
    friend class GraphArTransaction;

    using TableEntries = case_insensitive_map_t<unique_ptr<GraphArTableEntry>>;

    struct ViewEntry {
        unique_ptr<ViewCatalogEntry> entry;
        GraphArTransaction* pending_owner;
    };

    void FinishTransaction(GraphArTransaction& transaction, bool commit);
    void LoadEntries(ClientContext& context);
    template <typename InfoVector>
    void CreateTables(GraphArCatalog& catalog, const InfoVector& infos, TableEntries& entries,
                      std::unordered_map<std::string, ReadBindData*>* statistics_bindings);

    GraphArSchemaEntry& schema;
    std::mutex entry_lock;
    bool loaded = false;
    TableEntries table_entries;
    case_insensitive_map_t<ViewEntry> view_entries;
};

}  // namespace duckdb

#include "storage/graphar_table_set.hpp"

#include "functions/table/read_edges.hpp"
#include "functions/table/read_vertices.hpp"
#include "storage/graphar_catalog.hpp"
#include "storage/graphar_schema_entry.hpp"
#include "storage/graphar_transaction.hpp"
#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"

#include <duckdb/catalog/catalog_transaction.hpp>
#include <duckdb/catalog/entry_lookup_info.hpp>
#include <duckdb/common/exception/catalog_exception.hpp>
#include <duckdb/common/exception/transaction_exception.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/parsed_data/create_table_info.hpp>
#include <duckdb/parser/parsed_data/create_view_info.hpp>
#include <duckdb/transaction/transaction_context.hpp>

namespace duckdb {
namespace {
std::string GetNameFromInfo(const std::shared_ptr<graphar::VertexInfo>& info) { return info->GetType(); }

std::string GetNameFromInfo(const std::shared_ptr<graphar::EdgeInfo>& info) { return GetEdgeTableName(*info); }
}  // namespace

GraphArTableSet::GraphArTableSet(GraphArSchemaEntry& schema) : schema(schema) {}

void GraphArTableSet::Scan(ClientContext& context, const std::function<void(CatalogEntry&)>& callback) {
    vector<CatalogEntry*> entries;
    {
        // The callbacks below are DuckDB's work, not the catalog's.
        GraphArQueryTimer timer(context, GraphArMetrics::CATALOG_METRIC);
        std::lock_guard<std::mutex> guard(entry_lock);
        LoadEntries(context);
        entries.reserve(table_entries.size() + view_entries.size());
        // Tables and committed views cannot be replaced or removed from this catalog.
        for (auto& entry : table_entries) entries.push_back(entry.second.get());
        for (auto& entry : view_entries) {
            if (!entry.second.pending_owner) entries.push_back(entry.second.entry.get());
        }
    }
    for (auto* entry : entries) callback(*entry);
}

optional_ptr<CatalogEntry> GraphArTableSet::CreateNewEntry(CatalogTransaction transaction, CreateViewInfo& info) {
    std::lock_guard<std::mutex> guard(entry_lock);
    LoadEntries(transaction.GetContext());
    const auto& view_name = info.GetViewName().GetIdentifierName();
    const auto existing = view_entries.find(view_name);
    // A concurrent creation reserves the name until commit or rollback. It is not a visible view yet.
    if (existing != view_entries.end() && existing->second.pending_owner) {
        throw TransactionException("Concurrent GraphAr view creation: %s", view_name);
    }
    if (table_entries.find(view_name) != table_entries.end() || existing != view_entries.end()) {
        if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) return nullptr;
        // Do not replace existing entries: this catalog does not support DROP/ALTER.
        throw CatalogException("GraphAr catalog entry already exists: %s", view_name);
    }
    if (!transaction.GetContext().transaction.IsAutoCommit()) {
        throw NotImplementedException(
            "GraphAr CREATE VIEW requires autocommit; create transactional views in a DuckDB catalog");
    }
    auto& owner = transaction.transaction->Cast<GraphArTransaction>();
    auto view = make_uniq<ViewCatalogEntry>(schema.ParentCatalog(), schema, info);
    // Reserve the name now; commit publishes it without allocation or moving the catalog entry.
    auto& entry = view_entries.emplace(view_name, ViewEntry{std::move(view), &owner}).first->second;
    owner.pending_views = this;
    return entry.entry.get();
}

void GraphArTableSet::FinishTransaction(GraphArTransaction& transaction, bool commit) {
    std::lock_guard<std::mutex> guard(entry_lock);
    for (auto it = view_entries.begin(); it != view_entries.end();) {
        if (it->second.pending_owner != &transaction) {
            ++it;
        } else if (commit) {
            it->second.pending_owner = nullptr;
            ++it;
        } else {
            it = view_entries.erase(it);
        }
    }
}

template <typename InfoVector>
void GraphArTableSet::CreateTables(GraphArCatalog& catalog, const InfoVector& infos, TableEntries& entries,
                                   std::unordered_map<std::string, ReadBindData*>* statistics_bindings) {
    GraphArCounts::EdgeTotals totals;
    if constexpr (std::is_same_v<InfoVector, graphar::EdgeInfoVector>) {
        totals = GraphArCounts::ReadEdgeTotals(*catalog.GetGraphInfo());
    }
    for (const auto& info : infos) {
        CreateTableInfo create_info;
        const auto name = GetNameFromInfo(info);
        if (entries.find(name) != entries.end()) {
            throw CatalogException("Duplicate GraphAr table name: %s", name);
        }
        create_info.SetTableName(Identifier(name));
        auto bind_data = make_uniq<ReadBindData>(BufferAllocator::Get(catalog.GetDatabase()));
        if constexpr (std::is_same_v<InfoVector, graphar::VertexInfoVector>) {
            create_info.tags["type"] = "vertex";
            ReadVertices::SetBindData(catalog.GetGraphInfo(), info, *bind_data);
        } else {
            create_info.tags["type"] = "edge";
            ReadEdges::SetBindData(catalog.GetGraphInfo(), info, *bind_data, &totals);
        }
        bind_data->SetTableName(catalog.GetName().GetIdentifierName() + "." + schema.name.GetIdentifierName() + "." +
                                name);
        vector<ColumnDefinition> columns;
        for (idx_t i = 0; i < bind_data->GetFlattenPropNames().size(); ++i) {
            columns.emplace_back(Identifier(bind_data->GetFlattenPropNames()[i]), bind_data->GetFlattenPropTypes()[i]);
        }
        create_info.columns = ColumnList(std::move(columns));
        if (statistics_bindings) statistics_bindings->emplace(name, bind_data.get());
        entries.emplace(name, make_uniq<GraphArTableEntry>(catalog, schema, create_info, std::move(bind_data)));
    }
}

void GraphArTableSet::LoadEntries(ClientContext& context) {
    if (loaded) return;
    GraphArQueryTimer timer(context, GraphArMetrics::LOAD_TABLES_METRIC);
    // Goes to the bind of the scan that triggered it, if any. The tables are
    // built once per catalog, so the points of their bind data below are not
    // part of that scan.
    GraphArTimingScope load_timer(GraphArPoint::LoadTables);
    GraphArTimingTarget no_target(nullptr, context);
    auto& catalog = schema.ParentCatalog().Cast<GraphArCatalog>();
    // Publish only after all tables have been successfully bound, including an empty graph.
    TableEntries entries;
    const auto& graph = *catalog.GetGraphInfo();
    const auto& extra_info = graph.GetExtraInfo();
    const auto statistics = extra_info.find("statistics");
    std::unordered_map<std::string, ReadBindData*> bindings;
    auto* targets = statistics == extra_info.end() || statistics->second.empty() ? nullptr : &bindings;
    if (targets) targets->reserve(graph.GetVertexInfos().size() + graph.GetEdgeInfos().size());
    CreateTables(catalog, graph.GetVertexInfos(), entries, targets);
    CreateTables(catalog, graph.GetEdgeInfos(), entries, targets);
    if (targets) ReadBindData::LoadStatistics(statistics->second, bindings);
    table_entries = std::move(entries);
    loaded = true;
}

optional_ptr<CatalogEntry> GraphArTableSet::GetEntry(ClientContext& context, const EntryLookupInfo& lookup) {
    GraphArQueryTimer timer(context, GraphArMetrics::CATALOG_METRIC);
    std::lock_guard<std::mutex> guard(entry_lock);
    LoadEntries(context);
    const auto& name = lookup.GetEntryName();
    auto table = table_entries.find(name);
    if (table != table_entries.end()) return table->second.get();
    auto view = view_entries.find(name);
    if (view != view_entries.end() && !view->second.pending_owner) return view->second.entry.get();
    return nullptr;
}

}  // namespace duckdb

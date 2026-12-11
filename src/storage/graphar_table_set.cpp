#include "storage/graphar_table_set.hpp"

#include "functions/table/read_base.hpp"
#include "functions/table/read_edges.hpp"
#include "functions/table/read_vertices.hpp"
#include "storage/graphar_schema_entry.hpp"
#include "storage/graphar_table_information.hpp"
#include "storage/graphar_transaction.hpp"
#include "utils/func.hpp"
#include "utils/global_log_manager.hpp"
#include "utils/profile_metrics.hpp"

#include <duckdb/catalog/dependency_list.hpp>
#include <duckdb/common/types.hpp>
#include <duckdb/logging/logging.hpp>
#include <duckdb/parser/constraints/list.hpp>
#include <duckdb/parser/constraints/not_null_constraint.hpp>
#include <duckdb/parser/constraints/unique_constraint.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/parsed_data/create_schema_info.hpp>
#include <duckdb/parser/parsed_data/create_table_info.hpp>
#include <duckdb/parser/parsed_data/drop_info.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/parsed_data/bound_create_table_info.hpp>

#include <filesystem>

namespace duckdb {

void GraphArTableSet::FillEntry(ClientContext& context, GraphArTableInformation& table) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArTableSet::FillEntry");
    if (table.IsFilled()) {
        return;
    }
    // Does nothing as for now, but can be useful in future
}

void GraphArTableSet::Scan(ClientContext& context, const std::function<void(CatalogEntry&)>& callback) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArTableSet::Scan");
    lock_guard<mutex> l(entry_lock);
    LoadEntries(context);
    for (auto& entry : table_entries) {
        auto& table_info = entry.second;
        FillEntry(context, *table_info);
        callback(table_info->GetEntry());
    }
    for (auto& entry : view_entries) {
        callback(static_cast<CatalogEntry&>(*entry.second));
    }
}

optional_ptr<CatalogEntry> GraphArTableSet::CreateNewEntry(ClientContext& context, Catalog& catalog,
                                                           GraphArSchemaEntry& schema, CreateTableInfo& info) {
    throw NotImplementedException("GraphArTableSet::CreateNewEntry not implemented for tables; use views if suitable");
}

optional_ptr<CatalogEntry> GraphArTableSet::CreateNewEntry(ClientContext& context, Catalog& catalog,
                                                           GraphArSchemaEntry& schema, CreateViewInfo& info) {
    auto view = make_shared_ptr<ViewCatalogEntry>(catalog, schema, info);
    const auto& view_name = info.GetViewName().GetIdentifierName();
    view_entries[view_name] = view;
    DUCKDB_GRAPHAR_LOG_INFO("View was created with name " + view_name);
    return view.get();
}

template <typename InfoVector>
std::enable_if_t<
    std::is_same_v<InfoVector, graphar::VertexInfoVector> || std::is_same_v<InfoVector, graphar::EdgeInfoVector>, void>
GraphArTableSet::CreateTables(GraphArCatalog& graphar_catalog, const InfoVector& infos, GraphArTableType type) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArTableSet::CreateTables");

    for (auto& info : infos) {
        auto create_table_info = make_uniq<CreateTableInfo>();
        create_table_info->tags["type"] = (type == GraphArTableType::Vertex) ? "vertex" : "edge";
        auto file_name = GraphArFunctions::GetNameFromInfo(info);
        create_table_info->SetTableName(Identifier(file_name));

        auto bind_data = make_uniq<ReadBindData>();
        auto& graphar_catalog = catalog.Cast<GraphArCatalog>();
        if constexpr (std::is_same_v<InfoVector, graphar::VertexInfoVector>) {
            ReadVertices::SetBindData(graphar_catalog.GetGraphInfo(), info, bind_data);
        } else {
            ReadEdges::SetBindData(graphar_catalog.GetGraphInfo(), info, bind_data);
        }

        vector<ColumnDefinition> columns;
        for (idx_t i = 0; i < bind_data->GetFlattenPropNames().size(); ++i) {
            columns.emplace_back(Identifier(bind_data->GetFlattenPropNames()[i]),
                                 GraphArFunctions::graphArT2duckT(bind_data->GetFlattenPropTypes()[i]));
        }
        create_table_info->columns = ColumnList(std::move(columns));

        CreateSchemaInfo fake_schema_info;
        auto schema = make_uniq<GraphArSchemaEntry>(catalog, fake_schema_info);
        auto table_entry = make_uniq<GraphArTableEntry>(catalog, std::move(schema), *create_table_info);
        TypeInfoPtr type_info = info;
        auto table_info = make_shared_ptr<GraphArTableInformation>(graphar_catalog, std::move(table_entry), file_name,
                                                                   type, type_info);
        table_info->GetEntry().SetTableInfo(table_info);
        table_entries[file_name] = std::move(table_info);
        DUCKDB_GRAPHAR_LOG_INFO("Table was created with name " + file_name);
    }
}

void GraphArTableSet::LoadEntries(ClientContext& context) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArTableSet::LoadEntries");
    if (!table_entries.empty()) {
        return;
    }

    GraphArQueryTimer timer(context, GraphArMetrics::LOAD_TABLES_METRIC);
    // The tables are built once per catalog; this is not part of the scan
    // that happened to trigger it.
    GraphArTimingTarget no_target(nullptr, context);
    auto& graphar_catalog = catalog.Cast<GraphArCatalog>();

    CreateTables(graphar_catalog, graphar_catalog.GetGraphInfo()->GetVertexInfos(), GraphArTableType::Vertex);
    CreateTables(graphar_catalog, graphar_catalog.GetGraphInfo()->GetEdgeInfos(), GraphArTableType::Edge);

    DUCKDB_GRAPHAR_LOG_TRACE("Exiting GraphArTableSet::LoadEntries");
}

optional_ptr<GraphArTableInformation> GraphArTableSet::GetTableInfo(ClientContext& context, GraphArSchemaEntry& schema,
                                                                    const string& table_name) {
    LoadEntries(context);
    lock_guard<mutex> l(entry_lock);
    {
        auto entry = table_entries.find(table_name);
        if (entry != table_entries.end()) {
            DUCKDB_GRAPHAR_LOG_DEBUG("Found GraphArTableInformation");
            return optional_ptr<GraphArTableInformation>(*entry->second);
        }
    }
    return nullptr;
}

optional_ptr<CatalogEntry> GraphArTableSet::GetEntry(ClientContext& context, const EntryLookupInfo& lookup) {
    const auto& entry_name = lookup.GetEntryName();
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArTableSet::GetEntry " + entry_name);
    LoadEntries(context);
    lock_guard<mutex> l(entry_lock);
    {
        auto entry = table_entries.find(entry_name);
        if (entry != table_entries.end()) {
            FillEntry(context, *entry->second);
            return entry->second->GetEntry();
        }
    }
    {
        auto entry = view_entries.find(entry_name);
        if (entry != view_entries.end()) {
            return entry->second.get();
        }
    }
    return nullptr;
}

}  // namespace duckdb

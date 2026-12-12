#include "storage/graphar_table_set.hpp"

#include "functions/table/read_edges.hpp"
#include "functions/table/read_vertices.hpp"
#include "storage/graphar_catalog.hpp"
#include "storage/graphar_schema_entry.hpp"
#include "utils/func.hpp"

#include <duckdb/catalog/entry_lookup_info.hpp>
#include <duckdb/common/exception/catalog_exception.hpp>
#include <duckdb/parser/parsed_data/create_table_info.hpp>
#include <duckdb/parser/parsed_data/create_view_info.hpp>

namespace duckdb {
namespace {
std::string GetNameFromInfo(const std::shared_ptr<graphar::VertexInfo>& info) { return info->GetType(); }

std::string GetNameFromInfo(const std::shared_ptr<graphar::EdgeInfo>& info) {
    return info->GetSrcType() + "_" + info->GetEdgeType() + "_" + info->GetDstType();
}
}  // namespace

GraphArTableSet::GraphArTableSet(GraphArSchemaEntry& schema) : schema(schema) {}

void GraphArTableSet::Scan(ClientContext&, const std::function<void(CatalogEntry&)>& callback) {
    std::lock_guard<std::mutex> guard(entry_lock);
    LoadEntries();
    for (auto& entry : table_entries) callback(*entry.second);
    for (auto& entry : view_entries) callback(*entry.second);
}

optional_ptr<CatalogEntry> GraphArTableSet::CreateNewEntry(CreateViewInfo& info) {
    std::lock_guard<std::mutex> guard(entry_lock);
    LoadEntries();
    const auto& view_name = info.GetViewName().GetIdentifierName();
    if (table_entries.find(view_name) != table_entries.end() || view_entries.find(view_name) != view_entries.end()) {
        if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) return nullptr;
        // Do not replace existing entries: this catalog does not support DROP/ALTER.
        throw CatalogException("GraphAr catalog entry already exists: %s", view_name);
    }
    auto view = make_shared_ptr<ViewCatalogEntry>(schema.ParentCatalog(), schema, info);
    view_entries.emplace(view_name, view);
    return view.get();
}

template <typename InfoVector>
void GraphArTableSet::CreateTables(GraphArCatalog& catalog, const InfoVector& infos, TableEntries& entries) {
    for (const auto& info : infos) {
        CreateTableInfo create_info;
        const auto name = GetNameFromInfo(info);
        if (entries.find(name) != entries.end()) {
            throw CatalogException("Duplicate GraphAr table name: %s", name);
        }
        create_info.SetTableName(Identifier(name));
        auto bind_data = make_uniq<ReadBindData>();
        if constexpr (std::is_same_v<InfoVector, graphar::VertexInfoVector>) {
            create_info.tags["type"] = "vertex";
            ReadVertices::SetBindData(catalog.GetGraphInfo(), info, *bind_data);
        } else {
            create_info.tags["type"] = "edge";
            ReadEdges::SetBindData(catalog.GetGraphInfo(), info, *bind_data);
        }
        bind_data->SetTableName(catalog.GetName().GetIdentifierName() + "." + schema.name.GetIdentifierName() + "." +
                                name);
        vector<ColumnDefinition> columns;
        for (idx_t i = 0; i < bind_data->GetFlattenPropNames().size(); ++i) {
            columns.emplace_back(Identifier(bind_data->GetFlattenPropNames()[i]),
                                 GraphArFunctions::graphArT2duckT(bind_data->GetFlattenPropTypes()[i]));
        }
        create_info.columns = ColumnList(std::move(columns));
        entries.emplace(name, make_uniq<GraphArTableEntry>(catalog, schema, create_info, std::move(bind_data)));
    }
}

void GraphArTableSet::LoadEntries() {
    if (loaded) return;
    auto& catalog = schema.ParentCatalog().Cast<GraphArCatalog>();
    // Publish only after all tables have been successfully bound, including an empty graph.
    TableEntries entries;
    CreateTables(catalog, catalog.GetGraphInfo()->GetVertexInfos(), entries);
    CreateTables(catalog, catalog.GetGraphInfo()->GetEdgeInfos(), entries);
    table_entries = std::move(entries);
    loaded = true;
}

optional_ptr<CatalogEntry> GraphArTableSet::GetEntry(ClientContext&, const EntryLookupInfo& lookup) {
    std::lock_guard<std::mutex> guard(entry_lock);
    LoadEntries();
    const auto& name = lookup.GetEntryName();
    auto table = table_entries.find(name);
    if (table != table_entries.end()) return table->second.get();
    auto view = view_entries.find(name);
    if (view != view_entries.end()) return view->second.get();
    return nullptr;
}

}  // namespace duckdb

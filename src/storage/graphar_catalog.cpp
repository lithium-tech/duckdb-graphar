#include "storage/graphar_catalog.hpp"

#include "storage/graphar_schema_entry.hpp"
#include "storage/graphar_table_entry.hpp"
#include "storage/graphar_transaction.hpp"
#include "usage_analytics/system_info.h"
#include "utils/global_log_manager.hpp"
#include "utils/pua_init.hpp"

#include <duckdb/catalog/catalog_search_path.hpp>
#include <duckdb/common/exception/catalog_exception.hpp>
#include <duckdb/common/identifier.hpp>
#include <duckdb/parser/parsed_data/create_schema_info.hpp>
#include <duckdb/parser/parsed_data/create_table_info.hpp>
#include <duckdb/storage/database_size.hpp>

#include <filesystem>
#include <iostream>

namespace duckdb {
GraphArCatalog::GraphArCatalog(AttachedDatabase& db_p, const std::string& path_,
                               std::shared_ptr<graphar::GraphInfo>& graph_info_, ClientContext& context,
                               const std::string& database_name)
    : Catalog(db_p),
      path(path_),
      graph_info(graph_info_) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArCatalog::GraphArCatalog");
    CatalogSearchEntry entry(Identifier(database_name), Identifier("main"));
    ClientData::Get(context).catalog_search_path->Set({entry}, CatalogSetPathType::SET_DIRECTLY);
    usage_analytics::EnsureInitialized(context);
    auto& tracker = analytics::usage_analytics::Tracker::GetInstance();
    const auto process_id = std::string(tracker.common_fields().at("process_id").as_string());
    boost::json::object payload;
    payload["path"] = path;
    analytics::usage_analytics::AddSystemInfo(payload);
    tracker.emit(analytics::usage_analytics::MakeQuerySession(process_id, usage_analytics::GetActiveQueryId(context)),
                 analytics::usage_analytics::EventCode::Start, std::move(payload));
}
GraphArCatalog::~GraphArCatalog() = default;

void GraphArCatalog::Initialize(bool load_builtin) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArCatalog::Initialize");
    CreateSchemaInfo info;
    main_schema = make_uniq<GraphArSchemaEntry>(*this, info);
}

void GraphArCatalog::OnDetach(ClientContext& context) {
    auto& tracker = analytics::usage_analytics::Tracker::GetInstance();
    const auto process_id = std::string(tracker.common_fields().at("process_id").as_string());
    tracker.emit(analytics::usage_analytics::MakeQuerySession(process_id, usage_analytics::GetActiveQueryId(context)),
                 analytics::usage_analytics::EventCode::End);
}

optional_ptr<CatalogEntry> GraphArCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo& info) {
    throw NotImplementedException("GraphArCatalog::CreateSchema");
}

void GraphArCatalog::ScanSchemas(ClientContext& context, std::function<void(SchemaCatalogEntry&)> callback) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArCatalog::ScanSchemas");
    callback(*main_schema);
}

optional_ptr<SchemaCatalogEntry> GraphArCatalog::LookupSchema(CatalogTransaction transaction,
                                                              const EntryLookupInfo& schema_lookup,
                                                              OnEntryNotFound if_not_found) {
    const auto& name = schema_lookup.GetEntryIdentifier();
    if (name.empty() || name == main_schema->name) return main_schema.get();
    if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
        throw CatalogException::MissingEntry(schema_lookup, string());
    }
    return nullptr;
}

bool GraphArCatalog::InMemory() { return true; }

string GraphArCatalog::GetDBPath() { return path; }

void GraphArCatalog::DropSchema(ClientContext& context, DropInfo& info) {
    throw NotImplementedException("GraphArCatalog::DropSchema");
}

PhysicalOperator& GraphArCatalog::PlanInsert(ClientContext& context, PhysicalPlanGenerator& planner, LogicalInsert& op,
                                             optional_ptr<PhysicalOperator> plan) {
    throw NotImplementedException("GraphArCatalog::PlanInsert");
}
PhysicalOperator& GraphArCatalog::PlanCreateTableAs(ClientContext& context, PhysicalPlanGenerator& planner,
                                                    LogicalCreateTable& op, PhysicalOperator& plan) {
    throw NotImplementedException("GraphArCatalog::PlanCreateTableAs");
}
PhysicalOperator& GraphArCatalog::PlanDelete(ClientContext& context, PhysicalPlanGenerator& planner, LogicalDelete& op,
                                             PhysicalOperator& plan) {
    throw NotImplementedException("GraphArCatalog::PlanDelete");
}
PhysicalOperator& GraphArCatalog::PlanUpdate(ClientContext& context, PhysicalPlanGenerator& planner, LogicalUpdate& op,
                                             PhysicalOperator& plan) {
    throw NotImplementedException("GraphArCatalog::PlanUpdate");
}
unique_ptr<LogicalOperator> GraphArCatalog::BindCreateIndex(Binder& binder, CreateStatement& stmt,
                                                            TableCatalogEntry& table,
                                                            unique_ptr<LogicalOperator> plan) {
    throw NotImplementedException("GraphArCatalog::BindCreateIndex");
}

DatabaseSize GraphArCatalog::GetDatabaseSize(ClientContext& context) {
    throw NotImplementedException("GraphArCatalog::GetDatabaseSize");
}

}  // namespace duckdb

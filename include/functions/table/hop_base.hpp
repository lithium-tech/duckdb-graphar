#pragma once

#include "functions/table/read_base.hpp"
#include "storage/graphar_catalog.hpp"
#include "storage/graphar_schema_entry.hpp"
#include "utils/global_log_manager.hpp"

#include <arrow/util/uri.h>

#include <duckdb/catalog/entry_lookup_info.hpp>

#include <graphar/filesystem.h>

#include <algorithm>
#include <filesystem>

namespace duckdb {

enum class DirectionType { DIRECTED, REVERSED };

class HopBaseBindData : public ReadBindData {
public:
    HopBaseBindData() = default;

    std::string GetFullTableName() const {
        if (!catalog_name.empty() && !schema_name.empty() && !table_name.empty()) {
            return catalog_name + "." + schema_name + "." + table_name;
        }
        if (!catalog_name.empty() && !table_name.empty()) {
            return catalog_name + "." + table_name;
        }
        return "";
    }

    std::string GetTableName() const override {
        auto full = GetFullTableName();
        if (!full.empty()) {
            return full;
        }
        return graph_path;
    }

    graphar::AdjListType Adjacency() const {
        return direction_type == DirectionType::DIRECTED ? graphar::AdjListType::ordered_by_source
                                                         : graphar::AdjListType::ordered_by_dest;
    }

    bool SameTraversal(const HopBaseBindData& other) const {
        return GetGraphInfo() == other.GetGraphInfo() && edge_info == other.edge_info && vids == other.vids &&
               excluded_vids == other.excluded_vids && direction_type == other.direction_type;
    }

    std::shared_ptr<graphar::EdgeInfo> edge_info;
    std::vector<graphar::IdType> vids;
    std::vector<graphar::IdType> excluded_vids;
    std::string catalog_name;
    std::string schema_name;
    std::string table_name;
    std::string graph_path;

    DirectionType direction_type = DirectionType::DIRECTED;

    friend class HopBase;
};

class HopBase {
public:
    static bool IsPathArgument(const std::string& arg) {
        if (arg.find('/') != std::string::npos || arg.find('\\') != std::string::npos) {
            return true;
        }
        auto dot = arg.rfind('.');
        if (dot != std::string::npos) {
            auto ext = arg.substr(dot);
            if (ext == ".yaml" || ext == ".yml") {
                return true;
            }
        }
        return false;
    }

    static bool IsNamedParamSet(TableFunctionBindInput& input, const char* name) {
        auto it = input.named_parameters.find(Identifier(name));
        return it != input.named_parameters.end() && !it->second.IsNull();
    }

    static void SetBindDataByEdgeTable(ClientContext& context, TableFunctionBindInput& input,
                                       HopBaseBindData& bind_data) {
        DUCKDB_GRAPHAR_LOG_TRACE("HopBase::SetDataByEdgeTable");

        bind_data.table_name = StringValue::Get(input.inputs[0]);

        std::string catalog_name;

        auto catalog_entry = input.named_parameters.find("catalog");
        if (catalog_entry != input.named_parameters.end() && !catalog_entry->second.IsNull()) {
            catalog_name = StringValue::Get(catalog_entry->second);
        } else if (IsPathArgument(bind_data.table_name)) {
            DUCKDB_GRAPHAR_LOG_WARN(
                "Deprecated: Table name looks like path to graph file, use edgePath=, instead order parametr");
            SetBindDataByEdgePath(context, input, bind_data);
            return;
        }
        auto& catalog = Catalog::GetCatalog(context, Identifier(catalog_name));
        if (catalog.GetCatalogType() != GraphArCatalog::TYPE) {
            throw BinderException("Expecting a GraphAr catalog, but got %s type %s", catalog.GetName(),
                                  catalog.GetCatalogType());
        }
        bind_data.catalog_name = catalog.GetName().GetIdentifierName();

        auto& graphar_catalog = catalog.template Cast<GraphArCatalog>();
        bind_data.graph_info = graphar_catalog.GetGraphInfo();

        auto& schema = graphar_catalog.GetMainSchema();
        bind_data.schema_name = schema.name.GetIdentifierName();

        auto& tables = schema.tables;
        auto entry = tables.GetEntry(
            context, EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(bind_data.table_name))));
        if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
            throw BinderException("Table %s not found", bind_data.table_name);
        }
        const auto& table_bind = entry->Cast<GraphArTableEntry>().GetReadBindData();
        const auto* edge_info = std::get_if<std::shared_ptr<graphar::EdgeInfo>>(&table_bind.GetTypeInfo());
        if (!edge_info) {
            throw BinderException("Table %s is not an edge table", bind_data.table_name);
        }
        bind_data.edge_info = *edge_info;
        bind_data.counts = table_bind.GetCounts();

        DUCKDB_GRAPHAR_LOG_DEBUG("HopBase using edge table: " + bind_data.GetFullTableName());
    }
    static void SetBindDataByEdgePath(ClientContext& context, TableFunctionBindInput& input,
                                      HopBaseBindData& bind_data) {
        DUCKDB_GRAPHAR_LOG_TRACE("HopBase::SetBindDataByEdgePath");

        std::string file_path;
        if (!input.inputs.empty()) {
            file_path = StringValue::Get(input.inputs[0]);
        } else {
            auto edge_path_it = input.named_parameters.find(Identifier("edgePath"));
            if (edge_path_it == input.named_parameters.end() || edge_path_it->second.IsNull()) {
                throw BinderException("Missing 'edgePath' argument");
            }
            file_path = StringValue::Get(edge_path_it->second);
        }
        bind_data.graph_path = file_path;

        std::string yaml_content;
        {
            std::string no_url_path;
            auto maybe_fs = graphar::FileSystemFromUriOrPath(file_path, &no_url_path);
            if (maybe_fs.has_error()) {
                throw IOException("Failed to open edge info path '%s': %s", file_path,
                                  maybe_fs.error().message().c_str());
            }
            auto fs = maybe_fs.value();
            auto maybe_content = fs->ReadFileToValue<std::string>(no_url_path);
            if (maybe_content.has_error()) {
                throw IOException("Failed to read edge info from path '%s': %s", file_path,
                                  maybe_content.error().message().c_str());
            }
            yaml_content = maybe_content.value();
        }

        auto maybe_edge_info = graphar::EdgeInfo::Load(yaml_content);
        if (maybe_edge_info.has_error()) {
            throw IOException("Failed to parse edge info from path '%s': %s", file_path,
                              maybe_edge_info.error().message().c_str());
        }
        auto edge_info = maybe_edge_info.value();
        if (!edge_info) {
            throw IOException("Edge info is null when loading from path '%s'", file_path);
        }
        if (!edge_info->IsValidated()) {
            throw BinderException(
                "Could not load edge info from path '%s'. The file does not look like a valid EdgeInfo.yaml "
                "(expected keys: src_type, edge_type, dst_type, chunk_size, src_chunk_size, dst_chunk_size, "
                "adj_lists). Did you pass a GraphInfo.yaml instead of an EdgeInfo.yaml?",
                file_path);
        }
        bind_data.edge_info = edge_info;

        auto prefix = graphar::PathToDirectory(file_path);
        if (!arrow::util::Uri::FromString(file_path).ok()) {
            prefix = std::filesystem::absolute(file_path).lexically_normal().parent_path().generic_string();
            if (!prefix.empty() && prefix.back() != '/') {
                prefix += '/';
            }
        }

        const auto src_type = bind_data.edge_info->GetSrcType();
        const auto dst_type = bind_data.edge_info->GetDstType();
        graphar::VertexInfoVector vertex_infos;
        auto add_vertex = [&](const std::string& type, graphar::IdType chunk_size) {
            if (std::find_if(vertex_infos.begin(), vertex_infos.end(),
                             [&](const auto& v) { return v->GetType() == type; }) == vertex_infos.end()) {
                vertex_infos.push_back(graphar::CreateVertexInfo(type, chunk_size, {}, {}, "vertex/" + type + "/"));
            }
        };
        add_vertex(src_type, bind_data.edge_info->GetSrcChunkSize());
        add_vertex(dst_type, bind_data.edge_info->GetDstChunkSize());

        bind_data.graph_info = graphar::CreateGraphInfo("graph", vertex_infos, {bind_data.edge_info}, {}, prefix);
    }
    static void SetBindDataByGraphPath(ClientContext& context, TableFunctionBindInput& input,
                                       HopBaseBindData& bind_data) {
        DUCKDB_GRAPHAR_LOG_TRACE("HopBase::SetBindDataByGraphPath");

        std::string file_path;
        if (!input.inputs.empty()) {
            file_path = StringValue::Get(input.inputs[0]);
        } else {
            auto graph_path_it = input.named_parameters.find(Identifier("graphPath"));
            if (graph_path_it == input.named_parameters.end() || graph_path_it->second.IsNull()) {
                throw BinderException("Missing 'graphPath' argument");
            }
            file_path = StringValue::Get(graph_path_it->second);
        }
        bind_data.graph_path = file_path;

        const auto src_type = StringValue::Get(input.named_parameters.at("src"));
        std::string dst_type;
        auto dst_entry = input.named_parameters.find("dst");
        if (dst_entry == input.named_parameters.end() || dst_entry->second.IsNull()) {
            dst_type = src_type;
        } else {
            dst_type = StringValue::Get(dst_entry->second);
            if (dst_type != src_type) {
                throw BinderException("Expecting src and dst to be the same type");
            }
        }
        const std::string e_type = StringValue::Get(input.named_parameters.at("type"));

        DUCKDB_GRAPHAR_LOG_DEBUG("HopBase looking for: " + src_type + " " + e_type + " " + dst_type + " at " +
                                 file_path);

        auto maybe_graph_info = graphar::GraphInfo::Load(file_path);
        if (maybe_graph_info.has_error()) {
            throw IOException("Failed to load graph info from path: %s", file_path);
        }
        bind_data.graph_info = maybe_graph_info.value();

        bind_data.edge_info = bind_data.graph_info->GetEdgeInfo(src_type, e_type, dst_type);
        if (!bind_data.edge_info) {
            throw BinderException("Edges of this type are not found");
        }
    }
    static std::vector<graphar::IdType> GetVids(const vector<Value>& values) {
        std::vector<graphar::IdType> result;
        result.reserve(values.size());
        for (const auto& value : values) {
            if (value.IsNull()) throw BinderException("GraphAr VID cannot be NULL");
            result.push_back(BigIntValue::Get(value));
        }
        return result;
    }

    static void SetTwoHopBindData(TableFunctionBindInput& input, HopBaseBindData& bind_data) {
        const auto& edge = *bind_data.edge_info;
        if (edge.GetSrcType() != edge.GetDstType()) {
            throw BinderException("Expecting src and dst to be the same type");
        }
        const auto direction =
            IsNamedParamSet(input, "direction") ? StringValue::Get(input.named_parameters.at("direction")) : "out";
        if (direction == "in") {
            bind_data.direction_type = DirectionType::REVERSED;
        } else if (direction != "out") {
            throw BinderException("GraphAr traversal direction must be 'out' or 'in'");
        }
        const auto adjacency = bind_data.Adjacency();
        const auto chunk_size = direction == "out" ? edge.GetSrcChunkSize() : edge.GetDstChunkSize();
        if (chunk_size <= 0 || edge.GetChunkSize() <= 0) {
            throw BinderException("Invalid GraphAr chunk size");
        }
        if (!edge.HasAdjacentListType(adjacency)) {
            throw BinderException("GraphAr two-hop traversal requires " +
                                  std::string(graphar::AdjListTypeToString(adjacency)) + " adjacency");
        }
        if (IsNamedParamSet(input, "vids")) {
            bind_data.vids = GetVids(ListValue::GetChildren(input.named_parameters.at("vids")));
        } else if (IsNamedParamSet(input, "vid")) {
            bind_data.vids = GetVids({input.named_parameters.at("vid")});
        } else {
            throw BinderException("Expecting a named parameter vids or vid");
        }
        if (IsNamedParamSet(input, "excluded_vids")) {
            bind_data.excluded_vids = GetVids(ListValue::GetChildren(input.named_parameters.at("excluded_vids")));
        }
        if (!bind_data.counts) {
            bind_data.counts = std::make_shared<GraphArCounts>(bind_data.edge_info, bind_data.graph_info->GetPrefix());
        }
    }

    static void SetFunctionVidsParams(TableFunction& fun) {
        fun.GetSignature().AddKeywordOnly("vids", LogicalType::LIST(LogicalType::BIGINT), Value());
        fun.GetSignature().AddKeywordOnly("vid", LogicalType::BIGINT, Value());
        fun.GetSignature().AddKeywordOnly("excluded_vids", LogicalType::LIST(LogicalType::BIGINT), Value());
        fun.GetSignature().AddKeywordOnly("direction", LogicalType::VARCHAR, Value("out"));
    }

    // Overload for the graph-path mode:
    //   read_hop(path.yaml, src, type, dst, [vids|vid])
    static void SetGraphPathFunctionParams(TableFunction& fun) {
        fun.GetSignature().AddParameter("graphPath", LogicalType::VARCHAR);
        fun.GetSignature().AddKeywordOnly("src", LogicalType::VARCHAR);
        fun.GetSignature().AddKeywordOnly("type", LogicalType::VARCHAR);
        fun.GetSignature().AddKeywordOnly("dst", LogicalType::VARCHAR, Value());
        SetFunctionVidsParams(fun);
    }

    // Overload for the edge-path:
    //   read_hop(edgePath=edge.yaml, [vids|vid])   - edge info file
    static void SetEdgePathFunctionParams(TableFunction& fun) {
        fun.GetSignature().AddKeywordOnly("edgePath", LogicalType::VARCHAR);
        SetFunctionVidsParams(fun);
    }

    // Overload for the edge-path / catalog modes:
    //   read_hop(edge.yaml, [vids|vid])   - edge info file - !!!DEPRECATED!!!
    //   read_hop(table, catalog, [vids|vid]) - catalog table lookup
    static void SetEdgeCatalogFunctionParams(TableFunction& fun) {
        fun.GetSignature().AddParameter("table", LogicalType::VARCHAR);
        fun.GetSignature().AddKeywordOnly("catalog", LogicalType::VARCHAR, Value());
        SetFunctionVidsParams(fun);
    }
};

}  // namespace duckdb

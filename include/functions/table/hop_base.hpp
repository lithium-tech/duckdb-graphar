#pragma once

#include "functions/table/read_base.hpp"
#include "storage/graphar_catalog.hpp"
#include "storage/graphar_schema_entry.hpp"
#include "utils/func.hpp"
#include "utils/global_log_manager.hpp"

#include <arrow/util/uri.h>

#include <duckdb/function/table_function.hpp>

#include <graphar/filesystem.h>
#include <graphar/graph_info.h>

#include <algorithm>
#include <filesystem>
#include <limits>
#include <queue>
#include <sstream>
#include <unordered_set>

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

    std::string GetSrcName() const {
        switch (direction_type) {
            case DirectionType::DIRECTED:
                return SRC_GID_COLUMN;
            case DirectionType::REVERSED:
                return DST_GID_COLUMN;
            default:
                throw NotImplementedException("Unsupported edge direction type");
        }
    }

    std::string GetDstName() const {
        switch (direction_type) {
            case DirectionType::REVERSED:
                return SRC_GID_COLUMN;
            case DirectionType::DIRECTED:
                return DST_GID_COLUMN;
            default:
                throw NotImplementedException("Unsupported edge direction type");
        }
    }

    std::shared_ptr<graphar::EdgeInfo> edge_info;
    std::vector<graphar::IdType> vids;
    std::string catalog_name;
    std::string schema_name;
    std::string table_name;
    std::string graph_path;

    DirectionType direction_type = DirectionType::DIRECTED;
    column_t dst_column_idx;

    friend class HopBase;
};

class HopBaseGlobalTableFunctionState : public ReadBaseGlobalTableFunctionState {
public:
    HopBaseGlobalTableFunctionState() = default;
    HopBaseGlobalTableFunctionState(ReadBaseGlobalTableFunctionState& gstate)
        : ReadBaseGlobalTableFunctionState(gstate) {}

    std::string vertexesToString() {
        auto q = vertexes;

        std::ostringstream ss;
        ss << "vertexes: size=" << q.size() << " {";
        while (!q.empty()) {
            ss << q.front() << ",";
            q.pop();
        }
        ss << "}";
        return ss.str();
    }

public:
    std::shared_ptr<graphar::EdgeInfo> edge_info;

    std::queue<graphar::IdType> vertexes;
    std::unordered_set<graphar::IdType> _vertexes;
    size_t cur_idx = 0;
    size_t next_hop_idx;

    DirectionType direction_type = DirectionType::DIRECTED;
    column_t dst_column_idx;
    bool dst_column_found;

    std::pair<size_t, size_t> special_dst = {-1, -1};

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
        auto table_info = tables.GetTableInfo(context, schema, bind_data.table_name);
        if (!table_info) {
            throw BinderException("Table %s not found", bind_data.table_name);
        }
        if (table_info->GetType() != GraphArTableType::Edge) {
            throw BinderException("Table %s is not an edge table", bind_data.table_name);
        }
        bind_data.edge_info = std::get<std::shared_ptr<graphar::EdgeInfo>>(table_info->GetTypeInfo());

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
        if (!edge_info->IsValidated() || !edge_info->GetAdjacentList(graphar::AdjListType::ordered_by_source)) {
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
    static void SetBindDataVids(TableFunctionBindInput& input, HopBaseBindData& bind_data, bool build_ranges = true) {
        DUCKDB_GRAPHAR_LOG_TRACE("HopBase::SetBindDataVids");

        duckdb::vector<duckdb::Value> duck_vids;
        auto vids_entry = input.named_parameters.find("vids");
        auto vid_entry = input.named_parameters.find("vid");
        bool has_vids = vids_entry != input.named_parameters.end() && !vids_entry->second.IsNull();
        bool has_vid = vid_entry != input.named_parameters.end() && !vid_entry->second.IsNull();
        if (has_vids) {
            duck_vids = ListValue::GetChildren(vids_entry->second);
            if (duck_vids.empty()) {
                throw BinderException("Expecting non empty vids");
            }
        } else if (has_vid) {
            duck_vids = {vid_entry->second};
        } else {
            throw BinderException("Expecting a named parameter vids or vid");
        }

        bind_data.vids.resize(duck_vids.size());
        for (size_t i = 0; i < duck_vids.size(); ++i) {
            if (duck_vids[i].IsNull()) {
                throw BinderException("GraphAr VID cannot be NULL");
            }
            bind_data.vids[i] = BigIntValue::Get(duck_vids[i]);
        }

        if (build_ranges) {
            bind_data.vid_ranges.resize(bind_data.vids.size());
            std::transform(bind_data.vids.begin(), bind_data.vids.end(), bind_data.vid_ranges.begin(),
                           [](const auto& vid) {
                               if (vid == std::numeric_limits<graphar::IdType>::max()) {
                                   throw BinderException("GraphAr VID exceeds the half-open range limit");
                               }
                               return std::make_pair(vid, vid + 1);
                           });
        }
    }

    // The second hop reuses destination IDs in the source ID space.
    static void SetTwoHopBindData(TableFunctionBindInput& input, HopBaseBindData& bind_data) {
        const auto& edge = *bind_data.edge_info;
        if (edge.GetSrcType() != edge.GetDstType()) {
            throw BinderException("Expecting src and dst to be the same type");
        }
        if (edge.GetSrcChunkSize() <= 0 || edge.GetChunkSize() <= 0) {
            throw BinderException("Invalid GraphAr chunk size");
        }
        if (!edge.HasAdjacentListType(graphar::AdjListType::ordered_by_source)) {
            throw BinderException("GraphAr two-hop traversal requires ordered_by_source adjacency");
        }
        SetBindDataVids(input, bind_data, false);
    }

    static void SetBindDataFilter(HopBaseBindData& bind_data) {
        DUCKDB_GRAPHAR_LOG_TRACE("HopBase::SetBindDataDst");

        bind_data.filter_column = bind_data.GetSrcName();
    }

    static void SetBindDataDstIdx(vector<Identifier>& names, HopBaseBindData& bind_data) {
        DUCKDB_GRAPHAR_LOG_TRACE("HopBase::SetBindDataDstIdx");
        auto dst_col = bind_data.GetDstName();
        for (size_t i = 0; i < names.size(); ++i) {
            if (names[i].GetIdentifierName() == dst_col) {
                bind_data.dst_column_idx = i;
                break;
            }
        }

        DUCKDB_GRAPHAR_LOG_DEBUG("HopBase::SetBindDataDstIdx: dst_column_idx = " +
                                 std::to_string(bind_data.dst_column_idx));
    }

    static void SetGlobalState(const HopBaseBindData& bind_data, HopBaseGlobalTableFunctionState& gstate) {
        DUCKDB_GRAPHAR_LOG_TRACE("HopBase::SetGlobalState");

        gstate.graph_info = bind_data.GetGraphInfo();
        gstate.edge_info = bind_data.edge_info;

        DUCKDB_GRAPHAR_LOG_DEBUG("HopBase::SetGlobalState: vids size=" + std::to_string(bind_data.vids.size()));
        for (auto& vid : bind_data.vids) {
            gstate._vertexes.insert(vid);
            if (gstate.vertexes.size() != gstate._vertexes.size()) {
                gstate.vertexes.push(vid);
            }
        }

        gstate.next_hop_idx = gstate.vertexes.size();
        gstate.direction_type = bind_data.direction_type;
        DUCKDB_GRAPHAR_LOG_DEBUG("HopBase::SetGlobalState: dst_column_idx=" + std::to_string(bind_data.dst_column_idx));
        gstate.dst_column_idx = bind_data.dst_column_idx;

        idx_t column_idx;
        if (gstate.column_ids.empty()) {
            DUCKDB_GRAPHAR_LOG_DEBUG("HopBase::SetGlobalState: EMPTY column_ids");
            column_idx = gstate.dst_column_idx;
        } else {
            auto column_it = std::find(gstate.column_ids.begin(), gstate.column_ids.end(), gstate.dst_column_idx);
            if (column_it == gstate.column_ids.end()) {
                throw InternalException("dst_column_idx(" + std::to_string(gstate.dst_column_idx) +
                                        ") not found in column_ids");
            }

            column_idx = std::distance(gstate.column_ids.begin(), column_it);
        }
        DUCKDB_GRAPHAR_LOG_DEBUG("HopBase::SetGlobalState: column_idx=" + std::to_string(column_idx));

        auto columns_pref_num = 0;
        for (auto pg_i = 0; pg_i < gstate.prop_types.size();
             columns_pref_num += gstate.prop_types[pg_i].size(), ++pg_i) {
            if (columns_pref_num > gstate.dst_column_idx ||
                gstate.dst_column_idx >= columns_pref_num + gstate.prop_types[pg_i].size()) {
                continue;
            }

            auto projected_ind = gstate.dst_column_idx - columns_pref_num;
            if (!bind_data.pg_for_id && pg_i > 0) {
                projected_ind += gstate.id_columns_num;
            }

            auto global_projected_i = std::find(gstate.global_projected_inds[pg_i].begin(),
                                                gstate.global_projected_inds[pg_i].end(), column_idx);
            if (global_projected_i == gstate.global_projected_inds[pg_i].end()) {
                throw InternalException("Column DST " + std::to_string(gstate.dst_column_idx) +
                                        " not found in the global projected inds");
            }
            gstate.special_dst = {pg_i, global_projected_i - gstate.global_projected_inds[pg_i].begin()};
        }
        DUCKDB_GRAPHAR_LOG_DEBUG("HopBase::SetGlobalState: special_dst=" + std::to_string(gstate.special_dst.first) +
                                 ',' + std::to_string(gstate.special_dst.second));
    }

    // Parameters shared by all hop overloads: the vids/vid selectors (one of
    // them must be provided, enforced in Bind).
    // Maybe split it
    static void SetFunctionVidsParams(TableFunction& fun) {
        fun.GetSignature().AddKeywordOnly("vids", LogicalType::LIST(LogicalType::BIGINT), Value());
        fun.GetSignature().AddKeywordOnly("vid", LogicalType::BIGINT, Value());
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

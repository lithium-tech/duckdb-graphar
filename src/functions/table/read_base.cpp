#include "functions/table/read_base.hpp"

#include "utils/profile_metrics.hpp"

#include <charconv>
#include <mini-yaml/yaml/Yaml.hpp>

namespace duckdb {
namespace {

template <typename T>
bool TryParseInteger(const std::string& s, T& out) {
    auto begin = s.data();
    const auto end = begin + s.size();
    // from_chars accepts a minus sign but not the previously supported leading plus.
    if (begin != end && *begin == '+') {
        ++begin;
        if (begin != end && *begin == '-') return false;
    }
    const auto result = std::from_chars(begin, end, out);
    return result.ec == std::errc{} && result.ptr == end;
}

template <typename T>
bool ValidateAndConvertIntegerStats(const std::string& min_str, const std::string& max_str, Value& out_min,
                                    Value& out_max, Value (*creator)(T)) {
    T min_val, max_val;
    if (!TryParseInteger(min_str, min_val) || !TryParseInteger(max_str, max_val) || min_val > max_val) {
        return false;
    }
    out_min = creator(min_val);
    out_max = creator(max_val);
    return true;
}

bool ValidateAndConvertStats(const std::string& min_str, const std::string& max_str, const LogicalType& duck_type,
                             Value& out_min, Value& out_max) {
    switch (duck_type.id()) {
        case LogicalTypeId::SMALLINT:
            return ValidateAndConvertIntegerStats<int16_t>(min_str, max_str, out_min, out_max, Value::SMALLINT);
        case LogicalTypeId::INTEGER:
            return ValidateAndConvertIntegerStats<int32_t>(min_str, max_str, out_min, out_max, Value::INTEGER);
        case LogicalTypeId::BIGINT:
            return ValidateAndConvertIntegerStats<int64_t>(min_str, max_str, out_min, out_max, Value::BIGINT);
        default:
            // YAML floating-point bounds do not guarantee conservative DuckDB ordering (NaN, rounding).
            return false;
    }
}

}  // namespace

void ReadBindData::LoadStatistics() {
    const auto& extra_info = graph_info->GetExtraInfo();
    const auto statistics = extra_info.find("statistics");
    if (statistics == extra_info.end() || statistics->second.empty()) return;

    const auto table_name_key =
        params.size() == 1 ? params[0] : GetEdgeTableName(*std::get<std::shared_ptr<graphar::EdgeInfo>>(type_info));
    // Statistics keys share a flattened namespace for vertex and edge relations.
    size_t matches = 0;
    for (const auto& vertex : graph_info->GetVertexInfos()) {
        if (vertex && vertex->GetType() == table_name_key && ++matches > 1) return;
    }
    for (const auto& edge : graph_info->GetEdgeInfos()) {
        if (edge && GetEdgeTableName(*edge) == table_name_key && ++matches > 1) return;
    }
    LoadStatistics(statistics->second, {{table_name_key, this}});
}

void ReadBindData::LoadStatistics(const std::string& yaml,
                                  const std::unordered_map<std::string, ReadBindData*>& bindings) {
    if (bindings.empty()) return;
    // One parse serves the tables of an attached graph, so the point lives here.
    GraphArTimingScope timer(GraphArPoint::ParseStatistics);
    Yaml::Node parsed;
    try {
        Yaml::Parse(parsed, yaml);
    } catch (const Yaml::Exception&) {
        return;
    }
    const auto& root = parsed;
    if (!root.IsSequence()) return;

    for (auto table_it = root.Begin(), table_end = root.End(); table_it != table_end; table_it++) {
        const auto& table_node = (*table_it).second;
        if (!table_node.IsMap()) continue;
        for (auto map_it = table_node.Begin(), map_end = table_node.End(); map_it != map_end; map_it++) {
            const auto& [table_name, columns_node] = *map_it;
            if (!columns_node.IsMap()) continue;
            const auto target = bindings.find(table_name);
            if (target == bindings.end()) continue;
            auto& bind = *target->second;
            for (auto column_it = columns_node.Begin(), column_end = columns_node.End(); column_it != column_end;
                 column_it++) {
                const auto& [column_name, column_node] = *column_it;
                if (!column_node.IsMap()) continue;
                const auto it = std::find(bind.flatten_prop_names.begin(), bind.flatten_prop_names.end(), column_name);
                if (it == bind.flatten_prop_names.end()) continue;

                std::string min_val, max_val;
                for (auto stat_it = column_node.Begin(), stat_end = column_node.End(); stat_it != stat_end; stat_it++) {
                    const auto& [key, value] = *stat_it;
                    if (!value.IsScalar()) continue;
                    if (key == "min") {
                        min_val = value.As<std::string>();
                    } else if (key == "max") {
                        max_val = value.As<std::string>();
                    }
                }
                if (min_val.empty() || max_val.empty()) continue;
                const auto col_idx = it - bind.flatten_prop_names.begin();
                const auto duck_type = GraphArFunctions::graphArT2duckT(bind.flatten_prop_types[col_idx]);
                Value typed_min, typed_max;
                if (ValidateAndConvertStats(min_val, max_val, duck_type, typed_min, typed_max)) {
                    auto& stats = bind.column_stats[col_idx];
                    stats.min_val = std::move(typed_min);
                    stats.max_val = std::move(typed_max);
                    stats.has_min_max = true;
                }
            }
        }
    }
}

}  // namespace duckdb

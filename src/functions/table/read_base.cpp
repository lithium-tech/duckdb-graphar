#include "functions/table/read_base.hpp"

#include <charconv>
#include <mini-yaml/yaml/Yaml.hpp>

namespace duckdb {
namespace {

template <typename T>
bool TryParseInteger(const std::string& s, T& out) {
    auto begin = s.data();
    const auto end = begin + s.size();
    // from_chars does not accept a leading plus.
    if (begin != end && *begin == '+') {
        ++begin;
        if (begin != end && *begin == '-') return false;
    }
    const auto result = std::from_chars(begin, end, out);
    return result.ec == std::errc{} && result.ptr == end;
}

template <typename T>
std::optional<std::pair<int64_t, int64_t>> ValidateIntegerStats(const std::string& min_str,
                                                                const std::string& max_str) {
    T min_val, max_val;
    if (!TryParseInteger(min_str, min_val) || !TryParseInteger(max_str, max_val) || min_val > max_val) {
        return std::nullopt;
    }
    return std::pair<int64_t, int64_t>{min_val, max_val};
}

std::optional<std::pair<int64_t, int64_t>> ValidateStats(const std::string& min_str, const std::string& max_str,
                                                         const LogicalType& duck_type) {
    switch (duck_type.id()) {
        case LogicalTypeId::SMALLINT:
            return ValidateIntegerStats<int16_t>(min_str, max_str);
        case LogicalTypeId::INTEGER:
            return ValidateIntegerStats<int32_t>(min_str, max_str);
        case LogicalTypeId::BIGINT:
            return ValidateIntegerStats<int64_t>(min_str, max_str);
        default:
            // YAML floating-point bounds do not guarantee conservative DuckDB ordering (NaN, rounding).
            return std::nullopt;
    }
}

}  // namespace

unique_ptr<BaseStatistics> ReadBindData::GetStatistics(ClientContext& context, column_t column_index) const {
    if (column_index >= column_stats.size()) return nullptr;
    const auto is_vertex = std::holds_alternative<std::shared_ptr<graphar::VertexInfo>>(type_info);
    const auto& type = flatten_prop_types[column_index];
    auto column = column_stats[column_index];
    const auto generated = column_index < (is_vertex ? 1U : 2U);
    if (!generated && primary_key != column_index) return column.ToStatistics(type);

    std::optional<int64_t> count;
    if (is_vertex) {
        count = counts->VertexCount(context);
    } else if (counts->KnownTotal(true) == 0) {
        count = 0;
    } else {
        count = counts->VertexCount(context, *graph_info, column_index == 0);
    }
    if (!count) return column.ToStatistics(type);
    if (*count == 0) {
        column.min_max.reset();
        column.distinct_count = 0;
        auto stats = column.ToStatistics(type);
        stats->Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
        return stats;
    }
    // Primary-key NDV follows the vertex count, but its values do not follow the VID domain.
    if (generated) {
        auto lower = int64_t{0};
        auto upper = *count - 1;
        if (!is_vertex && column.min_max && column.min_max->second >= lower && column.min_max->first <= upper) {
            lower = std::max(lower, column.min_max->first);
            upper = std::min(upper, column.min_max->second);
        }
        column.min_max = std::pair{lower, upper};
    }
    if (is_vertex) column.distinct_count = static_cast<idx_t>(*count);
    return column.ToStatistics(type);
}

void ReadBindData::LoadStatistics() {
    const auto& extra_info = graph_info->GetExtraInfo();
    const auto statistics = extra_info.find("statistics");
    if (statistics == extra_info.end() || statistics->second.empty()) return;

    const auto* vertex_info = std::get_if<std::shared_ptr<graphar::VertexInfo>>(&type_info);
    const auto table_name_key = vertex_info
                                    ? (*vertex_info)->GetType()
                                    : GetEdgeTableName(*std::get<std::shared_ptr<graphar::EdgeInfo>>(type_info));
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

                const auto col_idx = it - bind.flatten_prop_names.begin();
                auto& column = bind.column_stats[col_idx];
                std::string min_val, max_val;
                for (auto stat_it = column_node.Begin(), stat_end = column_node.End(); stat_it != stat_end; stat_it++) {
                    const auto& [key, value] = *stat_it;
                    if (!value.IsScalar()) continue;
                    if (key == "min") {
                        min_val = value.As<std::string>();
                    } else if (key == "max") {
                        max_val = value.As<std::string>();
                    } else if (key == "distinct_count") {
                        int64_t count;
                        if (TryParseInteger(value.As<std::string>(), count) && count > 0) {
                            column.distinct_count = static_cast<idx_t>(count);
                        }
                    }
                }
                if (min_val.empty() || max_val.empty()) continue;
                if (auto bounds = ValidateStats(min_val, max_val, bind.flatten_prop_types[col_idx])) {
                    column.min_max = bounds;
                }
            }
        }
    }
}

}  // namespace duckdb

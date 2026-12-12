#include "functions/table/read_base.hpp"

#include <charconv>
#include <cmath>
#include <cstdlib>
#include <exception>
#include <mini-yaml/yaml/Yaml.hpp>
#include <type_traits>

namespace duckdb {
namespace {

template <typename T>
bool TryParseNumber(const std::string& s, T& out) {
    if constexpr (std::is_integral_v<T>) {
        auto begin = s.data();
        const auto end = begin + s.size();
        // from_chars accepts a minus sign but not the previously supported leading plus.
        if (begin != end && *begin == '+') {
            ++begin;
            if (begin != end && *begin == '-') return false;
        }
        const auto result = std::from_chars(begin, end, out);
        return result.ec == std::errc{} && result.ptr == end;
    } else {
        const char* start = s.c_str();
        char* end = nullptr;
        if constexpr (std::is_same_v<T, float>) {
            out = std::strtof(start, &end);
        } else {
            static_assert(std::is_same_v<T, double>);
            out = std::strtod(start, &end);
        }
        return end != start && *end == '\0' && std::isfinite(out);
    }
}

template <typename T>
bool ValidateAndConvertNumericStats(const std::string& min_str, const std::string& max_str, Value& out_min,
                                    Value& out_max, Value (*creator)(T)) {
    T min_val, max_val;
    if (!TryParseNumber(min_str, min_val) || !TryParseNumber(max_str, max_val) || min_val > max_val) {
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
            return ValidateAndConvertNumericStats<int16_t>(min_str, max_str, out_min, out_max, Value::SMALLINT);
        case LogicalTypeId::INTEGER:
            return ValidateAndConvertNumericStats<int32_t>(min_str, max_str, out_min, out_max, Value::INTEGER);
        case LogicalTypeId::BIGINT:
            return ValidateAndConvertNumericStats<int64_t>(min_str, max_str, out_min, out_max, Value::BIGINT);
        case LogicalTypeId::FLOAT:
            return ValidateAndConvertNumericStats<float>(min_str, max_str, out_min, out_max, Value::FLOAT);
        case LogicalTypeId::DOUBLE:
            return ValidateAndConvertNumericStats<double>(min_str, max_str, out_min, out_max, Value::DOUBLE);
        default:
            return false;
    }
}

}  // namespace

void ReadBindData::LoadStatistics() {
    const auto& extra_info = graph_info->GetExtraInfo();
    const auto statistics = extra_info.find("statistics");
    if (statistics == extra_info.end()) return;

    // SetBindData supplies one vertex label or the three components of an edge name.
    const auto table_name_key = params.size() == 1 ? params[0] : params[0] + "_" + params[1] + "_" + params[2];
    try {
        Yaml::Node root;
        Yaml::Parse(root, statistics->second);
        for (auto table_it = root.Begin(); table_it != root.End(); table_it++) {
            auto& table_node = (*table_it).second;
            for (auto map_it = table_node.Begin(); map_it != table_node.End(); map_it++) {
                if ((*map_it).first != table_name_key) continue;
                auto& columns_node = (*map_it).second;
                for (auto column_it = columns_node.Begin(); column_it != columns_node.End(); column_it++) {
                    const std::string column_name = (*column_it).first;
                    const auto it = std::find(flatten_prop_names.begin(), flatten_prop_names.end(), column_name);
                    if (it == flatten_prop_names.end()) continue;

                    auto& column_node = (*column_it).second;
                    std::string min_val, max_val;
                    for (auto stat_it = column_node.Begin(); stat_it != column_node.End(); stat_it++) {
                        if ((*stat_it).first == "min") {
                            min_val = (*stat_it).second.As<std::string>();
                        } else if ((*stat_it).first == "max") {
                            max_val = (*stat_it).second.As<std::string>();
                        }
                    }
                    if (min_val.empty() || max_val.empty()) continue;
                    const auto col_idx = it - flatten_prop_names.begin();
                    const auto duck_type = GraphArFunctions::graphArT2duckT(flatten_prop_types[col_idx]);
                    Value typed_min, typed_max;
                    if (ValidateAndConvertStats(min_val, max_val, duck_type, typed_min, typed_max)) {
                        auto& stats = stats_map.at(column_name);
                        stats.has_min_max = true;
                        stats.min_val = typed_min;
                        stats.max_val = typed_max;
                    }
                }
            }
        }
    } catch (const std::exception& e) {
        DUCKDB_GRAPHAR_LOG_DEBUG("Failed to parse YAML statistics: " + std::string(e.what()));
    }
}

}  // namespace duckdb

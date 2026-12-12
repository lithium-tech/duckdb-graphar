#include "functions/table/read_base.hpp"

#include <cctype>
#include <cmath>
#include <cstdlib>
#include <exception>
#include <limits>
#include <mini-yaml/yaml/Yaml.hpp>
#include <type_traits>

namespace duckdb {
namespace {

bool IsValidInteger(const std::string& s) {
    if (s.empty()) return false;
    size_t start = 0;
    if (s[0] == '-' || s[0] == '+') start = 1;
    if (start >= s.size()) return false;
    for (size_t i = start; i < s.size(); i++) {
        if (!std::isdigit(static_cast<unsigned char>(s[i]))) return false;
    }
    return true;
}

template <typename T>
bool TryParseFiniteFloatingPoint(const std::string& s, T& out) {
    if (s.empty()) return false;

    const char* start = s.c_str();
    char* end = nullptr;

    if constexpr (std::is_same_v<T, float>) {
        out = std::strtof(start, &end);
    } else if constexpr (std::is_same_v<T, double>) {
        out = std::strtod(start, &end);
    } else {
        static_assert(std::is_same_v<T, float> || std::is_same_v<T, double>);
    }

    return end != start && *end == '\0' && std::isfinite(out);
}

template <typename T>
bool ValidateAndConvertIntegerStats(const std::string& min_str, const std::string& max_str, Value& out_min,
                                    Value& out_max, Value (*creator)(T)) {
    if (!IsValidInteger(min_str) || !IsValidInteger(max_str)) return false;
    int64_t min_val = std::stoll(min_str);
    int64_t max_val = std::stoll(max_str);
    if (min_val > max_val) return false;
    if (min_val < std::numeric_limits<T>::min() || min_val > std::numeric_limits<T>::max()) return false;
    if (max_val < std::numeric_limits<T>::min() || max_val > std::numeric_limits<T>::max()) return false;
    out_min = creator(static_cast<T>(min_val));
    out_max = creator(static_cast<T>(max_val));
    return true;
}

template <typename T>
bool ValidateAndConvertFloatStats(const std::string& min_str, const std::string& max_str, Value& out_min,
                                  Value& out_max, Value (*creator)(T)) {
    T min_val;
    T max_val;

    if (!TryParseFiniteFloatingPoint(min_str, min_val) || !TryParseFiniteFloatingPoint(max_str, max_val)) {
        return false;
    }

    if (min_val > max_val) return false;

    out_min = creator(min_val);
    out_max = creator(max_val);
    return true;
}

bool ValidateAndConvertStats(const std::string& min_str, const std::string& max_str, const LogicalType& duck_type,
                             Value& out_min, Value& out_max) {
    if (min_str.empty() || max_str.empty()) {
        return false;
    }

    try {
        switch (duck_type.id()) {
            case LogicalTypeId::TINYINT:
                return ValidateAndConvertIntegerStats<int8_t>(min_str, max_str, out_min, out_max, Value::TINYINT);
            case LogicalTypeId::SMALLINT:
                return ValidateAndConvertIntegerStats<int16_t>(min_str, max_str, out_min, out_max, Value::SMALLINT);
            case LogicalTypeId::INTEGER:
                return ValidateAndConvertIntegerStats<int32_t>(min_str, max_str, out_min, out_max, Value::INTEGER);
            case LogicalTypeId::BIGINT:
                return ValidateAndConvertIntegerStats<int64_t>(min_str, max_str, out_min, out_max, Value::BIGINT);
            case LogicalTypeId::FLOAT:
                return ValidateAndConvertFloatStats<float>(min_str, max_str, out_min, out_max, Value::FLOAT);
            case LogicalTypeId::DOUBLE:
                return ValidateAndConvertFloatStats<double>(min_str, max_str, out_min, out_max, Value::DOUBLE);
            default:
                return false;
        }
    } catch (const std::exception&) {
        return false;
    }
}

}  // namespace

void ReadBindData::LoadStatistics() {
    const auto& extra_info = graph_info->GetExtraInfo();
    if (extra_info.find("statistics") != extra_info.end()) {
        std::string table_name_key;
        if (params.size() == 1) {
            table_name_key = params[0];  // Vertex: Label
        } else if (params.size() == 3) {
            table_name_key = params[0] + "_" + params[1] + "_" + params[2];  // Edge: src_edge_dst
        }

        try {
            Yaml::Node root;
            Yaml::Parse(root, extra_info.at("statistics"));

            for (auto table_it = root.Begin(); table_it != root.End(); table_it++) {
                auto& table_node = (*table_it).second;

                for (auto map_it = table_node.Begin(); map_it != table_node.End(); map_it++) {
                    std::string table_name = (*map_it).first;

                    if (table_name == table_name_key) {
                        auto& columns_node = (*map_it).second;
                        for (auto column_it = columns_node.Begin(); column_it != columns_node.End(); column_it++) {
                            std::string column_name = (*column_it).first;

                            if (stats_map.find(column_name) != stats_map.end()) {
                                auto& column_node = (*column_it).second;
                                bool has_min = false, has_max = false;
                                std::string min_val, max_val;

                                for (auto stat_it = column_node.Begin(); stat_it != column_node.End(); stat_it++) {
                                    if ((*stat_it).first == "min") {
                                        min_val = (*stat_it).second.As<std::string>();
                                        has_min = true;
                                    } else if ((*stat_it).first == "max") {
                                        max_val = (*stat_it).second.As<std::string>();
                                        has_max = true;
                                    }
                                }

                                if (has_min && has_max) {
                                    auto it =
                                        std::find(flatten_prop_names.begin(), flatten_prop_names.end(), column_name);
                                    if (it != flatten_prop_names.end()) {
                                        idx_t col_idx = it - flatten_prop_names.begin();
                                        auto duck_type = GraphArFunctions::graphArT2duckT(flatten_prop_types[col_idx]);
                                        Value typed_min, typed_max;
                                        if (ValidateAndConvertStats(min_val, max_val, duck_type, typed_min,
                                                                    typed_max)) {
                                            stats_map[column_name].has_min_max = true;
                                            stats_map[column_name].min_val = typed_min;
                                            stats_map[column_name].max_val = typed_max;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        } catch (const std::exception& e) {
            DUCKDB_GRAPHAR_LOG_DEBUG("Failed to parse YAML statistics: " + std::string(e.what()));
        }
    }
}

}  // namespace duckdb

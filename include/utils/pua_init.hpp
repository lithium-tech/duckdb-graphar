#pragma once

#include "config/config_readable_iface.h"
#include "usage_analytics/system_info.h"
#include "usage_analytics/usage_analytics.h"

#include <duckdb/common/constants.hpp>
#include <duckdb/common/types/uuid.hpp>
#include <duckdb/main/client_context.hpp>

#include <string_view>

namespace duckdb {

// Reads the product-usage-analytics extension options from the DuckDB config and
// exposes them through the generic analytics configuration interface. The values
// are read from the ClientContext so that session-level SET statements (executed
// before the first event) are honored.
class DuckDBPuaConfig final : public ::config::IConfigReadable {
public:
    explicit DuckDBPuaConfig(const ClientContext& context) {
        auto setting = [&](const char* name) {
            Value value;
            context.TryGetCurrentSetting(name, value);
            return value.ToString();
        };

        ::config::section_type section;
        section.put("path", setting("graphar_pua_sink_jsonl_file_path"));
        section.put("rotation_size_bytes", setting("graphar_pua_sink_jsonl_file_rotation_size_bytes"));
        section.put("rotation_interval_seconds", setting("graphar_pua_sink_jsonl_file_rotation_interval_seconds"));
        config_.put_child("pua_sink_jsonl_file", std::move(section));
    }

    const ::config::section_type& GetSection(const std::string& section_name) const override {
        if (section_name.empty()) {
            return config_;
        }
        if (const auto section = config_.get_child_optional(section_name)) {
            return section.get();
        }
        static const ::config::section_type empty_section;
        return empty_section;
    }

    std::string GetParameter(const std::string& section_name, const std::string& parameter_name,
                             const std::string& default_value) const override {
        const std::string path = section_name.empty() ? parameter_name : section_name + "." + parameter_name;
        return config_.get<std::string>(path, default_value);
    }

private:
    ::config::config_tree_type config_;
};

namespace usage_analytics {

// A connection owns its analytics tracker and query namespace. The existing
// sink registry is used only as a source of factories, never initialized or
// reconfigured by SQL execution. Each tracker owns its sink instances.
struct AnalyticsState final : ClientContextState {
    explicit AnalyticsState(ClientContext& context) {
        DuckDBPuaConfig analytics_config(context);
        tracker.register_sinks_from(analytics::usage_analytics::Tracker::GetInstance());
        tracker.set_module("duckdb_graphar");
        tracker.init(std::cref(analytics_config));
        // The extension registers only this sink. Failed initialization removes
        // it from the tracker; do not prepare events that cannot be emitted.
        if (!tracker.find_sink("jsonl_file")) tracker.disable();
    }

    const std::string id = UUID::ToString(UUID::GenerateRandomUUID());
    analytics::usage_analytics::Tracker tracker;
};

inline std::string GetActiveQueryId(ClientContext& context, const AnalyticsState& state) {
    if (context.transaction.HasActiveTransaction()) {
        const auto query = context.transaction.GetActiveQuery();
        if (query != MAXIMUM_QUERY_ID) {
            return state.id + ":" + std::to_string(query);
        }
    }
    return UUID::ToString(UUID::GenerateRandomUUID());
}

template <class Fill>
inline void EmitEvent(ClientContext& context, analytics::usage_analytics::EventCode code, Fill&& fill) noexcept {
    try {
        auto state = context.registered_state->GetOrCreate<AnalyticsState>("duckdb_graphar.analytics", context);
        auto& tracker = state->tracker;
        if (tracker.disabled()) return;
        boost::json::object payload;
        fill(payload);
        const auto process_id = std::string(tracker.common_fields().at("process_id").as_string());
        if (code != analytics::usage_analytics::EventCode::End) analytics::usage_analytics::AddSystemInfo(payload);
        tracker.emit(analytics::usage_analytics::MakeQuerySession(process_id, GetActiveQueryId(context, *state)), code,
                     std::move(payload));
    } catch (...) {
        // Do not propagate analytics exceptions to SQL execution.
    }
}

template <class TableName>
inline void EmitGraphOperationEvent(ClientContext& context, std::string_view function_name,
                                    TableName&& table_name) noexcept {
    EmitEvent(context, analytics::usage_analytics::EventCode::Event, [&](boost::json::object& payload) {
        payload["function"] = boost::json::string_view(function_name.data(), function_name.size());
        const auto& name = table_name();
        if (!name.empty()) {
            payload["table"] = boost::json::string_view(name.data(), name.size());
        }
    });
}

}  // namespace usage_analytics

}  // namespace duckdb

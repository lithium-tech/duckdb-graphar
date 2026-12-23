#pragma once

#include "config/config_readable_iface.h"
#include "usage_analytics/system_info.h"
#include "usage_analytics/usage_analytics.h"

#include <duckdb/common/constants.hpp>
#include <duckdb/common/types/uuid.hpp>
#include <duckdb/main/client_context.hpp>

#include <mutex>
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

// DuckDB query numbers are database-local. Namespace them by a connection-lifetime
// identity kept in DuckDB's registered state, not by a reusable object address.
struct QueryIdentity final : ClientContextState {
    const std::string id = UUID::ToString(UUID::GenerateRandomUUID());
};

inline std::string GetActiveQueryId(ClientContext& context) {
    if (context.transaction.HasActiveTransaction()) {
        const auto query = context.transaction.GetActiveQuery();
        if (query != MAXIMUM_QUERY_ID) {
            auto identity = context.registered_state->GetOrCreate<QueryIdentity>("duckdb_graphar.query_identity");
            return identity->id + ":" + std::to_string(query);
        }
    }
    return UUID::ToString(UUID::GenerateRandomUUID());
}

// Initializes the tracker lazily on first use, reading the current config from
// the ClientContext at that moment. This allows users to SET the analytics
// options before the first event (e.g. before attaching a graph), while changes
// made later in the session are ignored.
inline void EnsureInitialized(ClientContext& context) {
    static std::once_flag initialized;
    std::call_once(initialized, [&] {
        DuckDBPuaConfig analytics_config(context);
        auto& tracker = analytics::usage_analytics::Tracker::GetInstance();
        tracker.set_module("duckdb_graphar");
        tracker.init(std::cref(analytics_config));
    });
}

template <class Fill>
inline void EmitEvent(ClientContext& context, analytics::usage_analytics::EventCode code, Fill&& fill) noexcept {
    try {
        EnsureInitialized(context);
        auto& tracker = analytics::usage_analytics::Tracker::GetInstance();
        if (tracker.disabled()) return;
        boost::json::object payload;
        fill(payload);
        const auto process_id = std::string(tracker.common_fields().at("process_id").as_string());
        if (code != analytics::usage_analytics::EventCode::End) analytics::usage_analytics::AddSystemInfo(payload);
        tracker.emit(analytics::usage_analytics::MakeQuerySession(process_id, GetActiveQueryId(context)), code,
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

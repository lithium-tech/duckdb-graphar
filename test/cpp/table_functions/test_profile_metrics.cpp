#include "utils/profile_metrics.hpp"

#include <duckdb.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/main/query_profiler.hpp>

#include <catch2/catch_test_macros.hpp>

#include <filesystem>
#include <map>
#include <string>

namespace graphar_profile_metrics_test {

using duckdb::Connection;
using duckdb::DuckDB;
using duckdb::ExtensionHelper;
using duckdb::PhysicalOperatorType;
using duckdb::ProfilingNode;
using duckdb::QueryProfiler;

using ExtraInfo = std::map<std::string, std::string>;

// The tests run from the repository root (see test/cpp/CMakeLists.txt), but
// the graph info must be given by an absolute path.
std::string GraphPath() {
    return std::filesystem::absolute("data/snap-musae-github/graphar/Git.graph.yaml").string();
}

void FindTableScan(const ProfilingNode& node, ExtraInfo& result) {
    const auto& metrics = node.GetOperatorMetrics();
    if (metrics.operator_type == PhysicalOperatorType::TABLE_SCAN) {
        for (const auto& [key, value] : metrics.GetExtraInfo()) {
            result[key] = value;
        }
        return;
    }
    for (const auto& child : node.children) {
        FindTableScan(*child, result);
    }
}

// Runs `query` and returns the extra info of its (single) table scan.
ExtraInfo ScanExtraInfo(Connection& con, const std::string& query) {
    auto result = con.Query(query);
    INFO(query);
    INFO((result->HasError() ? result->GetError() : std::string()));
    REQUIRE_FALSE(result->HasError());
    ExtraInfo info;
    QueryProfiler::Get(*con.context).GetRootUnderLock([&](duckdb::optional_ptr<ProfilingNode> root) {
        if (root) {
            FindTableScan(*root, info);
        }
    });
    return info;
}

struct Session {
    DuckDB db {nullptr};
    Connection con {db};

    explicit Session(int threads) {
        (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
        REQUIRE_FALSE(con.Query("SET enable_profiling='no_output'")->HasError());
        REQUIRE_FALSE(con.Query("SET threads=" + std::to_string(threads))->HasError());
    }
};

int64_t Calls(const ExtraInfo& info, const char* key) {
    auto it = info.find(std::string(key) + GraphArMetrics::CALLS_SUFFIX);
    return it == info.end() ? 0 : std::stoll(it->second);
}

TEST_CASE("read_vertices reports every stage of the scan", "[graphar_profile]") {
    Session session(1);
    auto info =
        ScanExtraInfo(session.con, "SELECT count(*) FROM read_vertices('" + GraphPath() + "', type='Person')");

    for (const char* key : {"stage.bind", "bind.load_graph_info", "bind.set_bind_data", "stage.init",
                            "init.create_readers", "stage.init_local", "init_local.create_connection", "stage.execute",
                            "execute.get_rows_num", "reader.nested_query", "get_count.total"}) {
        INFO(key);
        REQUIRE(info.count(key) == 1);
        REQUIRE(Calls(info, key) >= 1);
        REQUIRE(std::stod(info.at(key)) >= 0.0);
    }
    REQUIRE(Calls(info, "stage.bind") == 1);
    REQUIRE(Calls(info, "stage.init") == 1);
    REQUIRE(Calls(info, "stage.init_local") == 1);
    // 37700 rows in vectors of 2048, plus the call that reports the end.
    REQUIRE(Calls(info, "stage.execute") == 20);
    // Points of other functions are not reported.
    REQUIRE(info.count("init.bfs") == 0);
    REQUIRE(info.count("execute.read_degrees") == 0);
}

TEST_CASE("Timings of a parallel scan are totals over the threads", "[graphar_profile]") {
    Session session(4);
    auto info =
        ScanExtraInfo(session.con, "SELECT count(*) FROM read_vertices('" + GraphPath() + "', type='Person')");

    // Every thread has its own local state and the same global counters.
    REQUIRE(Calls(info, "stage.init_local") == 4);
    REQUIRE(Calls(info, "init_local.create_connection") == 4);
    REQUIRE(Calls(info, "stage.init") == 1);
    REQUIRE(Calls(info, "stage.execute") >= 20);
}

TEST_CASE("A vertex-id filter shows up as pushdown and filter steps", "[graphar_profile]") {
    Session session(1);
    auto info = ScanExtraInfo(session.con, "SELECT count(*) FROM read_vertices('" + GraphPath() +
                                               "', type='Person') WHERE _graphArVertexIndex IN (1, 5000)");
    REQUIRE(Calls(info, "stage.pushdown_filter") >= 1);
    REQUIRE(Calls(info, "pushdown_filter.extract_vids") >= 1);
    REQUIRE(Calls(info, "init.set_filter") == 1);
    REQUIRE(Calls(info, "reader.filter_by_range") == 2);
}

TEST_CASE("Graph functions report their own steps", "[graphar_profile]") {
    Session session(1);
    const auto graph = GraphPath();

    auto degree = ScanExtraInfo(session.con, "SELECT count(out_degree) FROM degree('" + graph +
                                                 "', src='Person', type='knows', dst='Person')");
    REQUIRE(Calls(degree, "execute.read_degrees") >= 1);
    REQUIRE(Calls(degree, "reader.read_offsets") >= 1);

    auto shortest_path = ScanExtraInfo(session.con, "SELECT count(*) FROM shortest_path(0, 0, '" + graph +
                                                        "', src='Person', type='knows', dst='Person')");
    REQUIRE(Calls(shortest_path, "init.edges_collection") == 1);
    REQUIRE(Calls(shortest_path, "init.usage_analytics") == 1);

    auto two_hop =
        ScanExtraInfo(session.con, "SELECT count(*) FROM two_hop('" + graph + "', src='Person', type='knows', vid=1)");
    REQUIRE(Calls(two_hop, "reader.nested_query") >= 1);
    REQUIRE(Calls(two_hop, "execute.next_vertex") >= 1);
}

TEST_CASE("Nothing is reported while profiling is off", "[graphar_profile]") {
    Session session(1);
    REQUIRE_FALSE(session.con.Query("SET enable_profiling='no_output'")->HasError());
    REQUIRE_FALSE(session.con.Query("PRAGMA disable_profiling")->HasError());
    auto info =
        ScanExtraInfo(session.con, "SELECT count(*) FROM read_vertices('" + GraphPath() + "', type='Person')");
    REQUIRE(info.empty());
}

TEST_CASE("A failing bind does not leave a timing target behind", "[graphar_profile]") {
    Session session(1);
    REQUIRE(session.con.Query("SELECT * FROM read_vertices('" + GraphPath() + "', type='NoSuchType')")->HasError());
    REQUIRE(duckdb::GraphArTimings::Current() == nullptr);
    auto info =
        ScanExtraInfo(session.con, "SELECT count(*) FROM read_vertices('" + GraphPath() + "', type='Person')");
    REQUIRE(Calls(info, "stage.bind") == 1);
}

}  // namespace graphar_profile_metrics_test

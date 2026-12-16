#include "utils/profile_metrics.hpp"

#include <duckdb/main/extension_helper.hpp>
#include <duckdb/main/query_profiler.hpp>

#include <catch2/catch_test_macros.hpp>
#include <duckdb.hpp>
#include <filesystem>
#include <map>
#include <string>
#include <thread>
#include <vector>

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
std::string GraphPath() { return std::filesystem::absolute("data/snap-musae-github/graphar/Git.graph.yaml").string(); }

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

// The graphar.* metrics of the last statement, in seconds.
std::map<std::string, double> QueryMetrics(Connection& con) {
    std::map<std::string, double> metrics;
    QueryProfiler::Get(*con.context)
        .GetFinalizedProfileUnderLock([&](duckdb::optional_ptr<const duckdb::GatheredMetrics> gathered,
                                          duckdb::optional_ptr<const ProfilingNode>) {
            if (!gathered) {
                return;
            }
            for (const auto& [key, value] : gathered->GetMetrics()) {
                if (key.rfind("graphar.", 0) == 0) {
                    metrics[key] = value.GetValue<double>();
                }
            }
        });
    return metrics;
}

struct Session {
    DuckDB db{nullptr};
    Connection con{db};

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

// A vertex scan that reads a property file: count(*) alone is answered from
// the vertex count alone, without opening any file.
std::string VertexScan() {
    return "SELECT count(*) FROM read_vertices('" + GraphPath() + "', type='Person') WHERE id >= 0";
}

TEST_CASE ("read_vertices reports every stage of the scan", "[graphar_profile]") {
    Session session(1);
    auto info = ScanExtraInfo(session.con, VertexScan());

    for (const char* key :
         {"stage.bind", "bind.load_graph_info", "bind.set_bind_data", "stage.init", "init.usage_analytics",
          "stage.init_local", "stage.execute", "execute.acquire_task", "execute.start_task", "execute.read_task",
          "execute.open_file", "execute.read_chunk", "reader.fetch", "execute.filter", "counts.read_file"}) {
        INFO(key);
        REQUIRE(info.count(key) == 1);
        REQUIRE(Calls(info, key) >= 1);
        REQUIRE(std::stod(info.at(key)) >= 0.0);
    }
    REQUIRE(Calls(info, "stage.bind") == 1);
    REQUIRE(Calls(info, "stage.init") == 1);
    // The reader metrics of the scanner are reported next to the timings.
    REQUIRE(info.at("GraphAr layout") == "vertex");
    // Points of other functions are not reported.
    REQUIRE(info.count("init.bfs") == 0);
    REQUIRE(info.count("execute.read_degrees") == 0);
}

TEST_CASE ("Every thread of a scan adds to the same timings", "[graphar_profile]") {
    Session session(1);
    using Point = duckdb::GraphArPoint;
    constexpr int workers = 4;
    constexpr int calls = 1000;

    duckdb::GraphArTimings timings;
    std::vector<std::thread> threads;
    for (int worker = 0; worker < workers; ++worker) {
        threads.emplace_back([&] {
            duckdb::GraphArTimingTarget target(&timings, *session.con.context);
            for (int call = 0; call < calls; ++call) {
                duckdb::GraphArTimingScope timer(Point::ReadChunk);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    duckdb::GraphArTimingTotals totals;
    timings.AddTo(totals);
    CHECK(totals.calls[static_cast<size_t>(Point::ReadChunk)] == workers * calls);
    CHECK(totals.nanos[static_cast<size_t>(Point::ReadChunk)] > 0);
    // The points of the other callbacks are not touched.
    CHECK(totals.calls[static_cast<size_t>(Point::Bind)] == 0);
}

TEST_CASE ("A pushed-down filter is applied while scanning", "[graphar_profile]") {
    Session session(1);
    auto info = ScanExtraInfo(session.con, "SELECT count(*) FROM read_vertices('" + GraphPath() +
                                               "', type='Person') WHERE _graphArVertexIndex IN (1, 5000) AND id >= 0");
    REQUIRE(Calls(info, "execute.acquire_task") >= 1);
    REQUIRE(Calls(info, "execute.filter") >= 1);
}

TEST_CASE ("Graph functions report their own steps", "[graphar_profile]") {
    Session session(1);
    const auto graph = GraphPath();

    auto degree = ScanExtraInfo(
        session.con, "SELECT count(out_degree) FROM degree('" + graph + "', src='Person', type='knows', dst='Person')");
    REQUIRE(Calls(degree, "init.create_readers") == 1);
    REQUIRE(Calls(degree, "execute.read_degrees") >= 1);
    REQUIRE(Calls(degree, "reader.read_offsets") >= 1);

    // 1 -> 2370 -> 184: the search runs on both adjacency lists.
    auto shortest_path = ScanExtraInfo(session.con, "SELECT count(*) FROM shortest_path(1, 184, '" + graph +
                                                        "', src='Person', type='knows', dst='Person')");
    REQUIRE(Calls(shortest_path, "init.usage_analytics") == 1);
    REQUIRE(Calls(shortest_path, "init.edges_collection") == 1);
    REQUIRE(Calls(shortest_path, "init.bfs") == 1);

    auto two_hop =
        ScanExtraInfo(session.con, "SELECT count(*) FROM two_hop('" + graph + "', src='Person', type='knows', vid=1)");
    REQUIRE(Calls(two_hop, "stage.init") == 1);
    REQUIRE(Calls(two_hop, "execute.acquire_task") >= 1);
    REQUIRE(Calls(two_hop, "execute.read_task") >= 1);
}

TEST_CASE ("Attaching a graph and creating its tables are reported", "[graphar_profile]") {
    Session session(1);
    auto& con = session.con;
    // Only this coverage profiles statements without profiled operators, like ATTACH.
    REQUIRE_FALSE(con.Query("SET profiling_coverage='ALL'")->HasError());

    REQUIRE_FALSE(con.Query("ATTACH '" + GraphPath() + "' AS test_db (TYPE duckdb_graphar)")->HasError());
    REQUIRE(QueryMetrics(con).count("graphar.attach") == 1);

    // The tables are created by the first lookup, which is not part of the scan.
    auto table = ScanExtraInfo(con, "SELECT count(*) FROM test_db.Person");
    REQUIRE(Calls(table, "stage.execute") >= 1);
    REQUIRE(Calls(table, "bind.set_bind_data") == 0);
    auto created = QueryMetrics(con);
    REQUIRE(created.count("graphar.load_tables") == 1);
    REQUIRE(created["graphar.load_tables"] >= 0.0);

    REQUIRE(ScanExtraInfo(con, "SELECT count(*) FROM test_db.Person").count("stage.execute") == 1);
    REQUIRE(QueryMetrics(con).count("graphar.load_tables") == 0);

    // A function bound through the catalog reports the lookup.
    auto hop = ScanExtraInfo(con, "SELECT count(*) FROM read_hop('Person_knows_Person', catalog='test_db', vid=1)");
    REQUIRE(Calls(hop, "bind.catalog_lookup") == 1);
    REQUIRE(Calls(hop, "stage.bind") == 1);
}

TEST_CASE ("Nothing is reported while profiling is off", "[graphar_profile]") {
    Session session(1);
    REQUIRE_FALSE(session.con.Query("SET enable_profiling='no_output'")->HasError());
    REQUIRE_FALSE(session.con.Query("PRAGMA disable_profiling")->HasError());
    auto info = ScanExtraInfo(session.con, VertexScan());
    REQUIRE(info.empty());
}

TEST_CASE ("A failing bind does not leave a timing target behind", "[graphar_profile]") {
    Session session(1);
    REQUIRE(session.con.Query("SELECT * FROM read_vertices('" + GraphPath() + "', type='NoSuchType')")->HasError());
    REQUIRE(duckdb::GraphArTimings::Current() == nullptr);
    auto info = ScanExtraInfo(session.con, VertexScan());
    REQUIRE(Calls(info, "stage.bind") == 1);
}

}  // namespace graphar_profile_metrics_test

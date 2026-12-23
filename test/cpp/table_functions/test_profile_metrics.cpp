#include "utils/profile_metrics.hpp"

#include <duckdb/main/extension_helper.hpp>
#include <duckdb/main/query_profiler.hpp>

#include <catch2/catch_test_macros.hpp>
#include <duckdb.hpp>
#include <filesystem>
#include <map>
#include <stdexcept>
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

// Times are reported rounded to a microsecond.
constexpr double ROUNDING = 0.000003;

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

// The graphar.* metrics of the last statement: timings in seconds, counters as
// numbers.
std::map<std::string, double> LastQueryMetrics(Connection& con) {
    std::map<std::string, double> metrics;
    QueryProfiler::Get(*con.context)
        .GetFinalizedProfileUnderLock([&](duckdb::optional_ptr<const duckdb::GatheredMetrics> gathered,
                                          duckdb::optional_ptr<const ProfilingNode>) {
            if (!gathered) {
                return;
            }
            for (const auto& [key, value] : gathered->GetMetrics()) {
                if (key.rfind("graphar.", 0) != 0) {
                    continue;
                }
                metrics[key] = value.type().id() == duckdb::LogicalTypeId::UBIGINT
                                   ? static_cast<double>(value.GetValue<uint64_t>())
                                   : value.GetValue<double>();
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

// Seconds of `key`, or 0 when the point did not fire.
double Seconds(const ExtraInfo& info, const char* key) {
    auto it = info.find(key);
    return it == info.end() ? 0.0 : std::stod(it->second);
}

int64_t Scalar(Connection& con, const std::string& query) {
    auto result = con.Query(query);
    INFO((result->HasError() ? result->GetError() : std::string()));
    REQUIRE_FALSE(result->HasError());
    return result->Collection().GetValue(0, 0).GetValue<int64_t>();
}

// A vertex scan that reads a property file: count(*) alone is answered from
// the vertex count alone, without opening any file.
std::string VertexScan() {
    return "SELECT count(*) FROM read_vertices('" + GraphPath() + "', type='Person') WHERE id >= 0";
}

TEST_CASE ("read_vertices reports every stage of the scan", "[graphar_profile]") {
    Session session(1);
    auto info = ScanExtraInfo(session.con, VertexScan());

    for (const char* key : {"stage.bind", "bind.load_graph_info", "bind.set_bind_data", "stage.init",
                            "init.usage_analytics", "stage.init_local", "stage.execute", "execute.acquire_task",
                            "execute.start_task", "execute.read_task", "execute.open_file", "execute.read_chunk",
                            "reader.fetch", "execute.filter", "counts.read_file", "library.total"}) {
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

TEST_CASE ("Every point is a query-level metric", "[graphar_profile]") {
    Session session(1);
    REQUIRE(ScanExtraInfo(session.con, VertexScan()).count("stage.bind") == 1);
    auto metrics = LastQueryMetrics(session.con);
    REQUIRE(metrics.count("graphar.stage.bind") == 1);
    REQUIRE(metrics["graphar.stage.bind_count"] == 1);
    REQUIRE(metrics["graphar.stage.init_count"] == 1);
    REQUIRE(metrics["graphar.library.total_count"] >= 1);
    REQUIRE(metrics["graphar.execute.read_chunk_count"] >= 1);

    // Two scans of one query are summed.
    const auto other = "SELECT count(*) FROM read_vertices('" + GraphPath() + "', type='Person') WHERE id >= 1";
    REQUIRE(ScanExtraInfo(session.con, VertexScan() + " UNION ALL " + other).count("stage.bind") == 1);
    REQUIRE(LastQueryMetrics(session.con)["graphar.stage.bind_count"] == 2);

    // The metrics are listed, so they can be selected with tracked_metrics.
    REQUIRE(Scalar(session.con,
                   "SELECT count(*) FROM duckdb_available_metrics() WHERE metric_name IN "
                   "('graphar.stage.bind', 'graphar.stage.bind_count', 'graphar.library.total', 'graphar.attach', "
                   "'graphar.load_tables', 'graphar.catalog')") == 6);
    // Every point is a timing and a counter.
    REQUIRE(Scalar(session.con,
                   "SELECT count(*) FROM duckdb_available_metrics() WHERE metric_name LIKE 'graphar.%'") ==
            3 + 2 * static_cast<int64_t>(GraphArMetrics::POINT_COUNT));
}

TEST_CASE ("Time spent in the GraphAr library is reported with the scan", "[graphar_profile]") {
    Session session(1);
    auto info = ScanExtraInfo(session.con, VertexScan());

    // With DuckDB's own readers the library only loads the graph info; the
    // vertex count and the data files are read by DuckDB, outside the library.
    REQUIRE(Calls(info, "library.total") >= 1);
    REQUIRE(Calls(info, "counts.read_file") >= 1);
    REQUIRE(Seconds(info, "library.total") + ROUNDING >= Seconds(info, "bind.load_graph_info"));
    REQUIRE(Seconds(info, "library.total") <= Seconds(info, "bind.load_graph_info") + ROUNDING);
    // Library calls are made by the stages of the scan, so they fit into them.
    double stages = 0;
    for (const char* key :
         {"stage.bind", "stage.cardinality", "stage.statistics", "stage.init", "stage.init_local", "stage.execute"}) {
        stages += Seconds(info, key);
    }
    REQUIRE(stages > 0);
    REQUIRE(Seconds(info, "library.total") <= stages + ROUNDING);
}

TEST_CASE ("Files read through the GraphAr library are part of library.total", "[graphar_profile]") {
    Session session(1);
    auto& con = session.con;
    REQUIRE_FALSE(con.Query("SET graphar_internal_reader_type='arrow'")->HasError());
    auto info = ScanExtraInfo(con, VertexScan());

    REQUIRE(Calls(info, "reader.open_file_system") >= 1);
    REQUIRE(Calls(info, "reader.read_file") >= 1);
    REQUIRE(Calls(info, "reader.arrow_to_duck") >= 1);
    // DuckDB's Parquet reader opens nothing.
    REQUIRE(Calls(info, "execute.open_file") == 0);
    REQUIRE(Calls(info, "reader.fetch") == 0);
    // The vertex count and the data files go through the library, one after the other.
    REQUIRE(Seconds(info, "library.total") + ROUNDING >=
            Seconds(info, "reader.read_file") + Seconds(info, "counts.read_file"));

    // So do the CSR offsets of a degree scan.
    auto degree = ScanExtraInfo(
        con, "SELECT count(out_degree) FROM degree('" + GraphPath() + "', src='Person', type='knows', dst='Person')");
    REQUIRE(Calls(degree, "reader.read_offsets") >= 1);
    REQUIRE(Calls(degree, "reader.open_offsets") == 0);
    REQUIRE(Calls(degree, "reader.fetch_offsets") == 0);
}

TEST_CASE ("CSR offsets read by DuckDB are reported next to the library time", "[graphar_profile]") {
    Session session(1);
    const auto graph = GraphPath();

    // degree streams the offsets of one file; two_hop opens them while planning.
    auto degree = ScanExtraInfo(
        session.con, "SELECT count(out_degree) FROM degree('" + graph + "', src='Person', type='knows', dst='Person')");
    REQUIRE(Calls(degree, "reader.open_offsets") >= 1);
    REQUIRE(Calls(degree, "reader.fetch_offsets") >= 1);
    REQUIRE(Seconds(degree, "execute.read_degrees") + ROUNDING >=
            Seconds(degree, "reader.open_offsets") + Seconds(degree, "reader.fetch_offsets"));

    auto two_hop = ScanExtraInfo(session.con,
                                 "SELECT count(*) FROM two_hop('" + graph + "', src='Person', type='knows', vid=1)");
    REQUIRE(Calls(two_hop, "reader.open_offsets") >= 1);
    REQUIRE(Calls(two_hop, "reader.fetch_offsets") >= 1);
    // The native reads are no library calls: only the graph info is.
    REQUIRE(Calls(two_hop, "reader.read_offsets") == 0);
    REQUIRE(Seconds(two_hop, "library.total") <= Seconds(two_hop, "bind.load_graph_info") + ROUNDING);
}

TEST_CASE ("Nested calls into the GraphAr library count once for library.total", "[graphar_profile]") {
    Session session(1);
    using Point = duckdb::GraphArPoint;
    auto index = [](Point point) { return static_cast<size_t>(point); };

    duckdb::GraphArTimings timings;
    duckdb::GraphArTimingTarget target(&timings, *session.con.context);
    {
        duckdb::GraphArLibraryScope outer(Point::ApplyFilters);
        duckdb::GraphArLibraryScope inner(Point::ReadOffsets);
    }
    {
        try {
            duckdb::GraphArLibraryScope failing(Point::LoadGraphInfo);
            throw std::runtime_error("load failed");
        } catch (const std::runtime_error&) {
            // The scope of the failed call must be left behind.
        }
    }
    {
        duckdb::GraphArLibraryScope after(Point::ReadOffsets);
    }

    duckdb::GraphArTimingTotals totals;
    timings.AddTo(totals);
    CHECK(totals.calls[index(Point::ApplyFilters)] == 1);
    CHECK(totals.calls[index(Point::ReadOffsets)] == 2);
    CHECK(totals.calls[index(Point::LoadGraphInfo)] == 0);
    // The nested call is part of its outer call, the failed one is dropped.
    CHECK(totals.calls[index(Point::Library)] == 2);
    CHECK(totals.nanos[index(Point::Library)] <=
          totals.nanos[index(Point::ApplyFilters)] + totals.nanos[index(Point::ReadOffsets)]);
}

TEST_CASE ("A failed call into the GraphAr library does not hide the next ones", "[graphar_profile]") {
    Session session(1);
    REQUIRE(session.con.Query("SELECT count(*) FROM read_vertices('" + GraphPath() + ".missing.yaml', type='Person')")
                ->HasError());
    auto info = ScanExtraInfo(session.con, VertexScan());
    REQUIRE(Calls(info, "library.total") >= 1);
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

    auto two_hop =
        ScanExtraInfo(session.con, "SELECT count(*) FROM two_hop('" + graph + "', src='Person', type='knows', vid=1)");
    REQUIRE(Calls(two_hop, "stage.init") == 1);
    REQUIRE(Calls(two_hop, "execute.acquire_task") >= 1);
    REQUIRE(Calls(two_hop, "execute.read_task") >= 1);
}

TEST_CASE ("The shortest path search reports its calls into the GraphAr library", "[graphar_profile]") {
    Session session(1);
    // 1 -> 2370 -> 184: the search expands the frontier of both ends and walks
    // past the first edge of vertex 1.
    auto info = ScanExtraInfo(session.con, "SELECT count(*) FROM shortest_path(1, 184, '" + GraphPath() +
                                               "', src='Person', type='knows', dst='Person')");
    REQUIRE(Calls(info, "init.usage_analytics") == 1);
    REQUIRE(Calls(info, "init.edges_collection") == 1);
    REQUIRE(Calls(info, "init.bfs") == 1);
    REQUIRE(Calls(info, "bfs.find_edges") >= 2);
    REQUIRE(Calls(info, "bfs.read_endpoint") >= 2);
    REQUIRE(Calls(info, "bfs.next_edge") >= 1);
    // The edge walk of the search, the collections and the graph info are all
    // library calls, and none of them is inside another. The rest of the
    // search (visited checks, queue pushes) is not.
    const double walk =
        Seconds(info, "bfs.find_edges") + Seconds(info, "bfs.read_endpoint") + Seconds(info, "bfs.next_edge");
    REQUIRE(Seconds(info, "init.bfs") + ROUNDING >= walk);
    REQUIRE(Seconds(info, "library.total") + ROUNDING >=
            walk + Seconds(info, "init.edges_collection") + Seconds(info, "bind.load_graph_info"));
    // They all happen in bind and init.
    REQUIRE(Seconds(info, "library.total") <= Seconds(info, "stage.bind") + Seconds(info, "stage.init") + ROUNDING);
}

TEST_CASE ("Attaching a graph and resolving its catalog are reported", "[graphar_profile]") {
    Session session(1);
    auto& con = session.con;
    // Only this coverage profiles statements without profiled operators, like ATTACH.
    REQUIRE_FALSE(con.Query("SET profiling_coverage='ALL'")->HasError());
    const auto attach = "ATTACH '" + GraphPath() + "' AS test_db (TYPE duckdb_graphar)";

    REQUIRE_FALSE(con.Query(attach)->HasError());
    auto attached = LastQueryMetrics(con);
    REQUIRE(attached.count("graphar.attach") == 1);
    // ATTACH has no scan: the graph info load is reported for the query.
    REQUIRE(attached["graphar.library.total_count"] == 1);
    REQUIRE(attached["graphar.library.total"] <= attached["graphar.attach"] + ROUNDING);

    // The tables are created by the first lookup, which is not part of the scan.
    auto table = ScanExtraInfo(con, "SELECT count(*) FROM test_db.Person");
    REQUIRE(Calls(table, "stage.execute") >= 1);
    REQUIRE(Calls(table, "bind.set_bind_data") == 0);
    auto created = LastQueryMetrics(con);
    REQUIRE(created.count("graphar.load_tables") == 1);
    REQUIRE(created.count("graphar.catalog") == 1);
    REQUIRE(created["graphar.load_tables"] <= created["graphar.catalog"] + ROUNDING);

    REQUIRE(ScanExtraInfo(con, "SELECT count(*) FROM test_db.Person").count("stage.execute") == 1);
    auto resolved = LastQueryMetrics(con);
    REQUIRE(resolved.count("graphar.catalog") == 1);
    REQUIRE(resolved.count("graphar.load_tables") == 0);

    // A fresh catalog: its tables are created by the first function bound through it.
    // Attaching made it the default database, which cannot be detached.
    REQUIRE_FALSE(con.Query("USE memory")->HasError());
    REQUIRE_FALSE(con.Query("DETACH test_db")->HasError());
    REQUIRE_FALSE(con.Query(attach)->HasError());
    auto hop = ScanExtraInfo(con, "SELECT count(*) FROM read_hop('Person_knows_Person', catalog='test_db', vid=1)");
    REQUIRE(Calls(hop, "bind.catalog_lookup") == 1);
    REQUIRE(Calls(hop, "catalog.load_tables") == 1);
    REQUIRE(Seconds(hop, "catalog.load_tables") <= Seconds(hop, "bind.catalog_lookup") + ROUNDING);
    // The tables made by the catalog are not the bind data of this scan.
    REQUIRE(Calls(hop, "bind.set_bind_data") == 1);
}

TEST_CASE ("Nothing is reported while profiling is off", "[graphar_profile]") {
    Session session(1);
    REQUIRE_FALSE(session.con.Query("SET enable_profiling='no_output'")->HasError());
    REQUIRE_FALSE(session.con.Query("PRAGMA disable_profiling")->HasError());
    auto info = ScanExtraInfo(session.con, VertexScan());
    REQUIRE(info.empty());
}

TEST_CASE ("A prepared statement reports its bind where it binds", "[graphar_profile]") {
    Session session(1);
    auto& con = session.con;
    // DuckDB profiles a statement that only plans with this coverage.
    REQUIRE_FALSE(con.Query("SET profiling_coverage='ALL'")->HasError());
    REQUIRE_FALSE(con.Query("PREPARE scan AS " + VertexScan())->HasError());
    auto prepared = LastQueryMetrics(con);
    REQUIRE(prepared["graphar.stage.bind_count"] == 1);
    REQUIRE(prepared["graphar.stage.execute_count"] == 0);

    REQUIRE_FALSE(con.Query("EXECUTE scan")->HasError());
    // Like DuckDB's own planner time, the bind stays with PREPARE.
    auto executed = LastQueryMetrics(con);
    REQUIRE(executed.count("graphar.stage.bind") == 0);
    REQUIRE(executed["graphar.stage.execute_count"] >= 1);
    // The scan still shows the bind of its bind data next to the operator.
    REQUIRE(Calls(ScanExtraInfo(con, "EXECUTE scan"), "stage.bind") == 1);
}

TEST_CASE ("A planning callback that fails leaves nothing behind", "[graphar_profile]") {
    Session session(1);
    // two_hop hands its bind data over and then rejects the NULL VID: the data
    // is gone before the bind callback unwinds out of its stage scope.
    auto failed = session.con.Query("SELECT count(*) FROM two_hop('" + GraphPath() +
                                    "', src='Person', type='knows', dst='Person', vids=[NULL::BIGINT])");
    REQUIRE(failed->HasError());
    REQUIRE(duckdb::GraphArTimings::Current() == nullptr);
    REQUIRE(Calls(ScanExtraInfo(session.con, VertexScan()), "stage.bind") == 1);
}

TEST_CASE ("A failing bind does not leave a timing target behind", "[graphar_profile]") {
    Session session(1);
    REQUIRE(session.con.Query("SELECT * FROM read_vertices('" + GraphPath() + "', type='NoSuchType')")->HasError());
    REQUIRE(duckdb::GraphArTimings::Current() == nullptr);
    auto info = ScanExtraInfo(session.con, VertexScan());
    REQUIRE(Calls(info, "stage.bind") == 1);
}

}  // namespace graphar_profile_metrics_test

#include "basic_graphar_fixture.hpp"
#include "functions/table/read_edges.hpp"
#include "readers/adjacency_scan.hpp"
#include "readers/edge_table_scan.hpp"
#include "readers/native_parquet_scan.hpp"
#include "readers/offset_reader.hpp"

#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/common/vector_size.hpp>
#include <duckdb/execution/execution_context.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/main/query_profiler.hpp>
#include <duckdb/parallel/thread_context.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>

#include <graphar/filesystem.h>
#include <graphar/writer_util.h>

#include <boost/json/parse.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <map>
#include <sstream>
#include <tuple>
#include <type_traits>

TEMPLATE_TEST_CASE_METHOD(BasicGrapharFixture, "Chunk-oriented hop scan preserves edge multisets",
                          "[two_hop][read_hop_filtered]", FILE_TYPES_FOR_TEST) {
    using namespace duckdb;
    std::vector<VertexData> vertices;
    for (int64_t vid = 0; vid < 8; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    }
    const std::vector<std::array<int64_t, 4>> rows = {
        {0, 0, 1, 11}, {0, 1, 2, 12}, {0, 2, 3, 13}, {0, 3, 4, 14}, {0, 1, 2, 12}, {1, 4, 5, 21}, {1, 4, 5, 21},
        {2, 6, 0, 30}, {2, 7, 9, 31}, {3, 5, 2, 41}, {4, 6, 8, 51}, {6, 7, 7, 61}, {3, 0, 6, 42}};
    std::vector<EdgeData> edges;
    std::string values;
    for (const auto& row : rows) {
        const std::string label = row[2] >= 2 ? "eligible relationship" : "rejected relationship";
        edges.emplace_back(row[0], row[1],
                           std::unordered_map<std::string, PropertyValue>{
                               {"weight", row[2]}, {"rank_value", row[3]}, {"label", label}});
        if (!values.empty()) values += ",";
        values += "(" + std::to_string(row[0]) + "," + std::to_string(row[1]) + "," + std::to_string(row[2]) + "," +
                  std::to_string(row[3]) + ",'" + label + "')";
    }
    EdgesSchema schema(
        "Person", "knows", "Person", 2, true,
        {{"weight", "int64", false, false}, {"rank_value", "int64", false, false}, {"label", "string", false, false}},
        edges, 8);
    schema.split_property_groups = true;
    const auto folder =
        this->CreateTestGraph("hop_chunks", {{"Person", 4, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto path = folder + "/hop_chunks.graph.yaml";
    (void)ExtensionHelper::LoadExtension(this->db, "duckdb_graphar");
    auto setup = this->conn.Query(
        "CREATE TEMP TABLE reference_edges(src BIGINT, dst BIGINT, weight BIGINT, "
        "rank_value BIGINT, label VARCHAR);");
    REQUIRE_FALSE(setup->HasError());
    setup = this->conn.Query("INSERT INTO reference_edges VALUES " + values);
    REQUIRE_FALSE(setup->HasError());

    setup = this->conn.Query("ATTACH '" + path + "' AS edge_scan_graph (TYPE duckdb_graphar)");
    REQUIRE_FALSE(setup->HasError());
    setup = this->conn.Query("CREATE TEMP TABLE selected_vids AS SELECT unnest([0::BIGINT,4,5,4,NULL]) AS vid");
    setup->ThrowIfError();
    const std::string edge_table = "edge_scan_graph.main.Person_knows_Person";
    auto check_edges = [&](const std::string& actual, const std::string& expected) {
        const auto sql = "WITH got AS (" + actual + "), wanted AS (" + expected +
                         ") "
                         "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                         "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))";
        auto result = this->conn.Query(sql);
        INFO(sql);
        if (result->HasError()) {
            INFO(result->GetError());
            REQUIRE_FALSE(result->HasError());
        }
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 0);
    };
    const std::string arguments = "('" + path + "', src='Person', type='knows', dst='Person', vids=[0,4,0])";
    const std::string predicate = "(weight >= 2 AND rank_value <> 13) OR NULLIF(weight,2)=1";
    auto with_filter = [&](const std::string& filter) {
        std::string quoted;
        for (char c : filter) {
            quoted += c;
            if (c == '\'') quoted += c;
        }
        return arguments.substr(0, arguments.size() - 1) + ", edge_filter='" + quoted + "')";
    };
    auto check = [&](const std::string& actual, const std::string& columns, const std::string& filter) {
        const auto sql = "WITH passed AS (SELECT * FROM reference_edges WHERE " + filter +
                         "), "
                         "wanted AS (SELECT " +
                         columns +
                         " FROM passed WHERE src IN "
                         "(SELECT unnest([0,4]) UNION SELECT dst FROM passed WHERE src IN (0,4))), "
                         "got AS (" +
                         actual +
                         ") "
                         "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                         "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))";
        auto result = this->conn.Query(sql);
        INFO(sql);
        if (result->HasError()) {
            INFO(result->GetError());
            REQUIRE_FALSE(result->HasError());
        }
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 0);
    };
    setup = this->conn.Query("SET GLOBAL preserve_insertion_order=false");
    REQUIRE_FALSE(setup->HasError());
    for (const auto* mode : {"auto", "arrow"}) {
        setup = this->conn.Query(std::string("SET graphar_internal_reader_type='") + mode + "'");
        REQUIRE_FALSE(setup->HasError());
        for (auto threads : {1, 4}) {
            setup = this->conn.Query("SET threads=" + std::to_string(threads));
            REQUIRE_FALSE(setup->HasError());

            check_edges("SELECT label FROM " + edge_table +
                            " WHERE _graphArSrcIndex IN (0,4) AND weight >= 2 AND rank_value <> 13",
                        "SELECT label FROM reference_edges WHERE src IN (0,4) AND weight >= 2 AND rank_value <> 13");
            check_edges("SELECT _graphArSrcIndex, label FROM " + edge_table +
                            " WHERE _graphArDstIndex IN (4,7) AND (weight=5 OR rank_value=61)",
                        "SELECT src,label FROM reference_edges WHERE dst IN (4,7) AND (weight=5 OR rank_value=61)");
            check_edges("SELECT count(*) FROM " + edge_table + " WHERE _graphArDstIndex < 0",
                        "SELECT count(*) FROM reference_edges WHERE dst < 0");

            check_edges("SELECT count(*) FROM " + edge_table +
                            " WHERE _graphArDstIndex BETWEEN 1 AND 6 AND _graphArDstIndex <> 4 AND weight >= 2",
                        "SELECT count(*) FROM reference_edges WHERE dst BETWEEN 1 AND 6 AND dst <> 4 AND weight >= 2");
            check_edges(
                "SELECT label FROM " + edge_table +
                    " WHERE (_graphArSrcIndex IN (0, NULL) OR list_contains([4::BIGINT,6,NULL], _graphArSrcIndex))"
                    " AND _graphArDstIndex <> _graphArSrcIndex",
                "SELECT label FROM reference_edges WHERE (src IN (0,NULL) OR list_contains([4::BIGINT,6,NULL],src))"
                " AND dst <> src");
            for (const auto* endpoint : {"src", "dst"}) {
                const std::string col = std::string(endpoint) == "src" ? "_graphArSrcIndex" : "_graphArDstIndex";
                check_edges(
                    "SELECT b.vid,e.label FROM selected_vids b LEFT JOIN "
                    "(SELECT " +
                        col + " AS vid,label FROM " + edge_table + " WHERE " + col +
                        " IN (SELECT vid FROM selected_vids) AND weight >= 2) e ON b.vid=e.vid",
                    "SELECT b.vid,e.label FROM selected_vids b LEFT JOIN "
                    "(SELECT " +
                        std::string(endpoint) + " AS vid,label FROM reference_edges WHERE " + endpoint +
                        " IN (SELECT vid FROM selected_vids) AND weight >= 2) e ON b.vid=e.vid");
            }
            check_edges("SELECT _graphArSrcIndex,_graphArDstIndex,weight,rank_value,label FROM " + edge_table +
                            " WHERE _graphArSrcIndex IN (0,1,2,4) AND weight >= 2 AND rank_value <> 13"
                            " AND label='eligible relationship'",
                        "SELECT * FROM reference_edges WHERE src IN (0,1,2,4) AND weight >= 2 AND rank_value <> 13"
                        " AND label='eligible relationship'");
            check_edges("SELECT count(*) FROM " + edge_table, "SELECT count(*) FROM reference_edges");
            check_edges("SELECT count(*) FROM " + edge_table + " WHERE _graphArSrcIndex <> _graphArDstIndex",
                        "SELECT count(*) FROM reference_edges WHERE src <> dst");
            const std::string vertex_table = "edge_scan_graph.main.Person";
            check_edges("SELECT count(*) FROM " + vertex_table, "SELECT 8::BIGINT");
            check_edges("SELECT id FROM " + vertex_table +
                            " WHERE _graphArVertexIndex IN (SELECT vid FROM selected_vids) AND id >= 4",
                        "SELECT i FROM range(8) t(i) WHERE i IN (SELECT vid FROM selected_vids) AND i >= 4");
            check_edges("SELECT count(*) FROM " + vertex_table + " WHERE id >= 4", "SELECT 4::BIGINT");
            check_edges("SELECT _graphArVertexIndex FROM " + vertex_table + " WHERE id >= 4",
                        "SELECT i FROM range(4,8) t(i)");
            check("SELECT _graphArSrcIndex,_graphArDstIndex,weight FROM read_hop" + arguments, "src,dst,weight",
                  "true");
            const auto incoming = "('" + path +
                                  "', src='Person', type='knows', vids=[4,7,4], "
                                  "direction='in', excluded_vids=[1,4])";
            check_edges("SELECT _graphArSrcIndex,_graphArDstIndex,weight FROM read_hop" + incoming,
                        "WITH eligible AS (SELECT * FROM reference_edges WHERE src NOT IN (1,4) AND dst NOT IN (1,4)) "
                        "SELECT src,dst,weight FROM eligible WHERE dst IN (SELECT 7 UNION SELECT src FROM eligible "
                        "WHERE dst=7)");
            const auto outgoing =
                arguments.substr(0, arguments.size() - 1) + ", excluded_vids=[4,1], edge_filter='weight>=2')";
            check_edges("SELECT _graphArSrcIndex,_graphArDstIndex,weight FROM read_hop_filtered" + outgoing,
                        "WITH eligible AS (SELECT * FROM reference_edges WHERE src NOT IN (1,4) AND dst NOT IN (1,4) "
                        "AND weight>=2) "
                        "SELECT src,dst,weight FROM eligible WHERE src IN (SELECT 0 UNION SELECT dst FROM eligible "
                        "WHERE src=0)");
            check_edges("SELECT count(*) FROM two_hop('" + path + "',src='Person',type='knows',vids=[]::BIGINT[])",
                        "SELECT 0::BIGINT");
            check_edges(
                "SELECT count(*) FROM two_hop('" + path + "',src='Person',type='knows',vids=[0,4],excluded_vids=[0,4])",
                "SELECT 0::BIGINT");
            check("SELECT _graphArSrcIndex, _graphArDstIndex FROM two_hop" + arguments, "src,dst", "true");
            check("SELECT _graphArSrcIndex, _graphArDstIndex, weight, rank_value FROM read_hop_filtered" +
                      with_filter(predicate),
                  "src,dst,weight,rank_value", predicate);
            check("SELECT _graphArDstIndex FROM read_hop_filtered" + with_filter(predicate), "dst", predicate);
            check("SELECT label FROM read_hop" + arguments, "label", "true");
            check("SELECT label FROM read_hop_filtered" + with_filter(predicate), "label", predicate);
            check("SELECT weight FROM read_hop_filtered" + with_filter("true"), "weight", "true");
            // WHERE and JOIN must preserve neighbors reached through root rows
            // that are rejected from the result. Check the edge multiset, not
            // a particular optimizer plan or splitting heuristic.
            const std::string neighborhood =
                "SELECT * FROM reference_edges WHERE src IN (SELECT unnest([0,4]) UNION "
                "SELECT dst FROM reference_edges WHERE src IN (0,4))";
            check_edges(
                "SELECT _graphArSrcIndex,_graphArDstIndex FROM two_hop" + arguments + " WHERE _graphArSrcIndex=1",
                "SELECT src,dst FROM (" + neighborhood + ") WHERE src=1");
            check_edges("SELECT label FROM read_hop" + arguments + " WHERE weight=5",
                        "SELECT label FROM (" + neighborhood + ") WHERE weight=5");
            check_edges("SELECT _graphArSrcIndex,_graphArDstIndex,label FROM read_hop_filtered" +
                            with_filter("weight>=2") + " WHERE _graphArSrcIndex IN (0,1)",
                        "WITH eligible AS (SELECT * FROM reference_edges WHERE weight>=2), "
                        "neighborhood AS (SELECT * FROM eligible WHERE src IN (SELECT unnest([0,4]) UNION "
                        "SELECT dst FROM eligible WHERE src IN (0,4))) SELECT src,dst,label FROM neighborhood "
                        "WHERE src IN (0,1)");
            check_edges(
                "SELECT h._graphArSrcIndex,h.label FROM read_hop" + arguments +
                    " h JOIN (VALUES (1::BIGINT),(1::BIGINT),(2::BIGINT),(NULL::BIGINT)) b(vid) "
                    "ON h._graphArSrcIndex=b.vid",
                "SELECT h.src,h.label FROM (" + neighborhood +
                    ") h JOIN (VALUES (1::BIGINT),(1::BIGINT),(2::BIGINT),(NULL::BIGINT)) b(vid) ON h.src=b.vid");
            check_edges(
                "SELECT _graphArSrcIndex,_graphArDstIndex FROM read_hop" + arguments + " WHERE _graphArSrcIndex=4",
                "SELECT src,dst FROM reference_edges WHERE src=4");
            check_edges("SELECT count(*) FROM read_hop" + arguments + " WHERE _graphArSrcIndex IN (0,4)",
                        "SELECT count(*) FROM reference_edges WHERE src IN (0,4)");
            check_edges("SELECT _graphArSrcIndex,_graphArDstIndex,label FROM read_hop_filtered" +
                            with_filter("_graphArSrcIndex=0 AND weight>=2"),
                        "SELECT src,dst,label FROM reference_edges WHERE src=0 AND weight>=2");
            check_edges("SELECT count(*) FROM read_hop_filtered" + with_filter("false"), "SELECT 0::BIGINT");
            check_edges("SELECT count(*) FROM read_hop_filtered" + with_filter("NULL"), "SELECT 0::BIGINT");
            check_edges("SELECT _graphArSrcIndex,_graphArDstIndex FROM two_hop('" + path +
                            "',src='Person',type='knows',vids=[0,1,2,3,4,5,6,6],excluded_vids=[7,7,-1,999])",
                        "SELECT src,dst FROM reference_edges WHERE src<>7 AND dst<>7");
            check_edges("SELECT _graphArSrcIndex,_graphArDstIndex FROM read_hop_filtered" +
                            with_filter("(_graphArSrcIndex=0 AND weight>=2) OR _graphArSrcIndex=1"),
                        "WITH eligible AS (SELECT * FROM reference_edges WHERE (src=0 AND weight>=2) OR src=1) "
                        "SELECT src,dst FROM eligible WHERE src IN (SELECT unnest([0,4]) UNION SELECT dst FROM "
                        "eligible WHERE src IN (0,4))");

            // Independent conjuncts change first-hop reachability; the cross-group OR remains one expression.
            for (const auto* staged :
                 {"weight >= 2 AND rank_value <> 13", "weight >= 2 AND (rank_value <> 13 OR weight > 5)",
                  "weight >= 2 AND rank_value <> 13 AND label='eligible relationship'"}) {
                check("SELECT _graphArSrcIndex,_graphArDstIndex,weight,rank_value,label FROM read_hop_filtered" +
                          with_filter(staged),
                      "src,dst,weight,rank_value,label", staged);
                check_edges("SELECT count(*) FROM read_hop_filtered" + with_filter(staged),
                            "WITH eligible AS (SELECT * FROM reference_edges WHERE " + std::string(staged) +
                                ") SELECT count(*) FROM eligible WHERE src IN (SELECT unnest([0,4]) UNION "
                                "SELECT dst FROM eligible WHERE src IN (0,4))");
            }
            check_edges("SELECT _graphArSrcIndex,_graphArDstIndex,weight,rank_value FROM read_hop_filtered" +
                            incoming.substr(0, incoming.size() - 1) + ",edge_filter='weight>=2 AND rank_value<>13')",
                        "WITH eligible AS (SELECT * FROM reference_edges WHERE src NOT IN (1,4) AND dst NOT IN (1,4) "
                        "AND weight>=2 AND rank_value<>13) SELECT src,dst,weight,rank_value FROM eligible WHERE "
                        "dst IN (SELECT 7 UNION SELECT src FROM eligible WHERE dst=7)");
            const auto all_roots = "('" + path + "',src='Person',type='knows',dst='Person',vids=[0,1,2,3,4,5,6,7,0]";
            check_edges("SELECT count(*) FROM two_hop" + all_roots + ")", "SELECT count(*) FROM reference_edges");
            check_edges("SELECT _graphArSrcIndex,_graphArDstIndex FROM two_hop" + all_roots + ")",
                        "SELECT src,dst FROM reference_edges");
            check_edges("SELECT _graphArSrcIndex,_graphArDstIndex,weight,rank_value,label FROM read_hop_filtered" +
                            all_roots + ",edge_filter='weight>=2 AND rank_value<>13')",
                        "SELECT * FROM reference_edges WHERE weight>=2 AND rank_value<>13");
            check_edges("SELECT count(*) FROM read_hop_filtered" + all_roots + ",edge_filter='weight>=2')",
                        "SELECT count(*) FROM reference_edges WHERE weight>=2");
            check_edges("SELECT count(*) FROM two_hop('" + path +
                            "',src='Person',type='knows',dst='Person',vids=[0,0,0,0,0,0,0,0])",
                        "SELECT count(*) FROM reference_edges WHERE src IN (SELECT 0 UNION SELECT dst FROM "
                        "reference_edges WHERE src=0)");
            check_edges("SELECT count(*) FROM read_hop_filtered" + with_filter("true"),
                        "SELECT count(*) FROM reference_edges WHERE src IN "
                        "(SELECT unnest([0,4]) UNION SELECT dst FROM reference_edges WHERE src IN (0,4))");
            check_edges(
                "SELECT count(*) FROM read_hop" + incoming,
                "WITH eligible AS (SELECT * FROM reference_edges WHERE src NOT IN (1,4) AND dst NOT IN (1,4)) "
                "SELECT count(*) FROM eligible WHERE dst IN (SELECT 7 UNION SELECT src FROM eligible WHERE dst=7)");
            check("SELECT _graphArSrcIndex, _graphArDstIndex, label FROM read_hop_filtered" +
                      with_filter("label='eligible relationship'"),
                  "src,dst,label", "label='eligible relationship'");
            check("SELECT _graphArSrcIndex, _graphArDstIndex FROM read_hop_filtered" + with_filter("weight IS NULL"),
                  "src,dst", "weight IS NULL");
        }
    }
    setup = this->conn.Query("SET GLOBAL preserve_insertion_order=true");
    REQUIRE_FALSE(setup->HasError());
    setup = this->conn.Query("SET graphar_internal_reader_type='auto'");
    REQUIRE_FALSE(setup->HasError());
    this->conn.ForceParallelism();
    for (const auto& sql :
         {"SELECT _graphArSrcIndex,_graphArDstIndex,weight,rank_value FROM " + edge_table + " LIMIT 11",
          std::string("SELECT _graphArVertexIndex,id FROM edge_scan_graph.main.Person LIMIT 6")}) {
        setup = this->conn.Query("SET threads=1");
        REQUIRE_FALSE(setup->HasError());
        auto serial = this->conn.Query(sql);
        REQUIRE_FALSE(serial->HasError());
        setup = this->conn.Query("SET threads=4");
        REQUIRE_FALSE(setup->HasError());
        auto parallel = this->conn.Query(sql);
        REQUIRE_FALSE(parallel->HasError());
        REQUIRE(serial->ToString() == parallel->ToString());
    }
    setup = this->conn.Query("SET graphar_internal_reader_type='duckdb'");
    REQUIRE_FALSE(setup->HasError());
    check("SELECT _graphArSrcIndex, _graphArDstIndex FROM two_hop" + arguments, "src,dst", "true");
    setup = this->conn.Query("SET graphar_internal_reader_type='auto'");
    REQUIRE_FALSE(setup->HasError());
    auto result = this->conn.Query("SELECT count(*) FROM two_hop('" + path +
                                   "', src='Person', type='knows', dst='Person', vid=5)");
    REQUIRE_FALSE(result->HasError());
    REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 0);
}

TEMPLATE_TEST_CASE_METHOD(BasicGrapharFixture, "Hop scan phase barrier and early termination",
                          "[two_hop][read_hop_filtered]", FILE_TYPES_FOR_TEST) {
    using namespace duckdb;
    std::vector<VertexData> vertices;
    for (int64_t vid = 0; vid < 8; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    }
    std::vector<EdgeData> edges;
    for (int64_t dst = 1; dst <= 3; ++dst) {
        edges.emplace_back(0, dst, std::unordered_map<std::string, PropertyValue>{{"weight", int64_t{dst != 3}}});
        for (int64_t v = 0; v < 8; ++v) {
            edges.emplace_back(dst, v, std::unordered_map<std::string, PropertyValue>{{"weight", v % 2}});
        }
    }
    EdgesSchema schema("Person", "knows", "Person", 4, true, {{"weight", "int64", false, false}}, edges, 8);
    const auto folder =
        this->CreateTestGraph("hop_barrier", {{"Person", 2, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto path = folder + "/hop_barrier.graph.yaml";
    (void)ExtensionHelper::LoadExtension(this->db, "duckdb_graphar");
    auto setup = this->conn.Query("SET threads=4");
    REQUIRE_FALSE(setup->HasError());
    this->conn.ForceParallelism();
    if constexpr (std::is_same_v<TestType, FileTypeParquet>) {
        this->conn.Query("SET debug_physical_table_scan_execution_strategy='TASK_EXECUTOR'")->ThrowIfError();
    }
    const std::string args = "('" + path + "', src='Person', type='knows', dst='Person', vid=0)";
    auto count = [&](const std::string& sql, int64_t expected) {
        auto result = this->conn.Query(sql);
        INFO(sql);
        if (result->HasError()) {
            INFO(result->GetError());
            REQUIRE_FALSE(result->HasError());
        }
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == expected);
    };
    count("SELECT count(*) FROM (SELECT * FROM two_hop" + args + " LIMIT 1)", 1);
    auto limited = this->conn.Query("SELECT * FROM read_hop" + args + " LIMIT 1");
    limited->ThrowIfError();
    REQUIRE(limited->Collection().Count() == 1);
    count("SELECT count(*) FROM two_hop" + args, 27);
    const std::string multi = "('" + path + "', src='Person', type='knows', dst='Person', vids=[0,2,6,2])";
    // Root tasks span partitions 0 and 1, plus an empty partition; the final frontier excludes all roots.
    count("SELECT count(*) FROM two_hop" + multi, 27);
    const auto multi_filtered = multi.substr(0, multi.size() - 1) + ", edge_filter='weight=1')";
    for (const auto& source : {"read_hop" + multi, "read_hop_filtered" + multi_filtered}) {
        auto first = this->conn.Query("SELECT * FROM " + source + " LIMIT 1");
        first->ThrowIfError();
        REQUIRE(first->Collection().Count() == 1);
    }
    count("SELECT count(*) FROM read_hop" + multi, 27);
    count("SELECT count(*) FROM read_hop_filtered" + multi_filtered, 14);
    count("SELECT count(*) FROM two_hop('" + path + "', src='Person', type='knows', dst='Person', vids=[6,7])", 0);
    const auto filtered_args = args.substr(0, args.size() - 1) + ", edge_filter='weight=1')";
    limited = this->conn.Query("SELECT * FROM read_hop_filtered" + filtered_args + " LIMIT 1");
    limited->ThrowIfError();
    REQUIRE(limited->Collection().Count() == 1);
    count("SELECT count(*) FROM read_hop_filtered" + filtered_args, 10);
    count("SELECT count(*) FROM read_hop_filtered" + filtered_args + " WHERE _graphArSrcIndex<>0", 8);
    // Rejecting 0->3 also prevents expansion of vertex 3.
    setup = this->conn.Query("PRAGMA disable_optimizer");
    REQUIRE_FALSE(setup->HasError());
    count("SELECT count(*) FROM read_hop_filtered" + filtered_args, 10);
    count("SELECT count(*) FROM read_hop_filtered" + filtered_args + " WHERE _graphArSrcIndex<>0", 8);
    setup = this->conn.Query("PRAGMA enable_optimizer");
    REQUIRE_FALSE(setup->HasError());

    // One root file spans multiple output vectors. Its reader may resume on another worker
    // after a previous vector has been passed to the downstream pipeline.
    const int64_t root_degree = 2 * STANDARD_VECTOR_SIZE + 17;
    edges.clear();
    for (int64_t weight = 1; weight <= root_degree; ++weight) {
        edges.emplace_back(0, 1,
                           std::unordered_map<std::string, PropertyValue>{
                               {"weight", weight}, {"label", "root relationship " + std::to_string(weight)}});
    }
    edges.emplace_back(1, 2,
                       std::unordered_map<std::string, PropertyValue>{{"weight", root_degree + 1},
                                                                      {"label", std::string("second relationship")}});
    EdgesSchema long_root("Person", "knows", "Person", root_degree + 1, true,
                          {{"weight", "int64", false, false}, {"label", "string", false, false}}, edges, 8);
    const auto long_folder =
        this->CreateTestGraph("hop_long_root", {{"Person", 2, {{"id", "int64", false, true}}, vertices}}, {long_root});
    const auto long_args = "('" + long_folder +
                           "/hop_long_root.graph.yaml', src='Person', type='knows', "
                           "dst='Person', vid=0)";
    const auto long_filtered = long_args.substr(0, long_args.size() - 1) + ", edge_filter='weight>0')";
    for (const auto& source : {"read_hop" + long_args, "read_hop_filtered" + long_filtered}) {
        auto first = this->conn.Query("SELECT * FROM " + source + " LIMIT 1");
        first->ThrowIfError();
        REQUIRE(first->Collection().Count() == 1);
        count("SELECT count(*) FROM " + source, root_degree + 1);
        count("SELECT count(*) FROM " + source +
                  " WHERE _graphArSrcIndex=0 AND label=('root relationship ' || weight::VARCHAR)",
              root_degree);
        count("SELECT count(DISTINCT weight) FROM " + source, root_degree + 1);
    }
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Hop scans skewed first-hop frontiers",
                 "[two_hop][read_hop_filtered]") {
    using namespace duckdb;
    const int64_t second_degree = 6 * STANDARD_VECTOR_SIZE + 17;
    const int64_t edge_chunk_size = STANDARD_VECTOR_SIZE;
    const int64_t root_count = 5;
    const int64_t vertex_count = 20;
    const int64_t total = root_count + second_degree + 3;
    std::vector<VertexData> vertices;
    for (int64_t vid = 0; vid < vertex_count; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    }
    std::vector<EdgeData> edges;
    auto add = [&](int64_t src, int64_t dst, int64_t weight) {
        edges.emplace_back(src, dst, std::unordered_map<std::string, PropertyValue>{{"weight", weight}});
    };
    // Use separate graphs for the orientations so reverse root edges cannot change the forward frontier.
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    auto query = [&](const std::string& sql) {
        auto result = conn.Query(sql);
        INFO(sql);
        result->ThrowIfError();
        return result;
    };
    auto scalar = [&](const std::string& sql, int64_t expected) {
        auto result = query(sql);
        REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == expected);
    };
    auto invalid_root = [&](const std::string& sql) {
        INFO(sql);
        auto result = conn.Query(sql);
        REQUIRE(result->HasError());
        REQUIRE(result->GetError().find("Invalid GraphAr vertex index 20") != std::string::npos);
    };
    // No physical column is referenced, but every candidate must still be evaluated.
    auto evaluated = std::make_shared<std::atomic<int64_t>>(0);
    ScalarFunction probe(Identifier("hop_count_predicate"), vector<LogicalType>{}, LogicalType::BOOLEAN,
                         [evaluated](DataChunk& input, ExpressionState&, Vector& result) {
                             evaluated->fetch_add(input.size(), std::memory_order_relaxed);
                             result.Reference(Value::BOOLEAN(true), duckdb::count_t(input.size()));
                         });
    probe.SetStability(FunctionStability::VOLATILE);
    CreateScalarFunctionInfo function_info(std::move(probe));
    conn.context->RegisterFunction(function_info);
    conn.ForceParallelism();
    query("SET GLOBAL preserve_insertion_order=false");
    for (bool incoming : {false, true}) {
        edges.clear();
        auto add_edge = [&](int64_t from, int64_t to, int64_t weight) {
            if (incoming)
                add(to, from, weight);
            else
                add(from, to, weight);
        };
        add_edge(0, 4, 1);
        add_edge(0, 4, 2);
        add_edge(0, 8, 3);
        add_edge(0, 12, 4);
        add_edge(0, 16, 5);
        // Four phase-two partitions, but one contains almost all candidate rows.
        for (int64_t weight = root_count + 1; weight <= root_count + second_degree; ++weight) add_edge(4, 5, weight);
        for (int64_t i = 0; i < 3; ++i) add_edge(8 + 4 * i, 9 + 4 * i, root_count + second_degree + 1 + i);
        EdgesSchema schema("Person", "knows", "Person", edge_chunk_size, true, {{"weight", "int64", false, false}},
                           edges, vertex_count);
        const std::string name = incoming ? "hop_phase_in" : "hop_phase_out";
        const auto folder = CreateTestGraph(name, {{"Person", 4, {{"id", "int64", false, true}}, vertices}}, {schema});
        const auto path = folder + "/" + name + ".graph.yaml";
        const std::string args = "('" + path + "',src='Person',type='knows',dst='Person',vid=0,direction='" +
                                 (incoming ? "in" : "out") + "')";
        auto with_arg = [&](const std::string& extra) { return args.substr(0, args.size() - 1) + "," + extra + ")"; };
        const std::string anchor = incoming ? "_graphArDstIndex" : "_graphArSrcIndex";
        const auto edge_scan = "read_edges('" + path + "',src='Person',type='knows',dst='Person')";
        for (auto threads : {1, 4}) {
            query("SET threads=" + std::to_string(threads));
            for (const auto* mode : {"auto", "arrow"}) {
                query(std::string("SET graphar_internal_reader_type='") + mode + "'");
                scalar("SELECT count(*) FROM two_hop" + args, total);
                scalar("SELECT count(*) FROM read_hop" + args, total);
                scalar("SELECT sum(weight)::BIGINT FROM read_hop" + args, total * (total + 1) / 2);
                scalar("SELECT count(*) FROM read_hop_filtered" + with_arg("edge_filter='weight>=2'"), total - 1);
                scalar("SELECT count(*) FROM read_hop_filtered" + with_arg("edge_filter='true'"), total);
                scalar("SELECT count(*) FROM read_hop_filtered" + with_arg("edge_filter='false'"), 0);
                scalar("SELECT count(*) FROM read_hop_filtered" + with_arg("edge_filter='NULL'"), 0);
                const auto disjoint = with_arg("edge_filter='" + anchor + "=1::BIGINT'");
                scalar("SELECT count(*) FROM read_hop_filtered" + disjoint, 0);
                auto disjoint_many = disjoint;
                disjoint_many.replace(disjoint_many.find("vid=0"), 5, "vids=[0,4]");
                scalar("SELECT count(*) FROM read_hop_filtered" + disjoint_many, 0);
                auto invalid = with_arg("edge_filter='false'");
                invalid.replace(invalid.find("vid=0"), 5, "vids=[0,20]");
                invalid_root("SELECT count(*) FROM read_hop_filtered" + invalid);
                invalid.insert(invalid.size() - 1, ",excluded_vids=[20]");
                scalar("SELECT count(*) FROM read_hop_filtered" + invalid, 0);
                evaluated->store(0, std::memory_order_relaxed);
                scalar("SELECT count(*) FROM read_hop_filtered" + with_arg("edge_filter='hop_count_predicate()'"),
                       total);
                REQUIRE(evaluated->load(std::memory_order_relaxed) == total);
                evaluated->store(0, std::memory_order_relaxed);
                scalar("SELECT count(*) FROM read_hop_filtered" + with_arg("edge_filter='hop_count_predicate()'") +
                           " WHERE " + anchor + "=0",
                       root_count);
                REQUIRE(evaluated->load(std::memory_order_relaxed) == total);
                scalar("SELECT count(*) FROM " + edge_scan + " WHERE " + anchor + "=4", second_degree);
                scalar("SELECT sum(" + anchor + ")::BIGINT FROM " + edge_scan + " WHERE " + anchor + "=4",
                       4 * second_degree);
                scalar("SELECT count(*) FROM (SELECT " + anchor + " FROM " + edge_scan + " WHERE " + anchor +
                           "=4 LIMIT 17)",
                       17);
                const auto axis = incoming ? "_graphArSrcIndex" : "_graphArDstIndex";
                scalar("SELECT count(*) FROM two_hop" + args + " WHERE " + axis + "=5", second_degree);
                // The opposite endpoint is an output predicate, not a CSR anchor.
                scalar("SELECT count(*) FROM read_hop" + args + " WHERE " + axis + " IN (5,8,12,NULL)",
                       second_degree + 2);
                scalar("SELECT count(*) FROM read_hop_filtered" + with_arg("edge_filter='weight>=2'") + " WHERE " +
                           anchor + "=4 AND " + axis + " IN (5,8,12,NULL)",
                       second_degree);
                scalar("SELECT count(*) FROM two_hop" + with_arg("excluded_vids=[5]"), total - second_degree);
                // A covered singleton in a different root partition needs only
                // its own CSR range. A non-root singleton still needs traversal.
                auto many = args;
                many.replace(many.find("vid=0"), 5, "vids=[0,4,8,12,16,4]");
                scalar("SELECT count(*) FROM two_hop" + many + " WHERE " + anchor + "=4", second_degree);
                scalar("SELECT sum(weight)::BIGINT FROM read_hop" + many + " WHERE " + anchor + "=4",
                       second_degree * (2 * root_count + second_degree + 1) / 2);
                auto masked = many;
                masked.insert(masked.size() - 1, ",excluded_vids=[4]");
                scalar("SELECT count(*) FROM two_hop" + masked + " WHERE " + anchor + "=4", 0);
                scalar("SELECT count(*) FROM two_hop" + args + " WHERE " + anchor + "=4", second_degree);
                auto invalid_many = many;
                invalid_many.insert(invalid_many.find(']', invalid_many.find("vids=")), ",20");
                invalid_root("SELECT count(*) FROM two_hop" + invalid_many + " WHERE " + anchor + "=4");
                // An excluded output singleton must not bypass validation
                // of unrelated roots, even when no membership is allocated.
                invalid_many.insert(invalid_many.size() - 1, ",excluded_vids=[4]");
                invalid_root("SELECT count(*) FROM two_hop" + invalid_many + " WHERE " + anchor + "=4");
                auto volatile_many = many;
                volatile_many.insert(volatile_many.size() - 1, ",edge_filter='hop_count_predicate()'");
                evaluated->store(0, std::memory_order_relaxed);
                scalar("SELECT count(*) FROM read_hop_filtered" + volatile_many + " WHERE " + anchor + "=4",
                       second_degree);
                REQUIRE(evaluated->load(std::memory_order_relaxed) == total);
            }
        }
    }
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Full hop partitions preserve edge multiplicity",
                 "[two_hop][read_hop][metadata]") {
    using namespace duckdb;
    std::vector<VertexData> vertices;
    for (int64_t vid = 0; vid < 6; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    }
    const std::vector<std::pair<int64_t, int64_t>> rows = {{0, 4}, {0, 4}, {1, 5}, {2, 4}, {3, 5},
                                                           {4, 0}, {4, 2}, {5, 1}, {5, 3}};
    std::vector<EdgeData> edges;
    std::string values;
    for (auto [src, dst] : rows) {
        edges.emplace_back(src, dst);
        if (!values.empty()) values += ',';
        values += '(' + std::to_string(src) + ',' + std::to_string(dst) + ')';
    }
    const auto folder =
        CreateTestGraph("full_hop_partitions", {{"Person", 4, {{"id", "int64", false, true}}, vertices}},
                        {{"Person", "knows", "Person", 2, true, {}, edges, 6}});
    const auto path = folder + "/full_hop_partitions.graph.yaml";
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    conn.ForceParallelism();
    conn.Query("SET threads=4")->ThrowIfError();
    for (const auto* mode : {"auto", "arrow"}) {
        conn.Query(std::string("SET graphar_internal_reader_type='") + mode + "'")->ThrowIfError();
        for (const auto* direction : {"out", "in"}) {
            const auto args =
                "('" + path + "',src='Person',type='knows',dst='Person',vids=[0,1,2,3],direction='" + direction + "')";
            // Also cover the metadata-only path, without projecting endpoints.
            auto count = conn.Query("SELECT count(*) FROM two_hop" + args);
            count->ThrowIfError();
            REQUIRE(count->Collection().GetValue(0, 0).GetValue<int64_t>() == static_cast<int64_t>(rows.size()));
            auto diff = conn.Query("WITH wanted(src,dst) AS (VALUES " + values +
                                   "), got AS ("
                                   "SELECT _graphArSrcIndex, _graphArDstIndex FROM read_hop" +
                                   args +
                                   ") SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                                   "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
            diff->ThrowIfError();
            REQUIRE(diff->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
        }
    }
}

// Reject the first window so output-only streams start at a different physical offset.
TEMPLATE_TEST_CASE_METHOD(BasicGrapharFixture, "Hop scan aligns projected streams across vector boundaries",
                          "[two_hop][read_hop_filtered]", FILE_TYPES_FOR_TEST) {
    using namespace duckdb;
    const int64_t n = STANDARD_VECTOR_SIZE + 7;
    std::vector<VertexData> vertices;
    for (int64_t vid = 0; vid < 5; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    }
    std::vector<EdgeData> edges;
    auto add = [&](int64_t src, int64_t dst, int64_t weight, int64_t rank) {
        edges.emplace_back(src, dst,
                           std::unordered_map<std::string, PropertyValue>{{"weight", weight}, {"rank_value", rank}});
    };
    for (int64_t i = 0; i < n; ++i) add(0, 3, 0, 100000 + i);
    for (int64_t i = 0; i < n; ++i) add(1, 4, n + i, 200000 + i);  // outside the root/frontier set
    for (int64_t i = 0; i < n; ++i) add(2, 3, n + i, 300000 + i);
    add(3, 4, n, 400000 + n);
    EdgesSchema schema("Person", "knows", "Person", 3 * n, true,
                       {{"weight", "int64", false, false}, {"rank_value", "int64", false, false}}, edges, 5);
    schema.split_property_groups = true;
    const auto folder =
        this->CreateTestGraph("hop_streams", {{"Person", 4, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto path = folder + "/hop_streams.graph.yaml";
    (void)ExtensionHelper::LoadExtension(this->db, "duckdb_graphar");
    // Verify distinct physical row-group boundaries from Parquet metadata.
    auto graph_result = graphar::GraphInfo::Load(path);
    REQUIRE_FALSE(graph_result.has_error());
    auto graph = graph_result.value();
    auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
    constexpr auto adjacency = graphar::AdjListType::ordered_by_source;
    if (edge->GetAdjacentList(adjacency)->GetFileType() == graphar::FileType::PARQUET) {
        (void)ExtensionHelper::LoadExtension(this->db, "parquet");
        std::string fs_prefix;
        auto fs_result = graphar::FileSystemFromUriOrPath(graph->GetPrefix(), &fs_prefix);
        REQUIRE_FALSE(fs_result.has_error());
        auto fs = fs_result.value();
        auto rewrite = [&](const std::string& relative_path, int64_t row_group_size, bool reverse_columns = false) {
            auto table = fs->ReadFileToTable(fs_prefix + relative_path, graphar::FileType::PARQUET);
            REQUIRE_FALSE(table.has_error());
            auto physical = table.value();
            if (reverse_columns) {
                auto reversed = physical->SelectColumns({1, 0});
                REQUIRE(reversed.ok());
                physical = reversed.ValueUnsafe();
            }
            auto options = graphar::WriterOptions::ParquetOptionBuilder()
                               .max_row_group_length(row_group_size)
                               .store_schema(true)
                               .build();
            REQUIRE(
                fs->WriteTableToFile(physical, graphar::FileType::PARQUET, fs_prefix + relative_path, options).ok());
            auto metadata = this->conn.Query(
                "SELECT count(DISTINCT row_group_id), "
                "max(row_group_num_rows) FROM parquet_metadata('" +
                graph->GetPrefix() + relative_path + "')");
            REQUIRE_FALSE(metadata->HasError());
            REQUIRE(metadata->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() > 1);
            REQUIRE(metadata->template Collection<>().GetValue(1, 0).template GetValue<int64_t>() == row_group_size);
        };
        rewrite(edge->GetAdjListOffsetFilePath(0, adjacency).value(), 2);
        rewrite(edge->GetAdjListFilePath(0, 0, adjacency).value(), 256, true);
        constexpr auto incoming = graphar::AdjListType::ordered_by_dest;
        rewrite(edge->GetAdjListOffsetFilePath(0, incoming).value(), 2);
        rewrite(edge->GetAdjListFilePath(0, 0, incoming).value(), 256, true);
        rewrite(edge->GetAdjListFilePath(1, 0, incoming).value(), 256, true);
        const auto& groups = edge->GetPropertyGroups();
        rewrite(edge->GetPropertyFilePath(groups[0], adjacency, 0, 0).value(), 512);
        rewrite(edge->GetPropertyFilePath(groups[1], adjacency, 0, 0).value(), 1024);
    }
    const auto degree_args = "('" + path + "', src='Person', type='knows', dst='Person')";
    auto degrees =
        this->conn.Query("WITH got AS (SELECT * FROM degree" + degree_args + "), wanted(vid,o,i) AS (VALUES (0," +
                         std::to_string(n) + ",0),(1," + std::to_string(n) + ",0),(2," + std::to_string(n) +
                         ",0),(3,1," + std::to_string(2 * n) + "),(4,0," + std::to_string(n + 1) +
                         ")) "
                         "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                         "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
    degrees->ThrowIfError();
    REQUIRE(degrees->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 0);
    this->conn.ForceParallelism();
    auto setup = this->conn.Query("SET threads=4");
    REQUIRE_FALSE(setup->HasError());
    setup = this->conn.Query("SET GLOBAL preserve_insertion_order=false");
    REQUIRE_FALSE(setup->HasError());
    // Retain a root output while the same reader advances to the next batch.
    // The generated singleton anchor must remain constant and own its value.
    this->conn.Query("SET threads=1")->ThrowIfError();
    this->conn.context->RunFunctionInTransaction([&] {
        using namespace duckdb::graphar_scan;
        auto& context = *this->conn.context;
        ReadBindData bind(context);
        ReadEdges::SetBindData(graph, edge, bind);
        const std::array<graphar::IdType, 1> roots{0};
        const vector<LogicalType> types{LogicalType::BIGINT, LogicalType::BIGINT};
        const vector<std::string> names{SRC_GID_COLUMN, DST_GID_COLUMN};
        TableFunctionInitInput init(&bind, vector<column_t>{0, 1}, {}, nullptr);
        HopScanGlobal global(context, edge, graph->GetPrefix(), adjacency, bind.GetCounts(), roots, {}, types, names,
                             init, {}, nullptr, true);
        ThreadContext thread(context);
        ExecutionContext execution(context, thread, nullptr);
        GraphScanLocal local(execution, global.Layout());
        TableFunctionInput input(&bind, &local, &global);
        DataChunk first_output, next_output;
        first_output.Initialize(BufferAllocator::Get(context), types);
        next_output.Initialize(BufferAllocator::Get(context), types);
        global.Execute(context, input, first_output);
        REQUIRE(first_output.size() > 0);
        REQUIRE(first_output.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR);
        idx_t roots_seen = first_output.size();
        REQUIRE(roots_seen < static_cast<idx_t>(n));
        while (true) {
            next_output.Reset();
            global.Execute(context, input, next_output);
            if (!next_output.size()) break;
            if (next_output.GetValue(0, 0).GetValue<int64_t>() == 0) {
                REQUIRE(next_output.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR);
                roots_seen += next_output.size();
            }
        }
        REQUIRE(roots_seen == static_cast<idx_t>(n));
        REQUIRE(first_output.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR);
        for (idx_t row = 0; row < first_output.size(); ++row) {
            REQUIRE(first_output.GetValue(0, row).GetValue<int64_t>() == 0);
            REQUIRE(first_output.GetValue(1, row).GetValue<int64_t>() == 3);
        }
    });
    this->conn.Query("SET threads=4")->ThrowIfError();
    const std::string args = "('" + path + "', src='Person', type='knows', dst='Person', vids=[0,2,0])";
    const std::string filtered =
        args.substr(0, args.size() - 1) + ", edge_filter='weight >= " + std::to_string(n) + "')";
    for (const auto* mode : {"auto", "arrow"}) {
        auto setup = this->conn.Query(std::string("SET graphar_internal_reader_type='") + mode + "'");
        REQUIRE_FALSE(setup->HasError());
        auto result = this->conn.Query("SELECT count(*) FROM two_hop" + args);
        result->ThrowIfError();
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 2 * n + 1);

        const auto topology_sql =
            "WITH got AS (SELECT _graphArSrcIndex s,_graphArDstIndex d,count(*) c "
            "FROM two_hop" +
            args + " GROUP BY 1,2), wanted(s,d,c) AS (VALUES (0,3," + std::to_string(n) + "),(2,3," +
            std::to_string(n) +
            "),(3,4,1)) "
            "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
            "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))";
        result = this->conn.Query(topology_sql);
        REQUIRE_FALSE(result->HasError());
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 0);

        // A shared physical frontier and an outer predicate must preserve edge multiplicity.
        const auto incoming_args =
            "('" + path + "',src='Person',type='knows',dst='Person',vids=[4,4],excluded_vids=[2],direction='in')";
        const auto incoming_reference =
            "WITH got AS (SELECT _graphArSrcIndex s,_graphArDstIndex d,count(*) c FROM two_hop" + incoming_args +
            " GROUP BY 1,2), wanted(s,d,c) AS (VALUES (1,4," + std::to_string(n) + "),(3,4,1),(0,3," +
            std::to_string(n) +
            ")) "
            "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
            "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))";
        result = this->conn.Query(incoming_reference);
        result->ThrowIfError();
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 0);
        result = this->conn.Query("SELECT count(*) FROM two_hop" + incoming_args + " WHERE _graphArDstIndex=3");
        result->ThrowIfError();
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == n);

        const auto expected = "SELECT 2::BIGINT s, 3::BIGINT d, " + std::to_string(n) + "+i w, 300000+i r FROM range(" +
                              std::to_string(n) +
                              ") t(i)"
                              " UNION ALL SELECT 3,4," +
                              std::to_string(n) + "," + std::to_string(400000 + n);
        const auto sql =
            "WITH got AS (SELECT _graphArSrcIndex,_graphArDstIndex,weight,rank_value FROM read_hop_filtered" +
            filtered + "), wanted AS (" + expected +
            ") SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
            "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))";
        result = this->conn.Query(sql);
        INFO(sql);
        if (result->HasError()) {
            INFO(result->GetError());
            REQUIRE_FALSE(result->HasError());
        }
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 0);
        const auto edge_args = "('" + path + "', src='Person', type='knows', dst='Person')";
        const auto wanted = expected + " UNION ALL SELECT 1,4," + std::to_string(n) + "+i,200000+i FROM range(" +
                            std::to_string(n) + ") t(i)";
        result =
            this->conn.Query("WITH got AS (SELECT _graphArSrcIndex,_graphArDstIndex,weight,rank_value FROM read_edges" +
                             edge_args + " WHERE weight >= " + std::to_string(n) + "), wanted AS (" + wanted +
                             ") SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                             "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
        REQUIRE_FALSE(result->HasError());
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 0);
        result = this->conn.Query("SELECT count(*) FROM read_edges" + edge_args + " WHERE weight < 0");
        REQUIRE_FALSE(result->HasError());
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 0);
    }
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>,
                 "Parquet statistics preserve nullable and converted edge properties",
                 "[read_edges][read_hop_filtered]") {
    using namespace duckdb;
    constexpr int64_t rows_per_group = 2048;
    constexpr int64_t group_count = 4;
    const auto row_count = rows_per_group * group_count;
    const std::vector<VertexData> vertices = {
        {0, {{"id", int64_t{0}}}}, {1, {{"id", int64_t{1}}}}, {2, {{"id", int64_t{2}}}}, {3, {{"id", int64_t{3}}}}};
    std::vector<EdgeData> edges;
    for (int64_t src = 0; src < group_count; ++src) {
        for (int64_t i = 0; i < rows_per_group; ++i) {
            edges.emplace_back(
                src, (src + 1) % group_count,
                std::unordered_map<std::string, PropertyValue>{
                    {"weight", int64_t{0}}, {"label", std::string("placeholder")}, {"narrow_value", int64_t{0}}});
        }
    }
    EdgesSchema schema(
        "Person", "knows", "Person", row_count, true,
        {{"weight", "int64", true, false}, {"label", "string", false, false}, {"narrow_value", "int64", false, false}},
        edges, group_count);
    schema.adjacency_types = {graphar::AdjListType::ordered_by_source};
    const auto folder = CreateTestGraph("prune_statistics",
                                        {{"Person", group_count, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto path = folder + "/prune_statistics.graph.yaml";
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    (void)ExtensionHelper::LoadExtension(db, "parquet");
    auto query = [&](const std::string& sql) {
        auto result = conn.Query(sql);
        INFO(sql);
        if (result->HasError()) {
            INFO(result->GetError());
            REQUIRE_FALSE(result->HasError());
        }
        return result;
    };
    query("SET threads=1");
    query("SET graphar_internal_reader_type='auto'");
    query("SET preserve_insertion_order=true");
    query(
        "CREATE TABLE pruning_reference AS SELECT src, (src+1)%4 AS dst, "
        "CASE src WHEN 0 THEN NULL WHEN 2 THEN 20 ELSE 7 END::BIGINT AS weight, "
        "repeat('x',512) || CASE src WHEN 0 THEN 'a' WHEN 2 THEN 'z' ELSE 'm' END AS label, "
        "(src*10)::BIGINT AS narrow_value FROM range(4) s(src) CROSS JOIN range(2048)");
    const auto graph = graphar::GraphInfo::Load(path);
    REQUIRE_FALSE(graph.has_error());
    const auto edge = graph.value()->GetEdgeInfo("Person", "knows", "Person");
    const auto property_path =
        graph.value()->GetPrefix() +
        edge->GetPropertyFilePath(edge->GetPropertyGroups().front(), graphar::AdjListType::ordered_by_source, 0, 0)
            .value();
    // Rewrite the physical properties independently of the GraphAr schema.
    std::filesystem::remove(property_path);
    query("COPY (SELECT weight,label,narrow_value::INTEGER AS narrow_value FROM pruning_reference ORDER BY src) TO '" +
          property_path + "' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
    auto metadata = query(
        "SELECT count(DISTINCT row_group_id), max(row_group_num_rows) "
        "FROM parquet_metadata('" +
        property_path + "')");
    REQUIRE(metadata->Collection().GetValue(0, 0).GetValue<int64_t>() == group_count);
    REQUIRE(metadata->Collection().GetValue(1, 0).GetValue<int64_t>() == rows_per_group);

    const std::string edge_args = "('" + path + "', src='Person', type='knows', dst='Person')";
    const std::string edge_table = "read_edges" + edge_args;
    const std::string columns = "_graphArSrcIndex AS src,_graphArDstIndex AS dst,weight,label,narrow_value";
    auto check = [&](const std::string& actual, const std::string& expected) {
        auto result = query("WITH got AS (" + actual + "), wanted AS (" + expected +
                            ") "
                            "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                            "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
        REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
    };
    conn.ForceParallelism();
    for (auto threads : {1, 4}) {
        query("SET threads=" + std::to_string(threads));
        for (const auto* predicate :
             {"weight IS NULL", "weight IS NOT NULL", "weight <> 7", "weight > 10", "label <> (repeat('x',512)||'m')",
              "label = (repeat('x',512)||'z')", "narrow_value >= 20", "weight IS NULL OR weight > 10"}) {
            check("SELECT " + columns + " FROM " + edge_table + " WHERE " + predicate,
                  "SELECT * FROM pruning_reference WHERE " + std::string(predicate));
        }
        // A proven predicate can remove its data column while keeping a
        // sibling projection in the same property file. NULL rows must not
        // be treated as TRUE by the statistics proof.
        for (const auto* predicate : {"weight > 10", "weight IS NULL", "weight IS NOT NULL", "weight <> 7"}) {
            check("SELECT label FROM " + edge_table + " WHERE " + predicate,
                  "SELECT label FROM pruning_reference WHERE " + std::string(predicate));
            check("SELECT count(*) FROM " + edge_table + " WHERE " + predicate,
                  "SELECT count(*) FROM pruning_reference WHERE " + std::string(predicate));
        }
        const std::string predicate = "weight IS NULL OR weight > 10";
        check("SELECT " + columns + " FROM read_hop_filtered" + edge_args.substr(0, edge_args.size() - 1) +
                  ", vids=[0,2], edge_filter='" + predicate + "')",
              "WITH eligible AS (SELECT * FROM pruning_reference WHERE " + predicate +
                  ") "
                  "SELECT * FROM eligible WHERE src IN (SELECT unnest([0,2]) UNION SELECT dst FROM eligible WHERE src "
                  "IN (0,2))");
    }

    query("SET enable_profiling='no_output'");
    auto profile = [&](const std::string& sql, idx_t expected_rows) {
        auto result = query(sql);
        REQUIRE(result->Collection().Count() == expected_rows);
        idx_t scanned = 0, planned = 0;
        QueryProfiler::Get(*conn.context)
            .GetFinalizedProfileUnderLock(
                [&](optional_ptr<const GatheredMetrics>, optional_ptr<const ProfilingNode> root) {
                    REQUIRE(root);
                    auto visit = [&](auto&& self, const ProfilingNode& node) -> void {
                        const auto& metrics = node.GetOperatorMetrics();
                        if (metrics.operator_type == PhysicalOperatorType::TABLE_SCAN) {
                            scanned += metrics.row_groups_scanned;
                            planned += metrics.total_row_groups_to_scan;
                        }
                        for (const auto& child : node.children) self(self, *child);
                    };
                    visit(visit, *root);
                });
        return std::pair{scanned, planned};
    };
    for (auto threads : {1, 4}) {
        query("SET threads=" + std::to_string(threads));
        const auto all = profile("SELECT weight FROM " + edge_table, row_count);
        REQUIRE(all.first > 0);
        REQUIRE(all.first <= static_cast<idx_t>(group_count));
        REQUIRE(all.second > 0);
        REQUIRE(all.second <= static_cast<idx_t>(group_count));
        const auto filtered = profile("SELECT weight FROM " + edge_table + " WHERE weight > 10", rows_per_group);
        REQUIRE(filtered.first <= 1);
        REQUIRE(filtered.second <= 1);
    }
    query("RESET enable_profiling");
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Hop selective ranges preserve physical rows and metrics",
                 "[two_hop][read_hop][read_hop_filtered][read_edges]") {
    using namespace duckdb;
    using namespace duckdb::graphar_scan;
    const int64_t width = STANDARD_VECTOR_SIZE;
    const int64_t count = 2 * width + 1;
    const int64_t middle = 3 * width / 4;
    std::vector<VertexData> vertices;
    for (int64_t vid = 0; vid < 5; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    }
    std::vector<EdgeData> edges;
    for (int64_t i = 0; i < count; ++i) {
        const int64_t vid = i == 0 ? 0 : i < middle ? 1 : i < middle + 3 ? 2 : i == count - 1 ? 4 : 3;
        edges.emplace_back(vid, vid,
                           std::unordered_map<std::string, PropertyValue>{
                               {"weight", i}, {"label", std::string(80, 'x') + std::to_string(i)}, {"marker", i}});
    }
    EdgesSchema schema(
        "Person", "knows", "Person", count, true,
        {{"weight", "int64", false, false}, {"label", "string", false, false}, {"marker", "int64", false, false}},
        edges, 5);
    schema.split_property_groups = true;
    schema.adjacency_types = {graphar::AdjListType::ordered_by_source};
    const auto folder =
        CreateTestGraph("selective_ranges", {{"Person", 5, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto path = folder + "/selective_ranges.graph.yaml";
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    (void)ExtensionHelper::LoadExtension(db, "parquet");
    auto graph_result = graphar::GraphInfo::Load(path);
    REQUIRE_FALSE(graph_result.has_error());
    const auto graph = graph_result.value();
    const auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
    constexpr auto adjacency = graphar::AdjListType::ordered_by_source;
    std::string fs_prefix;
    auto filesystem = graphar::FileSystemFromUriOrPath(graph->GetPrefix(), &fs_prefix);
    REQUIRE_FALSE(filesystem.has_error());
    const auto fs = filesystem.value();
    auto rewrite = [&](const std::string& relative, int64_t row_group_size) {
        const auto physical = fs_prefix + relative;
        auto table = fs->ReadFileToTable(physical, graphar::FileType::PARQUET);
        REQUIRE_FALSE(table.has_error());
        auto options = graphar::WriterOptions::ParquetOptionBuilder()
                           .max_row_group_length(row_group_size)
                           .store_schema(true)
                           .build();
        REQUIRE(fs->WriteTableToFile(table.value(), graphar::FileType::PARQUET, physical, options).ok());
    };
    rewrite(edge->GetAdjListOffsetFilePath(0, adjacency).value(), 2);
    rewrite(edge->GetAdjListFilePath(0, 0, adjacency).value(), width / 2);
    const auto weight_path = edge->GetPropertyFilePath(edge->GetPropertyGroups()[0], adjacency, 0, 0).value();
    const auto weight_group_width = width / 8;
    rewrite(weight_path, weight_group_width);
    rewrite(edge->GetPropertyFilePath(edge->GetPropertyGroups()[1], adjacency, 0, 0).value(), width / 4);
    rewrite(edge->GetPropertyFilePath(edge->GetPropertyGroups()[2], adjacency, 0, 0).value(), 2 * width);
    auto query = [&](const std::string& sql) {
        auto result = conn.Query(sql);
        INFO(sql);
        result->ThrowIfError();
        return result;
    };
    query("SET graphar_internal_reader_type='auto'");
    query("SET GLOBAL preserve_insertion_order=false");
    query("SET enable_profiling='no_output'");
    const std::string args = "('" + path + "',src='Person',type='knows',dst='Person',vids=[0,2,4])";
    const auto expected = "SELECT i AS weight,repeat('x',80)||i::VARCHAR AS label FROM (VALUES (0::BIGINT),(" +
                          std::to_string(middle) + "),(" + std::to_string(middle + 1) + "),(" +
                          std::to_string(middle + 2) + "),(" + std::to_string(count - 1) + ")) t(i)";
    conn.ForceParallelism();
    for (auto threads : {1, 4}) {
        query("SET threads=" + std::to_string(threads));
        auto result = query("SELECT weight,label FROM read_hop" + args);
        REQUIRE(result->Collection().Count() == 5);
        idx_t planned = 0, scanned = 0;
        QueryProfiler::Get(*conn.context)
            .GetFinalizedProfileUnderLock(
                [&](optional_ptr<const GatheredMetrics>, optional_ptr<const ProfilingNode> root) {
                    REQUIRE(root);
                    auto visit = [&](auto&& self, const ProfilingNode& node) -> void {
                        const auto& metrics = node.GetOperatorMetrics();
                        if (metrics.operator_type == PhysicalOperatorType::TABLE_SCAN) {
                            planned += metrics.total_row_groups_to_scan;
                            scanned += metrics.row_groups_scanned;
                        }
                        for (const auto& child : node.children) self(self, *child);
                    };
                    visit(visit, *root);
                });
        // Three selected ranges touch distinct groups in each data stream and in CSR.
        constexpr idx_t data_streams = 3;
        constexpr idx_t expected_groups = 3 * data_streams + 3;
        REQUIRE(planned > 0);
        REQUIRE(planned <= expected_groups);
        REQUIRE(scanned <= expected_groups);
        auto diff = query("WITH got AS (SELECT weight,label FROM read_hop" + args + "), wanted AS (" + expected +
                          ") "
                          "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                          "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
        REQUIRE(diff->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
    }
    query("RESET enable_profiling");

    // Candidate ranges within a single vector span cross gaps containing whole row groups.
    // Evaluate the traversal predicate on compact candidates, then align late string properties.
    const auto fragmented_args = "('" + path +
                                 "',src='Person',type='knows',dst='Person',vids=[0,2,4],"
                                 "edge_filter='weight % 4 = 0 OR weight = " +
                                 std::to_string(middle + 1) + "')";
    const auto fragmented_expected =
        "SELECT vid AS src,vid AS dst,i AS weight,repeat('x',80)||i::VARCHAR AS label FROM (VALUES "
        "(0::BIGINT,0::BIGINT),(2," +
        std::to_string(middle) + "),(2," + std::to_string(middle + 1) + "),(2," + std::to_string(middle + 2) + "),(4," +
        std::to_string(count - 1) +
        ")) t(vid,i) "
        "WHERE i % 4 = 0 OR i = " +
        std::to_string(middle + 1);
    const auto dense_args = "('" + path +
                            "',src='Person',type='knows',dst='Person',vids=[1,3],"
                            "edge_filter='weight % 17 = 0')";
    const auto dense_expected = "SELECT CASE WHEN i < " + std::to_string(middle) +
                                " THEN 1 ELSE 3 END AS src,src AS dst,i AS weight,repeat('x',80)||i::VARCHAR AS label "
                                "FROM range(1," +
                                std::to_string(count - 1) + ") t(i) WHERE (i < " + std::to_string(middle) +
                                " OR i >= " + std::to_string(middle + 3) + ") AND i % 17 = 0";
    // A wide predicate group and narrow output groups: only one of the fragmented candidates survives.
    const auto late_args = "('" + path +
                           "',src='Person',type='knows',dst='Person',vids=[0,2,4],"
                           "edge_filter='marker % " +
                           std::to_string(middle + 1) + " = 0 AND marker <> 0')";
    const auto late_expected = "SELECT 2::BIGINT AS src,2::BIGINT AS dst," + std::to_string(middle + 1) +
                               "::BIGINT AS weight,repeat('x',80)||weight::VARCHAR AS label";
    // Two dense surviving row-group intervals separated by a rejected interval.
    const auto pruned_predicate = "weight < " + std::to_string(weight_group_width) + " OR weight BETWEEN " +
                                  std::to_string(width / 2) + " AND " +
                                  std::to_string(width / 2 + weight_group_width - 1);
    const auto pruned_expected = "SELECT weight,repeat('x',80)||weight::VARCHAR AS label FROM range(" +
                                 std::to_string(count) + ") t(weight) WHERE " + pruned_predicate;
    for (auto threads : {1, 4}) {
        query("SET threads=" + std::to_string(threads));
        for (const auto& reader : {"duckdb", "arrow"}) {
            query(std::string("SET graphar_internal_reader_type='") + reader + "'");
            auto check = [&](const std::string& args, const std::string& expected) {
                auto diff = query(
                    "WITH got AS (SELECT _graphArSrcIndex AS src,_graphArDstIndex AS dst,weight,label "
                    "FROM read_hop_filtered" +
                    args + "), wanted AS (" + expected +
                    ") "
                    "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                    "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
                REQUIRE(diff->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
            };
            check(fragmented_args, fragmented_expected);
            check(dense_args, dense_expected);
            check(late_args, late_expected);
            // Survivors in distant physical groups; the modulo expression is evaluated by DuckDB,
            // not inferred from Parquet min/max. Check output alignment through the late gap.
            const auto distant_filter = "weight % " + std::to_string(count - 1) + " = 0 AND marker >= 0";
            const auto distant_args = "('" + path +
                                      "',src='Person',type='knows',dst='Person',"
                                      "vids=[0,1,2,3,4],edge_filter='" +
                                      distant_filter + "')";
            check(distant_args,
                  "SELECT vid AS src,vid AS dst,i AS weight,repeat('x',80)||i::VARCHAR AS label "
                  "FROM (VALUES (0::BIGINT,0::BIGINT),(4," +
                      std::to_string(count - 1) + ")) t(vid,i)");
            // Alternate surviving and rejected late property groups; keep two adjacent
            // survivors per selected group to exercise repeated forward pruning.
            const auto period = std::to_string(width / 2);
            const auto alternating_filter = "weight % " + period + " < 2 AND marker >= 0";
            const auto alternating_args = "('" + path +
                                          "',src='Person',type='knows',dst='Person',"
                                          "vids=[0,1,2,3,4],edge_filter='" +
                                          alternating_filter + "')";
            check(alternating_args,
                  "SELECT vid AS src,vid AS dst,i AS weight,repeat('x',80)||i::VARCHAR AS label FROM ("
                  "SELECT i,CASE WHEN i=0 THEN 0 WHEN i<" +
                      std::to_string(middle) + " THEN 1 WHEN i<" + std::to_string(middle + 3) +
                      " THEN 2 WHEN i=" + std::to_string(count - 1) + " THEN 4 ELSE 3 END AS vid FROM range(" +
                      std::to_string(count) + ") t(i)) WHERE i % " + period + " < 2");
            auto pruned = query("WITH got AS (SELECT weight,label FROM read_edges('" + path +
                                "',src='Person',type='knows',dst='Person') WHERE " + pruned_predicate +
                                "), wanted AS (" + pruned_expected +
                                ") "
                                "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                                "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
            REQUIRE(pruned->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
        }
    }
    query("SET graphar_internal_reader_type='auto'");

    // A contiguous subset of row groups must preserve the same physical rows as a full scan.
    query("SET threads=1");
    auto contiguous = query("WITH got AS (SELECT weight FROM read_edges('" + path +
                            "',src='Person',type='knows',dst='Person') WHERE _graphArSrcIndex=1), "
                            "wanted AS (SELECT range AS weight FROM range(1," +
                            std::to_string(middle) +
                            ")) "
                            "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                            "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
    REQUIRE(contiguous->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "CSR endpoints and degrees", "[read_edges][two_hop][degree]") {
    using namespace duckdb;
    using namespace duckdb::graphar_scan;
    std::vector<VertexData> vertices;
    for (int64_t vid = 0; vid < 4; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    }
    std::vector<EdgeData> edges;
    for (int64_t i = 0; i < 9; ++i) edges.emplace_back(i == 0 ? 0 : (i == 8 ? 2 : 1), 0);
    EdgesSchema schema("Person", "knows", "Person", 9, true, {}, edges, 4);
    schema.adjacency_types = {graphar::AdjListType::ordered_by_source};
    const auto folder =
        CreateTestGraph("csr_order", {{"Person", 4, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto path = folder + "/csr_order.graph.yaml";
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    auto graph_result = graphar::GraphInfo::Load(path);
    REQUIRE_FALSE(graph_result.has_error());
    const auto graph = graph_result.value();
    const auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
    constexpr auto adjacency = graphar::AdjListType::ordered_by_source;
    std::string fs_prefix;
    auto filesystem = graphar::FileSystemFromUriOrPath(graph->GetPrefix(), &fs_prefix);
    REQUIRE_FALSE(filesystem.has_error());
    const auto fs = filesystem.value();
    const auto offset_path = fs_prefix + edge->GetAdjListOffsetFilePath(0, adjacency).value();
    auto original = fs->ReadFileToTable(offset_path, graphar::FileType::PARQUET);
    REQUIRE_FALSE(original.has_error());

    auto valid_options =
        graphar::WriterOptions::ParquetOptionBuilder().max_row_group_length(3).store_schema(true).build();
    REQUIRE(fs->WriteTableToFile(original.value(), graphar::FileType::PARQUET, offset_path, valid_options).ok());
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        NativeCsrOffsetChunk offsets(context, ParquetFunction(context), offset_path, false,
                                     std::pmr::get_default_resource());
        OperatorMetrics totals;
        const std::array<int64_t, 5> endpoints{0, 1, 8, 9, 9};
        for (int64_t vid = 0; vid < 3; ++vid) {
            const auto [begin, end] = offsets.GetRange(vid, 1, totals);
            REQUIRE(begin == endpoints[vid]);
            REQUIRE(end == endpoints[vid + 1]);
        }
        const std::array<int64_t, 4> expected{1, 7, 1, 0};
        std::array<int64_t, 4> degrees;
        degrees.fill(-1);
        offsets.ReadDegrees(0, 4, degrees.data(), totals);
        REQUIRE(degrees == expected);
        NativeCsrOffsetChunk sequential(context, ParquetFunction(context), offset_path, true,
                                        std::pmr::get_default_resource());
        degrees.fill(-1);
        sequential.ReadDegrees(0, 4, degrees.data(), totals);
        REQUIRE(degrees == expected);
        NativeCsrOffsetChunk suffix(context, ParquetFunction(context), offset_path, true,
                                    std::pmr::get_default_resource());
        std::array<int64_t, 2> tail;
        suffix.ReadDegrees(2, 2, tail.data(), totals);
        REQUIRE(tail == (std::array<int64_t, 2>{1, 0}));
    });
    // VID 2 straddles the two physical offset row groups. The metadata-only
    // singleton scan must retain the same edge count without topology data.
    conn.Query("SET graphar_internal_reader_type='auto'")->ThrowIfError();
    auto count = conn.Query("SELECT count(*) FROM read_edges('" + path +
                            "',src='Person',type='knows',dst='Person') WHERE _graphArSrcIndex=2");
    count->ThrowIfError();
    REQUIRE(count->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Selective scans preserve requested partitions",
                 "[read_edges][read_vertices]") {
    using namespace duckdb;
    using namespace duckdb::graphar_scan;
    constexpr auto adjacency = graphar::AdjListType::ordered_by_source;
    std::vector<VertexData> vertices;
    std::vector<EdgeData> edges;
    for (int64_t vid = 0; vid < 12; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
        edges.emplace_back(vid, vid);
        if (vid == 5) edges.emplace_back(vid, 0);
    }
    EdgesSchema schema("Person", "knows", "Person", 2, true, {}, edges, 12);
    schema.adjacency_types = {adjacency, graphar::AdjListType::ordered_by_dest};
    schema.dst_chunk_size = 12;
    const auto folder =
        CreateTestGraph("lazy_selective", {{"Person", 4, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto path = folder + "/lazy_selective.graph.yaml";
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    (void)ExtensionHelper::LoadExtension(db, "parquet");
    auto query = [&](const std::string& sql) {
        INFO(sql);
        auto result = conn.Query(sql);
        result->ThrowIfError();
        return result;
    };
    const auto edge_scan = "read_edges('" + path + "',src='Person',type='knows',dst='Person')";
    const auto vertex_scan = "read_vertices('" + path + "',type='Person')";
    query("SET preserve_insertion_order=true");
    conn.ForceParallelism();
    query("SET debug_physical_table_scan_execution_strategy='TASK_EXECUTOR'");
    for (auto threads : {1, 4}) {
        query("SET threads=" + std::to_string(threads));
        auto result = query("SELECT _graphArSrcIndex FROM " + edge_scan +
                            " WHERE _graphArSrcIndex IN (0,5,9) ORDER BY _graphArSrcIndex");
        REQUIRE(result->Collection().Count() == 4);
        const std::array<int64_t, 4> expected{0, 5, 5, 9};
        for (idx_t row = 0; row < expected.size(); ++row) {
            REQUIRE(result->Collection().GetValue(0, row).GetValue<int64_t>() == expected[row]);
        }
        // This complete vertex partition has a short final edge file.
        result = query("SELECT _graphArSrcIndex, _graphArDstIndex FROM " + edge_scan +
                       " WHERE _graphArSrcIndex BETWEEN 4 AND 7 ORDER BY _graphArSrcIndex, _graphArDstIndex");
        const std::array<std::pair<int64_t, int64_t>, 5> full_partition{{{4, 4}, {5, 0}, {5, 5}, {6, 6}, {7, 7}}};
        REQUIRE(result->Collection().Count() == full_partition.size());
        for (idx_t row = 0; row < full_partition.size(); ++row) {
            REQUIRE(result->Collection().GetValue(0, row).GetValue<int64_t>() == full_partition[row].first);
            REQUIRE(result->Collection().GetValue(1, row).GetValue<int64_t>() == full_partition[row].second);
        }
        result = query("SELECT _graphArVertexIndex FROM " + vertex_scan +
                       " WHERE _graphArVertexIndex IN (0,5,9) ORDER BY _graphArVertexIndex");
        REQUIRE(result->Collection().Count() == 3);
        const std::array<int64_t, 3> wanted{0, 5, 9};
        for (idx_t row = 0; row < wanted.size(); ++row) {
            REQUIRE(result->Collection().GetValue(0, row).GetValue<int64_t>() == wanted[row]);
        }
    }
    auto loaded = graphar::GraphInfo::Load(path);
    REQUIRE_FALSE(loaded.has_error());
    auto graph = loaded.value();
    auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
    for (const auto* mode : {"auto", "arrow"}) {
        query(std::string("SET graphar_internal_reader_type='") + mode + "'");
        conn.context->RunFunctionInTransaction([&] {
            auto& context = *conn.context;
            ReadBindData bind(context);
            ReadEdges::SetBindData(graph, edge, bind);
            GraphArCounts::Reader reader(context, bind.GetCounts());
            const auto cold = ReadEdges::Cardinality(context, &bind);
            REQUIRE(cold->has_estimated_cardinality);
            REQUIRE(cold->estimated_cardinality == 13);
            REQUIRE(cold->has_max_cardinality);
            REQUIRE(cold->max_cardinality == 13);
            REQUIRE(reader.EdgeCount(adjacency, 1) == 5);
            REQUIRE(reader.EdgeCount(adjacency, 0) == 4);
            REQUIRE(reader.EdgeCount(adjacency, 2) == 4);
            const auto complete = ReadEdges::Cardinality(context, &bind);
            REQUIRE(complete->has_estimated_cardinality);
            REQUIRE(complete->estimated_cardinality == 13);
            REQUIRE(complete->has_max_cardinality);
            REQUIRE(complete->max_cardinality == 13);
        });
    }
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Runtime JOIN constraints preserve graph scan multisets",
                 "[read_edges][read_vertices][join]") {
    using namespace duckdb;
    constexpr int64_t n = 12 * STANDARD_VECTOR_SIZE;
    // Twelve partitions: four sampled counts leave more than one completion budget unread.
    constexpr int64_t vertex_chunk = STANDARD_VECTOR_SIZE;
    const auto vertex_count = std::to_string(n);
    std::vector<VertexData> vertices;
    std::vector<EdgeData> edges;
    for (int64_t vid = 0; vid < n; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid * 7 % n + 100000}});
        for (int64_t j = 0; j < 6; ++j) {
            edges.emplace_back(vid, (vid * 5 + (j / 2) * 13) % n,
                               std::unordered_map<std::string, PropertyValue>{{"weight", j / 2}});
        }
    }
    EdgesSchema schema("Person", "knows", "Person", 4096, true, {{"weight", "int64", false, false}}, edges, n);
    const auto folder =
        CreateTestGraph("runtime_join", {{"Person", vertex_chunk, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto path = folder + "/runtime_join.graph.yaml";
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    (void)ExtensionHelper::LoadExtension(db, "parquet");
    auto query = [&](const std::string& sql) {
        INFO(sql);
        auto result = conn.Query(sql);
        result->ThrowIfError();
        return result;
    };
    query("CREATE TEMP TABLE ref_vertices AS SELECT i AS _graphArVertexIndex, (i*7)%" + vertex_count +
          "+100000 AS id FROM range(" + vertex_count + ") t(i)");
    query("CREATE TEMP TABLE ref_edges AS SELECT i AS _graphArSrcIndex, (i*5+(j//2)*13)%" + vertex_count +
          " AS _graphArDstIndex, j//2 AS weight FROM range(" + vertex_count + ") t(i) CROSS JOIN range(6) u(j)");
    const std::array<std::string, 3> basis_paths{folder + "/basis_sparse.parquet", folder + "/basis_dense.parquet",
                                                 folder + "/basis_clustered.parquet"};
    // The penultimate partition crosses a wrap of the application-key permutation.
    constexpr int64_t cluster_begin = n - 2 * vertex_chunk;
    constexpr int64_t cluster_end = n - vertex_chunk;
    for (size_t i = 0; i < basis_paths.size(); ++i) {
        const bool clustered = i == 2;
        const auto selection = clustered
                                   ? "i>=" + std::to_string(cluster_begin) + " AND i<" + std::to_string(cluster_end)
                               : i == 0 ? "i%23=0"
                                        : "i%3<>0";
        const std::string key_expression = clustered ? "(i*7)%" + vertex_count + "+100000" : "i+100000";
        // The clustered keys are still non-monotonic application IDs. Keep
        // the duplicate key within the selected partition, not at VID zero.
        const auto duplicate = clustered ? cluster_begin * 7 % n + 100000 : 100000;
        const auto key = std::to_string(duplicate);
        query("COPY (SELECT " + key_expression + " AS basis_key, DATE '2023-01-01' AS execution_date FROM range(" +
              vertex_count + ") t(i) WHERE " + selection + " UNION ALL SELECT unnest([" + key + "::BIGINT," + key +
              ",99999,NULL]), DATE '2023-01-02') TO '" + basis_paths[i] + "' (FORMAT PARQUET)");
    }
    auto workload = [](const std::string& vertices, const std::string& edges, const std::string& basis_path,
                       bool source) {
        const std::string anchor = source ? "_graphArSrcIndex" : "_graphArDstIndex";
        const std::string filtered = source ? "s" : "d";
        const std::string basis_filter = " WHERE id IN (SELECT basis_key FROM basis)";
        return "WITH basis AS (SELECT basis_key,execution_date FROM read_parquet('" + basis_path +
               "')), s AS (SELECT * FROM " + vertices + (source ? basis_filter : "") + "), d AS (SELECT * FROM " +
               vertices + (source ? "" : basis_filter) + ") SELECT b.execution_date, " +
               (source ? "b.basis_key AS src_id,x.dst_id" : "x.src_id,b.basis_key AS dst_id") +
               ", x.weight FROM basis b LEFT JOIN (SELECT s.id AS src_id, d.id AS dst_id, e.weight FROM " +
               "(SELECT * FROM " + edges + " WHERE " + anchor + " IN (SELECT _graphArVertexIndex FROM " + filtered +
               ")) e " +
               (source ? "JOIN s ON s._graphArVertexIndex=e._graphArSrcIndex JOIN d ON "
                         "d._graphArVertexIndex=e._graphArDstIndex "
                       : "JOIN d ON d._graphArVertexIndex=e._graphArDstIndex JOIN s ON "
                         "s._graphArVertexIndex=e._graphArSrcIndex ") +
               "WHERE e.weight<>1) x ON b.basis_key=x." + (source ? "src_id" : "dst_id");
    };
    query("SET profiling_coverage='ALL'");
    query("SET enable_profiling='no_output'");
    const auto result_path = folder + "/joined_result.parquet";
    for (auto threads : {1, 4}) {
        query("SET threads=" + std::to_string(threads));
        for (const auto* mode : {"auto", "arrow"}) {
            query(std::string("SET graphar_internal_reader_type='") + mode + "'");
            for (bool source : {true, false}) {
                // Dispersed and clustered sparse workloads both start with
                // fresh snapshot counts. The dense chunk reuses the dispersed
                // chunk's counts; this does not reset the filesystem cache.
                for (size_t i = 0; i < basis_paths.size(); ++i) {
                    if (i != 1) {
                        if (i) query("DETACH runtime_graph");
                        query("ATTACH '" + path + "' AS runtime_graph (TYPE duckdb_graphar)");
                        query("USE memory.main");
                    }
                    INFO("Basis: " << basis_paths[i]);
                    const auto actual = workload("runtime_graph.main.Person", "runtime_graph.main.Person_knows_Person",
                                                 basis_paths[i], source);
                    const auto expected = workload("ref_vertices", "ref_edges", basis_paths[i], source);
                    std::filesystem::remove(result_path);
                    query("COPY (" + actual + ") TO '" + result_path + "' (FORMAT PARQUET)");
                    // Separate edge (0) and vertex (1) scan metrics. Candidate
                    // rows are not decoded rows or a measure of physical I/O.
                    std::array<idx_t, 2> candidates{}, scans{}, groups{}, bytes{}, byte_reports{};
                    std::string edge_layouts;
                    QueryProfiler::Get(*conn.context)
                        .GetFinalizedProfileUnderLock(
                            [&](optional_ptr<const GatheredMetrics>, optional_ptr<const ProfilingNode> root) {
                                REQUIRE(root);
                                auto visit = [&](auto&& self, const ProfilingNode& node) -> void {
                                    const auto& metrics = node.GetOperatorMetrics();
                                    const auto& extra = metrics.GetExtraInfo();
                                    const auto layout = extra.find("GraphAr layout");
                                    if (metrics.operator_type == PhysicalOperatorType::TABLE_SCAN &&
                                        layout != extra.end()) {
                                        const auto kind = layout->second == "vertex" ? 1 : 0;
                                        candidates[kind] += metrics.rows_scanned;
                                        groups[kind] += metrics.row_groups_scanned;
                                        bytes[kind] += metrics.bytes_scanned;
                                        byte_reports[kind] += metrics.bytes_scanned_reported;
                                        ++scans[kind];
                                        if (kind == 0) {
                                            if (!edge_layouts.empty()) edge_layouts += ", ";
                                            edge_layouts += layout->second;
                                        }
                                    }
                                    for (const auto& child : node.children) self(self, *child);
                                };
                                visit(visit, *root);
                            });
                    // INFO is failure context, not a report of successful executions.
                    // Emit one compact diagnostic per workload without extra scan work.
                    std::ostringstream report;
                    report << "GraphAr JOIN threads=" << threads << ", reader=" << mode
                           << ", direction=" << (source ? "SRC" : "DST") << ", basis="
                           << (i == 0   ? "dispersed"
                               : i == 1 ? "dense"
                                        : "clustered")
                           << ", edge candidates=" << candidates[0] << "/" << edges.size()
                           << ", vertex candidates=" << candidates[1] << ", edge layouts=" << edge_layouts
                           << ", row groups (edge/vertex)=" << groups[0] << "/" << groups[1]
                           << ", reported bytes=" << bytes[0] << "/" << bytes[1]
                           << ", byte-reporting scans=" << byte_reports[0] << "/" << byte_reports[1];
                    const auto diagnostics = report.str();
                    INFO(diagnostics);
                    std::cout << diagnostics << '\n';
                    REQUIRE(scans[0] > 0);
                    REQUIRE(candidates[0] > 0);
                    // Sparse workloads must reduce edge candidates without
                    // prescribing a JOIN order or filter type.
                    if (i != 1) REQUIRE(candidates[0] < edges.size());
                    auto result = query("WITH got AS (SELECT * FROM read_parquet('" + result_path + "')), wanted AS (" +
                                        expected +
                                        ") SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                                        "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
                    REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
                }
                query("DETACH runtime_graph");
            }
        }
    }
    query("RESET enable_profiling");
    query("RESET profiling_coverage");

    // Exercise actual published native filters, independent of the optimizer's
    // decision to publish a filter for the SQL queries above. Dense source
    // and clustered destination constraints have different coarse coverage.
    query("SET threads=1");
    query("SET graphar_internal_reader_type='auto'");
    const auto loaded = graphar::GraphInfo::Load(path);
    REQUIRE_FALSE(loaded.has_error());
    const auto graph = loaded.value();
    const auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
    conn.context->RunFunctionInTransaction([&] {
        using namespace duckdb::graphar_scan;
        auto& context = *conn.context;
        ReadBindData bind(context);
        ReadEdges::SetBindData(graph, edge, bind);
        const auto estimate = ReadEdges::Cardinality(context, &bind);
        REQUIRE(estimate->has_estimated_cardinality);
        REQUIRE(estimate->estimated_cardinality == static_cast<idx_t>(edges.size()));
        REQUIRE_FALSE(estimate->has_max_cardinality);
        REQUIRE_FALSE(bind.GetCounts().KnownTotal());
        // Eight unread partitions remain: repeated planning must reuse the
        // samples without turning the estimate into a physical total.
        const auto repeated = ReadEdges::Cardinality(context, &bind);
        REQUIRE(repeated->has_estimated_cardinality);
        REQUIRE(repeated->estimated_cardinality == estimate->estimated_cardinality);
        REQUIRE_FALSE(repeated->has_max_cardinality);
        REQUIRE_FALSE(bind.GetCounts().KnownTotal());

        auto make_prefix = [&](bool destination) {
            auto filter = PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::BIGINT);
            filter->Initialize(context, n, Value::BIGINT(destination ? 0 : 1),
                               Value::BIGINT(destination ? n - 32 : n - 1), n * 8);
            auto build = filter->InitializeBuildState(context);
            Vector keys(LogicalType::BIGINT);
            if (destination) {
                keys.Sequence(0, 1, STANDARD_VECTOR_SIZE);
                filter->InsertKeys(keys, *build);
                keys.Sequence(STANDARD_VECTOR_SIZE, 32, (n - STANDARD_VECTOR_SIZE) / 32);
                filter->InsertKeys(keys, *build);
            } else {
                for (int64_t start = 1; start < n; start += 64) {
                    keys.Sequence(start, 1, 63);
                    filter->InsertKeys(keys, *build);
                }
            }
            filter->MergeBuildState(*build);
            return filter;
        };
        auto source = make_prefix(false);
        auto destination = make_prefix(true);
        TableFilterSet filters;
        auto push = [&](idx_t column, PrefixRangeFilter& payload) {
            vector<unique_ptr<duckdb::Expression>> children;
            children.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
            // The residual native executor may pause its optional predicate.
            // Planning must still be able to probe sparse blocks after a dense one.
            auto data = make_uniq<PrefixRangeFunctionData>(&payload, true, "vid", LogicalType::BIGINT, 0.5f, 1);
            auto expression = make_uniq<BoundFunctionExpression>(
                BoundScalarFunction(PrefixRangeScalarFun::GetFunction(LogicalType::BIGINT)), std::move(children),
                std::move(data));
            filters.PushFilter(ProjectionIndex(column), make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
                                                            std::move(expression), LogicalType::BIGINT)));
        };
        push(0, *source);
        push(1, *destination);
        auto bloom = make_shared_ptr<BloomFilter>();
        bloom->Initialize(context, n);
        Vector keys(LogicalType::BIGINT), hashes(LogicalType::HASH);
        keys.Sequence(0, 1, STANDARD_VECTOR_SIZE);
        VectorOperations::Hash(keys, hashes, STANDARD_VECTOR_SIZE);
        bloom->InsertHashes(hashes, SelectionVector(), STANDARD_VECTOR_SIZE);
        const auto sparse_count = (n - STANDARD_VECTOR_SIZE) / 64;
        keys.Sequence(STANDARD_VECTOR_SIZE, 64, sparse_count);
        VectorOperations::Hash(keys, hashes, sparse_count);
        bloom->InsertHashes(hashes, SelectionVector(), sparse_count);
        bloom->Seal(context);
        vector<unique_ptr<duckdb::Expression>> bloom_children;
        bloom_children.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
        auto bloom_data = make_uniq<BloomFilterFunctionData>(bloom, true, "vid", LogicalType::BIGINT, 0.5f, 1);
        auto bloom_expression = make_uniq<BoundFunctionExpression>(
            BoundScalarFunction(BloomFilterScalarFun::GetFunction(LogicalType::BIGINT)), std::move(bloom_children),
            std::move(bloom_data));
        filters.PushFilter(ProjectionIndex(1), make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
                                                   std::move(bloom_expression), LogicalType::BIGINT)));
        const auto source_limit = n * 7 / 8;
        filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
                                                   ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(source_limit)));
        TableFunctionInitInput init(&bind, vector<column_t>{0, 1, 2}, {}, &filters);
        auto function = ReadEdges::GetFunction();
        auto global_state = function.init_global(context, init);
        ThreadContext thread(context);
        ExecutionContext execution(context, thread, nullptr);
        auto local = function.init_local(execution, init, global_state.get());
        TableFunctionInput input(&bind, local.get(), global_state.get());
        auto& global = global_state->Cast<EdgeTableScanGlobal>();
        ScanTask task(global.memory.get());
        idx_t id = 0;
        uint64_t candidates = 0;
        while (true) {
            const auto result = global.Acquire(context, task, input, id);
            if (result == PartitionAcquireResult::EXHAUSTED) break;
            REQUIRE(result == PartitionAcquireResult::READY);
            for (auto range : task.ranges) candidates += range.second - range.first;
            global.CompleteTask();
        }
        auto matches = [&](int64_t src, int64_t dst) {
            return src < source_limit && src % 64 != 0 && (dst < STANDARD_VECTOR_SIZE || dst % 64 == 0);
        };
        using EdgeKey = std::tuple<int64_t, int64_t, int64_t>;
        std::map<EdgeKey, uint64_t> expected, actual;
        uint64_t expected_count = 0;
        for (const auto& row : edges) {
            if (!matches(row.src, row.dst)) continue;
            ++expected[{row.src, row.dst, std::get<int64_t>(row.properties.at("weight"))}];
            ++expected_count;
        }
        // Check a conservative physical bound rather than hard-coding the
        // exact adaptive probe sequence. Count bounds alone cannot prove
        // that all required physical rows survived.
        REQUIRE(candidates >= expected_count);
        REQUIRE(candidates <= uint64_t(6 * (STANDARD_VECTOR_SIZE + (n - STANDARD_VECTOR_SIZE) / 32)));

        // Exercise the actual reader from a fresh scan state. The optional
        // filters may pass additional rows; apply the exact JOIN membership
        // here and compare the complete edge multiset, including duplicates.
        auto scan_global = function.init_global(context, init);
        auto scan_local = function.init_local(execution, init, scan_global.get());
        TableFunctionInput scan_input(&bind, scan_local.get(), scan_global.get());
        DataChunk output;
        output.Initialize(BufferAllocator::Get(context), bind.GetFlattenPropTypes());
        while (true) {
            output.Reset();
            ReadEdges::ExecuteScan(context, scan_input, output);
            if (!output.size()) break;
            for (idx_t i = 0; i < output.size(); ++i) {
                const auto src = output.GetValue(0, i).GetValue<int64_t>();
                const auto dst = output.GetValue(1, i).GetValue<int64_t>();
                REQUIRE(src < source_limit);
                if (matches(src, dst)) ++actual[{src, dst, output.GetValue(2, i).GetValue<int64_t>()}];
            }
        }
        REQUIRE(actual == expected);
    });
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Static heterogeneous edge domains use comparable coverage",
                 "[read_edges][join]") {
    using namespace duckdb;
    using namespace duckdb::graphar_scan;
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    (void)ExtensionHelper::LoadExtension(db, "parquet");
    std::vector<VertexData> src, dst;
    std::vector<EdgeData> edges;
    for (int64_t vid = 0; vid < 2; ++vid)
        src.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    for (int64_t vid = 0; vid < 16; ++vid) {
        dst.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
        edges.emplace_back(vid % 2, vid);
    }
    const auto folder = CreateTestGraph(
        "static_heterogeneous_layout",
        {{"Person", 2, {{"id", "int64", false, true}}, src}, {"Company", 4, {{"id", "int64", false, true}}, dst}},
        {{"Person", "worksAt", "Company", 4, true, {}, edges, 2}});
    const auto path = folder + "/static_heterogeneous_layout.graph.yaml";
    auto settings = conn.Query("SET threads=1");
    settings->ThrowIfError();
    const auto loaded = graphar::GraphInfo::Load(path);
    REQUIRE_FALSE(loaded.has_error());
    const auto graph = loaded.value();
    const auto edge = graph->GetEdgeInfo("Person", "worksAt", "Company");
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        ReadBindData bind(context);
        ReadEdges::SetBindData(graph, edge, bind);
        TableFilterSet filters;
        filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
                                                   ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(2)));
        filters.PushFilter(ProjectionIndex(1), ExpressionFilter::CreateComparisonFilter(
                                                   ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(3)));
        TableFunctionInitInput init(&bind, vector<column_t>{0, 1}, {}, &filters);
        auto function = ReadEdges::GetFunction();
        auto global_state = function.init_global(context, init);
        ThreadContext thread(context);
        ExecutionContext execution(context, thread, nullptr);
        auto local = function.init_local(execution, init, global_state.get());
        TableFunctionInput input(&bind, local.get(), global_state.get());
        auto& global = global_state->Cast<EdgeTableScanGlobal>();
        ScanTask task(global.memory.get());
        idx_t id = 0;
        int64_t candidates = 0;
        while (true) {
            const auto result = global.Acquire(context, task, input, id);
            if (result == PartitionAcquireResult::EXHAUSTED) break;
            REQUIRE(result == PartitionAcquireResult::READY);
            for (const auto& range : task.ranges) candidates += range.second - range.first;
            global.CompleteTask();
        }
        // Source's two VID candidates cover its entire domain; destination's
        // three candidates cover only three of sixteen vertices and edges.
        REQUIRE(candidates == 3);
    });
    auto result =
        conn.Query("SELECT _graphArSrcIndex, _graphArDstIndex FROM read_edges('" + path +
                   "', src='Person', dst='Company', type='worksAt') WHERE _graphArSrcIndex<2 AND _graphArDstIndex<3 "
                   "ORDER BY _graphArDstIndex");
    result->ThrowIfError();
    REQUIRE(result->Collection().Count() == 3);
    for (idx_t i = 0; i < 3; ++i) {
        REQUIRE(result->Collection().GetValue(0, i).GetValue<int64_t>() == static_cast<int64_t>(i % 2));
        REQUIRE(result->Collection().GetValue(1, i).GetValue<int64_t>() == static_cast<int64_t>(i));
    }
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Static competing homogeneous domains use bounded coverage",
                 "[read_edges][join]") {
    using namespace duckdb;
    using namespace duckdb::graphar_scan;
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    (void)ExtensionHelper::LoadExtension(db, "parquet");
    constexpr int64_t n = 2 * STANDARD_VECTOR_SIZE;
    std::vector<VertexData> vertices;
    std::vector<EdgeData> edges;
    for (int64_t vid = 0; vid < n; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
        edges.emplace_back(vid, (vid + 1) % n);
    }
    const auto folder = CreateTestGraph("static_homogeneous_layout",
                                        {{"Person", STANDARD_VECTOR_SIZE, {{"id", "int64", false, true}}, vertices}},
                                        {{"Person", "knows", "Person", STANDARD_VECTOR_SIZE, true, {}, edges, n}});
    const auto path = folder + "/static_homogeneous_layout.graph.yaml";
    conn.Query("SET threads=1")->ThrowIfError();
    // Use the compatibility reader so native Parquet pruning cannot hide a
    // broad physical candidate selection caused by choosing the wrong layout.
    conn.Query("SET graphar_internal_reader_type='arrow'")->ThrowIfError();
    const auto loaded = graphar::GraphInfo::Load(path);
    REQUIRE_FALSE(loaded.has_error());
    const auto graph = loaded.value();
    const auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        ReadBindData bind(context);
        ReadEdges::SetBindData(graph, edge, bind);
        auto function = ReadEdges::GetFunction();
        for (bool source : {true, false}) {
            TableFilterSet filters;
            filters.PushFilter(ProjectionIndex(source ? 0 : 1),
                               ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO,
                                                                        Value::BIGINT(n - 1)));
            filters.PushFilter(
                ProjectionIndex(source ? 1 : 0),
                ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(n - 1)));
            TableFunctionInitInput init(&bind, vector<column_t>{0, 1}, {}, &filters);
            auto global_state = function.init_global(context, init);
            ThreadContext thread(context);
            ExecutionContext execution(context, thread, nullptr);
            auto local = function.init_local(execution, init, global_state.get());
            TableFunctionInput input(&bind, local.get(), global_state.get());
            auto& global = global_state->Cast<EdgeTableScanGlobal>();
            REQUIRE(std::string(global.LayoutName()) == (source ? "ordered_by_source" : "ordered_by_dest"));
            ScanTask task(global.memory.get());
            idx_t id = 0;
            int64_t candidates = 0;
            while (true) {
                const auto result = global.Acquire(context, task, input, id);
                if (result == PartitionAcquireResult::EXHAUSTED) break;
                REQUIRE(result == PartitionAcquireResult::READY);
                for (const auto& range : task.ranges) candidates += range.second - range.first;
                global.CompleteTask();
            }
            REQUIRE(candidates == 1);
        }
        // A degree-one full partition declines fine probing. Verify that the
        // scan still honors available Bloom rejection before creating tasks.
        // Use the actual native proof, not an assumed false-positive rate.
        auto bloom = make_shared_ptr<BloomFilter>();
        bloom->Initialize(context, n);
        Vector key(LogicalType::BIGINT), hash(LogicalType::HASH);
        key.Sequence(n - 1, 1, 1);
        VectorOperations::Hash(key, hash, 1);
        bloom->InsertHashes(hash, SelectionVector(), 1);
        bloom->Seal(context);
        vector<unique_ptr<duckdb::Expression>> children;
        children.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
        auto data = make_uniq<BloomFilterFunctionData>(bloom, true, "vid", LogicalType::BIGINT, 0.5f, 1);
        auto expression = make_uniq<BoundFunctionExpression>(
            BoundScalarFunction(BloomFilterScalarFun::GetFunction(LogicalType::BIGINT)), std::move(children),
            std::move(data));
        auto optional = CreateOptionalFilterExpression(std::move(expression), LogicalType::BIGINT);
        std::vector<const duckdb::Expression*> membership;
        CollectVidMembership(*optional, membership);
        REQUIRE(membership.size() == 1);
        VidMembershipPruner pruner(membership);
        const auto first = pruner.Classify(context, 0, STANDARD_VECTOR_SIZE);
        REQUIRE(pruner.Classify(context, STANDARD_VECTOR_SIZE, n) != VidMembershipMatch::NONE);
        TableFilterSet filters;
        filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(optional)));
        TableFunctionInitInput init(&bind, vector<column_t>{0, 1}, {}, &filters);
        auto global_state = function.init_global(context, init);
        ThreadContext thread(context);
        ExecutionContext execution(context, thread, nullptr);
        auto local = function.init_local(execution, init, global_state.get());
        TableFunctionInput input(&bind, local.get(), global_state.get());
        auto& global = global_state->Cast<EdgeTableScanGlobal>();
        REQUIRE(std::string(global.LayoutName()) == "ordered_by_source");
        ScanTask task(global.memory.get());
        idx_t id = 0;
        int64_t candidates = 0;
        while (true) {
            const auto result = global.Acquire(context, task, input, id);
            if (result == PartitionAcquireResult::EXHAUSTED) break;
            REQUIRE(result == PartitionAcquireResult::READY);
            for (const auto& range : task.ranges) candidates += range.second - range.first;
            global.CompleteTask();
        }
        REQUIRE(candidates == (first == VidMembershipMatch::NONE ? STANDARD_VECTOR_SIZE : n));
        // Even when the optional filter admits false positives, the mandatory
        // build-side key must survive physical pruning and the actual reader.
        auto scan_global = function.init_global(context, init);
        auto scan_local = function.init_local(execution, init, scan_global.get());
        TableFunctionInput scan_input(&bind, scan_local.get(), scan_global.get());
        DataChunk output;
        output.Initialize(BufferAllocator::Get(context), bind.GetFlattenPropTypes());
        idx_t matching = 0;
        while (true) {
            output.Reset();
            ReadEdges::ExecuteScan(context, scan_input, output);
            if (!output.size()) break;
            for (idx_t row = 0; row < output.size(); ++row) {
                if (output.GetValue(0, row).GetValue<int64_t>() != n - 1) continue;
                REQUIRE(output.GetValue(1, row).GetValue<int64_t>() == 0);
                ++matching;
            }
        }
        REQUIRE(matching == 1);
    });
    const auto from = "read_edges('" + path + "', src='Person', dst='Person', type='knows')";
    const auto last = std::to_string(n - 1);
    for (bool source : {true, false}) {
        const std::string where = source ? "_graphArSrcIndex >= " + last + " AND _graphArDstIndex < " + last
                                         : "_graphArDstIndex >= " + last + " AND _graphArSrcIndex < " + last;
        auto result = conn.Query("SELECT _graphArSrcIndex, _graphArDstIndex FROM " + from + " WHERE " + where);
        result->ThrowIfError();
        REQUIRE(result->Collection().Count() == 1);
        REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == (source ? n - 1 : n - 2));
        REQUIRE(result->Collection().GetValue(1, 0).GetValue<int64_t>() == (source ? 0 : n - 1));
    }
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Degree keeps heterogeneous vertex domains separate",
                 "[degree]") {
    using namespace duckdb;
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    const std::vector<VertexData> source = {
        {0, {{"id", int64_t{0}}}}, {1, {{"id", int64_t{1}}}}, {2, {{"id", int64_t{2}}}}};
    const std::vector<EdgeData> edges = {{0, 0}, {0, 1}, {2, 1}};
    for (int64_t dst_count : {2, 3, 4}) {
        INFO("Destination vertex count: " << dst_count);
        std::vector<VertexData> destination;
        for (int64_t vid = 0; vid < dst_count; ++vid) {
            destination.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
        }
        const auto folder = CreateTestGraph("degree_domains",
                                            {{"Person", 2, {{"id", "int64", false, true}}, source},
                                             {"Company", 2, {{"id", "int64", false, true}}, destination}},
                                            {{"Person", "worksAt", "Company", 2, true, {}, edges, 3}});
        const auto from =
            "degree('" + folder + "/degree_domains.graph.yaml', src='Person', type='worksAt', dst='Company')";
        auto result = conn.Query("SELECT * FROM " + from + " ORDER BY _graphArVertexIndex");
        result->ThrowIfError();
        REQUIRE(result->Collection().Count() == source.size());
        const std::array<int64_t, 3> expected = {2, 0, 1};
        for (idx_t row = 0; row < source.size(); ++row) {
            REQUIRE(result->Collection().GetValue(0, row).GetValue<int64_t>() == static_cast<int64_t>(row));
            REQUIRE(result->Collection().GetValue(1, row).GetValue<int64_t>() == expected[row]);
            REQUIRE(result->Collection().GetValue(2, row).IsNull());
        }
        auto filtered =
            conn.Query("SELECT out_degree FROM " + from + " WHERE _graphArVertexIndex=0 AND in_degree IS NULL");
        filtered->ThrowIfError();
        REQUIRE(filtered->Collection().Count() == 1);
        REQUIRE(filtered->Collection().GetValue(0, 0).GetValue<int64_t>() == 2);
    }
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Degree spans different ordered layout boundaries", "[degree]") {
    using namespace duckdb;
    const int64_t src_width = STANDARD_VECTOR_SIZE;
    const int64_t dst_width = src_width + 1;
    const int64_t count = 3 * dst_width + 1;
    std::vector<VertexData> vertices;
    std::vector<EdgeData> edges;
    for (int64_t vid = 0; vid < count; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
        const auto dst = (vid + 1) % count;
        if (vid % 2 == 0) edges.emplace_back(vid, dst);
        if (vid % 3 == 0) edges.emplace_back(vid, dst);
    }
    EdgesSchema schema("Person", "knows", "Person", src_width, true, {}, edges, count);
    schema.dst_chunk_size = dst_width;
    const auto folder = CreateTestGraph("degree_partitions",
                                        {{"Person", src_width, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto from = "degree('" + folder + "/degree_partitions.graph.yaml', src='Person', type='knows', dst='Person')";
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    (void)ExtensionHelper::LoadExtension(db, "parquet");
    auto query = [&](const std::string& sql) {
        INFO(sql);
        auto result = conn.Query(sql);
        result->ThrowIfError();
        return result;
    };
    // Force several row groups per CSR file; the larger destination grid cuts
    // the source grid inside a file. Verify the fixture's physical geometry.
    auto graph_result = graphar::GraphInfo::Load(folder + "/degree_partitions.graph.yaml");
    REQUIRE_FALSE(graph_result.has_error());
    const auto graph = graph_result.value();
    const auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
    std::string fs_prefix;
    auto filesystem = graphar::FileSystemFromUriOrPath(graph->GetPrefix(), &fs_prefix);
    REQUIRE_FALSE(filesystem.has_error());
    const auto fs = filesystem.value();
    const auto row_group_size = std::max<int64_t>(1, src_width / 4);
    const auto options =
        graphar::WriterOptions::ParquetOptionBuilder().max_row_group_length(row_group_size).store_schema(true).build();
    for (auto adjacency : {graphar::AdjListType::ordered_by_source, graphar::AdjListType::ordered_by_dest}) {
        for (int64_t chunk = 0; chunk < 3; ++chunk) {
            auto relative = edge->GetAdjListOffsetFilePath(chunk, adjacency);
            REQUIRE_FALSE(relative.has_error());
            const auto physical = fs_prefix + relative.value();
            auto table = fs->ReadFileToTable(physical, graphar::FileType::PARQUET);
            REQUIRE_FALSE(table.has_error());
            REQUIRE(fs->WriteTableToFile(table.value(), graphar::FileType::PARQUET, physical, options).ok());
            auto metadata =
                query("SELECT count(DISTINCT row_group_id),max(row_group_num_rows) FROM parquet_metadata('" +
                      graph->GetPrefix() + relative.value() + "')");
            REQUIRE(metadata->Collection().GetValue(0, 0).GetValue<int64_t>() > 1);
            REQUIRE(metadata->Collection().GetValue(1, 0).GetValue<int64_t>() == row_group_size);
        }
    }
    query(
        "CREATE TEMP TABLE degree_reference AS SELECT vid, "
        "(vid%2=0)::BIGINT+(vid%3=0)::BIGINT AS out_degree, "
        "(prev_vid%2=0)::BIGINT+(prev_vid%3=0)::BIGINT AS in_degree FROM "
        "(SELECT range AS vid,(range+" +
        std::to_string(count - 1) + ")%" + std::to_string(count) + " AS prev_vid FROM range(" + std::to_string(count) +
        "))");
    auto check = [&](const std::string& actual, const std::string& expected) {
        auto result = query("WITH got AS (" + actual + "), wanted AS (" + expected +
                            ") "
                            "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                            "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
        REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
    };
    conn.ForceParallelism();
    query("SET threads=4");
    const auto boundary = " BETWEEN " + std::to_string(src_width - 1) + " AND " + std::to_string(2 * dst_width);
    for (const auto* mode : {"auto", "arrow"}) {
        query(std::string("SET graphar_internal_reader_type='") + mode + "'");
        check("SELECT _graphArVertexIndex,out_degree,in_degree FROM " + from,
              "SELECT vid,out_degree,in_degree FROM degree_reference");
        check("SELECT _graphArVertexIndex,out_degree FROM " + from + " WHERE _graphArVertexIndex" + boundary +
                  " AND in_degree=1",
              "SELECT vid,out_degree FROM degree_reference WHERE vid" + boundary + " AND in_degree=1");
        check("SELECT _graphArVertexIndex,in_degree FROM " + from + " WHERE _graphArVertexIndex" + boundary,
              "SELECT vid,in_degree FROM degree_reference WHERE vid" + boundary);
        check("SELECT count(*) FROM " + from + " WHERE _graphArVertexIndex" + boundary,
              "SELECT count(*) FROM degree_reference WHERE vid" + boundary);
        check("SELECT count(*) FROM " + from + " WHERE _graphArVertexIndex IN (0,1,1,NULL,7)",
              "SELECT count(*) FROM degree_reference WHERE vid IN (0,1,1,NULL,7)");
    }
}

TEMPLATE_TEST_CASE_METHOD(BasicGrapharFixture, "Nullable physical properties preserve scan and traversal semantics",
                          "[read_vertices][read_edges][read_hop_filtered]", FILE_TYPES_FOR_TEST) {
    using namespace duckdb;
    using Layout = graphar::AdjListType;
    (void)ExtensionHelper::LoadExtension(this->db, "duckdb_graphar");
    (void)ExtensionHelper::LoadExtension(this->db, "parquet");
    auto query = [&](const std::string& sql) {
        INFO(sql);
        auto result = this->conn.Query(sql);
        result->ThrowIfError();
        return result;
    };
    auto check = [&](const std::string& actual, const std::string& expected) {
        auto result = query("WITH got AS (" + actual + "), wanted AS (" + expected +
                            ") "
                            "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                            "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 0);
    };
    query("SET threads=1");
    query("SET preserve_insertion_order=true");
    query(
        "CREATE TEMP TABLE nullable_vertices AS SELECT vid::BIGINT AS vid, vid::BIGINT AS id, "
        "weight::BIGINT AS weight, label FROM (VALUES (0,1,'alpha'),(1,NULL,'beta'),(2,-3,'gamma'),"
        "(3,NULL,'alpha'),(4,5,'delta')) t(vid,weight,label)");
    query(
        "CREATE TEMP TABLE nullable_edges AS SELECT src::BIGINT AS src,dst::BIGINT AS dst, "
        "weight::BIGINT AS weight,label FROM (VALUES (0,1,1,'alpha'),(0,2,NULL,'beta'),"
        "(1,3,-3,'gamma'),(2,4,NULL,'delta'),(3,0,5,'alpha'),(0,1,1,'alpha')) t(src,dst,weight,label)");
    const std::vector<VertexData> vertices = {
        {0, {{"id", int64_t{0}}, {"weight", int64_t{1}}, {"label", std::string("alpha")}}},
        {1, {{"id", int64_t{1}}, {"weight", int64_t{2}}, {"label", std::string("beta")}}},
        {2, {{"id", int64_t{2}}, {"weight", int64_t{-3}}, {"label", std::string("gamma")}}},
        {3, {{"id", int64_t{3}}, {"weight", int64_t{4}}, {"label", std::string("alpha")}}},
        {4, {{"id", int64_t{4}}, {"weight", int64_t{5}}, {"label", std::string("delta")}}}};
    const std::vector<EdgeData> edges = {{0, 1, {{"weight", int64_t{1}}, {"label", std::string("alpha")}}},
                                         {0, 2, {{"weight", int64_t{2}}, {"label", std::string("beta")}}},
                                         {1, 3, {{"weight", int64_t{-3}}, {"label", std::string("gamma")}}},
                                         {2, 4, {{"weight", int64_t{4}}, {"label", std::string("delta")}}},
                                         {3, 0, {{"weight", int64_t{5}}, {"label", std::string("alpha")}}},
                                         {0, 1, {{"weight", int64_t{1}}, {"label", std::string("alpha")}}}};
    const std::vector<std::vector<Layout>> layout_sets = {{Layout::ordered_by_source},
                                                          {Layout::ordered_by_dest},
                                                          {Layout::unordered_by_source},
                                                          {Layout::unordered_by_dest},
                                                          {Layout::ordered_by_source, Layout::unordered_by_dest}};
    for (const auto& layouts : layout_sets) {
        INFO(graphar::AdjListTypeToString(layouts.front()));
        EdgesSchema schema("Person", "knows", "Person", 16, true,
                           {{"weight", "int64", true, false}, {"label", "string", false, false}}, edges, 5);
        schema.adjacency_types = layouts;
        const auto folder = this->CreateTestGraph(
            "nullable_scan",
            {{"Person",
              8,
              {{"id", "int64", false, true}, {"weight", "int64", true, false}, {"label", "string", false, false}},
              vertices}},
            {schema});
        const auto path = folder + "/nullable_scan.graph.yaml";
        auto loaded = graphar::GraphInfo::Load(path);
        REQUIRE_FALSE(loaded.has_error());
        auto graph = loaded.value();
        const auto vertex = graph->GetVertexInfo("Person");
        const auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
        const bool parquet = edge->GetPropertyGroups().front()->GetFileType() == graphar::FileType::PARQUET;
        const std::string copy_options = parquet ? " (FORMAT PARQUET)" : " (FORMAT CSV, HEADER true)";
        auto rewrite = [&](const std::string& physical, const std::string& select) {
            const auto temp = physical + ".nullable";
            query("COPY (" + select + ") TO '" + temp + "'" + copy_options);
            std::filesystem::rename(temp, physical);
        };
        // Rewrite before any GraphAr binding. CSV groups include a non-null string so a NULL
        // numeric value cannot become a blank physical line.
        const bool check_vertices = layouts.size() == 1 && layouts.front() == Layout::ordered_by_source;
        if (check_vertices) {
            const auto vertex_path =
                graph->GetPrefix() + vertex->GetFilePath(vertex->GetPropertyGroups().front(), 0).value();
            rewrite(vertex_path, "SELECT id,weight,label FROM nullable_vertices ORDER BY vid");
        }
        for (const auto layout : layouts) {
            const auto edge_path =
                graph->GetPrefix() + edge->GetPropertyFilePath(edge->GetPropertyGroups().front(), layout, 0, 0).value();
            const auto reader =
                parquet ? "read_parquet('" + edge_path + "')" : "read_csv('" + edge_path + "', header=true)";
            // Preserve the writer's physical adjacency order, including unordered layouts.
            rewrite(
                edge_path,
                "SELECT CASE WHEN weight IN (2,4) THEN NULL ELSE weight END::BIGINT AS weight,label FROM " + reader);
        }
        const auto vertex_scan =
            "(SELECT _graphArVertexIndex AS vid,id,weight,label FROM read_vertices('" + path + "',type='Person'))";
        const auto edge_args = "('" + path + "',src='Person',type='knows',dst='Person')";
        const auto edge_scan =
            "(SELECT _graphArSrcIndex AS src,_graphArDstIndex AS dst,weight,label FROM read_edges" + edge_args + ")";
        for (const auto* mode : {"auto", "arrow"}) {
            INFO(mode);
            query(std::string("SET graphar_internal_reader_type='") + mode + "'");
            if (check_vertices) {
                for (const auto* filter : {"true", "vid <> 2", "vid BETWEEN 1 AND 3", "weight IS NULL",
                                           "weight IS NOT NULL", "label='alpha'", "vid=0 OR weight IS NULL"}) {
                    check("SELECT * FROM " + vertex_scan + " WHERE " + filter,
                          std::string("SELECT * FROM nullable_vertices WHERE ") + filter);
                }
            }
            for (const auto* filter : {"true", "weight IS NULL", "weight IS NOT NULL", "weight <> 1",
                                       "src IN (0,2) AND (weight IS NULL OR dst<>3)", "weight>0 OR label='beta'"}) {
                check("SELECT * FROM " + edge_scan + " WHERE " + filter,
                      std::string("SELECT * FROM nullable_edges WHERE ") + filter);
            }
            for (const auto direction : {Layout::ordered_by_source, Layout::ordered_by_dest}) {
                const bool incoming = direction == Layout::ordered_by_dest;
                const std::string axis = incoming ? "dst" : "src";
                const std::string opposite = incoming ? "src" : "dst";
                const std::string root = incoming ? "4" : "0";
                const auto args = edge_args.substr(0, edge_args.size() - 1) + ",vid=" + root + ",direction='" +
                                  (incoming ? "in" : "out") + "'";
                if (!edge->HasAdjacentListType(direction)) continue;
                const std::string sql_axis = incoming ? "_graphArDstIndex" : "_graphArSrcIndex";
                check("SELECT _graphArSrcIndex,_graphArDstIndex,label FROM read_hop" + args + ") WHERE " + sql_axis +
                          "<>" + root + " AND weight IS NULL",
                      "WITH neighborhood AS (SELECT * FROM nullable_edges WHERE " + axis + " IN (SELECT " + root +
                          " UNION SELECT " + opposite + " FROM nullable_edges WHERE " + axis + "=" + root +
                          ")) SELECT src,dst,label FROM neighborhood WHERE " + axis + "<>" + root +
                          " AND weight IS NULL");
                for (const auto* filter : {"weight IS NULL", "weight>0", "weight IS NULL OR weight>0", "NOT(weight>0)",
                                           "COALESCE(weight,0)=0"}) {
                    check("SELECT _graphArSrcIndex,_graphArDstIndex,weight,label FROM read_hop_filtered" + args +
                              ",edge_filter='" + filter + "')",
                          "WITH eligible AS (SELECT * FROM nullable_edges WHERE " + std::string(filter) +
                              ") SELECT * FROM eligible WHERE " + axis + " IN (SELECT " + root + " UNION SELECT " +
                              opposite + " FROM eligible WHERE " + axis + "=" + root + ")");
                }
            }
        }
        if (check_vertices) {
            query("SET graphar_internal_reader_type='auto'");
            query("PRAGMA enable_verification");
            check("SELECT vid,label FROM " + vertex_scan + " WHERE vid BETWEEN 0 AND 3 AND weight IS NULL",
                  "SELECT vid,label FROM nullable_vertices WHERE vid BETWEEN 0 AND 3 AND weight IS NULL");
            check("SELECT src,dst,label FROM " + edge_scan + " WHERE src IN (0,2) AND weight IS NULL",
                  "SELECT src,dst,label FROM nullable_edges WHERE src IN (0,2) AND weight IS NULL");
            query("PRAGMA disable_verification");
            query("ATTACH '" + path + "' AS nullable_graph (TYPE duckdb_graphar)");
            check(
                "SELECT _graphArVertexIndex,id,weight,label FROM nullable_graph.main.Person "
                "WHERE _graphArVertexIndex BETWEEN 0 AND 3 AND weight IS NULL",
                "SELECT * FROM nullable_vertices WHERE vid BETWEEN 0 AND 3 AND weight IS NULL");
        }
    }
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Concurrent graph scans preserve database instance isolation",
                 "[graphar_schema][two_hop][degree]") {
    using namespace duckdb;
    const int64_t vertex_count = 8;
    std::vector<VertexData> vertices;
    for (int64_t vid = 0; vid < vertex_count; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    }
    auto create_graph = [&](const std::string& name, int64_t neighbor, int64_t root_degree) {
        std::vector<EdgeData> edges;
        auto add = [&](int64_t src, int64_t dst, int64_t weight) {
            edges.emplace_back(src, dst, std::unordered_map<std::string, PropertyValue>{{"weight", weight}});
        };
        for (int64_t weight = 1; weight <= root_degree; ++weight) add(0, neighbor, weight);
        add(neighbor, neighbor + 1, root_degree + 1);
        add(6, 7, root_degree + 2);
        EdgesSchema schema("Person", "knows", "Person", root_degree + 1, true, {{"weight", "int64", false, false}},
                           std::move(edges), vertex_count);
        const auto folder = CreateTestGraph(name, {{"Person", 2, {{"id", "int64", false, true}}, vertices}}, {schema});
        return folder + "/" + name + ".graph.yaml";
    };
    const int64_t first_degree = 2 * STANDARD_VECTOR_SIZE + 17;
    const int64_t second_degree = 2 * STANDARD_VECTOR_SIZE + 31;
    const auto first_path = create_graph("instance_first", 1, first_degree);
    const auto second_path = create_graph("instance_second", 3, second_degree);
    auto prepare = [&](Connection& con, const std::string& path, int64_t neighbor, int64_t root_degree,
                       const char* mode, int threads) {
        con.Query("SET threads=" + std::to_string(threads))->ThrowIfError();
        con.Query(std::string("SET graphar_internal_reader_type='") + mode + "'")->ThrowIfError();
        const auto spool = std::filesystem::path(path).parent_path() / "analytics";
        con.Query("SET graphar_pua_sink_jsonl_file_path='" + spool.generic_string() + "'")->ThrowIfError();
        con.ForceParallelism();
        con.Query("ATTACH '" + path + "' AS shared_graph (TYPE duckdb_graphar)")->ThrowIfError();
        con.Query("CREATE TEMP TABLE reference_edges AS SELECT 0::BIGINT AS src," + std::to_string(neighbor) +
                  "::BIGINT AS dst,range AS weight FROM range(1," + std::to_string(root_degree + 1) + ") UNION ALL " +
                  "SELECT " + std::to_string(neighbor) + "," + std::to_string(neighbor + 1) + "," +
                  std::to_string(root_degree + 1) + " UNION ALL SELECT 6,7," + std::to_string(root_degree + 2))
            ->ThrowIfError();
    };
    auto verify = [&](Connection& con, const std::string& path) {
        const std::string table = "shared_graph.main.Person_knows_Person";
        const std::string args = "('" + path + "', src='Person', type='knows', dst='Person'";
        auto difference = [&](const std::string& actual, const std::string& expected) {
            auto result = con.Query("WITH got AS (" + actual + "), wanted AS (" + expected +
                                    ") "
                                    "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                                    "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
            result->ThrowIfError();
            return result->Collection().GetValue(0, 0).GetValue<int64_t>();
        };
        return std::array<int64_t, 4>{
            difference("SELECT _graphArSrcIndex,_graphArDstIndex,weight FROM " + table,
                       "SELECT src,dst,weight FROM reference_edges"),
            difference("SELECT e._graphArSrcIndex,e._graphArDstIndex,e.weight FROM " + table +
                           " e JOIN (SELECT DISTINCT dst AS vid FROM reference_edges WHERE src=0) k "
                           "ON e._graphArSrcIndex=k.vid",
                       "SELECT src,dst,weight FROM reference_edges WHERE src IN "
                       "(SELECT dst FROM reference_edges WHERE src=0)"),
            difference("SELECT _graphArSrcIndex,_graphArDstIndex,weight FROM "
                       "read_hop('Person_knows_Person', catalog='shared_graph', vid=0)",
                       "SELECT src,dst,weight FROM reference_edges WHERE src=0 OR src IN "
                       "(SELECT dst FROM reference_edges WHERE src=0)"),
            difference("SELECT _graphArVertexIndex,out_degree,in_degree FROM degree" + args + ")",
                       "SELECT vid,(SELECT count(*) FROM reference_edges WHERE src=vid),"
                       "(SELECT count(*) FROM reference_edges WHERE dst=vid) FROM range(" +
                           std::to_string(vertex_count) + ") v(vid)")};
    };
    auto telemetry_events = [](const std::string& path, const char* directory = "analytics",
                               bool expect_attach = true) {
        const auto spool =
            std::filesystem::path(path).parent_path() / directory / "grapher-analytics" / "pua_jsonl_file";
        REQUIRE(std::filesystem::is_directory(spool));
        size_t events = 0;
        bool attached = false;
        for (const auto& entry : std::filesystem::directory_iterator(spool)) {
            if (!entry.is_regular_file() || entry.path().extension() != ".jsonl") continue;
            std::ifstream stream(entry.path());
            REQUIRE(stream.good());
            for (std::string line; std::getline(stream, line);) {
                if (line.empty()) continue;
                const auto event = boost::json::parse(line).as_object();
                const auto& payload = event.at("payload").as_object();
                if (const auto* graph = payload.if_contains("path")) {
                    REQUIRE(std::string(graph->as_string()) == path);
                    attached = true;
                }
                ++events;
            }
        }
        REQUIRE(attached == expect_attach);
        return events;
    };
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    prepare(conn, first_path, 1, first_degree, "auto", 4);
    const std::array<int64_t, 4> expected{};
    {
        DuckDB other(nullptr);
        Connection second(other);
        (void)ExtensionHelper::LoadExtension(other, "duckdb_graphar");
        prepare(second, second_path, 3, second_degree, "duckdb", 2);
        // An independent connection in the first database also scans its
        // snapshot while its count metadata may still be cold.
        Connection observer(db);
        observer.Query("SET graphar_internal_reader_type='arrow'")->ThrowIfError();
        const auto observer_spool = std::filesystem::path(first_path).parent_path() / "observer_analytics";
        observer.Query("SET graphar_pua_sink_jsonl_file_path='" + observer_spool.generic_string() + "'")
            ->ThrowIfError();
        std::barrier gate(3);
        auto first = std::async(std::launch::async, [&] {
            gate.arrive_and_wait();
            return verify(conn, first_path);
        });
        auto shared = std::async(std::launch::async, [&] {
            gate.arrive_and_wait();
            // Read a physical property, not merely metadata-only COUNT(*).
            auto result = observer.Query("SELECT count(*),sum(weight) FROM shared_graph.main.Person_knows_Person");
            result->ThrowIfError();
            return std::pair{result->Collection().GetValue(0, 0).GetValue<int64_t>(),
                             result->Collection().GetValue(1, 0).GetValue<int64_t>()};
        });
        gate.arrive_and_wait();
        const auto result = verify(second, second_path);
        REQUIRE(first.get() == expected);
        REQUIRE(result == expected);
        const auto observer_result = shared.get();
        REQUIRE(observer_result.first == first_degree + 2);
        REQUIRE(observer_result.second == (first_degree + 2) * (first_degree + 3) / 2);
        REQUIRE(telemetry_events(first_path, "observer_analytics", false) > 0);
        auto size = conn.Query(
            "SELECT estimated_size FROM duckdb_tables() WHERE database_name='shared_graph' "
            "AND table_name='Person_knows_Person'");
        size->ThrowIfError();
        REQUIRE(size->Collection().GetValue(0, 0).GetValue<int64_t>() == first_degree + 2);
        REQUIRE(telemetry_events(second_path) > 0);
    }
    const auto first_events = telemetry_events(first_path);
    const auto second_events = telemetry_events(second_path);
    REQUIRE(verify(conn, first_path) == expected);
    REQUIRE(telemetry_events(first_path) > first_events);
    REQUIRE(telemetry_events(second_path) == second_events);
}

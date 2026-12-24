#include "basic_graphar_fixture.hpp"
#include "functions/table/read_edges.hpp"
#include "readers/native_parquet_scan.hpp"
#include "readers/offset_reader.hpp"

#include <duckdb/common/vector_size.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/main/query_profiler.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>

#include <graphar/filesystem.h>
#include <graphar/writer_util.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>
#include <filesystem>
#include <future>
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
    const int64_t second_degree = 2 * STANDARD_VECTOR_SIZE + 17;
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
                evaluated->store(0, std::memory_order_relaxed);
                scalar("SELECT count(*) FROM read_hop_filtered" + with_arg("edge_filter='hop_count_predicate()'"),
                       total);
                REQUIRE(evaluated->load(std::memory_order_relaxed) == total);
                const auto axis = incoming ? "_graphArSrcIndex" : "_graphArDstIndex";
                scalar("SELECT count(*) FROM two_hop" + args + " WHERE " + axis + "=5", second_degree);
                scalar("SELECT count(*) FROM two_hop" + with_arg("excluded_vids=[5]"), total - second_degree);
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
    schema.adjacency_types = {adjacency};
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
            if (cold->has_max_cardinality) REQUIRE(cold->max_cardinality >= 13);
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
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    prepare(conn, first_path, 1, first_degree, "auto", 4);
    const std::array<int64_t, 4> expected{};
    {
        DuckDB other(nullptr);
        Connection second(other);
        (void)ExtensionHelper::LoadExtension(other, "duckdb_graphar");
        prepare(second, second_path, 3, second_degree, "duckdb", 2);
        std::barrier gate(2);
        auto first = std::async(std::launch::async, [&] {
            gate.arrive_and_wait();
            return verify(conn, first_path);
        });
        gate.arrive_and_wait();
        const auto result = verify(second, second_path);
        REQUIRE(first.get() == expected);
        REQUIRE(result == expected);
    }
    REQUIRE(verify(conn, first_path) == expected);
}

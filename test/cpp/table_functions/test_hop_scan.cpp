#include "basic_graphar_fixture.hpp"
#include "functions/table/read_edges.hpp"
#include "functions/table/read_hop_filtered.hpp"
#include "readers/edge_table_scan.hpp"
#include "readers/native_parquet_scan.hpp"
#include "readers/offset_reader.hpp"
#include "readers/partition_scan_queue.hpp"

#include <duckdb/common/vector_size.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/main/query_profiler.hpp>
#include <duckdb/parallel/thread_context.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/planner/operator/logical_get.hpp>

#include <graphar/filesystem.h>
#include <graphar/writer_util.h>

#include <array>
#include <atomic>
#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>
#include <chrono>
#include <exception>
#include <filesystem>
#include <fstream>
#include <future>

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
    auto null_vid = this->conn.Query("SELECT * FROM two_hop('" + path +
                                     "', src='Person', type='knows', dst='Person', vids=[NULL::BIGINT])");
    REQUIRE(null_vid->HasError());
    REQUIRE(null_vid->GetError().find("GraphAr VID cannot be NULL") != std::string::npos);
    // -4 / 4 collides with the unopened-chunk sentinel; -4 % 4 is 0.
    auto negative_vid =
        this->conn.Query("SELECT * FROM two_hop('" + path + "', src='Person', type='knows', dst='Person', vid=-4)");
    REQUIRE(negative_vid->HasError());
    REQUIRE(negative_vid->GetError().find("Invalid GraphAr vertex index") != std::string::npos);
    auto max_vid = this->conn.Query("SELECT * FROM read_hop('" + path +
                                    "', src='Person', type='knows', dst='Person', vid=9223372036854775807)");
    REQUIRE(max_vid->HasError());
    REQUIRE(max_vid->GetError().find("Invalid GraphAr vertex index") != std::string::npos);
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
    auto invalid_limit = this->conn.Query("SELECT * FROM two_hop('" + path +
                                          "', src='Person', type='knows', dst='Person', vids=[0,99]) LIMIT 1");
    REQUIRE(invalid_limit->HasError());
    REQUIRE(invalid_limit->GetError().find("Invalid GraphAr vertex index") != std::string::npos);
    auto missing = this->conn.Query("SELECT * FROM read_hop_filtered" + args);
    REQUIRE(missing->HasError());
    REQUIRE(missing->GetError().find("requires edge_filter") != std::string::npos);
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

    // LogicalOperator::Copy exercises binary plan serialization.
    auto check_plan = [&](const std::string& sql) {
        auto plan = this->conn.ExtractPlan(sql);
        auto get_bind = [](LogicalOperator& root) -> const ReadHopFilteredBindData& {
            auto* node = &root;
            while (node->type != LogicalOperatorType::LOGICAL_GET) {
                REQUIRE(node->children.size() == 1);
                node = node->children[0].get();
            }
            return node->Cast<LogicalGet>().bind_data->Cast<ReadHopFilteredBindData>();
        };
        const auto& before = get_bind(*plan);
        REQUIRE(before.predicate != nullptr);
        auto copy = before.Copy();
        REQUIRE(before.Equals(*copy));
        REQUIRE(copy->template Cast<ReadHopFilteredBindData>().predicate.get() != before.predicate.get());
        unique_ptr<LogicalOperator> restored;
        this->conn.context->RunFunctionInTransaction([&] { restored = plan->Copy(*this->conn.context); });
        const auto& after = get_bind(*restored);
        REQUIRE(after.vids == before.vids);
        REQUIRE(after.GetFlattenPropNames() == before.GetFlattenPropNames());
        REQUIRE(after.GetFlattenPropTypes() == before.GetFlattenPropTypes());
        REQUIRE(after.predicate_columns == before.predicate_columns);
        REQUIRE(duckdb::Expression::Equals(before.predicate, after.predicate));
    };
    check_plan("SELECT _graphArDstIndex FROM read_hop_filtered" + filtered_args + " WHERE _graphArSrcIndex<>0");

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

// A phase-two topology file is not an input of property-only or metadata-only scans.
TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Hop phase-specific physical groups",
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
    auto fail_in_phase_two = std::make_shared<std::atomic<bool>>(false);
    ScalarFunction probe(Identifier("hop_count_predicate"), vector<LogicalType>{}, LogicalType::BOOLEAN,
                         [evaluated, fail_in_phase_two](DataChunk& input, ExpressionState&, Vector& result) {
                             const auto previous = evaluated->fetch_add(input.size(), std::memory_order_relaxed);
                             if (fail_in_phase_two->load(std::memory_order_relaxed) && previous >= root_count)
                                 throw IOException("phase-two predicate failure");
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
        auto graph_result = graphar::GraphInfo::Load(path);
        REQUIRE_FALSE(graph_result.has_error());
        auto graph = graph_result.value();
        auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
        const auto adjacency =
            incoming ? graphar::AdjListType::ordered_by_dest : graphar::AdjListType::ordered_by_source;
        std::string fs_prefix;
        auto fs = graphar::FileSystemFromUriOrPath(graph->GetPrefix(), &fs_prefix);
        REQUIRE_FALSE(fs.has_error());
        std::vector<std::string> missing_paths;
        for (int64_t partition = 1; partition <= 4; ++partition) {
            const auto rows = partition == 1 ? second_degree : 1;
            for (int64_t chunk = 0; chunk < (rows + edge_chunk_size - 1) / edge_chunk_size; ++chunk) {
                auto relative_path = edge->GetAdjListFilePath(partition, chunk, adjacency);
                REQUIRE_FALSE(relative_path.has_error());
                missing_paths.push_back(relative_path.value());
                REQUIRE(std::filesystem::remove(fs_prefix + relative_path.value()));
            }
        }
        const std::string args = "('" + path + "',src='Person',type='knows',dst='Person',vid=0,direction='" +
                                 (incoming ? "in" : "out") + "')";
        auto with_arg = [&](const std::string& extra) { return args.substr(0, args.size() - 1) + "," + extra + ")"; };
        auto missing_file = [&](const std::string& sql) {
            auto result = conn.Query(sql);
            INFO(sql);
            REQUIRE(result->HasError());
            const auto error = result->GetError();
            INFO(error);
            REQUIRE(std::any_of(missing_paths.begin(), missing_paths.end(),
                                [&](const std::string& file) { return error.find(file) != std::string::npos; }));
        };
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
                if (threads == 4 && std::string(mode) == "auto") {
                    evaluated->store(0, std::memory_order_relaxed);
                    fail_in_phase_two->store(true, std::memory_order_relaxed);
                    auto failed = conn.Query("SELECT count(*) FROM read_hop_filtered" +
                                             with_arg("edge_filter='hop_count_predicate()'"));
                    fail_in_phase_two->store(false, std::memory_order_relaxed);
                    REQUIRE(failed->HasError());
                    REQUIRE(failed->GetError().find("phase-two predicate failure") != std::string::npos);
                }
                missing_file("SELECT _graphArDstIndex FROM two_hop" + args);
                missing_file("SELECT count(*) FROM two_hop" + args + " WHERE _graphArDstIndex=5");
                missing_file("SELECT count(*) FROM two_hop" + with_arg("excluded_vids=[5]"));
                scalar("SELECT count(*) FROM two_hop" + args, total);
            }
        }
        // Missing CSR metadata during the parallel count-only pass must cancel every waiting task.
        query("SET threads=4");
        query("SET graphar_internal_reader_type='auto'");
        const auto missing_offset = edge->GetAdjListOffsetFilePath(4, adjacency).value();
        REQUIRE(std::filesystem::remove(fs_prefix + missing_offset));
        auto count_failed = conn.Query("SELECT count(*) FROM two_hop" + args);
        REQUIRE(count_failed->HasError());
        REQUIRE(count_failed->GetError().find(missing_offset) != std::string::npos);
        scalar("SELECT 1::BIGINT", 1);
    }
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Full hop partitions need only edge counts",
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
    auto loaded = graphar::GraphInfo::Load(path);
    REQUIRE_FALSE(loaded.has_error());
    const auto graph = loaded.value();
    const auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
    // Both phases cover complete partitions, including the shorter final partition.
    // Neither phase needs to open the CSR offsets.
    for (auto adjacency : {graphar::AdjListType::ordered_by_source, graphar::AdjListType::ordered_by_dest}) {
        for (int64_t chunk : {0, 1}) {
            const auto offset = edge->GetAdjListOffsetFilePath(chunk, adjacency);
            REQUIRE_FALSE(offset.has_error());
            REQUIRE(std::filesystem::remove(graph->GetPrefix() + offset.value()));
        }
    }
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
    const std::string args = "('" + path + "', src='Person', type='knows', dst='Person', vids=[0,2])";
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
    // Interrupt from the predicate to avoid timer-dependent cancellation tests.
    setup = this->conn.Query("SET threads=1");
    REQUIRE_FALSE(setup->HasError());
    auto calls = std::make_shared<std::atomic<idx_t>>(0);
    ScalarFunction interrupt_predicate(Identifier("interrupt_hop_predicate"), vector<LogicalType>{LogicalType::BIGINT},
                                       LogicalType::BOOLEAN,
                                       [calls](DataChunk& input, ExpressionState& state, Vector& result) {
                                           ++*calls;
                                           state.GetContext().Interrupt();
                                           result.Reference(Value::BOOLEAN(false), duckdb::count_t(input.size()));
                                       });
    interrupt_predicate.SetStability(FunctionStability::VOLATILE);
    CreateScalarFunctionInfo function_info(std::move(interrupt_predicate));
    this->conn.context->RegisterFunction(function_info);
    const auto interrupted_args = args.substr(0, args.size() - 1) + ", edge_filter='interrupt_hop_predicate(weight)')";
    for (auto threads : {1, 4}) {
        setup = this->conn.Query("SET threads=" + std::to_string(threads));
        setup->ThrowIfError();
        calls->store(0, std::memory_order_relaxed);
        auto interrupted = this->conn.Query("SELECT count(*) FROM read_hop_filtered" + interrupted_args);
        REQUIRE(interrupted->HasError());
        REQUIRE(interrupted->GetError().find("Interrupt") != std::string::npos);
        const auto observed = calls->load(std::memory_order_relaxed);
        REQUIRE(observed > 0);
        if (threads == 1) REQUIRE(observed == 1);
        auto recovered = this->conn.Query("SELECT count(*) FROM two_hop" + args);
        REQUIRE_FALSE(recovered->HasError());
        REQUIRE(recovered->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 2 * n + 1);
    }
}

// Exercise a real active ClientContext, not a mock timeout flag. The test-only producer holds
// an I/O reservation until the waiting caller finishes, with a watchdog to clean up on failure.
TEST_CASE ("GraphAr partition queue observes a DuckDB query deadline", "[graphar][cancellation]") {
    using namespace duckdb;
    using namespace duckdb::graphar_scan;
    DuckDB db(nullptr);
    Connection conn(db);
    auto entered_wait = std::make_shared<std::atomic<bool>>(false);
    auto returned_before_release = std::make_shared<std::atomic<bool>>(false);
    auto run_probe = [entered_wait, returned_before_release](DataChunk&, ExpressionState& state, Vector&) {
        auto& context = state.GetContext();
        PartitionScanQueue<ChunkTask> queue(1, 100, 2, false);
        std::promise<void> entered, release;
        auto started = entered.get_future();
        auto released = release.get_future();
        const auto prepare = [](ChunkTask task, uint64_t) { return std::vector<ChunkTask>{std::move(task)}; };
        const auto check = [&] { context.BlockingInterruptCheck(); };
        auto producer = std::async(std::launch::async, [&]() -> std::exception_ptr {
            ChunkTask task;
            uint64_t id;
            try {
                queue.Next(
                    [&](int64_t) {
                        entered.set_value();
                        if (released.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
                            throw InternalException("GraphAr deadline probe producer watchdog");
                        }
                        return int64_t{10};
                    },
                    prepare, task, id, check);
            } catch (...) {
                return std::current_exception();
            }
            return nullptr;
        });
        if (started.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
            release.set_value();
            producer.get();
            throw InternalException("GraphAr deadline probe did not start its producer");
        }
        auto waiter = std::async(std::launch::async, [&]() -> std::exception_ptr {
            ChunkTask task;
            uint64_t id;
            try {
                queue.Next(
                    [](int64_t) -> int64_t { throw InternalException("Unexpected GraphAr deadline probe mapping"); },
                    prepare, task, id,
                    [&] {
                        check();
                        entered_wait->store(true);
                    });
            } catch (...) {
                return std::current_exception();
            }
            return nullptr;
        });
        returned_before_release->store(waiter.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
        release.set_value();
        auto failure = waiter.get();
        if (!producer.get() || !failure) {
            throw InternalException("GraphAr deadline probe did not propagate failure");
        }
        std::rethrow_exception(failure);
    };
    ScalarFunction probe(Identifier("graphar_queue_deadline_probe"), vector<LogicalType>{LogicalType::BIGINT},
                         LogicalType::BOOLEAN, std::move(run_probe));
    probe.SetStability(FunctionStability::VOLATILE);
    CreateScalarFunctionInfo info(std::move(probe));
    conn.context->RegisterFunction(info);
    conn.Query("SET threads=1")->ThrowIfError();
    conn.Query("SET max_execution_time=1000")->ThrowIfError();
    auto result = conn.Query("SELECT graphar_queue_deadline_probe(1::BIGINT)");
    REQUIRE(result->HasError());
    REQUIRE(result->GetError().find("Query exceeded maximum execution time") != std::string::npos);
    REQUIRE(entered_wait->load());
    REQUIRE(returned_before_release->load());
    conn.Query("RESET max_execution_time")->ThrowIfError();
    result = conn.Query("SELECT 42::BIGINT");
    REQUIRE_FALSE(result->HasError());
    REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 42);
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Two-hop binding rejects different endpoint types",
                 "[two_hop][read_hop_filtered]") {
    using namespace duckdb;
    const std::vector<VertexData> vertices = {{0, {{"id", int64_t{0}}}}, {1, {{"id", int64_t{1}}}}};
    const std::vector<EdgeData> edges = {{0, 1, {{"weight", int64_t{1}}}}, {1, 0, {{"weight", int64_t{2}}}}};
    const auto folder =
        CreateTestGraph("hop_types",
                        {{"Person", 2, {{"id", "int64", false, true}}, vertices},
                         {"Company", 2, {{"id", "int64", false, true}}, vertices}},
                        {{"Person", "worksAt", "Company", 2, true, {{"weight", "int64", false, false}}, edges, 2}});
    const auto path = folder + "/hop_types.graph.yaml";
    const auto edge_path = folder + "/Person_worksAt_Company.edge.yaml";
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    auto attached = conn.Query("ATTACH '" + path + "' AS hop_types (TYPE duckdb_graphar)");
    REQUIRE_FALSE(attached->HasError());

    auto ordinary =
        conn.Query("SELECT count(*) FROM read_edges('" + path + "', src='Person', type='worksAt', dst='Company')");
    REQUIRE_FALSE(ordinary->HasError());
    REQUIRE(ordinary->Collection().GetValue(0, 0).GetValue<int64_t>() == 2);
    auto rejects = [&](const std::string& sql) {
        INFO(sql);
        auto result = conn.Query(sql);
        REQUIRE(result->HasError());
        REQUIRE(result->GetError().find("Expecting src and dst to be the same type") != std::string::npos);
    };
    for (const auto* function : {"two_hop", "read_hop", "read_hop_filtered"}) {
        rejects(std::string("SELECT * FROM ") + function + "('" + path +
                "', src='Person', type='worksAt', dst='Company', vid=0)");
        rejects(std::string("SELECT * FROM ") + function + "('Person_worksAt_Company', catalog='hop_types', vid=0)");
        rejects(std::string("SELECT * FROM ") + function + "('" + edge_path + "', vid=0)");
    }
    rejects("SELECT * FROM two_hop(edgePath='" + edge_path + "', vid=0)");
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Two-hop binding requires source-ordered adjacency",
                 "[two_hop][read_hop_filtered]") {
    using namespace duckdb;
    const std::vector<VertexData> vertices = {{0, {{"id", int64_t{0}}}}, {1, {{"id", int64_t{1}}}}};
    const std::vector<EdgeData> edges = {{0, 1, {{"weight", int64_t{1}}}}};
    EdgesSchema schema("Person", "knows", "Person", 2, true, {{"weight", "int64", false, false}}, edges, 2);
    schema.adjacency_types = {graphar::AdjListType::ordered_by_dest};
    const auto folder =
        CreateTestGraph("hop_dest_only", {{"Person", 2, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto path = folder + "/hop_dest_only.graph.yaml";
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    auto attached = conn.Query("ATTACH '" + path + "' AS hop_dest_only (TYPE duckdb_graphar)");
    REQUIRE_FALSE(attached->HasError());
    auto ordinary = conn.Query("SELECT count(*) FROM hop_dest_only.main.Person_knows_Person");
    REQUIRE_FALSE(ordinary->HasError());
    REQUIRE(ordinary->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
    auto incoming = conn.Query(
        "SELECT count(*) FROM read_hop('Person_knows_Person', catalog='hop_dest_only', vid=1, direction='in')");
    REQUIRE_FALSE(incoming->HasError());
    REQUIRE(incoming->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
    auto direct_incoming = conn.Query("SELECT count(*) FROM two_hop(edgePath='" + folder +
                                      "/Person_knows_Person.edge.yaml', vid=1, direction='in')");
    REQUIRE_FALSE(direct_incoming->HasError());
    REQUIRE(direct_incoming->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
    for (const auto* function : {"two_hop", "read_hop", "read_hop_filtered"}) {
        for (const auto& args : {"('" + path + "', src='Person', type='knows', dst='Person', vid=0)",
                                 std::string("('Person_knows_Person', catalog='hop_dest_only', vid=0)")}) {
            auto result = conn.Query(std::string("SELECT * FROM ") + function + args);
            REQUIRE(result->HasError());
            REQUIRE(result->GetError().find("requires ordered_by_source adjacency") != std::string::npos);
        }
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
        "SELECT count(DISTINCT row_group_id), max(row_group_num_rows), "
        "count(*) FILTER (WHERE path_in_schema='weight' AND stats_null_count=2048), "
        "count(*) FILTER (WHERE path_in_schema='label' AND length(stats_min_value)<513 "
        "AND length(stats_max_value)<513 AND NOT min_is_exact AND NOT max_is_exact), "
        "count(*) FILTER (WHERE path_in_schema='narrow_value' AND type='INT32') "
        "FROM parquet_metadata('" +
        property_path + "')");
    REQUIRE(metadata->Collection().GetValue(0, 0).GetValue<int64_t>() == group_count);
    REQUIRE(metadata->Collection().GetValue(1, 0).GetValue<int64_t>() == rows_per_group);
    REQUIRE(metadata->Collection().GetValue(2, 0).GetValue<int64_t>() == 1);
    REQUIRE(metadata->Collection().GetValue(3, 0).GetValue<int64_t>() == group_count);
    REQUIRE(metadata->Collection().GetValue(4, 0).GetValue<int64_t>() == group_count);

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
        idx_t scanned = 0, planned = 0, scans = 0;
        QueryProfiler::Get(*conn.context)
            .GetFinalizedProfileUnderLock(
                [&](optional_ptr<const GatheredMetrics>, optional_ptr<const ProfilingNode> root) {
                    REQUIRE(root);
                    auto visit = [&](auto&& self, const ProfilingNode& node) -> void {
                        const auto& metrics = node.GetOperatorMetrics();
                        if (metrics.operator_type == PhysicalOperatorType::TABLE_SCAN) {
                            ++scans;
                            scanned += metrics.row_groups_scanned;
                            planned += metrics.total_row_groups_to_scan;
                        }
                        for (const auto& child : node.children) self(self, *child);
                    };
                    visit(visit, *root);
                });
        REQUIRE(scans == 1);
        return std::pair{scanned, planned};
    };
    for (auto threads : {1, 4}) {
        query("SET threads=" + std::to_string(threads));
        const auto all = profile("SELECT weight FROM " + edge_table, row_count);
        REQUIRE(all.first == static_cast<idx_t>(group_count));
        REQUIRE(all.second == static_cast<idx_t>(group_count));
        const auto filtered = profile("SELECT weight FROM " + edge_table + " WHERE weight > 10", rows_per_group);
        REQUIRE(filtered.first == 1);
        REQUIRE(filtered.second == 1);
    }
    query("RESET enable_profiling");
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Hop trimmed windows preserve physical rows and metrics",
                 "[two_hop][read_hop][read_edges]") {
    using namespace duckdb;
    using namespace duckdb::graphar_scan;
    const int64_t width = STANDARD_VECTOR_SIZE;
    const int64_t count = 2 * width + 1;
    std::vector<VertexData> vertices;
    for (int64_t vid = 0; vid < 4; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    }
    std::vector<EdgeData> edges;
    for (int64_t i = 0; i < count; ++i) {
        const int64_t vid = i == 0 ? 0 : (i == count - 1 ? 2 : 1);
        edges.emplace_back(vid, vid,
                           std::unordered_map<std::string, PropertyValue>{
                               {"weight", i}, {"label", std::string(80, 'x') + std::to_string(i)}});
    }
    EdgesSchema schema("Person", "knows", "Person", count, true,
                       {{"weight", "int64", false, false}, {"label", "string", false, false}}, edges, 4);
    schema.split_property_groups = true;
    schema.adjacency_types = {graphar::AdjListType::ordered_by_source};
    const auto folder =
        CreateTestGraph("trimmed_windows", {{"Person", 4, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto path = folder + "/trimmed_windows.graph.yaml";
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
    rewrite(edge->GetAdjListOffsetFilePath(0, adjacency).value(), 5);
    rewrite(edge->GetAdjListFilePath(0, 0, adjacency).value(), width / 2);
    const auto weight_path = edge->GetPropertyFilePath(edge->GetPropertyGroups()[0], adjacency, 0, 0).value();
    rewrite(weight_path, width / 2);
    rewrite(edge->GetPropertyFilePath(edge->GetPropertyGroups()[1], adjacency, 0, 0).value(), width / 4);
    auto query = [&](const std::string& sql) {
        auto result = conn.Query(sql);
        INFO(sql);
        result->ThrowIfError();
        return result;
    };
    query("SET graphar_internal_reader_type='auto'");
    query("SET GLOBAL preserve_insertion_order=false");
    query("SET enable_profiling='no_output'");
    const std::string args = "('" + path + "',src='Person',type='knows',dst='Person',vids=[0,2])";
    const auto expected = "SELECT i AS weight,repeat('x',80)||i::VARCHAR AS label FROM (VALUES (0::BIGINT),(" +
                          std::to_string(count - 1) + "::BIGINT)) t(i)";
    conn.ForceParallelism();
    for (auto threads : {1, 4}) {
        query("SET threads=" + std::to_string(threads));
        auto result = query("SELECT weight,label FROM read_hop" + args);
        REQUIRE(result->Collection().Count() == 2);
        idx_t planned = 0;
        QueryProfiler::Get(*conn.context)
            .GetFinalizedProfileUnderLock(
                [&](optional_ptr<const GatheredMetrics>, optional_ptr<const ProfilingNode> root) {
                    REQUIRE(root);
                    auto visit = [&](auto&& self, const ProfilingNode& node) -> void {
                        const auto& metrics = node.GetOperatorMetrics();
                        if (metrics.operator_type == PhysicalOperatorType::TABLE_SCAN) {
                            planned += metrics.total_row_groups_to_scan;
                        }
                        for (const auto& child : node.children) self(self, *child);
                    };
                    visit(visit, *root);
                });
        // At most two groups per projected stream and one CSR group are needed.
        REQUIRE(planned > 0);
        REQUIRE(planned <= 7);
        auto diff = query("WITH got AS (SELECT weight,label FROM read_hop" + args + "), wanted AS (" + expected +
                          ") "
                          "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                          "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))");
        REQUIRE(diff->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
    }
    query("RESET enable_profiling");

    // Verify physical task preparation, cursor coordinates and metric aggregation.
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        ThreadContext thread(context);
        ExecutionContext execution(context, thread, nullptr);
        auto file = std::make_shared<NativeParquetFile>(context, ParquetFunction(context), fs_prefix + weight_path,
                                                        std::vector<std::string>{"weight"});
        // Fixture geometry required by the task-splitting assertions below.
        REQUIRE(file->row_groups.size() == 5);
        REQUIRE(file->row_count == count);
        // A task contained in one topology row group cannot be split, even though the file has five groups.
        GraphScanLayout layout(context, edge, graph->GetPrefix(), adjacency,
                               {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR},
                               {"_graphArSrcIndex", "_graphArDstIndex", "weight", "label"}, {2, 3}, {}, nullptr, true);
        auto single = layout.PrepareTask(context, {0, 0, {{0, 1}}}, 4, true);
        REQUIRE(single.size() == 1);
        REQUIRE(single.front().parquet_files.empty());
        REQUIRE(single.front().scan_windows.empty());
        auto unsplit = layout.PrepareTask(context, {0, 0, {{0, 2}}}, 4, true);
        REQUIRE(unsplit.size() == 1);
        REQUIRE(unsplit.front().parquet_files.size() == 3);
        REQUIRE(unsplit.front().parquet_files[0]);
        REQUIRE_FALSE(unsplit.front().parquet_files[1]);
        REQUIRE_FALSE(unsplit.front().parquet_files[2]);
        auto split = layout.PrepareTask(context, {0, 0, {{0, 1}, {count - 1, count}}}, 4, true);
        REQUIRE(split.size() == 2);
        for (const auto& task : split) {
            REQUIRE(task.parquet_files.size() == 3);
            for (const auto& physical : task.parquet_files) REQUIRE(physical);
        }
        // A single active group uses its own row-group boundaries for splitting.
        GraphScanLayout property_only(
            context, edge, graph->GetPrefix(), adjacency,
            {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR},
            {"_graphArSrcIndex", "_graphArDstIndex", "weight", "label"}, {2}, {}, nullptr, false);
        auto property_split = property_only.PrepareTask(context, {0, 0, {{0, 1}, {count - 1, count}}}, 4);
        REQUIRE(property_split.size() == 2);
        REQUIRE(property_split[0].ranges == RowRanges({{0, 1}}));
        REQUIRE(property_split[1].ranges == RowRanges({{count - 1, count}}));
        REQUIRE(property_split[0].parquet_files.size() == 1);
        REQUIRE(property_split[1].parquet_files.size() == 1);
        REQUIRE(property_split[0].parquet_files[0]);
        REQUIRE(property_split[0].parquet_files[0] == property_split[1].parquet_files[0]);
        // A predicate file already opened by PruneTask must be considered before unopened topology and output files.
        auto filter =
            ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(0));
        layout.SetNativeFilters({{0, &ExpressionFilter::GetExpressionFilter(*filter, "GraphAr scan")}});
        auto pruned = layout.PrepareTask(context, {0, 0, {{0, 2}}}, 4, true);
        REQUIRE(pruned.size() == 1);
        REQUIRE(pruned.front().ranges == RowRanges({{0, 2}}));
        REQUIRE(pruned.front().parquet_files.size() == 3);
        REQUIRE_FALSE(pruned.front().parquet_files[0]);
        REQUIRE(pruned.front().parquet_files[1]);
        REQUIRE_FALSE(pruned.front().parquet_files[2]);
        {
            NativeParquetCursor cursor(execution, file, {{0, 1}, {count - 1, count}}, 0);
            DataChunk output;
            output.Initialize(context, cursor.types);
            OperatorMetrics totals;
            bool first_seen = false, last_seen = false;
            int64_t previous_end = 0;
            while (true) {
                const auto first = cursor.Fetch(context, output);
                cursor.GetMetrics(context, totals);
                if (!output.size()) break;
                const auto end = first + static_cast<int64_t>(output.size());
                REQUIRE(first >= previous_end);
                REQUIRE((end <= width / 2 || (first == count - 1 && end == count)));
                if (first == 0) {
                    REQUIRE(output.GetValue(0, 0).GetValue<int64_t>() == 0);
                    first_seen = true;
                }
                if (end == count) {
                    REQUIRE(output.GetValue(0, output.size() - 1).GetValue<int64_t>() == count - 1);
                    last_seen = true;
                }
                previous_end = end;
            }
            REQUIRE(first_seen);
            REQUIRE(last_seen);
            REQUIRE(totals.total_row_groups_to_scan == 2);
            REQUIRE(totals.bytes_scanned_reported);
            const auto scanned = totals.row_groups_scanned;
            const auto bytes = totals.bytes_scanned;
            cursor.GetMetrics(context, totals);
            REQUIRE(totals.row_groups_scanned == scanned);
            REQUIRE(totals.total_row_groups_to_scan == 2);
            REQUIRE(totals.bytes_scanned == bytes);
        }
        // Pruning remains valid after destroying the scan cursor.
        auto rejecting = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(-1));
        const auto& rejecting_filter = ExpressionFilter::GetExpressionFilter(*rejecting, "GraphAr scan");
        RowRanges remaining{{0, 1}};
        RowRanges windows{{0, 1}};
        REQUIRE(file->PruneRanges(context, 0, LogicalType::BIGINT, rejecting_filter, remaining, windows));
        REQUIRE(remaining.empty());
        REQUIRE(windows.empty());
        // Cursors share immutable bound metadata, but own independent native scan states.
        NativeParquetCursor left(execution, file, {{0, 1}}, 0);
        NativeParquetCursor right(execution, file, {{count - 1, count}}, count - 1);
        DataChunk left_output, right_output;
        left_output.Initialize(context, left.types);
        right_output.Initialize(context, right.types);
        REQUIRE(left.Fetch(context, left_output) == 0);
        REQUIRE(right.Fetch(context, right_output) == count - 1);
        REQUIRE(left_output.GetValue(0, 0).GetValue<int64_t>() == 0);
        REQUIRE(right_output.GetValue(0, 0).GetValue<int64_t>() == count - 1);
    });
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "CSR endpoints and range order",
                 "[read_edges][two_hop][degree]") {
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

    const auto valid_path = offset_path + ".valid.parquet";
    auto valid_options =
        graphar::WriterOptions::ParquetOptionBuilder().max_row_group_length(3).store_schema(true).build();
    REQUIRE(fs->WriteTableToFile(original.value(), graphar::FileType::PARQUET, valid_path, valid_options).ok());
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        NativeCsrOffsetChunk offsets(context, ParquetFunction(context), valid_path);
        OperatorMetrics totals;
        const std::array<int64_t, 5> endpoints{0, 1, 8, 9, 9};
        for (int64_t vid = 0; vid < 3; ++vid) {
            const auto [begin, end] = offsets.GetRange(vid, 1, totals);
            REQUIRE(begin == endpoints[vid]);
            REQUIRE(end == endpoints[vid + 1]);
        }
        REQUIRE_THROWS_AS(offsets.GetRange(4, 1, totals), IOException);
        const std::array<int64_t, 4> expected{1, 7, 1, 0};
        std::array<int64_t, 4> degrees;
        degrees.fill(-1);
        offsets.ReadDegrees(0, 4, degrees.data(), totals);
        REQUIRE(degrees == expected);
        NativeCsrOffsetChunk sequential(context, ParquetFunction(context), valid_path, true);
        degrees.fill(-1);
        sequential.ReadDegrees(0, 4, degrees.data(), totals);
        REQUIRE(degrees == expected);
    });

    arrow::Int64Builder builder;
    REQUIRE(builder.AppendValues(std::vector<int64_t>{0, 7, 3, 9, 9}).ok());
    std::shared_ptr<arrow::Array> values;
    REQUIRE(builder.Finish(&values).ok());
    const auto damaged = arrow::Table::Make(original.value()->schema(), arrow::ArrayVector{values});
    auto options = graphar::WriterOptions::ParquetOptionBuilder().store_schema(true).build();
    REQUIRE(fs->WriteTableToFile(damaged, graphar::FileType::PARQUET, offset_path, options).ok());

    const std::string args = "('" + path + "',src='Person',type='knows',dst='Person')";
    auto hop = conn.Query("SELECT count(*) FROM two_hop" + args.substr(0, args.size() - 1) + ",vids=[0,2])");
    REQUIRE(hop->HasError());
    REQUIRE(hop->GetError().find("Invalid GraphAr adjacency range order") != std::string::npos);
    auto degree = conn.Query("SELECT out_degree FROM degree" + args);
    REQUIRE(degree->HasError());
    REQUIRE(degree->GetError().find("Invalid GraphAr adjacency range") != std::string::npos);
    // Exercise the real edge planner with explicit selected domains, independently of SQL filter rewrites.
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        ScanSpec spec(context);
        spec.adjacency = adjacency;
        spec.domains[0] = VidRanges(RowRanges({{0, 1}, {2, 3}}, spec.memory.get()));
        auto counts = std::make_shared<GraphArCounts>(edge, graph->GetPrefix());
        EdgeTableScanGlobal global(context, edge, graph->GetPrefix(), {}, {}, counts, std::move(spec));
        ThreadContext thread(context);
        ExecutionContext execution(context, thread, nullptr);
        GraphScanLocal local(execution, global);
        TableFunctionInput input(nullptr, &local, &global);
        ScanTask task(global.memory.get());
        idx_t task_id;
        REQUIRE_THROWS_AS(global.Acquire(context, task, input, task_id), IOException);
    });
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Selective scan prepares only requested partitions",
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
    for (auto threads : {1, 4}) {
        query("SET threads=" + std::to_string(threads));
        auto result = query("SELECT _graphArSrcIndex FROM " + edge_scan +
                            " WHERE _graphArSrcIndex IN (0,5,9) ORDER BY _graphArSrcIndex");
        REQUIRE(result->Collection().Count() == 4);
        const std::array<int64_t, 4> expected{0, 5, 5, 9};
        for (idx_t row = 0; row < expected.size(); ++row) {
            REQUIRE(result->Collection().GetValue(0, row).GetValue<int64_t>() == expected[row]);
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
    // Cardinality is independent of whether individual partitions have already been counted.
    query("SET threads=4");
    for (const auto* mode : {"auto", "arrow"}) {
        query(std::string("SET graphar_internal_reader_type='") + mode + "'");
        for (bool partial : {false, true}) {
            conn.context->RunFunctionInTransaction([&] {
                auto& context = *conn.context;
                ReadBindData bind;
                ReadEdges::SetBindData(graph, edge, bind);
                if (partial) {
                    GraphArCounts::Reader reader(context, *bind.GetCounts());
                    (void)reader.EdgeCount(adjacency, 1);
                }
                const auto cardinality = ReadEdges::Cardinality(context, &bind);
                REQUIRE(cardinality);
                REQUIRE(cardinality->estimated_cardinality == 13);
            });
        }
    }
    query("SET graphar_internal_reader_type='auto'");
    query("ATTACH '" + path + "' AS lazy_counts (TYPE duckdb_graphar)");
    const auto count_path = graph->GetPrefix() + edge->GetEdgesNumFilePath(1, adjacency).value();
    const auto saved_path = count_path + ".saved";
    std::filesystem::rename(count_path, saved_path);
    // Catalog enumeration must not depend on reading every partition count.
    auto catalog = conn.Query(
        "SELECT estimated_size FROM duckdb_tables() "
        "WHERE database_name='lazy_counts' AND table_name='Person_knows_Person'");
    std::filesystem::rename(saved_path, count_path);
    catalog->ThrowIfError();
    REQUIRE(catalog->Collection().Count() == 1);
    REQUIRE(query("SELECT count(*) FROM lazy_counts.main.Person_knows_Person")
                ->Collection()
                .GetValue(0, 0)
                .GetValue<int64_t>() == 13);
    query("DETACH lazy_counts");
    query("SET threads=1");
    const auto missing_offset = edge->GetAdjListOffsetFilePath(1, adjacency).value();
    REQUIRE(std::filesystem::remove(graph->GetPrefix() + missing_offset));
    // With one worker a later partition is not read until the first task has been acquired.
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        ScanSpec spec(context);
        spec.adjacency = adjacency;
        spec.domains[0] = VidRanges(RowRanges({{0, 1}, {5, 6}, {9, 10}}, spec.memory.get()));
        auto counts = std::make_shared<GraphArCounts>(edge, graph->GetPrefix());
        EdgeTableScanGlobal global(context, edge, graph->GetPrefix(), {}, {}, counts, std::move(spec));
        ThreadContext thread(context);
        ExecutionContext execution(context, thread, nullptr);
        GraphScanLocal local(execution, global);
        TableFunctionInput input(nullptr, &local, &global);
        ScanTask task(global.memory.get());
        idx_t task_id;
        REQUIRE(global.Acquire(context, task, input, task_id));
        REQUIRE(task_id == 0);
        REQUIRE(task.vertex_chunk == 0);
        REQUIRE(task.ranges == RowRanges({{0, 1}}));
        REQUIRE_THROWS_AS(global.Acquire(context, task, input, task_id), IOException);
    });
    auto error = conn.Query("SELECT count(*) FROM " + edge_scan + " WHERE _graphArSrcIndex=5");
    REQUIRE(error->HasError());
    REQUIRE(error->GetError().find(missing_offset) != std::string::npos);
    query("SELECT 1");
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
                if (!edge->HasAdjacentListType(direction)) {
                    if (std::string(mode) != "auto") continue;
                    for (const auto* function : {"two_hop", "read_hop", "read_hop_filtered"}) {
                        const auto tail = std::string(function) == "read_hop_filtered" ? ",edge_filter='true')" : ")";
                        auto result = this->conn.Query(std::string("SELECT count(*) FROM ") + function + args + tail);
                        REQUIRE(result->HasError());
                        REQUIRE(result->GetError().find("requires " +
                                                        std::string(graphar::AdjListTypeToString(direction)) +
                                                        " adjacency") != std::string::npos);
                    }
                    continue;
                }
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

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "GraphAr count files require complete binary values",
                 "[read_vertices][metadata]") {
    using namespace duckdb;
    std::vector<VertexData> vertices;
    vertices.emplace_back(0, std::unordered_map<std::string, PropertyValue>{{"id", int64_t(0)}});
    const auto folder = CreateTestGraph("short_counts", {{"Person", 4, {{"id", "int64", false, true}}, vertices}}, {});
    const auto path = folder + "/short_counts.graph.yaml";
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    auto graph_result = graphar::GraphInfo::Load(path);
    REQUIRE_FALSE(graph_result.has_error());
    auto graph = graph_result.value();
    auto relative = graph->GetVertexInfo("Person")->GetVerticesNumFilePath();
    REQUIRE_FALSE(relative.has_error());
    const auto count_path = graph->GetPrefix() + relative.value();
    const int64_t count = 1;
    auto write = [&](size_t bytes) {
        std::ofstream out(count_path, std::ios::binary | std::ios::trunc);
        out.write(reinterpret_cast<const char*>(&count), bytes);
        REQUIRE(out.good());
    };
    const auto sql = "SELECT count(*) FROM read_vertices('" + path + "',type='Person')";
    for (const auto* mode : {"auto", "arrow"}) {
        conn.Query(std::string("SET graphar_internal_reader_type='") + mode + "'")->ThrowIfError();
        write(sizeof(count) - 1);
        REQUIRE(conn.Query(sql)->HasError());
        write(sizeof(count));
        auto result = conn.Query(sql);
        result->ThrowIfError();
        REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == count);
    }
}

#include "basic_graphar_fixture.hpp"
#include "functions/table/read_hop_filtered.hpp"

#include <duckdb/common/vector_size.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/planner/operator/logical_get.hpp>

#include <graphar/filesystem.h>
#include <graphar/writer_util.h>

#include <array>
#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>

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
        "CREATE TABLE reference_edges(src BIGINT, dst BIGINT, weight BIGINT, "
        "rank_value BIGINT, label VARCHAR);");
    REQUIRE_FALSE(setup->HasError());
    setup = this->conn.Query("INSERT INTO reference_edges VALUES " + values);
    REQUIRE_FALSE(setup->HasError());

    setup = this->conn.Query("ATTACH '" + path + "' AS edge_scan_graph (TYPE duckdb_graphar)");
    REQUIRE_FALSE(setup->HasError());
    setup = this->conn.Query("CREATE TABLE selected_vids AS SELECT unnest([0::BIGINT,4,5,4,NULL]) AS vid");
    REQUIRE_FALSE(setup->HasError());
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
            check("SELECT _graphArSrcIndex, _graphArDstIndex FROM two_hop" + arguments, "src,dst", "true");
            check("SELECT _graphArSrcIndex, _graphArDstIndex, weight, rank_value FROM read_hop_filtered" + arguments +
                      " WHERE " + predicate,
                  "src,dst,weight,rank_value", predicate);
            check("SELECT _graphArDstIndex FROM read_hop_filtered" + arguments + " WHERE " + predicate, "dst",
                  predicate);
            check("SELECT _graphArSrcIndex, _graphArDstIndex, label FROM read_hop_filtered" + arguments +
                      " WHERE label='eligible relationship'",
                  "src,dst,label", "label='eligible relationship'");
            check("SELECT _graphArSrcIndex, _graphArDstIndex FROM read_hop_filtered" + arguments +
                      " WHERE weight IS NULL",
                  "src,dst", "weight IS NULL");
        }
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
    // -4 / 4 collides with the unopened-chunk sentinel; -4 % 4 is 0.
    auto negative_vid =
        this->conn.Query("SELECT * FROM two_hop('" + path + "', src='Person', type='knows', dst='Person', vid=-4)");
    REQUIRE(negative_vid->HasError());
    REQUIRE(negative_vid->GetError().find("Invalid GraphAr vertex index") != std::string::npos);
    auto max_vid = this->conn.Query("SELECT * FROM read_hop('" + path +
                                    "', src='Person', type='knows', dst='Person', vid=9223372036854775807)");
    REQUIRE(max_vid->HasError());
    REQUIRE(max_vid->GetError().find("GraphAr VID exceeds the half-open range limit") != std::string::npos);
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
    count("SELECT count(*) FROM two_hop" + args, 27);
    count("SELECT count(*) FROM read_hop_filtered" + args + " WHERE weight=1", 10);
    count("SELECT count(*) FROM (SELECT * FROM read_hop_filtered" + args + " WHERE weight=1 LIMIT 1)", 1);
    const auto filtered_args = args.substr(0, args.size() - 1) + ", edge_filter='weight=1')";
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
    auto check_plan = [&](const std::string& sql, bool explicit_filter) {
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
        REQUIRE(before.HasExplicitFilter() == explicit_filter);
        auto copy = before.Copy();
        REQUIRE(before.Equals(*copy));
        REQUIRE(copy->template Cast<ReadHopFilteredBindData>().predicate.get() != before.predicate.get());
        unique_ptr<LogicalOperator> restored;
        this->conn.context->RunFunctionInTransaction([&] { restored = plan->Copy(*this->conn.context); });
        const auto& after = get_bind(*restored);
        REQUIRE(after.HasExplicitFilter() == explicit_filter);
        REQUIRE(after.vids == before.vids);
        REQUIRE(after.GetFlattenPropNames() == before.GetFlattenPropNames());
        REQUIRE(after.GetFlattenPropTypes() == before.GetFlattenPropTypes());
        REQUIRE(after.predicate_columns == before.predicate_columns);
        REQUIRE(duckdb::Expression::Equals(before.predicate, after.predicate));
    };
    check_plan("SELECT _graphArDstIndex FROM read_hop_filtered" + args + " WHERE weight=1", false);
    check_plan("SELECT _graphArDstIndex FROM read_hop_filtered" + filtered_args + " WHERE _graphArSrcIndex<>0", true);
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
        auto rewrite = [&](const std::string& relative_path, int64_t row_group_size) {
            auto table = fs->ReadFileToTable(fs_prefix + relative_path, graphar::FileType::PARQUET);
            REQUIRE_FALSE(table.has_error());
            auto options = graphar::WriterOptions::ParquetOptionBuilder()
                               .max_row_group_length(row_group_size)
                               .store_schema(true)
                               .build();
            REQUIRE(fs->WriteTableToFile(table.value(), graphar::FileType::PARQUET, fs_prefix + relative_path, options)
                        .ok());
            auto metadata = this->conn.Query(
                "SELECT count(DISTINCT row_group_id), "
                "max(row_group_num_rows) FROM parquet_metadata('" +
                graph->GetPrefix() + relative_path + "')");
            REQUIRE_FALSE(metadata->HasError());
            REQUIRE(metadata->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() > 1);
            REQUIRE(metadata->template Collection<>().GetValue(1, 0).template GetValue<int64_t>() == row_group_size);
        };
        rewrite(edge->GetAdjListFilePath(0, 0, adjacency).value(), 1024);
        const auto& groups = edge->GetPropertyGroups();
        rewrite(edge->GetPropertyFilePath(groups[0], adjacency, 0, 0).value(), 1536);
        rewrite(edge->GetPropertyFilePath(groups[1], adjacency, 0, 0).value(), 2048);
    }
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
        REQUIRE_FALSE(result->HasError());
        REQUIRE(result->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 2 * n + 1);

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
    }
    // Interrupt from the predicate to avoid timer-dependent cancellation tests.
    setup = this->conn.Query("SET threads=1");
    REQUIRE_FALSE(setup->HasError());
    auto calls = std::make_shared<idx_t>(0);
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
    auto interrupted = this->conn.Query("SELECT count(*) FROM read_hop_filtered" + interrupted_args);
    REQUIRE(interrupted->HasError());
    REQUIRE(*calls == 1);
    auto recovered = this->conn.Query("SELECT count(*) FROM two_hop" + args);
    REQUIRE_FALSE(recovered->HasError());
    REQUIRE(recovered->template Collection<>().GetValue(0, 0).template GetValue<int64_t>() == 2 * n + 1);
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
    for (const auto* function : {"two_hop", "read_hop_filtered"}) {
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
    for (const auto* function : {"two_hop", "read_hop_filtered"}) {
        for (const auto& args : {"('" + path + "', src='Person', type='knows', dst='Person', vid=0)",
                                 std::string("('Person_knows_Person', catalog='hop_dest_only', vid=0)")}) {
            auto result = conn.Query(std::string("SELECT * FROM ") + function + args);
            REQUIRE(result->HasError());
            REQUIRE(result->GetError().find("requires ordered_by_source adjacency") != std::string::npos);
        }
    }
}

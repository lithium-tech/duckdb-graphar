#define CATCH_CONFIG_MAIN

#include "functions/table/read_edges.hpp"
#include "functions/table/read_vertices.hpp"
#include "table_functions_fixture.hpp"
#include "utils/func.hpp"

#include <duckdb/execution/execution_context.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/parallel/thread_context.hpp>
#include <duckdb/storage/statistics/node_statistics.hpp>

#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>
#include <filesystem>
#include <limits>

using namespace duckdb;
using namespace graphar;

#define TestFixture TableFunctionsFixture<TestType>

TEST_CASE ("ReadEdges GetFunction basic test", "[read_edges]") {
    TableFunction read_edges;
    REQUIRE_NOTHROW(read_edges = ReadEdges::GetFunction());

    REQUIRE(read_edges.GetName() == "read_edges");
    REQUIRE(read_edges.GetSignature().GetPositionalParameterCount() == 1);
    CHECK(read_edges.filter_pushdown == true);
    CHECK(read_edges.projection_pushdown == true);

    REQUIRE(read_edges.GetSignature().GetParameterIndexByName("src").IsValid());
    REQUIRE(read_edges.GetSignature().GetParameterIndexByName("dst").IsValid());
    REQUIRE(read_edges.GetSignature().GetParameterIndexByName("type").IsValid());
}

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadEdges Bind function invalid_edge", "[read_edges]",
                          FILE_TYPES_FOR_TEST) {
    INFO("Start mocking");
    vector<Value> inputs({Value(TestFixture::path_trial_graph)});

    INFO("Path: " + TestFixture::path_trial_graph);

    named_parameter_map_t named_parameters(
        {{"src", Value("Person")}, {"dst", Value("Person")}, {"type", Value("invalid_edge")}});
    vector<LogicalType> input_table_types({});
    MockTableFunctionBindInput input(inputs, named_parameters, input_table_types);

    vector<LogicalType> return_types;
    vector<Identifier> names;
    INFO("Finish mocking");

    TableFunction read_edges = ReadEdges::GetFunction();

    REQUIRE_THROWS_AS(read_edges.bind(*TestFixture::conn.context, input.bind_input, return_types, names),
                      BinderException);
}

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadEdges Bind and Execute functions edge without property",
                          "[read_edges]", FILE_TYPES_FOR_TEST) {
    INFO("Start mocking");
    vector<Value> inputs({Value(TestFixture::path_trial_graph)});

    INFO("Path: " + TestFixture::path_trial_graph);

    named_parameter_map_t named_parameters(
        {{"src", Value("Person")}, {"dst", Value("Person")}, {"type", Value("knows")}});
    vector<LogicalType> input_table_types({});
    MockTableFunctionBindInput input(inputs, named_parameters, input_table_types);

    vector<LogicalType> return_types;
    vector<Identifier> names;
    INFO("Finish mocking");

    TableFunction read_edges = ReadEdges::GetFunction();

    INFO("Bind test");
    unique_ptr<FunctionData> bind_data;
    REQUIRE_NOTHROW(bind_data = read_edges.bind(*TestFixture::conn.context, input.bind_input, return_types, names));

    REQUIRE(bind_data != nullptr);
    REQUIRE(return_types == vector<LogicalType>({LogicalType::BIGINT, LogicalType::BIGINT}));
    REQUIRE(names.size() == 2);
    REQUIRE(names[0].GetIdentifierName() == SRC_GID_COLUMN);
    REQUIRE(names[1].GetIdentifierName() == DST_GID_COLUMN);
    INFO("Finish bind test");

    TestFixture::conn.BeginTransaction();
    TableFunctionInitInput func_init_input(bind_data.get(), vector<column_t>{0, 1}, {}, nullptr);

    unique_ptr<GlobalTableFunctionState> gstate;
    REQUIRE_NOTHROW(gstate = read_edges.init_global(*TestFixture::conn.context, func_init_input));

    ThreadContext thread(*TestFixture::conn.context);
    ExecutionContext exec_context(*TestFixture::conn.context, thread, nullptr);
    unique_ptr<LocalTableFunctionState> lstate;
    if (read_edges.init_local) {
        REQUIRE_NOTHROW(lstate = read_edges.init_local(exec_context, func_init_input, gstate.get()));
    }

    TableFunctionInput func_input(bind_data.get(), lstate.get(), gstate.get());

    DataChunk res;
    res.Initialize(*TestFixture::conn.context, return_types);
    DataChunk tmp;
    tmp.Initialize(*TestFixture::conn.context, return_types);

    INFO("Execute test");
    REQUIRE_NOTHROW(read_edges.function(*TestFixture::conn.context, func_input, tmp));
    while (tmp.size() > 0) {
        INFO("Size of the result part: " << tmp.size());
        REQUIRE_NOTHROW(res.Append(tmp, VectorAppendMode::ALLOW_RESIZE));
        tmp.Reset();
        REQUIRE_NOTHROW(read_edges.function(*TestFixture::conn.context, func_input, tmp));
    }

    INFO("Checking results");
    REQUIRE(res.size() == 7);
    REQUIRE(res.ColumnCount() == 2);
    lstate.reset();
    gstate.reset();
    TestFixture::conn.Commit();
    INFO("Finish execute test");
}

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadEdges GetStatistics test", "[read_edges]", FILE_TYPES_FOR_TEST) {
    INFO("Start mocking");
    vector<Value> inputs({Value(TestFixture::path_trial_graph)});
    named_parameter_map_t named_parameters(
        {{"src", Value("Person")}, {"dst", Value("Person")}, {"type", Value("knows")}});
    vector<LogicalType> input_table_types({});
    MockTableFunctionBindInput input(inputs, named_parameters, input_table_types);

    vector<LogicalType> return_types;
    vector<Identifier> names;
    INFO("Finish mocking");

    TableFunction read_edges = ReadEdges::GetFunction();

    INFO("Bind test");
    unique_ptr<FunctionData> bind_data;
    REQUIRE_NOTHROW(bind_data = read_edges.bind(*TestFixture::conn.context, input.bind_input, return_types, names));
    REQUIRE(bind_data != nullptr);
    INFO("Finish bind test");

    INFO("GetStatistics test");
    auto& read_bind_data = bind_data->Cast<ReadBindData>();

    for (column_t col_idx = 0; col_idx < return_types.size(); col_idx++) {
        unique_ptr<BaseStatistics> stats;
        REQUIRE_NOTHROW(stats = read_edges.statistics(*TestFixture::conn.context, bind_data.get(), col_idx));
        REQUIRE(stats != nullptr);

        REQUIRE(stats->GetType() == return_types[col_idx]);

        if (return_types[col_idx].id() == LogicalTypeId::BIGINT) {
            REQUIRE(stats->GetType().id() == LogicalTypeId::BIGINT);
        }

        auto column_name = read_bind_data.GetFlattenPropNames()[col_idx];
        auto& stats_map = read_bind_data.GetStatsMap();
        REQUIRE(stats_map.find(column_name) != stats_map.end());

        auto& col_stats = stats_map.at(column_name);
        if (column_name == SRC_GID_COLUMN || column_name == DST_GID_COLUMN) {
            REQUIRE(!col_stats.is_nullable);
        }
    }
    INFO("Finish GetStatistics test");
}

// Unequal endpoint chunk sizes expose incorrect destination partitioning.
TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "ReadEdges scans each single adjacency layout", "[read_edges]") {
    std::vector<VertexData> vertices;
    for (int64_t vid = 0; vid < 8; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    }
    const std::vector<EdgeData> edges = {{0, 7, {{"weight", int64_t{10}}}}, {2, 1, {{"weight", int64_t{20}}}},
                                         {2, 1, {{"weight", int64_t{20}}}}, {4, 4, {{"weight", int64_t{30}}}},
                                         {6, 0, {{"weight", int64_t{40}}}}, {7, 6, {{"weight", int64_t{50}}}}};
    (void)ExtensionHelper::LoadExtension(this->db, "duckdb_graphar");
    auto setup = this->conn.Query(
        "CREATE TABLE reference_layout_edges AS SELECT "
        "src::BIGINT AS src,dst::BIGINT AS dst,weight::BIGINT AS weight FROM (VALUES "
        "(0,7,10),(2,1,20),(2,1,20),(4,4,30),(6,0,40),(7,6,50)) AS t(src,dst,weight)");
    REQUIRE_FALSE(setup->HasError());
    for (const auto layout : {AdjListType::ordered_by_source, AdjListType::ordered_by_dest,
                              AdjListType::unordered_by_source, AdjListType::unordered_by_dest}) {
        INFO(graphar::AdjListTypeToString(layout));
        EdgesSchema schema("Person", "worksAt", "Company", 2, true, {{"weight", "int64", false, false}}, edges, 8);
        schema.adjacency_types = {layout};
        const auto folder = this->CreateTestGraph("single_layout",
                                                  {{"Person", 3, {{"id", "int64", false, true}}, vertices},
                                                   {"Company", 2, {{"id", "int64", false, true}}, vertices}},
                                                  {schema});
        const auto from = "read_edges('" + folder +
                          "/single_layout.graph.yaml',"
                          " src='Person', type='worksAt', dst='Company')";
        for (const auto* mode : {"duckdb", "arrow"}) {
            setup = this->conn.Query(std::string("SET graphar_internal_reader_type='") + mode + "'");
            REQUIRE_FALSE(setup->HasError());

            const std::string actual =
                "(SELECT _graphArSrcIndex AS src,_graphArDstIndex AS dst,weight FROM " + from + ")";
            for (const auto* where : {"true", "dst IN (1,6) AND weight >= 20", "src IN (0,2,7) AND dst <> 7"}) {
                const auto sql = "WITH got AS (SELECT * FROM " + actual + " WHERE " + where +
                                 "), wanted AS (SELECT * FROM reference_layout_edges WHERE " + where +
                                 ") "
                                 "SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM wanted) "
                                 "UNION ALL (SELECT * FROM wanted EXCEPT ALL SELECT * FROM got))";
                auto result = this->conn.Query(sql);
                INFO(sql);
                if (result->HasError()) {
                    INFO(result->GetError());
                    REQUIRE_FALSE(result->HasError());
                }
                REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
            }
        }
    }
}

TEST_CASE ("Declared edge totals supply estimates without count files", "[read_edges][metadata]") {
    DuckDB db(nullptr);
    Connection conn(db);
    const auto adjacency = CreateAdjacentList(AdjListType::ordered_by_source, graphar::FileType::PARQUET);
    const auto edge = CreateEdgeInfo("Person", "knows", "Person", 2, 2, 2, true, {adjacency}, {}, "edge/");
    REQUIRE(edge);
    const std::string prefix = "/unused/";
    REQUIRE_FALSE(std::filesystem::exists(prefix + edge->GetVerticesNumFilePath(adjacency->GetType()).value()));
    const auto graph = CreateGraphInfo("metadata", {}, {edge}, {}, prefix, nullptr);
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        ReadBindData undeclared_bind;
        ReadEdges::SetBindData(graph, edge, undeclared_bind);
        REQUIRE_THROWS(ReadEdges::Cardinality(context, &undeclared_bind));
        for (const int64_t count : {int64_t{0}, std::numeric_limits<int64_t>::max()}) {
            const auto metadata = "[[\"Person\",\"knows\",\"Person\"," + std::to_string(count) + "]]";
            const auto declared = CreateGraphInfo("metadata", {}, {edge}, {}, prefix, nullptr,
                                                  {{"graphar_duck.edge_counts.v1", metadata}});
            ReadBindData bind;
            ReadEdges::SetBindData(declared, edge, bind);
            const auto stats = ReadEdges::Cardinality(context, &bind);
            REQUIRE(stats->has_estimated_cardinality);
            REQUIRE(stats->estimated_cardinality == static_cast<idx_t>(count));
            REQUIRE_FALSE(stats->has_max_cardinality);
        }
    });
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Declared edge totals preserve scan and limit semantics",
                 "[read_edges][metadata]") {
    constexpr auto adjacency = AdjListType::ordered_by_source;
    const std::vector<VertexData> vertices = {
        {0, {{"id", int64_t{0}}}}, {1, {{"id", int64_t{1}}}}, {2, {{"id", int64_t{2}}}}, {3, {{"id", int64_t{3}}}}};
    const std::vector<EdgeData> edges = {{0, 1}, {2, 0}, {2, 3}};
    EdgesSchema schema("A_A", "k", "A_A", 2, true, {}, edges, 4);
    schema.adjacency_types = {adjacency};
    const auto folder = CreateTestGraph("edge_totals", {{"A_A", 2, {{"id", "int64", false, true}}, vertices}}, {schema},
                                        {{"graphar_duck.edge_counts.v1", "[\n[\"A_A\",\"k\",\"A_A\",3]\n]"}});
    const auto path = folder + "/edge_totals.graph.yaml";
    const auto loaded = GraphInfo::Load(path);
    REQUIRE_FALSE(loaded.has_error());
    const auto graph = loaded.value();
    const auto edge = GetExactEdgeInfo(*graph, "A_A", "k", "A_A");
    REQUIRE(edge);
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    (void)ExtensionHelper::LoadExtension(db, "parquet");
    auto result = conn.Query("SET graphar_internal_reader_type='duckdb'");
    result->ThrowIfError();
    result = conn.Query("ATTACH '" + path + "' AS declared_counts (TYPE duckdb_graphar)");
    result->ThrowIfError();
    const auto args = "'" + path + "', src='A_A', type='k', dst='A_A'";
    const auto from = "read_edges(" + args + ")";
    result = conn.Query("SELECT count(*) FROM declared_counts.main.A_A_k_A_A");
    result->ThrowIfError();
    REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 3);
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        ReadBindData bind;
        ReadEdges::SetBindData(graph, edge, bind);
        auto& counts = *bind.GetCounts();
        GraphArCounts::Reader reader(context, counts);
        REQUIRE(reader.EdgeCount(adjacency, 0) == 1);
        REQUIRE_FALSE(counts.KnownTotalLayout());
        REQUIRE_FALSE(ReadEdges::Cardinality(context, &bind)->has_max_cardinality);
        REQUIRE(reader.EdgeCount(adjacency, 1) == 2);
        REQUIRE(counts.KnownTotalLayout() == adjacency);
        REQUIRE(counts.KnownTotal() == 3);
        const auto verified = ReadEdges::Cardinality(context, &bind);
        REQUIRE(verified->has_estimated_cardinality);
        REQUIRE(verified->estimated_cardinality == 3);
        REQUIRE(verified->has_max_cardinality);
        REQUIRE(verified->max_cardinality == 3);

        const auto malformed =
            CreateGraphInfo(graph->GetName(), graph->GetVertexInfos(), graph->GetEdgeInfos(), graph->GetLabels(),
                            graph->GetPrefix(), graph->version(), {{"graphar_duck.edge_counts.v1", "malformed"}});
        ReadBindData counted_bind;
        ReadEdges::SetBindData(malformed, edge, counted_bind);
        REQUIRE_FALSE(counted_bind.GetCounts()->KnownTotal());
        const auto counted = ReadEdges::Cardinality(context, &counted_bind);
        REQUIRE(counted->has_estimated_cardinality);
        REQUIRE(counted->estimated_cardinality == 3);
        REQUIRE(counted->has_max_cardinality);
        REQUIRE(counted->max_cardinality == 3);
        REQUIRE(counted_bind.GetCounts()->KnownTotalLayout() == adjacency);

        // Inconsistent metadata must not commit a partial update before throwing.
        for (auto wrong : {1, 2, 4}) {
            const auto metadata = "[[\"A_A\",\"k\",\"A_A\"," + std::to_string(wrong) + "]]";
            const auto inconsistent =
                CreateGraphInfo(graph->GetName(), graph->GetVertexInfos(), graph->GetEdgeInfos(), graph->GetLabels(),
                                graph->GetPrefix(), graph->version(), {{"graphar_duck.edge_counts.v1", metadata}});
            GraphArCounts bad(edge, *inconsistent);
            GraphArCounts::Reader bad_reader(context, bad);
            if (wrong != 1) REQUIRE(bad_reader.EdgeCount(adjacency, 0) == 1);
            REQUIRE_THROWS_AS(bad_reader.EdgeCount(adjacency, 1), IOException);
            REQUIRE_FALSE(bad.KnownTotalLayout());
            if (wrong == 1) REQUIRE(bad_reader.EdgeCount(adjacency, 0) == 1);
        }
    });

    const auto absent_args = "'" + path + "', src='A', type='A_k_A', dst='A'";
    for (const auto& sql :
         {"SELECT * FROM read_edges(" + absent_args + ")", "SELECT * FROM degree(" + absent_args + ")",
          "SELECT * FROM read_hop(" + absent_args + ", vid=0)", "SELECT * FROM two_hop(" + absent_args + ", vid=0)",
          "SELECT * FROM read_hop_filtered(" + absent_args + ", vid=0, edge_filter='true')",
          "SELECT * FROM shortest_path(0, 1, " + absent_args + ")"}) {
        INFO(sql);
        result = conn.Query(sql);
        REQUIRE(result->HasError());
        REQUIRE(result->GetError().find("Edges of this type are not found") != std::string::npos);
    }

    result = conn.Query("USE memory; DETACH declared_counts");
    result->ThrowIfError();
    for (int64_t chunk : {0, 1}) {
        const auto relative = edge->GetEdgesNumFilePath(chunk, adjacency);
        REQUIRE_FALSE(relative.has_error());
        REQUIRE(std::filesystem::remove(graph->GetPrefix() + relative.value()));
    }
    result = conn.Query("ATTACH '" + path + "' AS declared_counts (TYPE duckdb_graphar)");
    result->ThrowIfError();
    result = conn.Query(
        "SELECT estimated_size FROM duckdb_tables() WHERE database_name='declared_counts' "
        "AND table_name='A_A_k_A_A'");
    result->ThrowIfError();
    REQUIRE(result->Collection().Count() == 1);
    REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 3);
    result = conn.Query("EXPLAIN SELECT * FROM " + from);
    result->ThrowIfError();
    for (const auto& sql :
         {"SELECT count(*) FROM " + from + " WHERE _graphArSrcIndex=0",
          std::string("SELECT count(*) FROM declared_counts.main.A_A_k_A_A "
                      "WHERE _graphArSrcIndex=0"),
          "SELECT count(*) FROM read_hop(" + args + ", vid=0)", "SELECT count(*) FROM two_hop(" + args + ", vid=0)",
          "SELECT count(*) FROM read_hop_filtered(" + args + ", vid=0, edge_filter='true')",
          std::string("SELECT count(*) FROM read_hop('A_A_k_A_A', "
                      "catalog='declared_counts', vid=0)")}) {
        INFO(sql);
        result = conn.Query(sql);
        result->ThrowIfError();
        REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
    }

    // Rebind a deliberately stale snapshot. A partial CSR range does not read the partition edge count.
    result = conn.Query("USE memory; DETACH declared_counts");
    result->ThrowIfError();
    const auto stale = CreateGraphInfo(graph->GetName(), graph->GetVertexInfos(), graph->GetEdgeInfos(),
                                       graph->GetLabels(), graph->GetPrefix(), graph->version(),
                                       {{"graphar_duck.edge_counts.v1", "[\n[\"A_A\",\"k\",\"A_A\",0]\n]"}});
    REQUIRE(stale->Save(path).ok());
    result = conn.Query("ATTACH '" + path + "' AS stale_counts (TYPE duckdb_graphar)");
    result->ThrowIfError();
    result = conn.Query(
        "SELECT estimated_size FROM duckdb_tables() WHERE database_name='stale_counts' "
        "AND table_name='A_A_k_A_A'");
    result->ThrowIfError();
    REQUIRE(result->Collection().Count() == 1);
    REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
    for (const auto& source : {from, std::string("stale_counts.main.A_A_k_A_A")}) {
        result = conn.Query("SELECT _graphArDstIndex FROM " + source +
                            " WHERE _graphArSrcIndex=2 ORDER BY _graphArDstIndex");
        result->ThrowIfError();
        REQUIRE(result->Collection().Count() == 2);
        REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
        REQUIRE(result->Collection().GetValue(0, 1).GetValue<int64_t>() == 3);
        result = conn.Query("SELECT _graphArDstIndex FROM " + source + " WHERE _graphArSrcIndex=2 LIMIT 1");
        result->ThrowIfError();
        REQUIRE(result->Collection().Count() == 1);
        result = conn.Query("SELECT e._graphArDstIndex FROM " + source +
                            " AS e JOIN (VALUES (0::BIGINT), (3::BIGINT)) AS v(id) "
                            "ON e._graphArDstIndex=v.id WHERE e._graphArSrcIndex=2 ORDER BY e._graphArDstIndex");
        result->ThrowIfError();
        REQUIRE(result->Collection().Count() == 2);
        REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
        REQUIRE(result->Collection().GetValue(0, 1).GetValue<int64_t>() == 3);
    }
    result = conn.Query("USE memory; DETACH stale_counts");
    result->ThrowIfError();
}

TEST_CASE ("Declared edge totals validate identity and count values", "[read_edges][metadata]") {
    const auto adjacency = CreateAdjacentList(AdjListType::ordered_by_source, graphar::FileType::PARQUET);
    const auto edge = CreateEdgeInfo("A_A", "k", "A_A", 2, 2, 2, true, {adjacency}, {}, "edge/first/");
    const auto other = CreateEdgeInfo("A", "A_k_A", "A", 2, 2, 2, true, {adjacency}, {}, "edge/second/");
    REQUIRE(edge);
    REQUIRE(other);
    const std::unordered_map<std::string, std::string> metadata = {
        {"graphar_duck.edge_counts.v1", R"([["A_A","k","A_A",0],["A","A_k_A","A",7]])"}};
    const auto graph = CreateGraphInfo("metadata", {}, {edge}, {}, "/unused/", nullptr, metadata);
    const auto other_graph = CreateGraphInfo("metadata", {}, {other}, {}, "/unused/", nullptr, metadata);
    REQUIRE(GetExactEdgeInfo(*graph, "A_A", "k", "A_A") == edge);
    REQUIRE_FALSE(GetExactEdgeInfo(*graph, "A", "A_k_A", "A"));
    REQUIRE(GetExactEdgeInfo(*other_graph, "A", "A_k_A", "A") == other);
    REQUIRE_FALSE(GetExactEdgeInfo(*other_graph, "A_A", "k", "A_A"));
    REQUIRE(GetEdgeTableName(*edge) == GetEdgeTableName(*other));
    const auto totals = GraphArCounts::ReadEdgeTotals(*graph);
    GraphArCounts first(edge, *graph, &totals);
    GraphArCounts second(other, *other_graph);
    REQUIRE(first.KnownTotal() == 0);
    REQUIRE(second.KnownTotal() == 7);

    for (const auto* invalid :
         {"{", "{}", R"([["A_A","k","A_A"]])", R"([["A_A","k","A_A",-1]])", R"([["A_A","k","A_A",1.0]])",
          R"([["A_A","k","A_A",1e0]])", R"([["A_A","k","A_A","1"]])", R"([["A_A","k","A_A",9223372036854775808]])",
          R"([["A_A","k","A_A",1],["A_A","k","A_A",2]])", R"([["A_A","k","A_A",1],["A_A","k","A_A",1]])",
          R"([["A_A","k","A_A",1],["A_A","k","A_A",null]])", R"([["A_A","k","A_A",1],["A_A","k","A_A",1,0]])",
          R"([["A","A_k_A","A",9]])"}) {
        INFO(invalid);
        const auto invalid_graph = CreateGraphInfo("metadata", {}, {edge}, {}, "/unused/", nullptr,
                                                   {{"graphar_duck.edge_counts.v1", invalid}});
        GraphArCounts counts(edge, *invalid_graph);
        REQUIRE_FALSE(counts.KnownTotal());
    }
    const auto mixed = CreateGraphInfo(
        "metadata", {}, {edge}, {}, "/unused/", nullptr,
        {{"graphar_duck.edge_counts.v1", R"([["A","A_k_A","A",9223372036854775808],["A_A","k","A_A",3]])"}});
    REQUIRE(GraphArCounts(edge, *mixed).KnownTotal() == 3);
    const auto unsupported = CreateGraphInfo("metadata", {}, {edge}, {}, "/unused/", nullptr,
                                             {{"graphar_duck.edge_counts.v2", R"([["A_A","k","A_A",1]])"}});
    GraphArCounts counts(edge, *unsupported);
    REQUIRE_FALSE(counts.KnownTotal());
}

TEST_CASE ("Ambiguous statistics keys cannot select foreign metadata", "[read_edges][metadata]") {
    const auto properties = CreatePropertyGroup(
        {Property("weight", DataType::TypeNameToDataType("int64"), false, false)}, graphar::FileType::PARQUET);
    REQUIRE(properties);
    const auto vertex = CreateVertexInfo("A_A", 2, {properties});
    const auto collision = CreateVertexInfo("A_A_k_A_A", 2, {properties});
    const auto adjacency = CreateAdjacentList(AdjListType::ordered_by_source, graphar::FileType::PARQUET);
    const auto edge = CreateEdgeInfo("A_A", "k", "A_A", 2, 2, 2, true, {adjacency}, {properties});
    REQUIRE(vertex);
    REQUIRE(collision);
    REQUIRE(edge);
    const std::unordered_map<std::string, std::string> metadata = {
        {"statistics", "- A_A_k_A_A:\n    weight:\n      min: 20\n      max: 20\n"}};
    const auto unique_graph = CreateGraphInfo("metadata", {vertex}, {edge}, {}, "/unused/", nullptr, metadata);
    ReadBindData unique_bind;
    ReadEdges::SetBindData(unique_graph, edge, unique_bind);
    REQUIRE(unique_bind.GetStatsMap().at("weight").has_min_max);
    const auto ambiguous_graph =
        CreateGraphInfo("metadata", {vertex, collision}, {edge}, {}, "/unused/", nullptr, metadata);
    ReadBindData edge_bind, vertex_bind;
    ReadEdges::SetBindData(ambiguous_graph, edge, edge_bind);
    ReadVertices::SetBindData(ambiguous_graph, collision, vertex_bind);
    REQUIRE_FALSE(edge_bind.GetStatsMap().at("weight").has_min_max);
    REQUIRE_FALSE(vertex_bind.GetStatsMap().at("weight").has_min_max);
    REQUIRE_FALSE(edge_bind.GetStatsMap().at("weight").is_nullable);
    REQUIRE_FALSE(vertex_bind.GetStatsMap().at("weight").is_nullable);
}

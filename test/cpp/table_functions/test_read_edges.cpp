#define CATCH_CONFIG_MAIN

#include "functions/table/read_edges.hpp"
#include "functions/table/read_vertices.hpp"
#include "storage/graphar_catalog.hpp"
#include "storage/graphar_schema_entry.hpp"
#include "table_functions_fixture.hpp"
#include "utils/func.hpp"

#include <duckdb/catalog/entry_lookup_info.hpp>
#include <duckdb/execution/execution_context.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/parallel/thread_context.hpp>
#include <duckdb/storage/statistics/node_statistics.hpp>

#include <algorithm>
#include <array>
#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>
#include <filesystem>
#include <limits>
#include <random>

using namespace duckdb;
using namespace graphar;

#define TestFixture TableFunctionsFixture<TestType>

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadEdges Bind and Execute functions edge without property",
                          "[read_edges]", FILE_TYPES_FOR_TEST) {
    const auto graph_path = this->CreateTrialGraph();
    vector<Value> inputs({Value(graph_path)});

    INFO("Path: " + graph_path);

    named_parameter_map_t named_parameters(
        {{"src", Value("Person")}, {"dst", Value("Person")}, {"type", Value("knows")}});
    vector<LogicalType> input_table_types({});
    MockTableFunctionBindInput input(inputs, named_parameters, input_table_types);

    vector<LogicalType> return_types;
    vector<Identifier> names;

    TableFunction read_edges = ReadEdges::GetFunction();

    unique_ptr<FunctionData> bind_data;
    REQUIRE_NOTHROW(bind_data = read_edges.bind(*TestFixture::conn.context, input.bind_input, return_types, names));

    REQUIRE(bind_data != nullptr);
    REQUIRE(return_types == vector<LogicalType>({LogicalType::BIGINT, LogicalType::BIGINT}));
    REQUIRE(names.size() == 2);
    REQUIRE(names[0].GetIdentifierName() == SRC_GID_COLUMN);
    REQUIRE(names[1].GetIdentifierName() == DST_GID_COLUMN);

    TestFixture::conn.BeginTransaction();
    const auto cardinality = ReadEdges::Cardinality(*TestFixture::conn.context, bind_data.get());
    REQUIRE(cardinality->has_estimated_cardinality);
    REQUIRE(cardinality->estimated_cardinality == 7);
    REQUIRE(cardinality->has_max_cardinality);
    REQUIRE(cardinality->max_cardinality == 7);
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
    std::vector<std::pair<int64_t, int64_t>> actual;
    for (idx_t row = 0; row < res.size(); ++row) {
        const auto src = res.GetValue(0, row);
        const auto dst = res.GetValue(1, row);
        REQUIRE_FALSE(src.IsNull());
        REQUIRE_FALSE(dst.IsNull());
        actual.emplace_back(src.GetValue<int64_t>(), dst.GetValue<int64_t>());
    }
    std::sort(actual.begin(), actual.end());
    const std::vector<std::pair<int64_t, int64_t>> expected{{1, 2}, {1, 3}, {2, 3}, {2, 4}, {3, 4}, {3, 5}, {4, 5}};
    REQUIRE(actual == expected);
    lstate.reset();
    gstate.reset();
    TestFixture::conn.Commit();
}

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadEdges GetStatistics test", "[read_edges]", FILE_TYPES_FOR_TEST) {
    const auto graph_path = this->CreateTrialGraph();
    vector<Value> inputs({Value(graph_path)});
    named_parameter_map_t named_parameters(
        {{"src", Value("Person")}, {"dst", Value("Person")}, {"type", Value("knows")}});
    vector<LogicalType> input_table_types({});
    MockTableFunctionBindInput input(inputs, named_parameters, input_table_types);

    vector<LogicalType> return_types;
    vector<Identifier> names;

    TableFunction read_edges = ReadEdges::GetFunction();

    unique_ptr<FunctionData> bind_data;
    REQUIRE_NOTHROW(bind_data = read_edges.bind(*TestFixture::conn.context, input.bind_input, return_types, names));
    REQUIRE(bind_data != nullptr);

    auto& read_bind_data = bind_data->Cast<ReadBindData>();

    for (column_t col_idx = 0; col_idx < return_types.size(); col_idx++) {
        unique_ptr<BaseStatistics> stats;
        REQUIRE_NOTHROW(stats = read_edges.statistics(*TestFixture::conn.context, bind_data.get(), col_idx));
        REQUIRE(stats != nullptr);

        REQUIRE(stats->GetType() == return_types[col_idx]);

        const auto& column_name = read_bind_data.GetFlattenPropNames()[col_idx];
        if (column_name == SRC_GID_COLUMN || column_name == DST_GID_COLUMN) {
            REQUIRE_FALSE(stats->CanHaveNull());
            REQUIRE(NumericStats::HasMinMax(*stats));
            REQUIRE(NumericStats::Min(*stats).GetValue<int64_t>() == 0);
            REQUIRE(NumericStats::Max(*stats).GetValue<int64_t>() == 5);
            REQUIRE(stats->GetDistinctCount() == 0);
        }
    }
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
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        for (const int64_t count : {int64_t{0}, std::numeric_limits<int64_t>::max()}) {
            const auto metadata = "[[\"Person\",\"knows\",\"Person\"," + std::to_string(count) + "]]";
            const auto declared = CreateGraphInfo("metadata", {}, {edge}, {}, prefix, nullptr,
                                                  {{"graphar_duck.edge_counts.v1", metadata}});
            ReadBindData bind(context);
            ReadEdges::SetBindData(declared, edge, bind);
            const auto stats = ReadEdges::Cardinality(context, &bind);
            REQUIRE(stats->has_estimated_cardinality);
            REQUIRE(stats->estimated_cardinality == static_cast<idx_t>(count));
            REQUIRE_FALSE(stats->has_max_cardinality);
        }
    });
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>,
                 "Graph metadata preserves identity, statistics and scan semantics", "[read_edges][metadata]") {
    constexpr auto adjacency = AdjListType::ordered_by_source;
    const std::vector<VertexData> vertices = {{0, {{"id", int64_t{0}}, {"bucket", int64_t{0}}}},
                                              {1, {{"id", int64_t{1}}, {"bucket", int64_t{1}}}},
                                              {2, {{"id", int64_t{2}}, {"bucket", int64_t{0}}}},
                                              {3, {{"id", int64_t{3}}, {"bucket", int64_t{1}}}}};
    const std::vector<EdgeData> edges = {{0, 1}, {2, 0}, {2, 3}};
    EdgesSchema schema("A_A", "k", "A_A", 2, true, {}, edges, 4);
    schema.adjacency_types = {adjacency};
    const auto folder = CreateTestGraph(
        "edge_totals", {{"A_A", 2, {{"id", "int64", false, true}, {"bucket", "int64", true, false}}, vertices}},
        {schema},
        {{"graphar_duck.edge_counts.v1", "[\n[\"A_A\",\"k\",\"A_A\",3]\n]"},
         {"statistics",
          "- A_A:\n"
          "    id:\n      min: 0\n      max: 3\n      distinct_count: 3\n"
          "    bucket:\n      distinct_count: 2\n"
          "- A_A_k_A_A:\n    _graphArSrcIndex:\n"
          "      min: 0\n      max: 2\n      distinct_count: 2\n"}});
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
        auto& catalog = Catalog::GetCatalog(context, Identifier("declared_counts")).Cast<GraphArCatalog>();
        auto& tables = catalog.GetMainSchema().tables;
        for (const bool is_vertex : {true, false}) {
            const auto name = is_vertex ? "A_A" : "A_A_k_A_A";
            const column_t column = is_vertex ? 1 : 0;
            const int64_t max = is_vertex ? 3 : 2;
            auto entry = tables.GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(name)));
            REQUIRE(entry);
            const auto attached = entry->Cast<GraphArTableEntry>().GetStatistics(context, column);
            REQUIRE(NumericStats::HasMinMax(*attached));
            REQUIRE(NumericStats::Min(*attached).GetValue<int64_t>() == 0);
            REQUIRE(NumericStats::Max(*attached).GetValue<int64_t>() == max);
            if (is_vertex) {
                REQUIRE(attached->GetDistinctCount() == 4);
                REQUIRE_FALSE(attached->CanHaveNull());
                const auto bucket = entry->Cast<GraphArTableEntry>().GetStatistics(context, 2);
                REQUIRE(bucket->GetDistinctCount() == 2);
                REQUIRE(bucket->CanHaveNull());
                REQUIRE_FALSE(NumericStats::HasMinMax(*bucket));
                const auto vid = entry->Cast<GraphArTableEntry>().GetStatistics(context, 0);
                REQUIRE(NumericStats::HasMinMax(*vid));
                REQUIRE(NumericStats::Min(*vid).GetValue<int64_t>() == 0);
                REQUIRE(NumericStats::Max(*vid).GetValue<int64_t>() == 3);
                REQUIRE(vid->GetDistinctCount() == 4);
                REQUIRE_FALSE(vid->CanHaveNull());
            } else {
                REQUIRE(attached->GetDistinctCount() == 2);
                const auto dst = entry->Cast<GraphArTableEntry>().GetStatistics(context, 1);
                REQUIRE(NumericStats::HasMinMax(*dst));
                REQUIRE(NumericStats::Min(*dst).GetValue<int64_t>() == 0);
                REQUIRE(NumericStats::Max(*dst).GetValue<int64_t>() == 3);
                REQUIRE(dst->GetDistinctCount() == 0);
            }

            vector<Value> inputs{Value(path)};
            named_parameter_map_t params{{"type", Value(is_vertex ? "A_A" : "k")}};
            if (!is_vertex) {
                params.emplace("src", Value("A_A"));
                params.emplace("dst", Value("A_A"));
            }
            vector<LogicalType> input_types, return_types;
            vector<Identifier> names;
            MockTableFunctionBindInput input(inputs, params, input_types);
            const auto function = is_vertex ? ReadVertices::GetFunction() : ReadEdges::GetFunction();
            const auto direct_bind = function.bind(context, input.bind_input, return_types, names);
            const auto direct = function.statistics(context, direct_bind.get(), column);
            REQUIRE(NumericStats::HasMinMax(*direct));
            REQUIRE(NumericStats::Min(*direct).GetValue<int64_t>() == 0);
            REQUIRE(NumericStats::Max(*direct).GetValue<int64_t>() == max);
            REQUIRE(direct->GetDistinctCount() == (is_vertex ? 4 : 2));
            REQUIRE_FALSE(direct->CanHaveNull());
            if (is_vertex) {
                const auto bucket = function.statistics(context, direct_bind.get(), 2);
                REQUIRE(bucket->GetDistinctCount() == 2);
                REQUIRE(bucket->CanHaveNull());
                REQUIRE_FALSE(NumericStats::HasMinMax(*bucket));
            }
            const auto vid = function.statistics(context, direct_bind.get(), is_vertex ? 0 : 1);
            REQUIRE(NumericStats::HasMinMax(*vid));
            REQUIRE(NumericStats::Min(*vid).GetValue<int64_t>() == 0);
            REQUIRE(NumericStats::Max(*vid).GetValue<int64_t>() == 3);
            REQUIRE(vid->GetDistinctCount() == (is_vertex ? 4 : 0));
            REQUIRE_FALSE(vid->CanHaveNull());
        }
        ReadBindData bind(context);
        ReadEdges::SetBindData(graph, edge, bind);
        auto& counts = bind.GetCounts();
        {
            GraphArCounts::Reader reader(context, counts);
            REQUIRE(reader.EdgeCount(adjacency, 0) == 1);
            REQUIRE_FALSE(ReadEdges::Cardinality(context, &bind)->has_max_cardinality);
        }
        {
            GraphArCounts::Reader reader(context, counts);
            REQUIRE(reader.EdgeCount(adjacency, 0) == 1);
            REQUIRE(reader.EdgeCount(adjacency, 1) == 2);
        }
        const auto verified = ReadEdges::Cardinality(context, &bind);
        REQUIRE(verified->has_estimated_cardinality);
        REQUIRE(verified->estimated_cardinality == 3);
        REQUIRE(verified->has_max_cardinality);
        REQUIRE(verified->max_cardinality == 3);
    });

    result = conn.Query(
        "SELECT estimated_size FROM duckdb_tables() WHERE database_name='declared_counts' "
        "AND table_name='A_A_k_A_A'");
    result->ThrowIfError();
    REQUIRE(result->Collection().Count() == 1);
    REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 3);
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
}

TEST_CASE ("Declared edge totals match relation identities", "[read_edges][metadata]") {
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
    REQUIRE(GetExactEdgeInfo(*other_graph, "A", "A_k_A", "A") == other);
    REQUIRE(GetEdgeTableName(*edge) == GetEdgeTableName(*other));
    const auto totals = GraphArCounts::ReadEdgeTotals(*graph);
    GraphArCounts first(Allocator::DefaultAllocator(), edge, *graph, &totals);
    GraphArCounts second(Allocator::DefaultAllocator(), other, *other_graph);
    REQUIRE(first.KnownTotal() == 0);
    REQUIRE(second.KnownTotal() == 7);
}

TEST_CASE ("Statistics match their relations", "[read_edges][metadata]") {
    const auto properties =
        CreatePropertyGroup({Property("weight", DataType::TypeNameToDataType("int64"), true, false),
                             Property("key2", DataType::TypeNameToDataType("int64"), true, false),
                             Property("bucket", DataType::TypeNameToDataType("int64"), false, true)},
                            graphar::FileType::PARQUET);
    REQUIRE(properties);
    const auto vertex = CreateVertexInfo("A_A", 2, {properties});
    const auto adjacency = CreateAdjacentList(AdjListType::ordered_by_source, graphar::FileType::PARQUET);
    const auto edge = CreateEdgeInfo("A_A", "k", "A_A", 2, 2, 2, true, {adjacency}, {properties});
    REQUIRE(vertex);
    REQUIRE(edge);
    const std::unordered_map<std::string, std::string> metadata = {
        {"statistics",
         "- A_A:\n    weight:\n      min: 2\n      max: 8\n"
         "- A_A_k_A_A:\n    weight:\n      min: 20\n      max: 20\n      distinct_count: 1\n"
         "    bucket:\n      min: 0\n      max: 4\n      distinct_count: 2oops\n"}};
    const auto unique_graph = CreateGraphInfo("metadata", {vertex}, {edge}, {}, "/unused/", nullptr, metadata);
    ReadBindData unique_bind(Allocator::DefaultAllocator());
    ReadEdges::SetBindData(unique_graph, edge, unique_bind);
    unique_bind.LoadStatistics();
    DuckDB db(nullptr);
    Connection conn(db);
    const auto weight = unique_bind.GetStatistics(*conn.context, 2);
    REQUIRE(NumericStats::HasMinMax(*weight));
    REQUIRE(NumericStats::Min(*weight).GetValue<int64_t>() == 20);
    REQUIRE(NumericStats::Max(*weight).GetValue<int64_t>() == 20);
    REQUIRE(weight->GetDistinctCount() == 1);
    REQUIRE_FALSE(weight->CanHaveNull());
    const auto edge_key = unique_bind.GetStatistics(*conn.context, 3);
    REQUIRE(edge_key->GetDistinctCount() == 0);
    REQUIRE_FALSE(edge_key->CanHaveNull());
    const auto bucket = unique_bind.GetStatistics(*conn.context, 4);
    REQUIRE(bucket->GetDistinctCount() == 0);
    REQUIRE(bucket->CanHaveNull());
    REQUIRE(NumericStats::HasMinMax(*bucket));
    REQUIRE(NumericStats::Max(*bucket).GetValue<int64_t>() == 4);

    // Multiple primary flags do not prove any individual property's uniqueness.
    // This graph deliberately has no physical count files.
    ReadBindData vertex_bind(Allocator::DefaultAllocator());
    ReadVertices::SetBindData(unique_graph, vertex, vertex_bind);
    vertex_bind.LoadStatistics();
    const auto vertex_key = vertex_bind.GetStatistics(*conn.context, 1);
    REQUIRE(vertex_key->GetDistinctCount() == 0);
    REQUIRE_FALSE(vertex_key->CanHaveNull());
    REQUIRE(NumericStats::Min(*vertex_key).GetValue<int64_t>() == 2);
    REQUIRE(NumericStats::Max(*vertex_key).GetValue<int64_t>() == 8);
    REQUIRE(vertex_bind.GetStatistics(*conn.context, 2)->GetDistinctCount() == 0);
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Edge estimates sample unread coverage within each stratum",
                 "[read_edges][metadata]") {
    constexpr auto adjacency = AdjListType::ordered_by_source;
    constexpr int64_t n = 15;  // eight partitions, the last has one vertex
    std::vector<VertexData> vertices;
    for (int64_t vid = 0; vid < n; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
    }
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    for (int scenario = 0; scenario < 3; ++scenario) {
        CAPTURE(scenario);
        std::vector<EdgeData> edges;
        for (int64_t vid = 0; vid < n; ++vid) {
            const auto partition = vid / 2;
            const bool high = scenario == 0 ? partition < 2 : scenario == 1 ? partition >= 2 : partition == 0;
            for (int64_t j = 0; j < (high ? 32 : 1); ++j) edges.emplace_back(vid, (vid + j) % n);
        }
        EdgesSchema schema("Person", "knows", "Person", 256, true, {}, edges, n);
        schema.adjacency_types = {adjacency};
        const auto folder =
            CreateTestGraph("stratified", {{"Person", 2, {{"id", "int64", false, true}}, vertices}}, {schema});
        const auto loaded = GraphInfo::Load(folder + "/stratified.graph.yaml");
        REQUIRE_FALSE(loaded.has_error());
        const auto graph = loaded.value();
        const auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
        conn.context->RunFunctionInTransaction([&] {
            auto& context = *conn.context;
            ReadBindData bind(context);
            ReadEdges::SetBindData(graph, edge, bind);
            GraphArCounts::Reader reader(context, bind.GetCounts());
            // The cached first stratum is either entirely known, with very
            // different degree from the remainder, or only its high-degree
            // partition is known. The unread sample must exclude that partition.
            reader.EdgeCount(adjacency, 0);
            if (scenario != 2) reader.EdgeCount(adjacency, 1);
            const auto estimate = ReadEdges::Cardinality(context, &bind);
            REQUIRE(estimate->has_estimated_cardinality);
            REQUIRE(estimate->estimated_cardinality == static_cast<idx_t>(edges.size()));
            REQUIRE_FALSE(estimate->has_max_cardinality);
            REQUIRE_FALSE(bind.GetCounts().KnownTotal());
            const auto exact = ReadEdges::Cardinality(context, &bind);
            REQUIRE(exact->has_max_cardinality);
            REQUIRE(exact->max_cardinality == static_cast<idx_t>(edges.size()));
            REQUIRE(exact->estimated_cardinality == exact->max_cardinality);
        });
    }
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Edge sampling progresses after a failed rejection draw",
                 "[read_edges][metadata]") {
    constexpr auto adjacency = AdjListType::ordered_by_source;
    constexpr int64_t stratum_size = 40;
    constexpr int64_t n = 4 * stratum_size;
    std::vector<VertexData> vertices;
    std::vector<EdgeData> edges;
    for (int64_t vid = 0; vid < n; ++vid) {
        vertices.emplace_back(vid, std::unordered_map<std::string, PropertyValue>{{"id", vid}});
        edges.emplace_back(vid, (vid + 1) % n);
    }
    EdgesSchema schema("Person", "knows", "Person", 8, true, {}, edges, n);
    schema.adjacency_types = {adjacency};
    const auto folder =
        CreateTestGraph("sampling_progress", {{"Person", 1, {{"id", "int64", false, true}}, vertices}}, {schema});
    const auto loaded = GraphInfo::Load(folder + "/sampling_progress.graph.yaml");
    REQUIRE_FALSE(loaded.has_error());
    const auto graph = loaded.value();
    const auto edge = graph->GetEdgeInfo("Person", "knows", "Person");
    // Construct an adversarial cache for the actual fixture path and RNG.
    // Five unread partitions are beyond the first fallback window and outside
    // all 16 rejection draws, regardless of the Boost/STL implementation.
    auto seed = boost::hash<std::string>{}(graph->GetPrefix());
    boost::hash_combine(seed, edge->GetSrcType());
    boost::hash_combine(seed, edge->GetEdgeType());
    boost::hash_combine(seed, edge->GetDstType());
    boost::hash_combine(seed, static_cast<int>(adjacency));
    std::minstd_rand rng(seed);
    std::uniform_int_distribution<int64_t> draw(0, stratum_size - 1);
    std::array<bool, stratum_size> probed{}, unread{};
    for (int i = 0; i < 16; ++i) probed[draw(rng)] = true;
    int missing = 0;
    for (int64_t chunk = stratum_size - 1; chunk >= 16 && missing < 5; --chunk) {
        if (probed[chunk]) continue;
        unread[chunk] = true;
        ++missing;
    }
    REQUIRE(missing == 5);
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        ReadBindData bind(context);
        ReadEdges::SetBindData(graph, edge, bind);
        auto& counts = bind.GetCounts();
        GraphArCounts::Reader reader(context, counts);
        for (int64_t chunk = 0; chunk < n; ++chunk) {
            if (chunk < stratum_size && unread[chunk]) continue;
            REQUIRE(reader.EdgeCount(adjacency, chunk) == 1);
        }
        // First callback exhausts rejection and the first fallback window.
        // The next two windows cover the rest of the incomplete stratum.
        auto estimate = ReadEdges::Cardinality(context, &bind);
        REQUIRE(estimate->has_estimated_cardinality);
        REQUIRE_FALSE(estimate->has_max_cardinality);
        REQUIRE(estimate->estimated_cardinality == static_cast<idx_t>(n - missing));
        for (int i = 0; i < 2 && estimate->estimated_cardinality != static_cast<idx_t>(n); ++i) {
            estimate = ReadEdges::Cardinality(context, &bind);
            REQUIRE(estimate->has_estimated_cardinality);
            REQUIRE_FALSE(estimate->has_max_cardinality);
        }
        REQUIRE(estimate->estimated_cardinality == static_cast<idx_t>(n));
        REQUIRE_FALSE(counts.KnownTotal());
        // One newly sampled partition leaves four unread counts; the next
        // call can publish the verified total via the existing exact path.
        const auto exact = ReadEdges::Cardinality(context, &bind);
        REQUIRE(exact->has_max_cardinality);
        REQUIRE(exact->max_cardinality == static_cast<idx_t>(n));
        REQUIRE(exact->estimated_cardinality == static_cast<idx_t>(n));
        REQUIRE(counts.KnownTotal(true) == n);
    });
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "Generated endpoint statistics use heterogeneous vertex domains",
                 "[read_edges][metadata]") {
    constexpr auto adjacency = AdjListType::ordered_by_source;
    const std::vector<VertexData> src = {
        {0, {{"id", int64_t{10}}}}, {1, {{"id", int64_t{20}}}}, {2, {{"id", int64_t{30}}}}};
    const std::vector<VertexData> dst = {{0, {{"id", int64_t{10}}}}};
    EdgesSchema schema("A", "k", "B", 8, true, {}, {{0, 0}, {2, 0}, {2, 0}}, 3);
    schema.adjacency_types = {adjacency};
    const auto folder = CreateTestGraph(
        "vid_domains", {{"A", 2, {{"id", "int64", false, true}}, src}, {"B", 2, {{"id", "int64", false, true}}, dst}},
        {schema});
    const auto loaded = GraphInfo::Load(folder + "/vid_domains.graph.yaml");
    REQUIRE_FALSE(loaded.has_error());
    const auto graph = loaded.value();
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    conn.context->RunFunctionInTransaction([&] {
        auto& context = *conn.context;
        ReadBindData bind(context);
        ReadEdges::SetBindData(graph, graph->GetEdgeInfo("A", "k", "B"), bind);
        for (column_t column = 0; column < 2; ++column) {
            const auto stats = bind.GetStatistics(context, column);
            REQUIRE_FALSE(stats->CanHaveNull());
            REQUIRE(NumericStats::HasMinMax(*stats));
            REQUIRE(NumericStats::Min(*stats).GetValue<int64_t>() == 0);
            REQUIRE(NumericStats::Max(*stats).GetValue<int64_t>() == (column == 0 ? 2 : 0));
            REQUIRE(stats->GetDistinctCount() == 0);
        }
        REQUIRE_FALSE(bind.GetCounts().KnownTotal());
        ReadBindData vertex(context);
        ReadVertices::SetBindData(graph, graph->GetVertexInfo("B"), vertex);
        const auto stats = vertex.GetStatistics(context, 0);
        REQUIRE(NumericStats::HasMinMax(*stats));
        REQUIRE(NumericStats::Min(*stats).GetValue<int64_t>() == 0);
        REQUIRE(NumericStats::Max(*stats).GetValue<int64_t>() == 0);
        REQUIRE(stats->GetDistinctCount() == 1);
    });
}

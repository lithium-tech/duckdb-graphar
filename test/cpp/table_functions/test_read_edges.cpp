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

#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>
#include <filesystem>
#include <limits>

using namespace duckdb;
using namespace graphar;

#define TestFixture TableFunctionsFixture<TestType>

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadEdges Bind and Execute functions edge without property",
                          "[read_edges]", FILE_TYPES_FOR_TEST) {
    vector<Value> inputs({Value(TestFixture::path_trial_graph)});

    INFO("Path: " + TestFixture::path_trial_graph);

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
    lstate.reset();
    gstate.reset();
    TestFixture::conn.Commit();
}

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadEdges GetStatistics test", "[read_edges]", FILE_TYPES_FOR_TEST) {
    vector<Value> inputs({Value(TestFixture::path_trial_graph)});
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
    const std::vector<VertexData> vertices = {
        {0, {{"id", int64_t{0}}}}, {1, {{"id", int64_t{1}}}}, {2, {{"id", int64_t{2}}}}, {3, {{"id", int64_t{3}}}}};
    const std::vector<EdgeData> edges = {{0, 1}, {2, 0}, {2, 3}};
    EdgesSchema schema("A_A", "k", "A_A", 2, true, {}, edges, 4);
    schema.adjacency_types = {adjacency};
    const auto folder = CreateTestGraph("edge_totals", {{"A_A", 2, {{"id", "int64", false, true}}, vertices}}, {schema},
                                        {{"graphar_duck.edge_counts.v1", "[\n[\"A_A\",\"k\",\"A_A\",3]\n]"},
                                         {"statistics",
                                          "- A_A:\n"
                                          "    id:\n      min: 0\n      max: 3\n"
                                          "- A_A_k_A_A:\n    _graphArSrcIndex:\n"
                                          "      min: 0\n      max: 2\n"}});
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
                REQUIRE_FALSE(NumericStats::HasMinMax(*entry->Cast<GraphArTableEntry>().GetStatistics(context, 0)));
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
    const auto properties = CreatePropertyGroup(
        {Property("weight", DataType::TypeNameToDataType("int64"), false, false)}, graphar::FileType::PARQUET);
    REQUIRE(properties);
    const auto vertex = CreateVertexInfo("A_A", 2, {properties});
    const auto adjacency = CreateAdjacentList(AdjListType::ordered_by_source, graphar::FileType::PARQUET);
    const auto edge = CreateEdgeInfo("A_A", "k", "A_A", 2, 2, 2, true, {adjacency}, {properties});
    REQUIRE(vertex);
    REQUIRE(edge);
    const std::unordered_map<std::string, std::string> metadata = {
        {"statistics",
         "- A_A:\n    weight:\n      min: 2\n      max: 8\n"
         "- A_A_k_A_A:\n    weight:\n      min: 20\n      max: 20\n"}};
    const auto unique_graph = CreateGraphInfo("metadata", {vertex}, {edge}, {}, "/unused/", nullptr, metadata);
    ReadBindData unique_bind(Allocator::DefaultAllocator());
    ReadEdges::SetBindData(unique_graph, edge, unique_bind);
    unique_bind.LoadStatistics();
    const auto weight = unique_bind.GetStatistics(2);
    REQUIRE(NumericStats::HasMinMax(*weight));
    REQUIRE(NumericStats::Min(*weight).GetValue<int64_t>() == 20);
    REQUIRE(NumericStats::Max(*weight).GetValue<int64_t>() == 20);
}

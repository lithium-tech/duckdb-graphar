#define CATCH_CONFIG_MAIN

#include "functions/table/read_vertices.hpp"
#include "table_functions_fixture.hpp"
#include "utils/func.hpp"

#include <duckdb/execution/execution_context.hpp>
#include <duckdb/parallel/thread_context.hpp>

#include <algorithm>
#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>

using namespace duckdb;
using namespace graphar;

#define TestFixture TableFunctionsFixture<TestType>

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadVertices Bind and Execute functions vertex without properties",
                          "[read_vertices]", FILE_TYPES_FOR_TEST) {
    const auto graph_path = this->CreateTrialGraph();
    vector<Value> inputs({Value(graph_path)});
    named_parameter_map_t named_parameters({{"type", Value("Person")}});
    vector<LogicalType> input_table_types({});
    MockTableFunctionBindInput input(inputs, named_parameters, input_table_types);

    vector<LogicalType> return_types;
    vector<Identifier> names;

    TableFunction read_vertices = ReadVertices::GetFunction();

    unique_ptr<FunctionData> bind_data;
    REQUIRE_NOTHROW(bind_data = read_vertices.bind(*TestFixture::conn.context, input.bind_input, return_types, names));

    REQUIRE(bind_data != nullptr);
    REQUIRE(return_types == vector<LogicalType>({LogicalType::BIGINT, LogicalType::INTEGER}));
    REQUIRE(names.size() == 2);
    REQUIRE(names[0].GetIdentifierName() == GID_COLUMN_INTERNAL);
    REQUIRE(names[1].GetIdentifierName() == "hash_phone_no");

    TestFixture::conn.BeginTransaction();
    TableFunctionInitInput func_init_input(bind_data.get(), vector<column_t>{0, 1}, {}, nullptr);

    unique_ptr<GlobalTableFunctionState> gstate;
    REQUIRE_NOTHROW(gstate = read_vertices.init_global(*TestFixture::conn.context, func_init_input));

    ThreadContext thread(*TestFixture::conn.context);
    ExecutionContext exec_context(*TestFixture::conn.context, thread, nullptr);
    unique_ptr<LocalTableFunctionState> lstate;
    if (read_vertices.init_local) {
        REQUIRE_NOTHROW(lstate = read_vertices.init_local(exec_context, func_init_input, gstate.get()));
    }

    TableFunctionInput func_input(bind_data.get(), lstate.get(), gstate.get());

    DataChunk res;
    res.Initialize(*TestFixture::conn.context, return_types);
    DataChunk tmp;
    tmp.Initialize(*TestFixture::conn.context, return_types);

    REQUIRE_NOTHROW(read_vertices.function(*TestFixture::conn.context, func_input, tmp));
    while (tmp.size() > 0) {
        INFO("Size of the result part: " << tmp.size());
        REQUIRE_NOTHROW(res.Append(tmp, VectorAppendMode::ALLOW_RESIZE));
        tmp.Reset();
        REQUIRE_NOTHROW(read_vertices.function(*TestFixture::conn.context, func_input, tmp));
    }

    INFO("Checking results");
    REQUIRE(res.size() == 6);
    REQUIRE(res.ColumnCount() == 2);
    std::vector<std::pair<int64_t, int32_t>> actual;
    for (idx_t row = 0; row < res.size(); ++row) {
        const auto vid = res.GetValue(0, row);
        const auto property = res.GetValue(1, row);
        REQUIRE_FALSE(vid.IsNull());
        REQUIRE_FALSE(property.IsNull());
        actual.emplace_back(vid.GetValue<int64_t>(), property.GetValue<int32_t>());
    }
    std::sort(actual.begin(), actual.end());
    const std::vector<std::pair<int64_t, int32_t>> expected{{0, 0}, {1, 10}, {2, 20}, {3, 30}, {4, 40}, {5, 50}};
    REQUIRE(actual == expected);
    lstate.reset();
    gstate.reset();
    TestFixture::conn.Commit();
}

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadVertices GetStatistics test", "[read_vertices]",
                          FILE_TYPES_FOR_TEST) {
    const auto graph_path = this->CreateTrialGraph();
    vector<Value> inputs({Value(graph_path)});
    named_parameter_map_t named_parameters({{"type", Value("Person")}});
    vector<LogicalType> input_table_types({});
    MockTableFunctionBindInput input(inputs, named_parameters, input_table_types);

    vector<LogicalType> return_types;
    vector<Identifier> names;

    TableFunction read_vertices = ReadVertices::GetFunction();

    unique_ptr<FunctionData> bind_data;
    REQUIRE_NOTHROW(bind_data = read_vertices.bind(*TestFixture::conn.context, input.bind_input, return_types, names));
    REQUIRE(bind_data != nullptr);

    auto& read_bind_data = bind_data->Cast<ReadBindData>();

    for (column_t col_idx = 0; col_idx < return_types.size(); col_idx++) {
        unique_ptr<BaseStatistics> stats;
        REQUIRE_NOTHROW(stats = read_vertices.statistics(*TestFixture::conn.context, bind_data.get(), col_idx));
        REQUIRE(stats != nullptr);

        REQUIRE(stats->GetType() == return_types[col_idx]);

        const auto& column_name = read_bind_data.GetFlattenPropNames()[col_idx];
        if (column_name == GID_COLUMN_INTERNAL) {
            REQUIRE_FALSE(stats->CanHaveNull());
            REQUIRE(NumericStats::HasMinMax(*stats));
            REQUIRE(NumericStats::Min(*stats).GetValue<int64_t>() == 0);
            REQUIRE(NumericStats::Max(*stats).GetValue<int64_t>() == 5);
            REQUIRE(stats->GetDistinctCount() == 6);
        } else if (column_name == "hash_phone_no") {
            REQUIRE_FALSE(stats->CanHaveNull());
            REQUIRE(stats->GetDistinctCount() == 6);
            REQUIRE_FALSE(NumericStats::HasMinMax(*stats));
        }
    }
}

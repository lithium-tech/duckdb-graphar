#define CATCH_CONFIG_MAIN

#include "functions/table/read_vertices.hpp"

#include "table_functions_fixture.hpp"
#include "utils/func.hpp"

#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>

#include <duckdb/execution/execution_context.hpp>
#include <duckdb/parallel/thread_context.hpp>

using namespace duckdb;
using namespace graphar;

#define TestFixture TableFunctionsFixture<TestType>

TEST_CASE("ReadVertices GetFunction basic test", "[read_vertices]") {
    TableFunction read_vertices;
    REQUIRE_NOTHROW(read_vertices = ReadVertices::GetFunction());
    
    REQUIRE(read_vertices.GetName() == "read_vertices");
    REQUIRE(read_vertices.GetSignature().GetPositionalParameterCount() == 1);
    CHECK(read_vertices.filter_pushdown == true);
    CHECK(read_vertices.projection_pushdown == true);

    REQUIRE(read_vertices.GetSignature().GetParameterIndexByName("type").IsValid());
}

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadVertices Bind and Execute functions vertex without properties", "[read_vertices]", FILE_TYPES_FOR_TEST) {
    INFO("Start mocking");
    vector<Value> inputs({Value(TestFixture::path_trial_graph)});
    named_parameter_map_t named_parameters({{"type", Value("Person")}});
    vector<LogicalType> input_table_types({});
    MockTableFunctionBindInput input(inputs, named_parameters, input_table_types);

    vector<LogicalType> return_types;
    vector<Identifier> names;
    INFO("Finish mocking");
    
    TableFunction read_vertices = ReadVertices::GetFunction();

    INFO("Bind test");
    unique_ptr<FunctionData> bind_data;
    REQUIRE_NOTHROW(bind_data = read_vertices.bind(*TestFixture::conn.context, input.bind_input, return_types, names));

    REQUIRE(bind_data != nullptr);
    REQUIRE(return_types == vector<LogicalType>({LogicalType::BIGINT, LogicalType::INTEGER}));
    REQUIRE(names.size() == 2);
    REQUIRE(names[0].GetIdentifierName() == GID_COLUMN_INTERNAL);
    REQUIRE(names[1].GetIdentifierName() == "hash_phone_no");
    INFO("Finish bind test");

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

    INFO("Execute test");
    REQUIRE_NOTHROW(read_vertices.function(*TestFixture::conn.context, func_input, tmp));
    while (tmp.size() > 0){
        INFO("Size of the result part: " << tmp.size());
        REQUIRE_NOTHROW(res.Append(tmp, VectorAppendMode::ALLOW_RESIZE));
        tmp.Reset();
        REQUIRE_NOTHROW(read_vertices.function(*TestFixture::conn.context, func_input, tmp));
    }

    INFO("Checking results");
    REQUIRE(res.size() == 5);
    REQUIRE(res.ColumnCount() == 2);
    lstate.reset();
    gstate.reset();
    TestFixture::conn.Commit();
    INFO("Finish execute test");
}

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadVertices Bind function invalid_vertex", "[read_vertices]", FILE_TYPES_FOR_TEST) {
    INFO("Start mocking");
    vector<Value> inputs({Value(TestFixture::path_trial_graph)});
    named_parameter_map_t named_parameters({{"type", Value("InvalidVertex")}});
    vector<LogicalType> input_table_types({});
    MockTableFunctionBindInput input(inputs, named_parameters, input_table_types);

    vector<LogicalType> return_types;
    vector<Identifier> names;
    INFO("Finish mocking");

    TableFunction read_vertices = ReadVertices::GetFunction();

    REQUIRE_THROWS_AS(read_vertices.bind(*TestFixture::conn.context, input.bind_input, return_types, names), BinderException);
}

TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture, "ReadVertices GetStatistics test", "[read_vertices]", FILE_TYPES_FOR_TEST) {
    INFO("Start mocking");
    vector<Value> inputs({Value(TestFixture::path_trial_graph)});
    named_parameter_map_t named_parameters({{"type", Value("Person")}});
    vector<LogicalType> input_table_types({});
    MockTableFunctionBindInput input(inputs, named_parameters, input_table_types);

    vector<LogicalType> return_types;
    vector<Identifier> names;
    INFO("Finish mocking");
    
    TableFunction read_vertices = ReadVertices::GetFunction();

    INFO("Bind test");
    unique_ptr<FunctionData> bind_data;
    REQUIRE_NOTHROW(bind_data = read_vertices.bind(*TestFixture::conn.context, input.bind_input, return_types, names));
    REQUIRE(bind_data != nullptr);
    INFO("Finish bind test");

    INFO("GetStatistics test");
    auto& read_bind_data = bind_data->Cast<ReadBindData>();
    
    for (column_t col_idx = 0; col_idx < return_types.size(); col_idx++) {
        unique_ptr<BaseStatistics> stats;
        REQUIRE_NOTHROW(stats = read_vertices.statistics(*TestFixture::conn.context, bind_data.get(), col_idx));
        REQUIRE(stats != nullptr);
        
        REQUIRE(stats->GetType() == return_types[col_idx]);
        
        if (return_types[col_idx].id() == LogicalTypeId::BIGINT || 
            return_types[col_idx].id() == LogicalTypeId::INTEGER) {
            REQUIRE(stats->GetType().id() == return_types[col_idx].id());
        }
        
        auto column_name = read_bind_data.GetFlattenPropNames()[col_idx];
        auto& stats_map = read_bind_data.GetStatsMap();
        REQUIRE(stats_map.find(column_name) != stats_map.end());
        
        auto& col_stats = stats_map.at(column_name);
        if (column_name == GID_COLUMN_INTERNAL) {
            REQUIRE(!col_stats.is_nullable);
        }
    }
    INFO("Finish GetStatistics test");
}

/* // Uncomment after fixing SIGSEGV
TEMPLATE_TEST_CASE_METHOD(TableFunctionsFixture,"ReadVertices Bind and Execute functions vertex with properties", "[read_vertices]", FILE_TYPES_FOR_TEST) {
    INFO("Start mocking");
    vector<Value> inputs({Value(TestFixture::path_feature_graph)});
    
    INFO("Path: " + TestFixture::path_feature_graph);

    named_parameter_map_t named_parameters({{"type", Value("Person")}});
    vector<LogicalType> input_table_types({});
    MockTableFunctionBindInput input(inputs, named_parameters, input_table_types);

    vector<LogicalType> return_types;
    vector<std::string> names;
    INFO("Finish mocking");
    
    TableFunction read_vertices = ReadVertices::GetFunction();

    INFO("Bind test");
    unique_ptr<FunctionData> bind_data;
    REQUIRE_NOTHROW(bind_data = read_vertices.bind(*TestFixture::conn.context, input.bind_input, return_types, names));

    REQUIRE(bind_data != nullptr);
    REQUIRE(return_types == vector<LogicalType>({LogicalType::BIGINT, LogicalType::INTEGER, LogicalType::VARCHAR, LogicalType::VARCHAR}));
    REQUIRE(names == vector<std::string>({GID_COLUMN_INTERNAL, "hash_phone_no", "first_name", "last_name"}));
    INFO("Finish bind test");

    TableFunctionInitInput func_init_input(bind_data.get(), vector<column_t>(), {}, nullptr);

    unique_ptr<GlobalTableFunctionState> gstate;
    REQUIRE_NOTHROW(gstate = read_vertices.init_global(*TestFixture::conn.context, func_init_input));

    TableFunctionInput func_input(bind_data.get(), nullptr, gstate.get());

    DataChunk res;
    res.Initialize(*TestFixture::conn.context, return_types);    
    DataChunk tmp;
    tmp.Initialize(*TestFixture::conn.context, return_types);

    INFO("Execute test");
    REQUIRE_NOTHROW(read_vertices.function(*TestFixture::conn.context, func_input, res));
    while (tmp.size() > 0){
        INFO("Size of the result part: " << tmp.size());
        REQUIRE_NOTHROW(res.Append(tmp, true));

        REQUIRE_NOTHROW(read_vertices.function(*TestFixture::conn.context, func_input, tmp));
    }

    INFO("Checking results");
    REQUIRE(res.size() == 5);
    REQUIRE(res.ColumnCount() == 4);
    INFO("Finish execute test");
}
*/
#pragma once

#include "basic_graphar_fixture.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"

#include <duckdb/common/named_parameter_map.hpp>
#include <duckdb/function/table_function.hpp>

struct MockTableFunctionBindInput {
    duckdb::TableFunction table_function;
    duckdb::BoundTableFunction bound_table_function;
    duckdb::TableFunctionRef ref;
    duckdb::vector<duckdb::Identifier> input_table_names;
    duckdb::named_argument_map_t named_arguments;
    duckdb::TableFunctionBindInput bind_input;

    MockTableFunctionBindInput(duckdb::vector<duckdb::Value> &inputs,
                               duckdb::named_parameter_map_t &named_parameters,
                               duckdb::vector<duckdb::LogicalType> &input_table_types)
        : bound_table_function(table_function),
          bind_input(inputs, named_arguments, input_table_types, input_table_names,
                     nullptr, nullptr, bound_table_function, ref) {
        // TableFunctionBindInput expects the named arguments in an
        // InsertionOrderPreservingMap (named_argument_map_t); convert from
        // the unordered named_parameter_map_t the tests construct.
        for (auto &kv : named_parameters) {
            named_arguments.insert(kv.first, kv.second);
        }
    }

    MockTableFunctionBindInput(const MockTableFunctionBindInput &) = delete;
    MockTableFunctionBindInput &operator=(const MockTableFunctionBindInput &) = delete;
};

template <typename FileTypeTag>
class TableFunctionsFixture: public BasicGrapharFixture<FileTypeTag> {
protected:
    // Build only the graph used by the current test.
    std::string CreateTrialGraph() {
        constexpr const char* VERTEX_LABEL = "Person";
        constexpr const char* EDGE_LABEL = "knows";
        constexpr const char* TRIAL_GRAPH_NAME = "trial";
        const auto folder = BasicGrapharFixture<FileTypeTag>::CreateTestGraph(
            TRIAL_GRAPH_NAME,
            {
                VerticesSchema(
                    VERTEX_LABEL, 1024,
                    { PropertySchema("hash_phone_no", "int32", false, true) },
                    {
                        {0, {{"hash_phone_no", int32_t{0}}}},
                        {1, {{"hash_phone_no", int32_t{10}}}},
                        {2, {{"hash_phone_no", int32_t{20}}}},
                        {3, {{"hash_phone_no", int32_t{30}}}},
                        {4, {{"hash_phone_no", int32_t{40}}}},
                        {5, {{"hash_phone_no", int32_t{50}}}}
                    }
                )
            },
            {
                EdgesSchema(
                    VERTEX_LABEL, EDGE_LABEL, VERTEX_LABEL, 0, true,
                    {},
                    {
                        {1, 2},
                        {1, 3},
                        {2, 3},
                        {2, 4},
                        {3, 4},
                        {3, 5},
                        {4, 5}
                    },
                    6
                )
            }
        );

        return folder + "/" + TRIAL_GRAPH_NAME + GraphFileExtension;
    }

    std::string CreateMultiComponentGraph() {
        constexpr const char* VERTEX_LABEL = "Person";
        constexpr const char* EDGE_LABEL = "knows";
        // Multi-component graph: 3 disconnected components
        // Component 1: vertices 0-4 (chain: 0->1->2->3->4)
        // Component 2: vertices 5,7,9 (chain: 5->7->9)
        // Component 3: vertices 6,8 (chain: 8->6)
        constexpr const char* MULTI_COMPONENT_GRAPH_NAME = "multi_component";
        const auto folder = BasicGrapharFixture<FileTypeTag>::CreateTestGraph(
            MULTI_COMPONENT_GRAPH_NAME,
            {
                VerticesSchema(
                    VERTEX_LABEL, 1024,
                    { PropertySchema("hash_phone_no", "int32", false, true) },
                    {
                        {0, {{"hash_phone_no", int32_t{0}}}},
                        {1, {{"hash_phone_no", int32_t{10}}}},
                        {2, {{"hash_phone_no", int32_t{20}}}},
                        {3, {{"hash_phone_no", int32_t{30}}}},
                        {4, {{"hash_phone_no", int32_t{40}}}},
                        {5, {{"hash_phone_no", int32_t{50}}}},
                        {6, {{"hash_phone_no", int32_t{60}}}},
                        {7, {{"hash_phone_no", int32_t{70}}}},
                        {8, {{"hash_phone_no", int32_t{80}}}},
                        {9, {{"hash_phone_no", int32_t{90}}}}
                    }
                )
            },
            {
                EdgesSchema(
                    VERTEX_LABEL, EDGE_LABEL, VERTEX_LABEL, 0, true,
                    {},
                    {
                        // Component 1: 0->1->2->3->4
                        {0, 1},
                        {1, 2},
                        {2, 3},
                        {3, 4},
                        // Component 2: 5->7->9
                        {5, 7},
                        {7, 9},
                        // Component 3: 8->6
                        {8, 6}
                    },
                    10  // num_vertices
                )
            }
        );
        return folder + "/" + MULTI_COMPONENT_GRAPH_NAME + GraphFileExtension;
    }
};

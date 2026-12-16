#include "basic_graphar_fixture.hpp"

#include <duckdb/main/extension_helper.hpp>

#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>

using namespace duckdb;
using namespace graphar;

TEMPLATE_TEST_CASE_METHOD(BasicGrapharFixture, "ReadEdges returns typed edge properties", "[read_edges]",
                          FILE_TYPES_FOR_TEST) {
    const std::vector<VertexData> vertices = {
        {0, {{"id", int64_t{0}}}}, {1, {{"id", int64_t{1}}}}, {2, {{"id", int64_t{2}}}}};
    const std::vector<EdgeData> edges = {
        {0, 1, {{"friend_score", int32_t{1}}, {"created_at", std::string{"alpha"}}, {"tmp_", 0.25f}}},
        {0, 2, {{"friend_score", int32_t{2}}, {"created_at", std::string{"beta"}}, {"tmp_", 1.5f}}},
        {1, 2, {{"friend_score", int32_t{3}}, {"created_at", std::string{"gamma"}}, {"tmp_", -2.0f}}}};
    const auto folder = this->CreateTestGraph("typed_edges", {{"Person", 4, {{"id", "int64", false, true}}, vertices}},
                                              {{"Person",
                                                "knows",
                                                "Person",
                                                4,
                                                true,
                                                {{"friend_score", "int32", false, false},
                                                 {"created_at", "string", false, false},
                                                 {"tmp_", "float", false, false}},
                                                edges,
                                                3}});
    (void)ExtensionHelper::LoadExtension(this->db, "duckdb_graphar");
    unique_ptr<QueryResult> result =
        this->conn.Query("SELECT * FROM read_edges('" + folder +
                         "/typed_edges.graph.yaml', src='Person', type='knows', dst='Person') "
                         "ORDER BY _graphArSrcIndex, _graphArDstIndex");
    if (result->HasError()) {
        INFO(result->GetError());
        REQUIRE_FALSE(result->HasError());
    }

    REQUIRE(result->GetTypes() == vector<LogicalType>({LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::INTEGER,
                                                       LogicalType::VARCHAR, LogicalType::FLOAT}));
    const vector<std::string> names = {"_graphArSrcIndex", "_graphArDstIndex", "friend_score", "created_at", "tmp_"};
    REQUIRE(result->GetNames().size() == names.size());
    for (idx_t col = 0; col < names.size(); ++col) {
        REQUIRE(result->GetNames()[col].GetIdentifierName() == names[col]);
    }

    const vector<vector<Value>> expected = {
        {Value::BIGINT(0), Value::BIGINT(1), Value::INTEGER(1), Value("alpha"), Value::FLOAT(0.25f)},
        {Value::BIGINT(0), Value::BIGINT(2), Value::INTEGER(2), Value("beta"), Value::FLOAT(1.5f)},
        {Value::BIGINT(1), Value::BIGINT(2), Value::INTEGER(3), Value("gamma"), Value::FLOAT(-2.0f)}};
    auto& rows = result->Collection();
    REQUIRE(rows.Count() == expected.size());
    for (idx_t row = 0; row < expected.size(); ++row) {
        for (idx_t col = 0; col < names.size(); ++col) {
            REQUIRE(rows.GetValue(col, row) == expected[row][col]);
        }
    }
}

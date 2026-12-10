#include "utils/func.hpp"
#include "functions/table/read_base.hpp"
#include "readers/offset_reader.hpp"

#include <duckdb/common/exception.hpp>
#include <catch2/catch_test_macros.hpp>

using namespace duckdb;

TEST_CASE ("GraphArFunctions::graphArT2duckT supports list types", "[graphar_func]") {
    REQUIRE(GraphArFunctions::graphArT2duckT("list<int16>") == LogicalType::LIST(LogicalType(LogicalTypeId::SMALLINT)));
    REQUIRE(GraphArFunctions::graphArT2duckT("list<int32>") == LogicalType::LIST(LogicalType(LogicalTypeId::INTEGER)));
    REQUIRE(GraphArFunctions::graphArT2duckT("list<int64>") == LogicalType::LIST(LogicalType(LogicalTypeId::BIGINT)));
    REQUIRE(GraphArFunctions::graphArT2duckT("list<float>") == LogicalType::LIST(LogicalType(LogicalTypeId::FLOAT)));
    REQUIRE(GraphArFunctions::graphArT2duckT("list<double>") == LogicalType::LIST(LogicalType(LogicalTypeId::DOUBLE)));
    REQUIRE(GraphArFunctions::graphArT2duckT("list<string>") == LogicalType::LIST(LogicalType(LogicalTypeId::VARCHAR)));
}

TEST_CASE ("GraphArFunctions::graphArT2duckT rejects malformed list type", "[graphar_func]") {
    REQUIRE_THROWS_AS(GraphArFunctions::graphArT2duckT("list<"), NotImplementedException);
    REQUIRE_THROWS_AS(GraphArFunctions::graphArT2duckT("list<list<"), NotImplementedException);
}


TEST_CASE("GraphAr numeric bounds preserve nullability", "[graphar_func]") {
    ColumnStats column;
    column.has_min_max = true;
    column.min_val = Value::BIGINT(1);
    column.max_val = Value::BIGINT(9);
    auto stats = column.ToStatistics(LogicalType::BIGINT);
    REQUIRE(stats->CanHaveNull());
    REQUIRE(stats->CanHaveNoNull());
    column.is_nullable = false;
    stats = column.ToStatistics(LogicalType::BIGINT);
    REQUIRE_FALSE(stats->CanHaveNull());
    REQUIRE(stats->CanHaveNoNull());
}

TEST_CASE("CSR offsets span physical Arrow arrays", "[graphar_func]") {
    auto make_array = [](const std::vector<int64_t>& values) {
        arrow::Int64Builder builder;
        REQUIRE(builder.AppendValues(values).ok());
        std::shared_ptr<arrow::Array> array;
        REQUIRE(builder.Finish(&array).ok());
        return array;
    };
    auto offsets = std::make_shared<arrow::ChunkedArray>(arrow::ArrayVector{
        make_array({-1, 0, 2})->Slice(1), make_array({}), make_array({2}), make_array({5, 5, 9})});
    CsrOffsetChunk chunk(offsets);
    const std::vector<int64_t> expected{2, 0, 3, 0, 4};
    for (size_t start = 0; start < expected.size(); ++start) {
        for (size_t count = 1; count <= expected.size() - start; ++count) {
            std::vector<int64_t> degrees(count);
            chunk.ReadDegrees(start, count, degrees.data());
            REQUIRE(std::equal(degrees.begin(), degrees.end(), expected.begin() + start));
        }
        auto range = chunk.GetOffset(start);
        REQUIRE(range.second - range.first == expected[start]);
    }
    REQUIRE_THROWS_AS(chunk.GetOffset(expected.size()), IOException);
}

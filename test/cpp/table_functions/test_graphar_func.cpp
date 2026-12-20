#include "functions/table/read_base.hpp"
#include "readers/offset_reader.hpp"
#include "utils/func.hpp"

#include <duckdb/common/exception.hpp>

#include <catch2/catch_test_macros.hpp>
#include <limits>

using namespace duckdb;

TEST_CASE ("GraphArFunctions::graphArT2duckT supports list types", "[graphar_func]") {
    REQUIRE(GraphArFunctions::graphArT2duckT("list<int16>") == LogicalType::LIST(LogicalType(LogicalTypeId::SMALLINT)));
    REQUIRE(GraphArFunctions::graphArT2duckT("list<int32>") == LogicalType::LIST(LogicalType(LogicalTypeId::INTEGER)));
    REQUIRE(GraphArFunctions::graphArT2duckT("list<int64>") == LogicalType::LIST(LogicalType(LogicalTypeId::BIGINT)));
    REQUIRE(GraphArFunctions::graphArT2duckT("list<float>") == LogicalType::LIST(LogicalType(LogicalTypeId::FLOAT)));
    REQUIRE(GraphArFunctions::graphArT2duckT("list<double>") == LogicalType::LIST(LogicalType(LogicalTypeId::DOUBLE)));
    REQUIRE(GraphArFunctions::graphArT2duckT("list<string>") == LogicalType::LIST(LogicalType(LogicalTypeId::VARCHAR)));
}

TEST_CASE ("GraphAr numeric bounds preserve nullability", "[graphar_func]") {
    ColumnStats column;
    column.min_max = std::pair<int64_t, int64_t>{1, 9};
    auto stats = column.ToStatistics(LogicalType::BIGINT);
    REQUIRE(stats->CanHaveNull());
    REQUIRE(stats->CanHaveNoNull());
    column.is_nullable = false;
    stats = column.ToStatistics(LogicalType::BIGINT);
    REQUIRE_FALSE(stats->CanHaveNull());
    REQUIRE(stats->CanHaveNoNull());
}

TEST_CASE ("CSR offsets span physical Arrow arrays", "[graphar_func]") {
    auto make_array = [](const std::vector<int64_t>& values) {
        arrow::Int64Builder builder;
        REQUIRE(builder.AppendValues(values).ok());
        std::shared_ptr<arrow::Array> array;
        REQUIRE(builder.Finish(&array).ok());
        return array;
    };
    auto offsets = std::make_shared<arrow::ChunkedArray>(
        arrow::ArrayVector{make_array({-1, 0, 2})->Slice(1), make_array({}), make_array({2}), make_array({5, 5, 9})});
    CsrOffsetChunk chunk(offsets);
    const std::vector<int64_t> expected{2, 0, 3, 0, 4};
    for (size_t start = 0; start < expected.size(); ++start) {
        for (size_t count = 1; count <= expected.size() - start; ++count) {
            std::vector<int64_t> degrees(count);
            chunk.ReadDegrees(start, count, degrees.data());
            REQUIRE(std::equal(degrees.begin(), degrees.end(), expected.begin() + start));
            const auto range = chunk.GetRange(start, count);
            int64_t total = 0;
            for (size_t i = start; i < start + count; ++i) total += expected[i];
            REQUIRE(range.second - range.first == total);
        }
    }
    const auto max = std::numeric_limits<int64_t>::max();
    std::vector<int64_t> large(4097);
    for (size_t i = 0; i < large.size(); ++i) large[i] = static_cast<int64_t>(i / 3);
    large.back() = max;
    CsrOffsetChunk contiguous(std::make_shared<arrow::ChunkedArray>(arrow::ArrayVector{make_array(large)}));
    std::vector<int64_t> result(large.size() - 1);
    contiguous.ReadDegrees(0, result.size(), result.data());
    for (size_t i = 0; i < result.size(); ++i) REQUIRE(result[i] == large[i + 1] - large[i]);
}

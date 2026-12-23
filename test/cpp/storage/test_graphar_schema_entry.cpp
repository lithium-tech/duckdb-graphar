#include <barrier>
#include <catch2/catch_test_macros.hpp>
#include <duckdb.hpp>
#include <future>

using namespace duckdb;

TEST_CASE ("GraphAr catalog supports read transaction rollback", "[graphar_schema]") {
    DuckDB db(nullptr);
    Connection con(db);
    con.Query("ATTACH 'data/snap-musae-github/graphar/Git.graph.yaml' AS test_db (TYPE duckdb_graphar)")
        ->ThrowIfError();
    con.BeginTransaction();
    auto result = con.Query("SELECT count(*) FROM test_db.main.Person");
    result->ThrowIfError();
    REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 37700);
    con.Rollback();
    result = con.Query("SELECT count(*) FROM test_db.main.Person");
    result->ThrowIfError();
    REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 37700);
}

TEST_CASE ("GraphAr catalog supports concurrent first table lookups", "[graphar_schema]") {
    DuckDB db(nullptr);
    Connection attach(db);
    attach.Query("ATTACH 'data/snap-musae-github/graphar/Git.graph.yaml' AS test_db (TYPE duckdb_graphar)")
        ->ThrowIfError();
    Connection first(db), second(db);
    std::barrier gate(2);
    auto read = [&](Connection& con) {
        gate.arrive_and_wait();
        auto result = con.Query("SELECT count(*) FROM test_db.main.Person");
        result->ThrowIfError();
        return result->Collection().GetValue(0, 0).GetValue<int64_t>();
    };
    auto first_result = std::async(std::launch::async, [&] { return read(first); });
    const auto second_result = read(second);
    REQUIRE(first_result.get() == 37700);
    REQUIRE(second_result == 37700);
}

TEST_CASE ("GraphAr catalog publishes autocommit views", "[graphar_schema]") {
    DuckDB db(nullptr);
    Connection creator(db), observer(db);
    creator.Query("ATTACH 'data/snap-musae-github/graphar/Git.graph.yaml' AS test_db (TYPE duckdb_graphar)")
        ->ThrowIfError();
    creator.Query("CREATE VIEW test_db.main.tx_view AS SELECT 2 AS n")->ThrowIfError();
    observer.Query("CREATE VIEW IF NOT EXISTS test_db.main.TX_VIEW AS SELECT 99 AS n")->ThrowIfError();
    auto result = observer.Query("SELECT n FROM test_db.main.tx_view");
    result->ThrowIfError();
    REQUIRE(result->Collection().GetValue(0, 0).GetValue<int32_t>() == 2);
}

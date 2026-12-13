#include "basic_graphar_fixture.hpp"
#include "storage/graphar_catalog.hpp"
#include "storage/graphar_schema_entry.hpp"

#include <duckdb/common/exception.hpp>
#include <duckdb/common/exception/catalog_exception.hpp>
#include <duckdb/main/attached_database.hpp>
#include <duckdb/main/database_manager.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/parser/parsed_data/create_index_info.hpp>
#include <duckdb/parser/parsed_data/create_schema_info.hpp>
#include <duckdb/parser/parsed_data/create_view_info.hpp>
#include <duckdb/parser/parsed_data/drop_info.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/planner/parsed_data/bound_create_table_info.hpp>

#include <barrier>
#include <catch2/catch_test_macros.hpp>
#include <duckdb.hpp>
#include <future>

using namespace duckdb;

namespace {

// Attaches a GraphAr graph and returns a reference to its main schema. The
// storage extension is linked into the test binary, so we load it explicitly
// (via ExtensionHelper) and then ATTACH a GraphAr database through SQL.
GraphArSchemaEntry& AttachAndGetMainSchema(DuckDB& duck_db, Connection& con, const std::string& graph_path) {
    // Register the storage extension (idempotent). The extension is linked into
    // the test binary via the generated extension loader.
    auto load_result = ExtensionHelper::LoadExtension(duck_db, "duckdb_graphar");
    (void)load_result;

    auto attach_result = con.Query("ATTACH '" + graph_path + "' as test_db (type duckdb_graphar);");
    REQUIRE(!attach_result->HasError());

    // The ATTACH statement runs and auto-commits in its own transaction, leaving
    // the connection in autocommit mode with no active transaction. Catalog
    // lookups (DatabaseManager::GetDatabase / Catalog::GetCatalogTransaction)
    // require an active transaction, so we start one explicitly.
    con.BeginTransaction();

    auto db = DatabaseManager::Get(*con.context->db).GetDatabase(*con.context, "test_db");
    REQUIRE(db);
    auto& graphar_catalog = db->GetCatalog().Cast<GraphArCatalog>();
    return graphar_catalog.GetMainSchema();
}

}  // namespace

// GraphArSchemaEntry is a read-only schema: every mutation entry point must
// throw NotImplementedException. These are verified against a real attached
// GraphAr catalog.

TEST_CASE ("Test GraphArSchemaEntry mutation methods throw", "[graphar_schema]") {
    DuckDB db(nullptr);
    Connection con(db);

    auto& schema = AttachAndGetMainSchema(db, con, "data/snap-musae-github/graphar/Git.graph.yaml");
    auto& catalog = schema.ParentCatalog();
    auto transaction = catalog.GetCatalogTransaction(*con.context);

    // CreateTable throws
    auto base_info = make_uniq<CreateTableInfo>();
    base_info->SetName("test_table");
    BoundCreateTableInfo bound_info(schema, std::move(base_info));
    REQUIRE_THROWS_AS(schema.CreateTable(transaction, bound_info), NotImplementedException);

    // CreateIndex throws
    CreateIndexInfo index_info;
    index_info.constraint_type = IndexConstraintType::NONE;
    index_info.table = "test_table";
    index_info.SetIndexName("test_index");
    auto& tables = schema.tables;
    auto person_table =
        tables.GetEntry(*con.context, EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName("Person")));
    REQUIRE(person_table);
    auto& person_table_entry = person_table->Cast<TableCatalogEntry>();
    REQUIRE_THROWS_AS(schema.CreateIndex(transaction, index_info, person_table_entry), NotImplementedException);

    // DropEntry throws
    DropInfo drop_info;
    drop_info.type = CatalogType::SCHEMA_ENTRY;
    drop_info.SetName("test_schema");
    REQUIRE_THROWS_AS(schema.DropEntry(*con.context, drop_info), NotImplementedException);

    con.Commit();
}

// The schema exposes the graph's tables (e.g. the Person vertex table).
TEST_CASE ("Test GraphArSchemaEntry exposes graph tables", "[graphar_schema]") {
    DuckDB db(nullptr);
    Connection con(db);

    auto& schema = AttachAndGetMainSchema(db, con, "data/snap-musae-github/graphar/Git.graph.yaml");

    bool found = false;
    schema.Scan(*con.context, CatalogType::TABLE_ENTRY, [&](CatalogEntry& entry) {
        if (entry.name == "Person") {
            found = true;
            REQUIRE(&entry.Cast<TableCatalogEntry>().ParentSchema() == &schema);
        }
    });
    REQUIRE(found);

    con.Commit();
}

TEST_CASE ("GraphAr catalog supports read transaction rollback and rejects unknown schemas", "[graphar_schema]") {
    DuckDB db(nullptr);
    Connection con(db);
    auto& schema = AttachAndGetMainSchema(db, con, "data/snap-musae-github/graphar/Git.graph.yaml");
    auto& catalog = schema.ParentCatalog();
    auto transaction = catalog.GetCatalogTransaction(*con.context);
    EntryLookupInfo lookup(CatalogType::SCHEMA_ENTRY, QualifiedName("missing"));
    REQUIRE_FALSE(catalog.LookupSchema(transaction, lookup, OnEntryNotFound::RETURN_NULL));
    REQUIRE_THROWS_AS(catalog.LookupSchema(transaction, lookup, OnEntryNotFound::THROW_EXCEPTION), CatalogException);

    con.Query("SELECT count(*) FROM test_db.main.Person")->ThrowIfError();
    REQUIRE_NOTHROW(con.Rollback());
    auto missing = con.Query("SELECT count(*) FROM test_db.missing.Person");
    REQUIRE(missing->HasError());
    con.Query("SELECT count(*) FROM test_db.main.Person")->ThrowIfError();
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

TEST_CASE ("GraphAr catalog refuses to shadow existing entries with views", "[graphar_schema]") {
    DuckDB db(nullptr);
    Connection con(db);
    auto& schema = AttachAndGetMainSchema(db, con, "data/snap-musae-github/graphar/Git.graph.yaml");
    auto transaction = schema.ParentCatalog().GetCatalogTransaction(*con.context);
    CreateViewInfo info;
    info.SetQualifiedName(QualifiedName("person"));
    info.on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
    REQUIRE_THROWS_AS(schema.CreateView(transaction, info), CatalogException);
    info.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
    REQUIRE_FALSE(schema.CreateView(transaction, info));
    info.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
    REQUIRE_THROWS_AS(schema.CreateView(transaction, info), CatalogException);
    con.Commit();
    auto result = con.Query("SELECT count(*) FROM test_db.main.Person");
    result->ThrowIfError();
    REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 37700);
}

TEST_CASE ("GraphAr view creation publishes only on commit", "[graphar_schema]") {
    DuckDB db(nullptr);
    Connection creator(db);
    auto& schema = AttachAndGetMainSchema(db, creator, "data/snap-musae-github/graphar/Git.graph.yaml");
    creator.Commit();
    Connection observer(db);

    creator.BeginTransaction();
    auto rejected = creator.Query("CREATE VIEW test_db.main.tx_view AS SELECT 1 AS n");
    REQUIRE(rejected->HasError());
    REQUIRE(rejected->GetError().find("requires autocommit") != std::string::npos);
    REQUIRE_NOTHROW(creator.Rollback());
    REQUIRE(observer.Query("SELECT * FROM test_db.main.tx_view")->HasError());

    // Run the real catalog creation inside an implicit DuckDB transaction, then fail before commit.
    // Neither name lookup nor catalog enumeration may expose the uncommitted entry.
    auto create_and_abort = [&] {
        creator.context->RunFunctionInTransaction([&] {
            Parser parser(*creator.context);
            parser.ParseQuery("SELECT 1 AS n");
            CreateViewInfo info;
            info.SetQualifiedName(QualifiedName("tx_view"));
            info.query = unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
            auto transaction = schema.ParentCatalog().GetCatalogTransaction(*creator.context);
            REQUIRE(schema.CreateView(transaction, info));
            REQUIRE(observer.Query("SELECT * FROM test_db.main.tx_view")->HasError());
            auto views = observer.Query(
                "SELECT count(*) FROM duckdb_views() "
                "WHERE database_name = 'test_db' AND view_name = 'tx_view'");
            views->ThrowIfError();
            REQUIRE(views->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
            auto conflict = observer.Query("CREATE VIEW IF NOT EXISTS test_db.main.TX_VIEW AS SELECT 99");
            REQUIRE(conflict->HasError());
            REQUIRE(conflict->GetError().find("Concurrent GraphAr view creation") != std::string::npos);
            throw InvalidInputException("abort view creation before commit");
        });
    };
    REQUIRE_THROWS_AS(create_and_abort(), InvalidInputException);
    REQUIRE(observer.Query("SELECT * FROM test_db.main.tx_view")->HasError());

    // Rollback released the name; normal SQL creation publishes the view at autocommit.
    creator.Query("CREATE VIEW test_db.main.tx_view AS SELECT 2 AS n")->ThrowIfError();
    observer.Query("CREATE VIEW IF NOT EXISTS test_db.main.TX_VIEW AS SELECT 99 AS n")->ThrowIfError();
    auto result = observer.Query("SELECT n FROM test_db.main.tx_view");
    result->ThrowIfError();
    REQUIRE(result->Collection().GetValue(0, 0).GetValue<int32_t>() == 2);
}

TEST_CASE_METHOD(BasicGrapharFixture<FileTypeParquet>, "GraphAr catalog rejects colliding generated table names",
                 "[graphar_schema]") {
    const std::vector<VertexData> vertices = {{0, {{"id", int64_t{0}}}}, {1, {{"id", int64_t{1}}}}};
    const auto folder = CreateTestGraph("catalog_collision",
                                        {{"Person", 2, {{"id", "int64", false, true}}, vertices},
                                         {"Person_knows_Person", 2, {{"id", "int64", false, true}}, vertices}},
                                        {{"Person", "knows", "Person", 2, true, {}, {{0, 1}}, 2}});
    (void)ExtensionHelper::LoadExtension(db, "duckdb_graphar");
    auto attached =
        conn.Query("ATTACH '" + folder + "/catalog_collision.graph.yaml' AS collision_graph (TYPE duckdb_graphar)");
    if (attached->HasError()) {
        REQUIRE(attached->GetError().find("Duplicate GraphAr table name") != std::string::npos);
        return;
    }
    // The catalog loads lazily; a failed load must not publish a partial set of tables.
    for (const auto* table : {"Person", "Person_knows_Person"}) {
        auto result = conn.Query(std::string("SELECT count(*) FROM collision_graph.main.") + table);
        REQUIRE(result->HasError());
        REQUIRE(result->GetError().find("Duplicate GraphAr table name: Person_knows_Person") != std::string::npos);
    }
}

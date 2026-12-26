#define DUCKDB_EXTENSION_MAIN

#include "duckdb_graphar_extension.hpp"

#include "functions/table/degree.hpp"
#include "functions/table/graphar_info.hpp"
#include "functions/table/read_edges.hpp"
#include "functions/table/read_hop.hpp"
#include "functions/table/read_hop_filtered.hpp"
#include "functions/table/read_vertices.hpp"
#include "functions/table/shortest_path.hpp"
#include "functions/table/two_hop.hpp"
#include "storage/graphar_storage.hpp"

#include <arrow/filesystem/s3fs.h>

#include <duckdb/function/scalar_function.hpp>
#include <duckdb/main/config.hpp>

#include <graphar/filesystem.h>

namespace duckdb {

inline void QuackScalarFun(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& name_vector = args.data[0];
    UnaryExecutor::Execute<string_t, string_t>(name_vector, result, args.size(), [&](string_t name) {
        return StringVector::AddString(result, "DuckDB_Graphar " + name.GetString() + " 🐥");
    });
}

static void FinalizeGrapharS3(DataChunk& args, ExpressionState& state, Vector& result) {
    bool success = true;

    if (arrow::fs::IsS3Initialized() && !arrow::fs::IsS3Finalized()) {
        success = graphar::FinalizeS3().ok();
    }

    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    result.SetValue(0, Value::BOOLEAN(success));
}

static void LoadInternal(ExtensionLoader& loader) {
    auto& config = DBConfig::GetConfig(loader.GetDatabaseInstance());

    config.AddExtensionOption("graphar_time_logging", "Enable time logging for GraphAr requests.", LogicalType::BOOLEAN,
                              Value::BOOLEAN(false));

    config.AddExtensionOption("graphar_internal_reader_type",
                              "Internal reader to use for reading graph data files: 'auto' (default, DuckDB for "
                              "Parquet, Arrow otherwise), 'duckdb' (Parquet and CSV topology in two_hop), "
                              "'arrow' (always Arrow).",
                              LogicalType::VARCHAR, Value("auto"));
    config.AddExtensionOption("graphar_pua_sink_jsonl_file_path", "Product usage analytics JSONL spool directory.",
                              LogicalType::VARCHAR, Value(""));
    config.AddExtensionOption("graphar_pua_sink_jsonl_file_rotation_size_bytes",
                              "Product usage analytics segment size in bytes.", LogicalType::UBIGINT,
                              Value::UBIGINT(16ULL * 1024ULL * 1024ULL));
    config.AddExtensionOption("graphar_pua_sink_jsonl_file_rotation_interval_seconds",
                              "Product usage analytics segment age in seconds.", LogicalType::UBIGINT,
                              Value::UBIGINT(24ULL * 60ULL * 60ULL));

    auto duckdb_graphar_scalar_function =
        ScalarFunction("duckdb_graphar", {LogicalType::VARCHAR}, LogicalType::VARCHAR, QuackScalarFun);
    loader.RegisterFunction(duckdb_graphar_scalar_function);

    auto finalize_s3_function =
        ScalarFunction("duckdb_graphar_finalize_s3", {}, LogicalType::BOOLEAN, FinalizeGrapharS3);
    finalize_s3_function.SetVolatile();
    loader.RegisterFunction(finalize_s3_function);

    ReadVertices::Register(loader);
    ReadEdges::Register(loader);
    Degree::Register(loader);
    TwoHop::Register(loader);
    ReadHop::Register(loader);
    ReadHopFiltered::Register(loader);
    GraphArInfo::Register(loader);
    ShortestPath::Register(loader);

    StorageExtension::Register(config, "duckdb_graphar", make_shared_ptr<GraphArStorageExtension>());
}

void DuckdbGrapharExtension::Load(ExtensionLoader& loader) { LoadInternal(loader); }

std::string DuckdbGrapharExtension::Name() { return "duckdb_graphar"; }

std::string DuckdbGrapharExtension::Version() const {
#ifdef EXT_VERSION_DUCKDB_GRAPHAR
    return EXT_VERSION_DUCKDB_GRAPHAR;
#else
    return "";
#endif
}

}  // namespace duckdb
extern "C" {
DUCKDB_CPP_EXTENSION_ENTRY(duckdb_graphar, loader) { duckdb::LoadInternal(loader); }
}
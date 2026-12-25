#include "storage/graphar_storage.hpp"

#include "storage/graphar_catalog.hpp"
#include "storage/graphar_transaction_manager.hpp"
#include "utils/profile_metrics.hpp"

#include <duckdb/parser/parsed_data/attach_info.hpp>

namespace duckdb {

static unique_ptr<Catalog> GraphArAttach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext& context,
                                         AttachedDatabase& db, const string& name, AttachInfo& info,
                                         AttachOptions& attach_options) {
    GraphArQueryTimer timer(context, GraphArMetrics::ATTACH_METRIC);
    std::shared_ptr<graphar::GraphInfo> graph_info;
    {
        // ATTACH has no scan: its points go to the query-level metrics directly.
        GraphArTimings timings;
        GraphArTimingTarget target(&timings, context);
        auto maybe_graph_info =
            GraphArLibraryCall(GraphArPoint::LoadGraphInfo, [&] { return graphar::GraphInfo::Load(info.path); });
        if (maybe_graph_info.has_error()) {
            throw IOException("Failed to load graph info from path: %s because of %s", info.path,
                              maybe_graph_info.error().message());
        }
        graph_info = maybe_graph_info.value();
        timings.ReportTo(context);
    }
    return make_uniq<GraphArCatalog>(db, info.path, graph_info, context, name);
}

static unique_ptr<TransactionManager> GraphArCreateTransactionManager(optional_ptr<StorageExtensionInfo> storage_info,
                                                                      AttachedDatabase& db, Catalog& catalog) {
    return make_uniq<GraphArTransactionManager>(db);
}

GraphArStorageExtension::GraphArStorageExtension() {
    attach = GraphArAttach;
    create_transaction_manager = GraphArCreateTransactionManager;
}

}  // namespace duckdb

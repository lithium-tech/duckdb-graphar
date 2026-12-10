#include "functions/table/read_hop_filtered.hpp"

#include "readers/adjacency_scan.hpp"
#include "utils/pua_init.hpp"

#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_binder/where_binder.hpp>
#include <duckdb/planner/expression_iterator.hpp>

namespace duckdb {

unique_ptr<FunctionData> ReadHopFilteredBindData::Copy() const {
    auto result = make_uniq<ReadHopFilteredBindData>();
    static_cast<HopBaseBindData&>(*result) = static_cast<const HopBaseBindData&>(*this);
    result->predicate_columns = predicate_columns;
    if (predicate) {
        result->predicate = predicate->Copy();
    }
    return std::move(result);
}

bool ReadHopFilteredBindData::Equals(const FunctionData& other_p) const {
    const auto& other = other_p.Cast<ReadHopFilteredBindData>();
    return SameTraversal(other) && predicate_columns == other.predicate_columns &&
           Expression::Equals(predicate, other.predicate);
}

static void BindHopPredicate(ClientContext& context, TableFunctionBindInput& input, ReadHopFilteredBindData& bind,
                             const vector<LogicalType>& types, const vector<Identifier>& names) {
    if (!HopBase::IsNamedParamSet(input, "edge_filter")) {
        throw BinderException("read_hop_filtered requires edge_filter; use read_hop for unfiltered traversal");
    }
    auto parsed = Parser(context).ParseSingleExpression(StringValue::Get(input.named_parameters.at("edge_filter")));
    if (parsed->HasSubquery() || parsed->HasParameter()) {
        throw BinderException("edge_filter must be a scalar edge expression without subqueries or placeholders");
    }
    auto binder = Binder::CreateBinder(context, input.binder);
    const auto table = binder->GenerateTableIndex();
    binder->bind_context.AddGenericBinding(table, Identifier("edge"), names, types);
    WhereBinder where(*binder, context);
    bind.predicate = where.Bind(parsed);
    if (bind.predicate->HasSubquery()) {
        throw BinderException("edge_filter must be a scalar edge expression");
    }
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
        bind.predicate, [&](BoundColumnRefExpression& ref, unique_ptr<Expression>& slot) {
            if (ref.Depth() != 0 || ref.Binding().table_index != table) {
                throw BinderException("Correlated GraphAr hop predicates are not supported");
            }
            const auto position = graphar_scan::AddColumn(bind.predicate_columns, ref.Binding().column_index.GetIndex());
            slot = make_uniq<BoundReferenceExpression>(ref.GetReturnType(), position);
        });
}

//-------------------------------------------------------------------
// Bind
//-------------------------------------------------------------------
unique_ptr<FunctionData> ReadHopFiltered::BindGraphPath(ClientContext& context, TableFunctionBindInput& input,
                                                        vector<LogicalType>& return_types, vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("ReadHopFiltered::BindGraphPath");

    auto bind_data = make_uniq<ReadHopFilteredBindData>();

    HopBase::SetBindDataByGraphPath(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> ReadHopFiltered::BindEdgeCatalog(ClientContext& context, TableFunctionBindInput& input,
                                                          vector<LogicalType>& return_types,
                                                          vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("ReadHopFiltered::BindEdgeCatalog");

    auto bind_data = make_uniq<ReadHopFilteredBindData>();
    HopBase::SetBindDataByEdgeTable(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> ReadHopFiltered::FinishBind(ClientContext& context, TableFunctionBindInput& input,
                                                     unique_ptr<ReadHopFilteredBindData> bind_data,
                                                     vector<LogicalType>& return_types, vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("ReadHopFiltered::FinishBind");

    HopBase::SetTwoHopBindData(input, *bind_data);

    auto graph_info = bind_data->graph_info;
    auto edge_info = bind_data->edge_info;
    unique_ptr<ReadBindData> base_bind_data = std::move(bind_data);
    ReadBase::SetBindData(graph_info, edge_info, base_bind_data, GetFunctionName(),
                          {SRC_GID_COLUMN, DST_GID_COLUMN});
    bind_data.reset(static_cast<ReadHopFilteredBindData*>(base_bind_data.release()));

    names = StringsToIdentifiers(bind_data->GetFlattenPropNames());
    const auto& fpt = bind_data->GetFlattenPropTypes();
    std::transform(fpt.begin(), fpt.end(), std::back_inserter(return_types),
                   [](const auto& return_type) { return GraphArFunctions::graphArT2duckT(return_type); });

    BindHopPredicate(context, input, *bind_data, return_types, names);
    return std::move(bind_data);
}

//-------------------------------------------------------------------
// GetFunction
//-------------------------------------------------------------------
TableFunctionSet ReadHopFiltered::GetFunctions() {
    TableFunctionSet read_hop_filtered((Identifier(GetFunctionName())));

    TableFunction read_hop_graph_path("", {}, Execute, BindGraphPath);
    SetGraphPathTableFunctionParams(read_hop_graph_path);
    read_hop_graph_path.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;
    read_hop_filtered.AddFunction(read_hop_graph_path);

    TableFunction read_hop_edge_catalog("", {}, Execute, BindEdgeCatalog);
    SetEdgeCatalogTableFunctionParams(read_hop_edge_catalog);
    read_hop_edge_catalog.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;
    read_hop_filtered.AddFunction(read_hop_edge_catalog);

    return read_hop_filtered;
}
//-------------------------------------------------------------------
// GetScanFunction
//-------------------------------------------------------------------
TableFunction ReadHopFiltered::GetScanFunction() {
    TableFunction read_hop("", {}, Execute, BindEdgeCatalog);
    SetEdgeCatalogTableFunctionParams(read_hop);
    read_hop.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;

    return read_hop;
}
unique_ptr<GlobalTableFunctionState> ReadHopFiltered::InitWrapper(ClientContext& context,
                                                                  TableFunctionInitInput& input) {
    const auto& bind = input.bind_data->Cast<ReadHopFilteredBindData>();
    EmitScanEvent(context, bind);
    vector<LogicalType> types;
    for (const auto& type : bind.GetFlattenPropTypes()) {
        types.push_back(GraphArFunctions::graphArT2duckT(type));
    }
    return make_uniq<graphar_scan::HopScanGlobal>(context, bind.edge_info, bind.GetGraphInfo()->GetPrefix(),
                                                  bind.Adjacency(), bind.vids, bind.excluded_vids,
                                                  types, bind.GetFlattenPropNames(), input.column_ids,
                                                  bind.predicate_columns, bind.predicate.get());
}

unique_ptr<LocalTableFunctionState> ReadHopFiltered::InitLocal(ExecutionContext& context, TableFunctionInitInput&,
                                                               GlobalTableFunctionState* global) {
    return make_uniq<graphar_scan::HopScanLocal>(context, global->Cast<graphar_scan::HopScanGlobal>());
}

void ReadHopFiltered::Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    input.local_state->Cast<graphar_scan::HopScanLocal>().Execute(
        context, input.global_state->Cast<graphar_scan::HopScanGlobal>(), input, output);
}

}  // namespace duckdb

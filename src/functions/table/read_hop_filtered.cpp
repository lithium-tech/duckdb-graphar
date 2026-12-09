#include "functions/table/read_hop_filtered.hpp"

#include "readers/adjacency_scan.hpp"
#include "utils/pua_init.hpp"

#include <duckdb/common/serializer/deserializer.hpp>
#include <duckdb/common/serializer/serializer.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/tableref/table_function_ref.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_binder/where_binder.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/operator/logical_get.hpp>

namespace duckdb {

unique_ptr<FunctionData> ReadHopFilteredBindData::Copy() const {
    auto result = make_uniq<ReadHopFilteredBindData>();
    static_cast<HopBaseBindData&>(*result) = static_cast<const HopBaseBindData&>(*this);
    result->bind_inputs = bind_inputs;
    result->bind_named_parameters = bind_named_parameters;
    result->predicate_columns = predicate_columns;
    if (predicate) {
        result->predicate = predicate->Copy();
    }
    return std::move(result);
}

bool ReadHopFilteredBindData::Equals(const FunctionData& other_p) const {
    const auto& other = other_p.Cast<ReadHopFilteredBindData>();
    return GetGraphInfo() == other.GetGraphInfo() && edge_info == other.edge_info && vids == other.vids &&
           direction_type == other.direction_type && predicate_columns == other.predicate_columns &&
           HasExplicitFilter() == other.HasExplicitFilter() && Expression::Equals(predicate, other.predicate);
}

// Resolve table bindings to physical schema columns before remapping references.
template <class ResolveColumn>
static void AddHopPredicate(ReadHopFilteredBindData& bind, unique_ptr<Expression> expression, TableIndex table,
                            ResolveColumn resolve) {
    if (expression->HasSubquery()) {
        throw NotImplementedException("GraphAr hop predicates must be scalar edge expressions");
    }
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
        expression, [&](BoundColumnRefExpression& ref, unique_ptr<Expression>& slot) {
            if (ref.Depth() != 0 || ref.Binding().table_index != table) {
                throw NotImplementedException("Correlated GraphAr hop predicates are not supported");
            }
            const auto position = graphar_scan::AddColumn(bind.predicate_columns, resolve(ref.Binding()));
            slot = make_uniq<BoundReferenceExpression>(ref.GetReturnType(), position);
        });
    if (bind.predicate) {
        bind.predicate = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
                                                               std::move(bind.predicate), std::move(expression));
    } else {
        bind.predicate = std::move(expression);
    }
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
    bind_data->bind_inputs = input.inputs;
    bind_data->bind_named_parameters = input.named_parameters;

    auto graph_info = bind_data->graph_info;
    auto edge_info = bind_data->edge_info;
    unique_ptr<ReadBindData> base_bind_data = std::move(bind_data);
    ReadBase::SetBindData(graph_info, edge_info, base_bind_data, GetFunctionName(), 0, 1,
                          {SRC_GID_COLUMN, DST_GID_COLUMN});
    bind_data.reset(static_cast<ReadHopFilteredBindData*>(base_bind_data.release()));

    names = StringsToIdentifiers(bind_data->GetFlattenPropNames());
    const auto& fpt = bind_data->GetFlattenPropTypes();
    std::transform(fpt.begin(), fpt.end(), std::back_inserter(return_types),
                   [](const auto& return_type) { return GraphArFunctions::graphArT2duckT(return_type); });

    HopBase::SetBindDataDstIdx(names, *bind_data);

    if (bind_data->HasExplicitFilter()) {
        auto parsed =
            Parser(context).ParseSingleExpression(StringValue::Get(bind_data->bind_named_parameters.at("edge_filter")));
        if (parsed->HasSubquery() || parsed->HasParameter()) {
            throw BinderException("edge_filter must be a scalar edge expression without subqueries or placeholders");
        }
        auto binder = Binder::CreateBinder(context, input.binder);
        const auto table = binder->GenerateTableIndex();
        binder->bind_context.AddGenericBinding(table, Identifier("edge"), names, return_types);
        WhereBinder where(*binder, context);
        AddHopPredicate(*bind_data, where.Bind(parsed), table,
                        [](const ColumnBinding& binding) { return binding.column_index.GetIndex(); });
    }
    return std::move(bind_data);
}

void ReadHopFiltered::PushdownComplexFilter(ClientContext&, LogicalGet& get, FunctionData* bind_data,
                                            vector<unique_ptr<Expression>>& filters) {
    auto& bind = bind_data->Cast<ReadHopFilteredBindData>();
    // With edge_filter, outer WHERE must not change the frontier.
    if (bind.HasExplicitFilter()) return;
    for (auto& filter : filters) {
        AddHopPredicate(bind, std::move(filter), get.table_index, [&](const ColumnBinding& binding) {
            const auto& column = get.GetColumnIndex(binding);
            if (!column.HasPrimaryIndex() || column.IsPushdownExtract() || column.HasChildren()) {
                throw NotImplementedException("Unsupported GraphAr hop predicate column");
            }
            return column.GetPrimaryIndex();
        });
    }
    filters.clear();
}

// Default rebind cannot restore predicates consumed by the optimizer.
void ReadHopFiltered::Serialize(Serializer& serializer, optional_ptr<FunctionData> bind_data,
                                const BoundTableFunction&) {
    const auto& bind = bind_data->Cast<ReadHopFilteredBindData>();
    serializer.WriteProperty(100, "bind_inputs", bind.bind_inputs);
    serializer.WriteProperty(101, "bind_named_parameters", bind.bind_named_parameters);
    serializer.WriteProperty(102, "predicate_columns", bind.predicate_columns);
    serializer.WriteProperty(103, "predicate", bind.predicate);
}

unique_ptr<FunctionData> ReadHopFiltered::Deserialize(Deserializer& deserializer, BoundTableFunction& function) {
    auto inputs = deserializer.ReadProperty<vector<Value>>(100, "bind_inputs");
    auto named = deserializer.ReadProperty<named_argument_map_t>(101, "bind_named_parameters");
    auto predicate_columns = deserializer.ReadProperty<vector<column_t>>(102, "predicate_columns");
    auto predicate = deserializer.ReadProperty<unique_ptr<Expression>>(103, "predicate");
    auto& context = deserializer.Get<ClientContext&>();
    function.GetSignature().FillNamedDefaults(context, named);
    auto rebind_named = named;
    rebind_named["edge_filter"] = Value();
    vector<LogicalType> input_types, return_types;
    vector<Identifier> input_names, names;
    TableFunctionRef ref;
    TableFunctionBindInput input(inputs, rebind_named, input_types, input_names, function.function_info.get(), nullptr,
                                 function, ref, nullptr);
    auto result = function.GetBindCallback()(context, input, return_types, names);
    auto& bind = result->Cast<ReadHopFilteredBindData>();
    bind.bind_named_parameters = std::move(named);
    bind.predicate_columns = std::move(predicate_columns);
    bind.predicate = std::move(predicate);
    return result;
}

//-------------------------------------------------------------------
// GetFunction
//-------------------------------------------------------------------
TableFunctionSet ReadHopFiltered::GetFunctions() {
    TableFunctionSet read_hop_filtered((Identifier(GetFunctionName())));

    TableFunction read_hop_graph_path("", {}, Execute, BindGraphPath);
    SetGraphPathTableFunctionParams(read_hop_graph_path);
    read_hop_filtered.AddFunction(read_hop_graph_path);

    TableFunction read_hop_edge_catalog("", {}, Execute, BindEdgeCatalog);
    SetEdgeCatalogTableFunctionParams(read_hop_edge_catalog);
    read_hop_filtered.AddFunction(read_hop_edge_catalog);

    return read_hop_filtered;
}
//-------------------------------------------------------------------
// GetScanFunction
//-------------------------------------------------------------------
TableFunction ReadHopFiltered::GetScanFunction() {
    TableFunction read_hop("", {}, Execute, BindEdgeCatalog);
    SetEdgeCatalogTableFunctionParams(read_hop);

    return read_hop;
}
unique_ptr<GlobalTableFunctionState> ReadHopFiltered::InitWrapper(ClientContext& context,
                                                                  TableFunctionInitInput& input) {
    const auto& bind = input.bind_data->Cast<ReadHopFilteredBindData>();
    boost::json::object payload;
    payload["function"] = GetFunctionName();
    boost::json::array params;
    params.push_back(boost::json::value(bind.edge_info->GetSrcType()));
    params.push_back(boost::json::value(bind.edge_info->GetEdgeType()));
    params.push_back(boost::json::value(bind.edge_info->GetDstType()));
    payload["params"] = std::move(params);
    if (!bind.GetFullTableName().empty()) {
        payload["table"] = bind.GetFullTableName();
    }
    analytics::usage_analytics::AddSystemInfo(payload);
    usage_analytics::EnsureInitialized(context);
    auto& tracker = analytics::usage_analytics::Tracker::GetInstance();
    const auto process_id = std::string(tracker.common_fields().at("process_id").as_string());
    tracker.emit(analytics::usage_analytics::MakeQuerySession(process_id, usage_analytics::GetActiveQueryId(context)),
                 analytics::usage_analytics::EventCode::Event, std::move(payload));
    vector<LogicalType> types;
    for (const auto& type : bind.GetFlattenPropTypes()) {
        types.push_back(GraphArFunctions::graphArT2duckT(type));
    }
    return make_uniq<graphar_scan::HopScanGlobal>(context, bind.edge_info, bind.GetGraphInfo()->GetPrefix(), bind.vids,
                                                  types, bind.GetFlattenPropNames(), input.column_ids,
                                                  bind.predicate_columns, bind.predicate.get());
}

unique_ptr<LocalTableFunctionState> ReadHopFiltered::InitLocal(ExecutionContext&, TableFunctionInitInput&,
                                                               GlobalTableFunctionState* global) {
    return make_uniq<graphar_scan::HopScanLocal>(global->Cast<graphar_scan::HopScanGlobal>());
}

void ReadHopFiltered::Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    input.local_state->Cast<graphar_scan::HopScanLocal>().Execute(
        context, input.global_state->Cast<graphar_scan::HopScanGlobal>(), input, output);
}

}  // namespace duckdb

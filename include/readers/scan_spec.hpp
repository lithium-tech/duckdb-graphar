#pragma once

#include "readers/vid_ranges.hpp"

#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <duckdb/planner/filter/table_filter_functions.hpp>
#include <duckdb/planner/table_filter_set.hpp>
#include <duckdb/planner/table_filter_state.hpp>
#include <duckdb/storage/statistics/base_statistics.hpp>
#include <duckdb/storage/statistics/numeric_stats.hpp>
#include <duckdb/storage/table/column_segment.hpp>

#include <graphar/types.h>

#include <algorithm>
#include <optional>

namespace duckdb::graphar_scan {

inline idx_t AddColumn(vector<column_t>& columns, column_t column) {
    const auto it = std::find(columns.begin(), columns.end(), column);
    if (it != columns.end()) {
        return it - columns.begin();
    }
    columns.push_back(column);
    return columns.size() - 1;
}

inline virtual_column_map_t ScanVirtualColumns(ClientContext&, optional_ptr<FunctionData>) {
    return {{COLUMN_IDENTIFIER_EMPTY, TableColumn(Identifier(""), LogicalType::BOOLEAN)}};
}

struct NativeFilter {
    idx_t column;
    // Owned by PhysicalTableScan for the lifetime of the scan state.
    const ExpressionFilter* filter;
};

// VID pruning must be conservative; required filters still run on the generated rows.
inline bool IsRawVid(const Expression& expression) {
    return expression.GetExpressionClass() == ExpressionClass::BOUND_REF &&
           expression.Cast<BoundReferenceExpression>().Index() == 0 &&
           expression.GetReturnType() == LogicalType::BIGINT;
}

inline bool HasRawVidArgument(const BoundFunctionExpression& function) {
    const auto& children = function.GetChildren();
    return children.size() == 1 && IsRawVid(*children[0]);
}

inline VidRanges ExtractVidRanges(const Expression& expression, bool optional_allowed = true) {
    if (auto child = ExpressionFilter::GetOptionalFilterChild(expression)) {
        return optional_allowed && HasRawVidArgument(expression.Cast<BoundFunctionExpression>())
                   ? ExtractVidRanges(*child, false)
                   : VidRanges::Full();
    }
    const auto type = expression.GetExpressionType();
    if (expression.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
        const bool conjunction = type == ExpressionType::CONJUNCTION_AND;
        if (!conjunction && type != ExpressionType::CONJUNCTION_OR) return VidRanges::Full();
        if (conjunction) {
            auto result = VidRanges::Full();
            for (const auto& child : expression.Cast<BoundConjunctionExpression>().GetChildren()) {
                result.Intersect(ExtractVidRanges(*child, optional_allowed));
                if (result.Empty()) break;
            }
            return result;
        }
        std::vector<RowRange> ranges;
        for (const auto& child : expression.Cast<BoundConjunctionExpression>().GetChildren()) {
            auto domain = ExtractVidRanges(*child, false);
            if (domain.IsFull()) return domain;
            ranges.insert(ranges.end(), domain.Ranges().begin(), domain.Ranges().end());
        }
        return VidRanges(std::move(ranges));
    }
    if (BoundComparisonExpression::IsComparison(expression)) {
        const auto& function = expression.Cast<BoundFunctionExpression>();
        if (!IsRawVid(BoundComparisonExpression::Left(function)) &&
            !IsRawVid(BoundComparisonExpression::Right(function)))
            return VidRanges::Full();
        auto comparison = type;
        auto constant = ExpressionFilter::TryGetColumnConstantComparison(function, comparison);
        if (!constant || constant->GetValue().type() != LogicalType::BIGINT || constant->GetValue().IsNull()) {
            return VidRanges::Full();
        }
        const auto value = BigIntValue::Get(constant->GetValue());
        const auto next = value == VidRanges::limit ? value : value + 1;
        switch (comparison) {
            case ExpressionType::COMPARE_EQUAL:
                return VidRanges({{value, next}});
            case ExpressionType::COMPARE_NOTEQUAL:
                return VidRanges({{0, value}, {next, VidRanges::limit}});
            case ExpressionType::COMPARE_LESSTHAN:
                return VidRanges({{0, value}});
            case ExpressionType::COMPARE_LESSTHANOREQUALTO:
                return VidRanges({{0, next}});
            case ExpressionType::COMPARE_GREATERTHAN:
                return VidRanges({{next, VidRanges::limit}});
            case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
                return VidRanges({{value, VidRanges::limit}});
            default:
                return VidRanges::Full();
        }
    }
    if (type == ExpressionType::COMPARE_IN && expression.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
        const auto& children = expression.Cast<BoundOperatorExpression>().GetChildren();
        if (children.empty() || !IsRawVid(*children.front())) {
            return VidRanges::Full();
        }
        std::vector<RowRange> ranges;
        ranges.reserve(children.size() - 1);
        for (idx_t i = 1; i < children.size(); ++i) {
            if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) return VidRanges::Full();
            const auto& value = children[i]->Cast<BoundConstantExpression>().GetValue();
            if (value.IsNull()) continue;
            if (value.type() != LogicalType::BIGINT) return VidRanges::Full();
            const auto vid = BigIntValue::Get(value);
            if (vid >= 0 && vid < VidRanges::limit) ranges.emplace_back(vid, vid + 1);
        }
        return VidRanges(std::move(ranges));
    }
    if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
        const auto& function = expression.Cast<BoundFunctionExpression>();
        const auto& children = function.GetChildren();
        // Do not infer membership semantics from a user-defined homonym.
        if (function.Function().GetCatalogName() == "system" && function.Function().GetSchemaName() == "main" &&
            function.Function().GetName() == "list_contains" && children.size() == 2 &&
            children[0]->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT && IsRawVid(*children[1])) {
            const auto& value = children[0]->Cast<BoundConstantExpression>().GetValue();
            if (!value.IsNull() && value.type() == LogicalType::LIST(LogicalType::BIGINT)) {
                std::vector<RowRange> ranges;
                for (const auto& item : ListValue::GetChildren(value)) {
                    if (item.IsNull()) continue;
                    const auto vid = BigIntValue::Get(item);
                    if (vid >= 0 && vid < VidRanges::limit) ranges.emplace_back(vid, vid + 1);
                }
                return VidRanges(std::move(ranges));
            }
        }
    }
    return VidRanges::Full();
}

// Only published membership filters in conjunctive positions can prune VIDs.
inline void CollectVidMembership(const Expression& expr, std::vector<const Expression*>& result) {
    if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
        expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
        for (const auto& child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
            CollectVidMembership(*child, result);
        }
        return;
    }
    if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) return;
    const auto& function = expr.Cast<BoundFunctionExpression>();
    if (!HasRawVidArgument(function)) return;
    if (auto child = ExpressionFilter::GetOptionalFilterChild(expr)) {
        CollectVidMembership(*child, result);
        return;
    }
    const auto& name = function.Function().GetName();
    if (name == BloomFilterScalarFun::NAME) {
        const auto& data = function.BindInfo()->Cast<BloomFilterFunctionData>();
        // Deserialized runtime filters may have no payload.
        if (data.key_type == LogicalType::BIGINT && data.filter && data.filter->IsSealed()) {
            result.push_back(&expr);
        }
    } else if (name == PrefixRangeScalarFun::NAME) {
        const auto& data = function.BindInfo()->Cast<PrefixRangeFunctionData>();
        if (data.key_type == LogicalType::BIGINT && data.filter && data.filter->IsInitialized()) {
            result.push_back(&expr);
        }
    }
}

// Evaluate membership over distinct VIDs rather than repeated edge endpoints.
class VidMembershipPruner {
public:
    VidMembershipPruner(ClientContext& context, const std::vector<const Expression*>& expressions) {
        for (auto expr : expressions) {
            filters.push_back(make_uniq<ExpressionFilter>(expr->Copy()));
            states.push_back(TableFilterState::Initialize(context, *filters.back()));
        }
    }
    bool Empty() const { return filters.empty(); }

    FilterPropagateResult CheckRange(ClientContext& context, int64_t lo, int64_t hi) const {
        if (Empty()) return FilterPropagateResult::FILTER_ALWAYS_TRUE;
        auto stats = NumericStats::CreateUnknown(LogicalType::BIGINT);
        stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
        NumericStats::SetMin(stats, Value::BIGINT(lo));
        NumericStats::SetMax(stats, Value::BIGINT(hi - 1));
        auto result = FilterPropagateResult::FILTER_ALWAYS_TRUE;
        for (const auto& filter : filters) {
            const auto check = filter->CheckStatistics(context, stats);
            if (check == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
                check == FilterPropagateResult::FILTER_FALSE_OR_NULL)
                return FilterPropagateResult::FILTER_ALWAYS_FALSE;
            if (check != FilterPropagateResult::FILTER_ALWAYS_TRUE &&
                check != FilterPropagateResult::FILTER_TRUE_OR_NULL)
                result = FilterPropagateResult::NO_PRUNING_POSSIBLE;
        }
        return result;
    }

    template <class Emit>
    void Select(ClientContext& context, int64_t lo, int64_t hi, Emit emit) {
        if (!vid_vector) vid_vector.emplace(LogicalType::BIGINT);
        auto& vids = *vid_vector;
        for (auto pos = lo; pos < hi;) {
            context.InterruptCheck();
            const auto count = static_cast<idx_t>(std::min<int64_t>(STANDARD_VECTOR_SIZE, hi - pos));
            vids.Sequence(pos, 1, count);
            SelectionVector selection;
            idx_t selected = count;
            for (auto& state : states) {
                if (!selected) break;
                ColumnSegment::FilterSelection(selection, vids, *state, count, selected);
            }
            if (selected == count) {
                emit(pos, pos + static_cast<int64_t>(count));
            } else {
                idx_t i = 0;
                while (i < selected) {
                    const auto begin = selection.get_index(i++);
                    auto end = begin + 1;
                    while (i < selected && selection.get_index(i) == end) {
                        ++i;
                        ++end;
                    }
                    emit(pos + static_cast<int64_t>(begin), pos + static_cast<int64_t>(end));
                }
            }
            pos += count;
        }
    }

private:
    std::optional<Vector> vid_vector;
    vector<unique_ptr<ExpressionFilter>> filters;
    vector<unique_ptr<TableFilterState>> states;
};

struct ScanSpec {
    graphar::AdjListType adjacency = graphar::AdjListType::ordered_by_source;
    VidRanges domains[2] = {VidRanges::Full(), VidRanges::Full()};
    std::vector<const Expression*> membership[2];
    vector<column_t> predicate_columns;
    vector<column_t> output_columns;
    std::vector<NativeFilter> native_filters;
    unique_ptr<Expression> multi_filter;
};

inline ScanSpec BuildScanSpec(const TableFunctionInitInput& input, idx_t endpoint_count) {
    ScanSpec spec;
    if (input.projection_ids.empty()) {
        spec.output_columns = input.column_ids;
    } else {
        for (auto index : input.projection_ids) spec.output_columns.push_back(input.column_ids[index]);
    }
    if (input.filters) {
        for (const auto& entry : *input.filters) {
            const auto col = input.column_ids[entry.GetIndex().GetIndex()];
            const auto pos = AddColumn(spec.predicate_columns, col);
            const auto& filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "GraphAr scan");
            spec.native_filters.push_back({pos, &filter});
            if (col < endpoint_count) {
                spec.domains[col].Intersect(ExtractVidRanges(*filter.expr));
                CollectVidMembership(*filter.expr, spec.membership[col]);
            }
        }
        for (const auto& entry : input.filters->GetMultiColumnFilters()) {
            const auto& filter = ExpressionFilter::GetExpressionFilter(*entry, "GraphAr scan");
            auto expr = filter.expr->Copy();
            ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
                expr, [&](BoundReferenceExpression& ref, unique_ptr<Expression>&) {
                    const auto column = input.column_ids[filter.column_indexes[ref.Index()].GetIndex()];
                    ref.IndexMutable() = AddColumn(spec.predicate_columns, column);
                });
            if (spec.multi_filter) {
                spec.multi_filter = make_uniq<BoundConjunctionExpression>(
                    ExpressionType::CONJUNCTION_AND, std::move(spec.multi_filter), std::move(expr));
            } else {
                spec.multi_filter = std::move(expr);
            }
        }
    }
    return spec;
}

}  // namespace duckdb::graphar_scan

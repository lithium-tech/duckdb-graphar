#pragma once

#include "readers/scan_memory.hpp"
#include "readers/vid_ranges.hpp"

#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_between_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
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
#include <memory>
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
    // Borrow external filters for the lifetime of this scan. Traversal terms
    // own their normalized expression, shared by the two phase layouts.
    const ExpressionFilter* filter;
    bool exact_vid = false;
    bool traversal = false;
    bool stable = false;
    std::shared_ptr<const ExpressionFilter> owned;
    // Position in the immutable physical group projection, set by the layout.
    // Generated filters do not use it.
    idx_t group_projection = 0;
};

inline bool IsRawVid(const Expression& expression, idx_t reference = 0) {
    return expression.GetExpressionClass() == ExpressionClass::BOUND_REF &&
           expression.Cast<BoundReferenceExpression>().Index() == reference &&
           expression.GetReturnType() == LogicalType::BIGINT;
}

inline bool HasRawVidArgument(const BoundFunctionExpression& function) {
    const auto& children = function.GetChildren();
    return children.size() == 1 && IsRawVid(*children[0]);
}

inline bool IsListContains(const BoundFunctionExpression& function) {
    return function.Function().GetCatalogName() == "system" && function.Function().GetSchemaName() == "main" &&
           function.Function().GetName() == "list_contains";
}

// A proof is about the TRUE set, not the expression's three-valued result.
// Only immutable, mandatory expressions may be consumed. Unknown or optional
// terms still permit conservative pruning in conjunctive positions.
struct VidConstraint {
    VidRanges domain;
    bool exact;
};

inline VidConstraint VidComparison(const Value& constant, ExpressionType comparison,
                                   std::pmr::memory_resource* memory) {
    if (constant.type() != LogicalType::BIGINT) return {VidRanges::Full(memory), false};
    const auto value = constant.IsNull() ? int64_t{0} : BigIntValue::Get(constant);
    if (constant.IsNull()) {
        switch (comparison) {
            case ExpressionType::COMPARE_EQUAL:
            case ExpressionType::COMPARE_NOTEQUAL:
            case ExpressionType::COMPARE_LESSTHAN:
            case ExpressionType::COMPARE_LESSTHANOREQUALTO:
            case ExpressionType::COMPARE_GREATERTHAN:
            case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
                return {VidRanges(RowRanges(memory)), true};
            default:
                return {VidRanges::Full(memory), false};
        }
    }
    const auto next = value == VidRanges::limit ? value : value + 1;
    switch (comparison) {
        case ExpressionType::COMPARE_EQUAL:
            return {VidRanges(RowRanges({{value, next}}, memory)), true};
        case ExpressionType::COMPARE_NOTEQUAL:
            return {VidRanges(RowRanges({{0, value}, {next, VidRanges::limit}}, memory)), true};
        case ExpressionType::COMPARE_LESSTHAN:
            return {VidRanges(RowRanges({{0, value}}, memory)), true};
        case ExpressionType::COMPARE_LESSTHANOREQUALTO:
            return {VidRanges(RowRanges({{0, next}}, memory)), true};
        case ExpressionType::COMPARE_GREATERTHAN:
            return {VidRanges(RowRanges({{next, VidRanges::limit}}, memory)), true};
        case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
            return {VidRanges(RowRanges({{value, VidRanges::limit}}, memory)), true};
        default:
            return {VidRanges::Full(memory), false};
    }
}

inline VidConstraint ExtractVidConstraint(const Expression& expression, std::pmr::memory_resource* memory,
                                          idx_t reference = 0, bool optional_allowed = true) {
    if (auto child = ExpressionFilter::GetOptionalFilterChild(expression)) {
        if (optional_allowed && HasRawVidArgument(expression.Cast<BoundFunctionExpression>())) {
            auto result = ExtractVidConstraint(*child, memory, reference, false);
            result.exact = false;
            return result;
        }
        return {VidRanges::Full(memory), false};
    }
    const auto type = expression.GetExpressionType();
    if (expression.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
        expression.GetReturnType() == LogicalType::BOOLEAN) {
        const auto& value = expression.Cast<BoundConstantExpression>().GetValue();
        return {value.IsNull() || !BooleanValue::Get(value) ? VidRanges(RowRanges(memory)) : VidRanges::Full(memory),
                true};
    }
    if (expression.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
        const bool conjunction = type == ExpressionType::CONJUNCTION_AND;
        if (!conjunction && type != ExpressionType::CONJUNCTION_OR) return {VidRanges::Full(memory), false};
        bool exact = true;
        if (conjunction) {
            auto result = VidRanges::Full(memory);
            for (const auto& child : expression.Cast<BoundConjunctionExpression>().GetChildren()) {
                auto term = ExtractVidConstraint(*child, memory, reference, optional_allowed);
                exact &= term.exact;
                result.Intersect(std::move(term.domain));
                // The processed conjuncts already rule out TRUE. Keep
                // exactness only if those constraints were exact.
                if (result.Empty()) return {std::move(result), exact};
            }
            return {std::move(result), exact};
        }
        RowRanges ranges(memory);
        for (const auto& child : expression.Cast<BoundConjunctionExpression>().GetChildren()) {
            auto term = ExtractVidConstraint(*child, memory, reference, false);
            exact &= term.exact;
            if (term.domain.IsFull()) return {std::move(term.domain), term.exact};
            ranges.insert(ranges.end(), term.domain.Ranges().begin(), term.domain.Ranges().end());
        }
        return {VidRanges(std::move(ranges)), exact};
    }
    if (BoundComparisonExpression::IsComparison(expression)) {
        const auto& function = expression.Cast<BoundFunctionExpression>();
        if (!IsRawVid(BoundComparisonExpression::Left(function), reference) &&
            !IsRawVid(BoundComparisonExpression::Right(function), reference))
            return {VidRanges::Full(memory), false};
        auto comparison = type;
        auto constant = ExpressionFilter::TryGetColumnConstantComparison(function, comparison);
        if (!constant || comparison == ExpressionType::COMPARE_DISTINCT_FROM ||
            comparison == ExpressionType::COMPARE_NOT_DISTINCT_FROM)
            return {VidRanges::Full(memory), false};
        return VidComparison(constant->GetValue(), comparison, memory);
    }
    if (expression.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
        (type == ExpressionType::OPERATOR_IS_NULL || type == ExpressionType::OPERATOR_IS_NOT_NULL)) {
        const auto& children = expression.Cast<BoundOperatorExpression>().GetChildren();
        if (children.size() == 1 && IsRawVid(*children.front(), reference)) {
            return {type == ExpressionType::OPERATOR_IS_NULL ? VidRanges(RowRanges(memory)) : VidRanges::Full(memory),
                    true};
        }
    }
    if (type == ExpressionType::COMPARE_IN && expression.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
        const auto& children = expression.Cast<BoundOperatorExpression>().GetChildren();
        if (children.empty() || !IsRawVid(*children.front(), reference)) return {VidRanges::Full(memory), false};
        RowRanges ranges(memory);
        ranges.reserve(children.size() - 1);
        for (idx_t i = 1; i < children.size(); ++i) {
            if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT)
                return {VidRanges::Full(memory), false};
            const auto& value = children[i]->Cast<BoundConstantExpression>().GetValue();
            if (value.IsNull()) continue;
            if (value.type() != LogicalType::BIGINT) return {VidRanges::Full(memory), false};
            const auto vid = BigIntValue::Get(value);
            if (vid >= 0 && vid < VidRanges::limit) ranges.emplace_back(vid, vid + 1);
        }
        return {VidRanges(std::move(ranges)), true};
    }
    if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
        const auto& function = expression.Cast<BoundFunctionExpression>();
        const auto& children = function.GetChildren();
        if (type == ExpressionType::COMPARE_BETWEEN && BoundBetweenExpression::HasValidBindData(function) &&
            IsRawVid(BoundBetweenExpression::Input(function), reference)) {
            const auto& lower = BoundBetweenExpression::LowerBound(function);
            const auto& upper = BoundBetweenExpression::UpperBound(function);
            if (lower.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
                upper.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
                auto lo = VidComparison(lower.Cast<BoundConstantExpression>().GetValue(),
                                        BoundBetweenExpression::LowerComparisonType(function), memory);
                auto hi = VidComparison(upper.Cast<BoundConstantExpression>().GetValue(),
                                        BoundBetweenExpression::UpperComparisonType(function), memory);
                lo.domain.Intersect(std::move(hi.domain));
                return {std::move(lo.domain), lo.exact && hi.exact};
            }
        }
        // Do not infer membership semantics from a user-defined homonym.
        if (IsListContains(function) && children.size() == 2 &&
            children[0]->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT && IsRawVid(*children[1], reference)) {
            const auto& value = children[0]->Cast<BoundConstantExpression>().GetValue();
            if (!value.IsNull() && value.type() == LogicalType::LIST(LogicalType::BIGINT)) {
                RowRanges ranges(memory);
                const auto& items = ListValue::GetChildren(value);
                ranges.reserve(items.size());
                for (const auto& item : items) {
                    if (item.IsNull()) continue;
                    const auto vid = BigIntValue::Get(item);
                    if (vid >= 0 && vid < VidRanges::limit) ranges.emplace_back(vid, vid + 1);
                }
                return {VidRanges(std::move(ranges)), true};
            }
        }
    }
    return {VidRanges::Full(memory), false};
}

// Whitelist stable scalar predicates for task-lifetime truth proofs. In
// particular, optional/dynamic filter bind data is not immutable SQL syntax.
inline bool StablePredicateShape(const Expression& expression) {
    switch (expression.GetExpressionClass()) {
        case ExpressionClass::BOUND_CONSTANT:
        case ExpressionClass::BOUND_REF:
            return true;
        case ExpressionClass::BOUND_CONJUNCTION:
            break;
        case ExpressionClass::BOUND_OPERATOR: {
            const auto type = expression.GetExpressionType();
            if (type != ExpressionType::COMPARE_IN && type != ExpressionType::COMPARE_NOT_IN &&
                type != ExpressionType::OPERATOR_IS_NULL && type != ExpressionType::OPERATOR_IS_NOT_NULL &&
                type != ExpressionType::OPERATOR_NOT)
                return false;
            break;
        }
        case ExpressionClass::BOUND_FUNCTION: {
            const auto& function = expression.Cast<BoundFunctionExpression>();
            if (!BoundComparisonExpression::IsComparison(expression) &&
                !(expression.GetExpressionType() == ExpressionType::COMPARE_BETWEEN &&
                  BoundBetweenExpression::HasValidBindData(function)) &&
                !IsListContains(function))
                return false;
            break;
        }
        default:
            return false;
    }
    bool stable = true;
    ExpressionIterator::EnumerateChildren(expression, [&](const Expression& child) {
        if (stable) stable = StablePredicateShape(child);
    });
    return stable;
}

inline bool StablePredicate(const Expression& expression) {
    return StablePredicateShape(expression) && !expression.IsVolatile() && !expression.CanThrow() &&
           expression.IsConsistent();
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

// Conservative membership range pruning; uncertain predicates run in the scan.
class VidMembershipPruner {
public:
    explicit VidMembershipPruner(const std::vector<const Expression*>& expressions) {
        for (auto expr : expressions) {
            auto copy = expr->Copy();
            auto& function = copy->Cast<BoundFunctionExpression>();
            // These are private planning copies of published membership
            // predicates. Disable native scan-selectivity pausing here: a
            // probe must measure the payload, not the executor's earlier
            // decision to pass an unrelated dense batch. The planning cursor
            // controls probe spacing; the original residual filter is intact.
            if (function.Function().GetName() == PrefixRangeScalarFun::NAME) {
                function.BindInfoMutable()->Cast<PrefixRangeFunctionData>().n_vectors_to_check = 0;
                // Put cheap range-proof predicates first. Bloom statistics
                // may enumerate the keys a subsequent vector probe evaluates.
                filters.insert(filters.begin() + prefix_count, make_uniq<ExpressionFilter>(std::move(copy)));
                ++prefix_count;
            } else {
                function.BindInfoMutable()->Cast<BloomFilterFunctionData>().n_vectors_to_check = 0;
                filters.push_back(make_uniq<ExpressionFilter>(std::move(copy)));
            }
        }
    }
    bool Empty() const { return filters.empty(); }

    FilterPropagateResult CheckRange(ClientContext& context, int64_t lo, int64_t hi,
                                     VidMembershipProof proof = VidMembershipProof::ALL) const {
        const auto first = proof == VidMembershipProof::BLOOM ? prefix_count : idx_t{0};
        const auto end = proof == VidMembershipProof::PREFIX ? prefix_count : filters.size();
        // A proof for only a subset of conjuncts cannot establish ALL.
        auto result = first == 0 && end == filters.size() ? FilterPropagateResult::FILTER_ALWAYS_TRUE
                                                          : FilterPropagateResult::NO_PRUNING_POSSIBLE;
        if (first == end) return result;
        auto stats = NumericStats::CreateUnknown(LogicalType::BIGINT);
        stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
        NumericStats::SetMin(stats, Value::BIGINT(lo));
        NumericStats::SetMax(stats, Value::BIGINT(hi - 1));
        for (idx_t i = first; i < end; ++i) {
            const auto check = filters[i]->CheckStatistics(context, stats);
            if (check == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
                check == FilterPropagateResult::FILTER_FALSE_OR_NULL)
                return FilterPropagateResult::FILTER_ALWAYS_FALSE;
            if (check != FilterPropagateResult::FILTER_ALWAYS_TRUE &&
                check != FilterPropagateResult::FILTER_TRUE_OR_NULL)
                result = FilterPropagateResult::NO_PRUNING_POSSIBLE;
        }
        return result;
    }

    VidMembershipMatch Classify(ClientContext& context, int64_t lo, int64_t hi,
                                VidMembershipProof proof = VidMembershipProof::ALL) const {
        const auto result = CheckRange(context, lo, hi, proof);
        if (result == FilterPropagateResult::FILTER_ALWAYS_FALSE) return VidMembershipMatch::NONE;
        if (result == FilterPropagateResult::FILTER_ALWAYS_TRUE) return VidMembershipMatch::ALL;
        return VidMembershipMatch::UNKNOWN;
    }

    // Only continue subdividing while a half can be ruled out. This can
    // discard large contiguous VID spans without generating any VID vector.
    // At most two failed range tests are needed for a surviving interval;
    // successful tests halve the remaining interval.
    RowRange Narrow(ClientContext& context, int64_t base, RowRange range) const {
        if (!prefix_count) return range;
        return NarrowVidRange(
            range, 2 * static_cast<int64_t>(STANDARD_VECTOR_SIZE),
            [&](RowRange half) {
                return Classify(context, base + half.first, base + half.second, VidMembershipProof::PREFIX) ==
                       VidMembershipMatch::NONE;
            },
            [&] { context.InterruptCheck(); });
    }

    // Use the same native filter executor as the data scan. These are the
    // unwrapped, published membership filters collected above, not arbitrary
    // SQL expressions or mutable dynamic bounds. The JOIN remains responsible
    // for verifying matches. Selection indices are in this generated vector.
    bool Refine(ClientContext& context, int64_t base, RowRange block, RowRanges& surviving, bool checked_block) {
        if (prefix_count && !checked_block) {
            const auto match = Classify(context, base + block.first, base + block.second, VidMembershipProof::PREFIX);
            if (match == VidMembershipMatch::NONE) return true;
            if (match == VidMembershipMatch::ALL) return false;
        }
        const auto count = static_cast<idx_t>(block.second - block.first);
        SelectionVector selection;
        const auto accepted = FilterKeys(context, base, block, selection);
        // Do not reject a probe merely because most VIDs pass: a small
        // number of rejected high-degree vertices can own most edge rows.
        // A nonempty proper subset has at most min(accepted, rejected+1)
        // runs, so endpoint work remains bounded by this vector's width.
        if (accepted == count) return false;
        for (idx_t i = 0; i < accepted; ++i) {
            const auto vid = block.first + static_cast<int64_t>(selection.get_index(i));
            if (!surviving.empty() && surviving.back().second == vid)
                ++surviving.back().second;
            else
                surviving.emplace_back(vid, vid + 1);
        }
        return true;
    }

    // Compare competing layout constraints using at most three disjoint
    // vector windows. Samples only influence layout ranking, never domains,
    // filter consumption, or cardinality proofs. Skip fragmented domains
    // where the sampled windows cannot represent useful fine probes.
    std::optional<long double> SampleSelectivity(ClientContext& context, const VidRanges& domain, int64_t bound) {
        const auto windows = domain.SampleWindows(bound, STANDARD_VECTOR_SIZE);
        if (!windows) return std::nullopt;
        idx_t accepted = 0;
        for (const auto& window : *windows) {
            context.InterruptCheck();
            if (prefix_count) {
                const auto match = Classify(context, window.first, window.second, VidMembershipProof::PREFIX);
                if (match != VidMembershipMatch::UNKNOWN) {
                    if (match == VidMembershipMatch::ALL) accepted += STANDARD_VECTOR_SIZE;
                    continue;
                }
            }
            SelectionVector selection;
            accepted += FilterKeys(context, 0, window, selection);
        }
        return static_cast<long double>(accepted) / (windows->size() * STANDARD_VECTOR_SIZE);
    }

    template <class Pull, class Admit, class Check, class Map, class Lookahead>
    std::optional<RowRange> Next(ClientContext& context, VidMembershipRanges& ranges, int64_t base, Pull pull,
                                 Admit admit, Check check, int64_t file_size, Map map, Lookahead lookahead) {
        return ranges.Next(
            pull,
            [&](RowRange range, VidMembershipProof proof) {
                return Classify(context, base + range.first, base + range.second, proof);
            },
            [&](RowRange range) { return Narrow(context, base, range); },
            [&](RowRange block, RowRanges& surviving, bool checked_block) {
                return Refine(context, base, block, surviving, checked_block);
            },
            admit, check, STANDARD_VECTOR_SIZE, file_size, map, lookahead);
    }

private:
    idx_t FilterKeys(ClientContext& context, int64_t base, RowRange block, SelectionVector& selection) {
        const auto count = static_cast<idx_t>(block.second - block.first);
        if (!keys) {
            keys = make_uniq<Vector>(LogicalType::BIGINT);
            states.resize(filters.size());
        }
        keys->Sequence(base + block.first, 1, count);
        idx_t accepted = count;
        for (idx_t i = 0; i < filters.size() && accepted; ++i) {
            if (!states[i]) states[i] = TableFilterState::Initialize(context, *filters[i]);
            ColumnSegment::FilterSelection(selection, *keys, *states[i], count, accepted);
        }
        return accepted;
    }

    vector<unique_ptr<ExpressionFilter>> filters;
    idx_t prefix_count = 0;
    // Per-worker executor scratch. Only range coordinates travel with a
    // suspended partition; vector buffers never cross worker boundaries.
    unique_ptr<Vector> keys;
    vector<unique_ptr<TableFilterState>> states;
};

struct ScanSpec {
    explicit ScanSpec(std::shared_ptr<ScanMemoryResource> resource)
        : memory(std::move(resource)), domains{VidRanges::Full(memory.get()), VidRanges::Full(memory.get())} {}

    ScanSpec CopyProjection() const {
        ScanSpec copy(memory);
        copy.predicate_columns = predicate_columns;
        copy.output_columns = output_columns;
        copy.native_filters = native_filters;
        copy.multi_filter = multi_filter ? multi_filter->Copy() : nullptr;
        copy.traversal_filter = traversal_filter ? traversal_filter->Copy() : nullptr;
        copy.traversal_safe = traversal_safe;
        return copy;
    }

    ScanSpec& ConsumeVidFilters(column_t anchor, bool consume_output = true) {
        const auto count = native_filters.size();
        native_filters.erase(std::remove_if(native_filters.begin(), native_filters.end(),
                                            [&](const NativeFilter& f) {
                                                return f.exact_vid && predicate_columns[f.column] == anchor &&
                                                       (f.traversal || consume_output);
                                            }),
                             native_filters.end());
        // All predicate columns initially have consumers. Only removing a
        // predicate can leave a column unreferenced.
        if (native_filters.size() != count) CompactPredicateColumns();
        return *this;
    }

    // Keep bound references synchronized when physical selection consumes a
    // predicate. Output columns are added separately by GraphScanLayout.
    void CompactPredicateColumns() {
        if (predicate_columns.empty()) return;
        vector<bool> used(predicate_columns.size(), false);
        for (const auto& f : native_filters) used[f.column] = true;
        for (auto* expression : {&multi_filter, &traversal_filter}) {
            if (*expression)
                ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
                    *expression,
                    [&](BoundReferenceExpression& ref, unique_ptr<Expression>&) { used[ref.Index()] = true; });
        }
        if (std::all_of(used.begin(), used.end(), [](bool value) { return value; })) return;
        vector<idx_t> mapping(used.size());
        vector<column_t> columns;
        for (idx_t i = 0; i < used.size(); ++i)
            if (used[i]) {
                mapping[i] = columns.size();
                columns.push_back(predicate_columns[i]);
            }
        for (auto& f : native_filters) f.column = mapping[f.column];
        for (auto* expression : {&multi_filter, &traversal_filter}) {
            if (*expression)
                ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
                    *expression, [&](BoundReferenceExpression& ref, unique_ptr<Expression>&) {
                        ref.IndexMutable() = mapping[ref.Index()];
                    });
        }
        predicate_columns = std::move(columns);
    }

    const std::shared_ptr<ScanMemoryResource> memory;
    graphar::AdjListType adjacency = graphar::AdjListType::ordered_by_source;
    VidRanges domains[2];
    std::vector<const Expression*> membership[2];
    vector<column_t> predicate_columns;
    vector<column_t> output_columns;
    std::vector<NativeFilter> native_filters;
    unique_ptr<Expression> multi_filter;
    unique_ptr<Expression> traversal_filter;
    bool traversal_safe = true;
};

inline ScanSpec BuildScanSpec(ClientContext& context, const TableFunctionInitInput& input, idx_t endpoint_count,
                              std::shared_ptr<ScanMemoryResource> memory = nullptr, bool statistics_proofs = true,
                              std::optional<column_t> vid_anchor = std::nullopt) {
    ScanSpec spec(memory ? std::move(memory) : std::make_shared<ScanMemoryResource>(context));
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
            bool exact = false;
            if (col < endpoint_count && (!vid_anchor || col == *vid_anchor)) {
                auto constraint = ExtractVidConstraint(*filter.expr, spec.memory.get());
                exact = constraint.exact;
                spec.domains[col].Intersect(std::move(constraint.domain));
                CollectVidMembership(*filter.expr, spec.membership[col]);
            }
            const bool stable = (statistics_proofs || exact) && StablePredicate(*filter.expr);
            spec.native_filters.push_back({pos, &filter, exact && stable, false, stable, {}});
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

// Hop predicates are bound directly, rather than passing through DuckDB's SQL
// optimizer. Normalize only literal casts that the bound executor can evaluate
// without side effects or errors. Keep every other expression intact.
inline void FoldHopLiteralCasts(ClientContext& context, unique_ptr<Expression>& expression) {
    ExpressionIterator::EnumerateChildren(*expression,
                                          [&](unique_ptr<Expression>& child) { FoldHopLiteralCasts(context, child); });
    if (!BoundCastExpression::IsCast(*expression)) return;
    const auto& cast = expression->Cast<BoundFunctionExpression>();
    if (BoundCastExpression::Child(cast).GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
        expression->IsVolatile() || expression->CanThrow() || !expression->IsConsistent() || !expression->IsFoldable())
        return;
    Value value;
    if (ExpressionExecutor::TryEvaluateScalar(context, *expression, value)) {
        expression = make_uniq<BoundConstantExpression>(std::move(value));
    }
}

inline bool CanRestrictTraversal(const Expression& expression) {
    return !expression.IsVolatile() && !expression.CanThrow() && expression.IsConsistent();
}

inline void AppendConjunct(unique_ptr<Expression>& target, unique_ptr<Expression> term) {
    if (!target)
        target = std::move(term);
    else
        target =
            make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(target), std::move(term));
}

// Called only after CanRestrictTraversal has checked the entire expression.
// Move single-column stable traversal terms into the same filtering path used
// for table scans. Each term is owned by the scan, not by DuckDB's filter set.
// This also gives statistics proofs an unambiguous corresponding evaluator.
inline void AddTraversalTerm(ScanSpec& spec, unique_ptr<Expression> term, column_t anchor, VidRanges& domain) {
    if (term->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
        const auto& value = term->Cast<BoundConstantExpression>().GetValue();
        if (value.IsNull()) {
            domain = VidRanges(RowRanges(spec.memory.get()));
            return;
        }
        if (value.type() == LogicalType::BOOLEAN) {
            if (!BooleanValue::Get(value)) domain = VidRanges(RowRanges(spec.memory.get()));
            return;
        }
    }
    if (term->GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
        term->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
        auto& children = term->Cast<BoundConjunctionExpression>().GetChildrenMutable();
        for (auto& child : children) AddTraversalTerm(spec, std::move(child), anchor, domain);
        return;
    }
    std::optional<idx_t> column;
    bool single = true;
    ExpressionIterator::VisitExpression<BoundReferenceExpression>(*term, [&](const BoundReferenceExpression& ref) {
        if (column && *column != ref.Index()) single = false;
        column = ref.Index();
    });
    if (single && column && StablePredicateShape(*term)) {
        bool exact = false;
        if (spec.predicate_columns[*column] == anchor) {
            auto constraint = ExtractVidConstraint(*term, spec.memory.get(), *column, false);
            exact = constraint.exact;
            domain.Intersect(std::move(constraint.domain));
        }
        ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
            term, [](BoundReferenceExpression& ref, unique_ptr<Expression>&) { ref.IndexMutable() = 0; });
        auto owned = std::make_shared<ExpressionFilter>(std::move(term));
        spec.native_filters.push_back({*column, owned.get(), exact, true, true, std::move(owned)});
        return;
    }
    // A conservative restriction is useful even when a multi-column OR or
    // another residual term cannot itself be removed.
    const auto pos = std::find(spec.predicate_columns.begin(), spec.predicate_columns.end(), anchor);
    if (pos != spec.predicate_columns.end()) {
        auto constraint = ExtractVidConstraint(*term, spec.memory.get(), pos - spec.predicate_columns.begin(), false);
        domain.Intersect(std::move(constraint.domain));
    }
    AppendConjunct(spec.traversal_filter, std::move(term));
}

inline VidRanges AddTraversalPredicate(ClientContext& context, ScanSpec& spec, column_t anchor,
                                       const vector<column_t>& columns, const Expression* filter, bool& empty) {
    auto domain = VidRanges::Full(spec.memory.get());
    if (!filter) return domain;
    auto expression = filter->Copy();
    FoldHopLiteralCasts(context, expression);
    if (expression->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
        const auto& value = expression->Cast<BoundConstantExpression>().GetValue();
        if (value.IsNull() || value.type() == LogicalType::BOOLEAN) {
            empty = value.IsNull() || !BooleanValue::Get(value);
            return domain;
        }
    }
    ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
        expression, [&](BoundReferenceExpression& ref, unique_ptr<Expression>&) {
            ref.IndexMutable() = AddColumn(spec.predicate_columns, columns[ref.Index()]);
        });
    spec.traversal_safe = CanRestrictTraversal(*expression);
    if (spec.traversal_safe)
        AddTraversalTerm(spec, std::move(expression), anchor, domain);
    else
        spec.traversal_filter = std::move(expression);
    return domain;
}

}  // namespace duckdb::graphar_scan

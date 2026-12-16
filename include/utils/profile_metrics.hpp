#pragma once

#include <duckdb/common/time_point.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/profiler/profiling_utils.hpp>
#include <duckdb/main/query_profiler.hpp>

#include <array>
#include <atomic>
#include <cstdint>
#include <exception>
#include <iterator>
#include <optional>
#include <string>

namespace GraphArMetrics {

// Every timed point of the extension, in the order it is reported. A new point
// is one line here.
//
// A point reports "<key>: <seconds>" and "<key>_count: <calls>", summed over all
// threads of the scan, so a parallel stage can take more time than the query.
// Times are inclusive: "stage.*" covers the whole callback, the other points
// are parts of it.
#define GRAPHAR_TIMED_POINTS(X)                      \
    X(Bind, "stage.bind")                            \
    X(LoadGraphInfo, "bind.load_graph_info")         \
    X(LoadEdgeInfo, "bind.load_edge_info")           \
    X(CatalogLookup, "bind.catalog_lookup")          \
    X(SetBindData, "bind.set_bind_data")             \
    X(ParseStatistics, "bind.parse_statistics")      \
    X(BindUsageAnalytics, "bind.usage_analytics")    \
    X(Cardinality, "stage.cardinality")              \
    X(Statistics, "stage.statistics")                \
    X(Init, "stage.init")                            \
    X(InitUsageAnalytics, "init.usage_analytics")    \
    X(CreateReaders, "init.create_readers")          \
    X(EdgesCollection, "init.edges_collection")      \
    X(Bfs, "init.bfs")                               \
    X(InitLocal, "stage.init_local")                 \
    X(Execute, "stage.execute")                      \
    X(AcquireTask, "execute.acquire_task")           \
    X(PrepareTask, "execute.prepare_task")           \
    X(PruneTask, "execute.prune_task")               \
    X(StartTask, "execute.start_task")               \
    X(ReadTask, "execute.read_task")                 \
    X(OpenFile, "execute.open_file")                 \
    X(ReadChunk, "execute.read_chunk")               \
    X(Fetch, "reader.fetch")                         \
    X(ApplyFilters, "execute.filter")                \
    X(CollectNeighbors, "execute.collect_neighbors") \
    X(ResetTask, "execute.reset_task")               \
    X(ReadDegrees, "execute.read_degrees")           \
    X(ArrowToDuck, "reader.arrow_to_duck")           \
    X(ReadCountFile, "counts.read_file")             \
    X(ReadOffsets, "reader.read_offsets")

enum class Point : size_t {
#define GRAPHAR_TIMED_POINT_ENUM(NAME, KEY) NAME,
    GRAPHAR_TIMED_POINTS(GRAPHAR_TIMED_POINT_ENUM)
#undef GRAPHAR_TIMED_POINT_ENUM
        Count
};

inline constexpr size_t POINT_COUNT = static_cast<size_t>(Point::Count);

inline constexpr const char* POINT_KEYS[] = {
#define GRAPHAR_TIMED_POINT_KEY(NAME, KEY) KEY,
    GRAPHAR_TIMED_POINTS(GRAPHAR_TIMED_POINT_KEY)
#undef GRAPHAR_TIMED_POINT_KEY
};
static_assert(std::size(POINT_KEYS) == POINT_COUNT);

// Suffix of the key with the number of calls of a point.
inline constexpr const char* CALLS_SUFFIX = "_count";

// Query-level metrics (outside of any table-function operator).
inline constexpr const char* ATTACH_METRIC = "graphar.attach";
inline constexpr const char* LOAD_TABLES_METRIC = "graphar.load_tables";
}  // namespace GraphArMetrics

namespace duckdb {

class ExtensionLoader;

using GraphArPoint = GraphArMetrics::Point;

//! Sums of a set of timings, ready to be reported.
struct GraphArTimingTotals {
    std::array<int64_t, GraphArMetrics::POINT_COUNT> nanos{};
    std::array<int64_t, GraphArMetrics::POINT_COUNT> calls{};

    //! Adds every point that fired to the extra info of the operator.
    void WriteTo(OperatorMetrics& metrics) const;
};

//! Time and number of calls of every timed point of one bind data or global
//! state. All threads of a scan add to the same counters.
class GraphArTimings {
    struct alignas(64) Cell {
        std::atomic<int64_t> nanos{0};
        std::atomic<int64_t> calls{0};
    };

public:
    GraphArTimings() = default;
    GraphArTimings(const GraphArTimings& other) { CopyFrom(other); }
    GraphArTimings& operator=(const GraphArTimings& other) {
        if (this != &other) {
            CopyFrom(other);
        }
        return *this;
    }

    //! Collect only while the profiler of the query is on.
    void Enable(ClientContext& context) {
        enabled.store(QueryProfiler::Get(context).IsEnabled(), std::memory_order_relaxed);
    }
    bool Enabled() const { return enabled.load(std::memory_order_relaxed); }

    void Record(GraphArPoint point, int64_t nanos) {
        auto& cell = cells[static_cast<size_t>(point)];
        cell.nanos.fetch_add(nanos, std::memory_order_relaxed);
        cell.calls.fetch_add(1, std::memory_order_relaxed);
    }

    void AddTo(GraphArTimingTotals& totals) const {
        for (size_t i = 0; i < cells.size(); i++) {
            totals.nanos[i] += cells[i].nanos.load(std::memory_order_relaxed);
            totals.calls[i] += cells[i].calls.load(std::memory_order_relaxed);
        }
    }

    //! Where the timed points of the current thread go (null: nowhere).
    static GraphArTimings*& Current() {
        thread_local GraphArTimings* current = nullptr;
        return current;
    }

private:
    void CopyFrom(const GraphArTimings& other) {
        for (size_t i = 0; i < cells.size(); i++) {
            cells[i].nanos.store(other.cells[i].nanos.load(std::memory_order_relaxed), std::memory_order_relaxed);
            cells[i].calls.store(other.cells[i].calls.load(std::memory_order_relaxed), std::memory_order_relaxed);
        }
        enabled.store(other.Enabled(), std::memory_order_relaxed);
    }

    std::array<Cell, GraphArMetrics::POINT_COUNT> cells;
    std::atomic<bool> enabled{false};
};

//! Sends the timed points of this thread to `timings` (null: drops them) for
//! the lifetime of the scope. Nested scopes, e.g. a table function queried from
//! inside another one, restore the outer target when they end.
class GraphArTimingTarget {
public:
    GraphArTimingTarget(GraphArTimings* timings, ClientContext& context) : previous(GraphArTimings::Current()) {
        if (timings) {
            timings->Enable(context);
        }
        GraphArTimings::Current() = timings;
    }
    ~GraphArTimingTarget() { GraphArTimings::Current() = previous; }

    GraphArTimingTarget(const GraphArTimingTarget&) = delete;
    GraphArTimingTarget& operator=(const GraphArTimingTarget&) = delete;

private:
    GraphArTimings* previous;
};

//! Times a block as `point` of the current target of this thread. Nothing is
//! recorded when there is no target, profiling is off, or the block throws (the
//! target may already be destroyed by then).
class GraphArTimingScope {
public:
    explicit GraphArTimingScope(GraphArPoint point)
        : timings(GraphArTimings::Current()), point(point), exceptions(std::uncaught_exceptions()) {
        if (timings && timings->Enabled()) {
            start = TimePoint::Tick();
        } else {
            timings = nullptr;
        }
    }
    ~GraphArTimingScope() {
        if (timings && std::uncaught_exceptions() == exceptions) {
            timings->Record(point, start.ElapsedNanos());
        }
    }

    GraphArTimingScope(const GraphArTimingScope&) = delete;
    GraphArTimingScope& operator=(const GraphArTimingScope&) = delete;

private:
    GraphArTimings* timings;
    GraphArPoint point;
    int exceptions;
    TimePoint start;
};

//! A whole table-function callback: makes `timings` the target and times the
//! callback as `point`.
class GraphArStageScope {
public:
    GraphArStageScope(GraphArTimings& timings, GraphArPoint point, ClientContext& context)
        : target(&timings, context), scope(point) {}

    GraphArStageScope(const GraphArStageScope&) = delete;
    GraphArStageScope& operator=(const GraphArStageScope&) = delete;

private:
    GraphArTimingTarget target;
    GraphArTimingScope scope;
};

//! Times Init of a scan whose global state does all of its work in the
//! constructor. The points are kept here, then handed to the state with CopyTo.
class GraphArInitScope {
public:
    explicit GraphArInitScope(ClientContext& context)
        : target(&timings, context), scope(std::in_place, GraphArPoint::Init) {}

    //! Ends the Init scope and copies the points to the timings of the new global state.
    void CopyTo(GraphArTimings& state) {
        scope.reset();
        state = timings;
    }

    GraphArInitScope(const GraphArInitScope&) = delete;
    GraphArInitScope& operator=(const GraphArInitScope&) = delete;

private:
    GraphArTimings timings;
    GraphArTimingTarget target;
    std::optional<GraphArTimingScope> scope;
};

//! Adds the time of a block to a query-level metric (see ATTACH_METRIC), for
//! work that runs outside of a table-function operator.
class GraphArQueryTimer {
public:
    GraphArQueryTimer(ClientContext& context, const char* metric)
        : timer(QueryProfiler::Get(context).StartTimerInternal(metric)) {}

    GraphArQueryTimer(const GraphArQueryTimer&) = delete;
    GraphArQueryTimer& operator=(const GraphArQueryTimer&) = delete;

private:
    MetricsTimer timer;
};

//! Adds the timed points of the bind data and the global state to the scan.
void GraphArGetMetrics(TableFunctionGetMetricsInput& input);

//! The same, after the reader metrics of the shared chunk-based scanner.
void GraphArGetScanMetrics(TableFunctionGetMetricsInput& input);

//! Lists the query-level metrics in duckdb_available_metrics().
void GraphArRegisterMetrics(ExtensionLoader& loader);

}  // namespace duckdb

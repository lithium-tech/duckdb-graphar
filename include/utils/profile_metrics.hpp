#pragma once

#include <duckdb/function/table_function.hpp>
#include <duckdb/main/profiler/profiling_utils.hpp>
#include <duckdb/main/query_profiler.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iterator>
#include <mutex>
#include <string>

namespace GraphArMetrics {

// Every timed point of the extension, in the order it is reported. A new point
// is one line here.
//
// A point reports "<key>: <seconds>" and "<key>_count: <calls>", summed over all
// threads of the scan, so a parallel stage can take more time than the query.
// Times are inclusive: "stage.*" covers the whole callback, the other points
// are parts of it. "reader.*" and "get_count.*" are shared code and show up in
// whichever stage called them.
#define GRAPHAR_TIMED_POINTS(X)                         \
    X(Bind, "stage.bind")                               \
    X(LoadGraphInfo, "bind.load_graph_info")            \
    X(LoadEdgeInfo, "bind.load_edge_info")              \
    X(CatalogLookup, "bind.catalog_lookup")             \
    X(SetBindData, "bind.set_bind_data")                \
    X(ParseStatistics, "bind.parse_statistics")         \
    X(BindUsageAnalytics, "bind.usage_analytics")       \
    X(PushdownFilter, "stage.pushdown_filter")          \
    X(ExtractVids, "pushdown_filter.extract_vids")      \
    X(Cardinality, "stage.cardinality")                 \
    X(Statistics, "stage.statistics")                   \
    X(Init, "stage.init")                               \
    X(InitUsageAnalytics, "init.usage_analytics")       \
    X(CreateBaseReaders, "init.create_readers")         \
    X(SetFilter, "init.set_filter")                     \
    X(HopState, "init.hop_state")                       \
    X(EdgesCollection, "init.edges_collection")         \
    X(Bfs, "init.bfs")                                  \
    X(InitLocal, "stage.init_local")                    \
    X(CreateConnection, "init_local.create_connection") \
    X(CreateReaders, "init_local.create_readers")       \
    X(Execute, "stage.execute")                         \
    X(CheckNewFile, "execute.check_new_file")           \
    X(LockWait, "execute.lock_wait")                    \
    X(AcquirePath, "execute.acquire_path")              \
    X(GetRowsNum, "execute.get_rows_num")               \
    X(GetChunk, "execute.get_chunk")                    \
    X(MoveReaders, "execute.move_readers")              \
    X(NextVertex, "execute.next_vertex")                \
    X(CollectDst, "execute.collect_dst")                \
    X(ReadDegrees, "execute.read_degrees")              \
    X(NestedQuery, "reader.nested_query")               \
    X(GraphArGetChunk, "reader.graphar_get_chunk")      \
    X(ArrowToDuck, "reader.arrow_to_duck")              \
    X(FilterByRange, "reader.filter_by_range")          \
    X(ReadOffsets, "reader.read_offsets")               \
    X(EdgeChunkNum, "reader.edge_chunk_num")            \
    X(GetCount, "get_count.total")                      \
    X(GetCountRead, "get_count.read_files")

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

inline constexpr const char* ToString(Point point) { return POINT_KEYS[static_cast<size_t>(point)]; }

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
            start = Clock::now();
        } else {
            timings = nullptr;
        }
    }
    ~GraphArTimingScope() {
        if (timings && std::uncaught_exceptions() == exceptions) {
            timings->Record(point, std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count());
        }
    }

    GraphArTimingScope(const GraphArTimingScope&) = delete;
    GraphArTimingScope& operator=(const GraphArTimingScope&) = delete;

private:
    using Clock = std::chrono::steady_clock;

    GraphArTimings* timings;
    GraphArPoint point;
    int exceptions;
    Clock::time_point start;
};

//! A whole table-function callback: makes `timings` the target and times the
//! callback as `point`.
class GraphArStageScope {
public:
    GraphArStageScope(GraphArTimings& timings, GraphArPoint point, ClientContext& context)
        : target(&timings, context), scope(point) {}

private:
    GraphArTimingTarget target;
    GraphArTimingScope scope;
};

//! Locks a mutex; the wait is timed as execute.lock_wait.
class GraphArTimedLock {
public:
    explicit GraphArTimedLock(std::mutex& mutex_p) : mutex(mutex_p) {
        GraphArTimingScope wait(GraphArPoint::LockWait);
        mutex.lock();
    }
    ~GraphArTimedLock() { mutex.unlock(); }

    GraphArTimedLock(const GraphArTimedLock&) = delete;
    GraphArTimedLock& operator=(const GraphArTimedLock&) = delete;

private:
    std::mutex& mutex;
};

//! Adds the time of a block to a query-level metric (see ATTACH_METRIC), for
//! work that runs outside of a table-function operator.
class GraphArQueryTimer {
public:
    GraphArQueryTimer(ClientContext& context, const char* metric)
        : timer(QueryProfiler::Get(context).StartTimerInternal(metric)) {}

private:
    MetricsTimer timer;
};

void GraphArGetMetrics(TableFunctionGetMetricsInput& input);

//! Lists the query-level metrics in duckdb_metrics().
void GraphArRegisterMetrics(ExtensionLoader& loader);

}  // namespace duckdb

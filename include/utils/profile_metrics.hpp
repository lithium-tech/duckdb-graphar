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
#include <mutex>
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
//
// Files are read by DuckDB's own readers (reader.fetch, reader.open_offsets,
// reader.fetch_offsets) or by the GraphAr library (reader.read_file,
// reader.read_offsets, and counts.read_file on the Arrow backend). Every call
// into the library is timed with GraphArLibraryScope: as its own point and as
// part of "library.total", where a call inside another one is counted once.
#define GRAPHAR_TIMED_POINTS(X)                      \
    X(Bind, "stage.bind")                            \
    X(LoadGraphInfo, "bind.load_graph_info")         \
    X(LoadEdgeInfo, "bind.load_edge_info")           \
    X(CatalogLookup, "bind.catalog_lookup")          \
    X(LoadTables, "catalog.load_tables")             \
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
    X(BfsFind, "bfs.find_edges")                     \
    X(BfsReadEndpoint, "bfs.read_endpoint")          \
    X(BfsNextEdge, "bfs.next_edge")                  \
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
    X(ReadOffsets, "reader.read_offsets")            \
    X(OpenOffsets, "reader.open_offsets")            \
    X(FetchOffsets, "reader.fetch_offsets")          \
    X(ReadFile, "reader.read_file")                  \
    X(OpenFileSystem, "reader.open_file_system")     \
    X(Library, "library.total")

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

// Query-level metric "graphar.<key>": the time of the point, summed over the
// scans of the query.
const std::string& TimeMetric(size_t point);
// Query-level metric "graphar.<key>_count": the calls of the point in the query.
const std::string& CountMetric(size_t point);

// Query-level metrics outside of any timed point.
inline constexpr const char* ATTACH_METRIC = "graphar.attach";
inline constexpr const char* LOAD_TABLES_METRIC = "graphar.load_tables";
// Looking up entries of attached catalogs; the first lookup creates the tables.
inline constexpr const char* CATALOG_METRIC = "graphar.catalog";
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
//!
//! A table function that reports timings keeps one of these as a member of its
//! bind data (mutable: the planning callbacks get a const bind data) and one in
//! its global state, makes them the target of its callbacks with
//! GraphArStageScope, and passes both to GraphArReportTimings in get_metrics.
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

    //! Adds what was recorded since the last call to the query-level metrics
    //! graphar.<key> and graphar.<key>_count. Thread-safe: threads that report
    //! the same timings at once take turns.
    void ReportTo(ClientContext& context);

    //! Where the timed points of the current thread go (null: nowhere).
    static GraphArTimings*& Current() {
        thread_local GraphArTimings* current = nullptr;
        return current;
    }

private:
    void CopyFrom(const GraphArTimings& other);

    std::array<Cell, GraphArMetrics::POINT_COUNT> cells;
    std::atomic<bool> enabled{false};
    std::mutex reporting;
    //! Last values reported to the query-level metrics; guarded by `reporting`.
    std::array<int64_t, GraphArMetrics::POINT_COUNT> reported_nanos{};
    std::array<int64_t, GraphArMetrics::POINT_COUNT> reported_calls{};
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
    ~GraphArTimingScope() { Add(point); }

    GraphArTimingScope(const GraphArTimingScope&) = delete;
    GraphArTimingScope& operator=(const GraphArTimingScope&) = delete;

protected:
    //! Adds the time of this scope to `target`. The time is measured at the
    //! first call only.
    void Add(GraphArPoint target) {
        if (!timings) {
            return;
        }
        if (!measured) {
            measured = true;
            nanos = std::uncaught_exceptions() == exceptions ? start.ElapsedNanos() : -1;
        }
        if (nanos >= 0) {
            timings->Record(target, nanos);
        }
    }

private:
    GraphArTimings* timings;
    GraphArPoint point;
    int exceptions;
    TimePoint start;
    bool measured = false;
    int64_t nanos = 0;
};

//! Times a block as a call into the GraphAr library: as `point` and, when no
//! other library call encloses it on this thread, as library.total. The total
//! is the time spent inside the library; nested calls are not counted twice.
class GraphArLibraryScope : public GraphArTimingScope {
public:
    explicit GraphArLibraryScope(GraphArPoint point) : GraphArTimingScope(point), outermost(Depth()++ == 0) {}
    ~GraphArLibraryScope() {
        if (outermost) {
            Add(GraphArPoint::Library);
        }
        Depth()--;
    }

    GraphArLibraryScope(const GraphArLibraryScope&) = delete;
    GraphArLibraryScope& operator=(const GraphArLibraryScope&) = delete;

private:
    //! Number of library calls that enclose the current point of this thread.
    static int& Depth() {
        thread_local int depth = 0;
        return depth;
    }

    bool outermost;
};

//! Runs a call into the GraphAr library, timed as `point` (see GraphArLibraryScope).
template <typename Call>
decltype(auto) GraphArLibraryCall(GraphArPoint point, Call&& call) {
    GraphArLibraryScope timer(point);
    return call();
}

//! A whole table-function callback: makes `timings` the target and times the
//! callback as `point`.
class GraphArStageScope {
public:
    GraphArStageScope(GraphArTimings& timings, GraphArPoint point, ClientContext& context)
        : timings(timings), context(context), target(&timings, context), scope(std::in_place, point) {}
    ~GraphArStageScope() { scope.reset(); }

    GraphArStageScope(const GraphArStageScope&) = delete;
    GraphArStageScope& operator=(const GraphArStageScope&) = delete;

protected:
    //! Ends the callback and adds what it recorded to the query metrics
    //! graphar.<key> and graphar.<key>_count.
    void Finish() {
        scope.reset();
        // While the callback unwinds, its data may already be destroyed: a bind
        // hands its bind data over and fails before returning it.
        if (std::uncaught_exceptions() == 0) {
            timings.ReportTo(context);
        }
    }

private:
    GraphArTimings& timings;
    ClientContext& context;
    GraphArTimingTarget target;
    std::optional<GraphArTimingScope> scope;
};

//! A planning callback: bind, cardinality or statistics. Its points go to the
//! query metrics when the callback ends, because its scan may never run or run
//! in another statement: a prepared statement binds once and executes many
//! times. get_metrics still shows the points with the scan.
class GraphArPlanStageScope : public GraphArStageScope {
public:
    using GraphArStageScope::GraphArStageScope;
    ~GraphArPlanStageScope() { Finish(); }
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

//! For the get_metrics callback of a table function: shows the timed points of
//! the scan with its operator and adds them to the query-level metrics
//! graphar.<key>. `bind` holds the points of the planning callbacks (bind,
//! cardinality, statistics), `run` those of init and execute; either may be
//! null. The operator keeps one value per key, so the two are summed.
void GraphArReportTimings(TableFunctionGetMetricsInput& input, GraphArTimings* bind, GraphArTimings* run);

//! Lists the query-level metrics in duckdb_available_metrics().
void GraphArRegisterMetrics(ExtensionLoader& loader);

}  // namespace duckdb

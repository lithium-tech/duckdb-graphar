# Profiling metrics

The extension reports how long its own stages and steps take through DuckDB's
profiler. Metrics are collected only while profiling is enabled. The extension
has no setting of its own for this: the former `graphar_time_logging` option
and its stdout timer are gone.

## Reading the metrics

```sql
SET enable_profiling = 'json';   -- or 'text' / PRAGMA enable_profiling
SET profiling_coverage = 'ALL';  -- profiles ATTACH, PREPARE and other statements without a scan

SELECT count(*) FROM read_vertices('/abs/path/Git.graph.yaml', type = 'Person') WHERE id >= 0;

-- every metric the extension registers
SELECT * FROM duckdb_available_metrics() WHERE metric_name LIKE 'graphar.%';
```

Every metric key appears in two forms:

- **Operator extra info**, per table scan: `<key>` is the time in seconds and
  `<key>_count` is the number of calls. The text renderer shows these values in
  the box of the table scan operator; the JSON renderer shows them under
  `extra_info` of each operator.
- **Query-level metrics** `graphar.<key>` (time, seconds) and
  `graphar.<key>_count` (calls), summed over all scans of the query. The JSON
  renderer puts them in a top-level `graphar` object next to `optimizer` and
  `planner`, nested by key: `graphar.stage.bind` is under
  `"graphar": {"stage": {"bind": ...}}`. The text renderer does not print
  query-level metrics. In C++ they are available through
  `QueryProfiler::GetFinalizedProfileUnderLock`.

A `count(*)` over `read_vertices` or `read_edges` without a filter is answered
from count files and opens no data file. Add a filter such as `WHERE id >= 0` to
see the reading stages.

### Semantics

- Times are inclusive (the callback or block and everything inside it), in
  seconds, with a matching `<key>_count`. `stage.*` covers a whole callback;
  the other keys are parts of those stages.
- Counters are shared by all threads of a scan, so a parallel stage reports the
  sum over the threads and can exceed the time of the query.
- `library.total` is the time spent inside the GraphAr library. A library call
  nested inside another one is counted once.
- A callback's points are reported only for what happened since the previous
  report, so repeated calls from different threads do not double count.

## Metric keys

### Stages (one per table-function callback)

| Key | What it measures |
|---|---|
| `stage.bind`, `stage.cardinality`, `stage.statistics` | Planning callbacks of the function |
| `stage.init` | Global-state creation |
| `stage.init_local` | Per-thread state creation |
| `stage.execute` | One `Execute` call; summed over all calls of all threads |

### Planning

| Key | What it measures |
|---|---|
| `bind.load_graph_info` | Loading `*.graph.yaml` and the referenced YAML files (GraphAr library) |
| `bind.load_edge_info` | Loading an `EdgeInfo` from `edgePath=` in `read_hop` / `read_hop_filtered` (library) |
| `bind.catalog_lookup` | Looking up a table in an attached catalog (hop functions, `shortest_path` by table name) |
| `catalog.load_tables` | Creating the tables of an attached catalog on first access; recorded in the scan whose bind triggered it |
| `bind.set_bind_data` | Filling bind data: columns, types, counts |
| `bind.parse_statistics` | Parsing column statistics YAML from the graph's `extra_info` |
| `bind.usage_analytics`, `init.usage_analytics` | Sending a usage-analytics event |

### Scan execution

| Key | What it measures |
|---|---|
| `execute.acquire_task` | Taking the next task from the partition queue, including waiting and mapping CSR ranges (in hop scans also the root phase) |
| `execute.prepare_task` | Splitting a file into tasks at row-group boundaries; in hop scans that read no data file, splitting a partition into row-count tasks |
| `execute.prune_task` | Rejecting row groups by Parquet statistics |
| `execute.start_task`, `execute.read_task`, `execute.reset_task` | Start, read and end of a scan task |
| `execute.open_file` | Opening a data Parquet file (metadata), wherever it happens: pruning, splitting, probing a batch boundary or reading |
| `execute.read_chunk` | Reading a slice of a property group, including creating the cursor (the Arrow backend reads the whole file there) |
| `reader.fetch` | Fetching a batch from DuckDB's Parquet reader or the CSV stream |
| `execute.filter` | Pushed-down filters, excluded vertices and the multi-column predicate (in hop scans also the parts of it applied per property group) |
| `execute.collect_neighbors` | Collecting the next frontier of a hop scan |
| `execute.read_degrees` | Computing degrees from CSR offsets in `degree` |

### Library and readers

| Key | What it measures |
|---|---|
| `init.create_readers` | Creating offset readers in `degree`; they are created lazily per worker, so the point is recorded within `stage.execute` |
| `init.edges_collection`, `init.bfs`, `bfs.find_edges`, `bfs.read_endpoint`, `bfs.next_edge` | `shortest_path`: edge collections and the bidirectional BFS through the library |
| `counts.read_file` | Opening and reading a count file (vertex or edge count). One point for both; the open is not timed separately |
| `reader.open_offsets`, `reader.fetch_offsets` | CSR offsets through DuckDB's Parquet reader: opening the file and fetching batches |
| `reader.read_offsets` | CSR offsets through the GraphAr library (Arrow backend or non-Parquet files) |
| `reader.read_file` | Reading a whole data file through the library (Arrow backend) |
| `reader.open_file_system` | Creating the GraphAr/Arrow file system; outside `counts.read_file` |
| `reader.arrow_to_duck` | Converting an Arrow table to a `DataChunk` |
| `library.total` | All time inside the GraphAr library |

### Query-level metrics outside scans

| Key | What it measures |
|---|---|
| `graphar.attach` | `ATTACH` of a GraphAr graph |
| `graphar.load_tables` | Creating the tables of an attached catalog |
| `graphar.catalog` | Looking up entries of an attached catalog; DuckDB callbacks run in `GraphArTableSet::Scan` are excluded |

## Backends

With the native Parquet reader (the default) the library only loads graph
metadata; data files, CSR offsets and (for Parquet relations) count files are
read by DuckDB. `library.total` then covers roughly `bind.load_graph_info`.

With `graphar_internal_reader_type = 'arrow'` the library also reads data
(`reader.read_file`), count files and offsets; `counts.read_file` and
`reader.read_offsets` then count towards `library.total`. DuckDB reports no I/O
at all in that mode (`io.total_bytes_read` is 0), so the `graphar.*` metrics are
the only visibility into reading.

## Things to keep in mind

- **Prepared statements.** Bind, cardinality and statistics are reported to the
  query-level metrics when the callback ends, so a prepared statement's bind
  time belongs to `PREPARE`, not to the first `EXECUTE`. The scan's operator
  extra info still lists the bind points of its bind data on every `EXECUTE`.
- **Scans that never run.** Run-time points reach a report only when DuckDB
  calls `get_metrics` as the scan finishes. A scan whose pipeline never starts
  reports none.
- **Several threads and `extra_info`.** DuckDB keeps the operator extra info of
  the last thread that flushed it. The extension writes the shared sums, but
  under a race the value can be a slightly earlier snapshot than the
  query-level metric.
- **`tracked_metrics`.** Collection is not controlled by it: points are recorded
  whenever profiling is on. The setting only decides which query-level metrics
  are shown.
- **Memory.** Each table of an attached graph keeps the empty timing storage of
  its bind data, about 3.3 KB.

## Implementation

- `include/utils/profile_metrics.hpp`: the list of points (`GRAPHAR_TIMED_POINTS`,
  one line per point), the `GraphArTimings` counters and the scopes.
- `src/functions/table/profiler_metrics.cpp`: reporting and metric registration.
- Recording uses scopes that write to a thread-local target:
  `GraphArStageScope` for run-time callbacks, `GraphArPlanStageScope` for
  planning callbacks, `GraphArInitScope` for scans that do their work in the
  global-state constructor, and `GraphArLibraryScope` / `GraphArLibraryCall` for
  calls into the GraphAr library. `GraphArQueryTimer` records work outside an
  operator (`ATTACH`, catalog).
- A function keeps a `GraphArTimings timings` member in its bind data
  (planning) and global state (or in `GraphScanLayout` for the shared scanner),
  sets them as targets with the scopes, and passes both to
  `GraphArReportTimings(input, bind, run)` from its own `get_metrics`. Scanner
  functions use `GraphScanLocal::GetScanMetrics<BindData, Global>`, which also
  adds the reader metrics (rows, row groups, bytes).
- To add a point: add a line to `GRAPHAR_TIMED_POINTS` and place a
  `GraphArTimingScope timer(GraphArPoint::X);` in the block to measure.
- Tests: `test/cpp/table_functions/test_profile_metrics.cpp`
  (`unittest_graphar "[graphar_profile]"`).

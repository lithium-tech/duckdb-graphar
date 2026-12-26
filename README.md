> **Disclaimer:**  This extension is currently in an **experimental state**.
> While functional, it may contain unstable features, unexpected behavior, or breaking changes in future releases.
> Use with appropriate caution in non-production environments.

# DuckDB <img src="docs/logo.png" alt="DuckDB-GraphAr" width="28" height="28"/> GraphAr

A [DuckDB](https://duckdb.org/) extension that enables reading data stored in the
[Apache GraphAr](https://graphar.apache.org) format.
It exposes vertex and edge tables to SQL, including projection and filter
pushdown for edge scans, and specialized graph traversal functions.
See the [function reference](docs/functions.md) for call forms, traversal
semantics, and query examples.

## DeepWiki

A high-level introduction to the DuckDB GraphAr extension, explaining its architecture and key components, as well as a description of the overall system design, major subsystems, and how they integrate to enable SQL querying of Apache GraphAr data through DuckDB is contained in the [DeepWiki](https://deepwiki.com/lithium-tech/duckdb-graphar)

## Dependencies

This extension requires the following dependencies:

- [DuckDB](https://duckdb.org) - An in-process SQL OLAP database management system.
- [Apache GraphAr](https://graphar.apache.org/) - An open source, standard data file format for graph data storage and retrieval.
- [Apache Arrow](https://arrow.apache.org) - A cross-language development platform for in-memory data.

## SAST Tools

- [Cppcheck](https://cppcheck.sourceforge.io/) - static analysis tool for C/C++ code
- [PVS-Studio](https://pvs-studio.com/pvs-studio/?utm_source=website&utm_medium=github&utm_campaign=open_source) - static analyzer for C, C++, C#, and Java code.

## Building From Source

```shell
# Clone the repo and its dependencies
git clone --recurse-submodules git@github.com:lithium-tech/duckdb-graphar.git
```

Initialize submodules before building:

```shell
git submodule update --init --recursive
```

Release and debug builds require the official DuckDB release pinned by
`DUCKDB_RELEASE_TAG` and `DUCKDB_RELEASE_COMMIT` in the Makefile. The checked-in
submodule must point at that commit and its tracked source files must be
unchanged. Build from a Git checkout with initialized submodules, not a source
tarball without Git metadata. The release check does not require a local tag.
When changing the release with `scripts/change-duckdb.sh`, update the Makefile
release tag and commit together with the submodule revisions.

Build the extension:

```shell
make release
```

For a debug build:

```shell
make debug
```

## Run the extension

After building, the `duckdb` binary (with the extension statically linked) is
produced at `build/release/duckdb`. Launch it and attach to a GraphAr graph
directory to query its vertex/edge tables:

```bash
./build/release/duckdb -c "attach '/path/to/Graph.yaml' (type duckdb_graphar); select * from person limit 20;"
```

The `data/` directory is not tracked in full; the source datasets must be
converted to GraphAr format before use. Run the same scripts as CI after
`make release` to install the GraphAr CLI and generate the fixtures:

```bash
# Install the GraphAr CLI (builds against the locally built arrow/graphar)
./scripts/install-cli.sh

# Generate the GraphAr graphs into data/<graph>/graphar/
./scripts/generate-graphar-data.sh
```

After running these, example graphs are available under
`data/<graph>/graphar/` (e.g. `data/snap-musae-github/graphar/Git.graph.yaml`).

The following graphs are produced:

- `data/snap-musae-github` — the full GitHub dataset: 37,700 vertices and
  289,003 edges in a **single chunk** (chunk sizes exceed the data size).
- `data/snap-musae-github-csv` — the same data, stored with CSV (instead of
  parquet) file type.
- `data/snap-musae-github-multichunk` — a small **multichunk** graph (3,789
  vertices, 2,560 edges) derived from `data/snap-musae-github` by keeping a
  contiguous vertex window. It uses `vertex_chunk_size: 64` and
  `edge_chunk_size: 256`, so vertex data spans 60 chunks and edge adj_lists are
  split across the 60 source-vertex chunks. Its purpose is to exercise
  cross-chunk reads (see `test/sql/graphar/multichunk.test`).

## Querying edges and neighborhoods

After attaching a graph, use ordinary SQL joins and filters on its tables.
The edge scanner uses GraphAr adjacency layouts and CSR offsets for recognized
endpoint restrictions, including applicable runtime JOIN filters from DuckDB.
It can select source- or destination-aligned layouts when available.

Use `read_edges` for ordinary edge queries (including one-hop neighbors),
`two_hop` for topology-only two-hop neighborhoods, and `read_hop_filtered`
with `edge_filter` for traversal predicates. The latter two return edge
neighborhoods, not individual two-edge paths per root. `read_hop` uses the same
scanner with properties. All hop functions accept `direction` and `excluded_vids`;
`read_hop_filtered` requires an explicit traversal predicate.

See [the function reference](docs/functions.md#read_edges) for details and
limitations, including SQL examples for batched joins and vertex exclusion.
Actual pruning depends on the DuckDB plan and the available GraphAr layout;
no particular speedup is implied.

### Data reader selection

```sql
SET graphar_internal_reader_type = 'auto'; -- default
```

`auto` uses DuckDB for Parquet and GraphAr/Arrow for other data formats;
`arrow` selects GraphAr/Arrow; `duckdb` requires Parquet, except for the
explicit CSV topology path in `two_hop`. The shared scanner used by vertex,
edge and hop functions selects the backend per projected physical group.
Parquet data and CSR offsets use DuckDB's native single-file reader in the
executing query context. In `auto`, binary counts use DuckDB's filesystem for
relations with Parquet property groups or Parquet adjacency lists, and
GraphAr/Arrow otherwise.
Explicit modes select their corresponding count filesystem. Graph metadata and
non-Parquet offset files use GraphAr/Arrow.

See [edge cardinality and optional totals](docs/functions.md#optional-edge-cardinality-metadata)
for planning costs and metadata that avoids cold partition count reads.

See [scan execution and memory](docs/functions.md#read_edges) for memory accounting
and scan constraints.

GraphAr data must be valid and remain unchanged for the lifetime of the bound
or attached snapshot. The extension uses GraphAr format guarantees, including
consistent chunk lengths, non-null in-domain topology IDs and non-negative,
monotone CSR offsets. It is not a GraphAr dataset validator.

**Security:** GraphAr SDK metadata and compatibility reads may bypass DuckDB's
filesystem restrictions. Do not rely on DuckDB's external-access settings or
filesystem allowlists to isolate untrusted SQL using this extension.

For remote graphs, configure both clients as
required by the [S3 guide](docs/s3.md).

## S3

See [docs/s3.md](docs/s3.md) for S3-backed graphs: Arrow credentials,
TLS configuration, and DuckDB's separate `httpfs` access.

## Telemetry

The extension attempts to log product-usage events (e.g. graph attach/detach
and graph read operations) to JSONL files. Telemetry is enabled by default;
there is no SQL setting to disable it. Event delivery is best-effort. The JSONL
spool directory and rotation behavior are controlled by these `SET` options:

- `graphar_pua_sink_jsonl_file_path` - output directory for the JSONL files.
- `graphar_pua_sink_jsonl_file_rotation_size_bytes` - file segment size (default 16 MB).
- `graphar_pua_sink_jsonl_file_rotation_interval_seconds` - file segment age (default 24 h).

```sql
SET graphar_pua_sink_jsonl_file_path = '/path/to/analytics';
```

These options are read lazily at the first telemetry event (the first graph
attach or read), so you can `SET` them any time before performing the first
graph operation in that connection. Each connection owns its analytics
tracker and its sink instances. Its effective settings are fixed at its first
telemetry event. Session-local overrides do not affect other connections;
database-global defaults follow DuckDB's normal settings scope. The existing JSONL
protocol and rotation settings are used, with a separate tracker identifier
and spool stream for each connection.

## Running tests

The extension provides [SQLLogicTests](https://duckdb.org/dev/sqllogictest/intro.html)
under `test/sql/`, Catch2 tests under `test/cpp/`, and standalone algorithm
suites under `test/standalone/`. Generate the GraphAr fixtures as described
above before running the SQL and C++ integration tests:

```bash
make test-sql-release   # SQL tests (test/sql/)
make test-unit-release  # C++ unit tests (test/cpp/, including analytics)
```

When building with CMake directly, both suites are gated by two options:
`-DBUILD_UNITTESTS` (DuckDB's own, for the SQL-test runner) and
`-DBUILD_EXTENSION_UNIT_TESTS` (for the extension's C++ unit-test binary).
Both default to enabled via the Makefile.

The standalone CSR range and frontier tests under `test/standalone/`
are also built when extension unit tests are enabled. Run the existing
executables directly from an already built release tree (as CI does):

```bash
./build/release/extension/duckdb_graphar/test/cpp/graphar_adjacency_ranges_test
./build/release/extension/duckdb_graphar/test/cpp/graphar_hop_frontier_test
```

## Benchmarking

See [benchmarking queries](docs/benchmarks.md) for performance measurement.

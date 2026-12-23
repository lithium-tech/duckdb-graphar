# C++ unit tests (Catch2)

This directory holds the extension's [Catch2](https://github.com/catchorg/Catch2) tests.
`unittest_graphar` covers graph operations and attached catalogs;
`unittest_product_usage_analytics` covers analytics output. The standalone
CSR/range and frontier suites live under `test/standalone/`.

- `table_functions/` — tests for the read_vertices / read_edges / hop /
  shortest_path table functions.
- `storage/` — tests for the graphar schema / storage layer.
- `analytics/` — analytics output tests.
- `fixture/` — shared helpers that generate temporary GraphAr graphs
  (CSV / Parquet) used by the tests.

The graph test binary links directly against `duckdb_static` + the generated extension
loader + the extension's static archive.

Run them with:

```bash
make test-unit           # release (default)
make test-unit-debug     # debug build
```

or invoke the binary directly:

```bash
./build/release/extension/duckdb_graphar/test/cpp/unittest_graphar
```

See [SQL tests](../README.md) for the end-to-end suite.

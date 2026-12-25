# Function index

## Scalar Functions

- `duckdb_graphar_finalize_s3() → BOOLEAN` — process-wide S3 finalization.
  See the [S3 lifecycle guide](s3.md#7-finalize-arrow-s3-before-process-shutdown).

## Table Functions

| Function | Description |
|---|---|
| [read_vertices](#read_vertices) | Returns vertices of a given type |
| [read_edges](#read_edges) | Returns edges of a given relationship |
| [degree](#degree) | Returns vertex in/out degrees |
| [two_hop](#two_hop) | Returns the topology of a two-hop edge neighborhood |
| [read_hop](#read_hop) | Returns a two-hop edge neighborhood with properties |
| [read_hop_filtered](#read_hop_filtered) | Returns a two-hop edge neighborhood with a traversal predicate |
| [shortest_path](#shortest_path) | Returns the shortest path between two vertices |
| [graphar_info](#graphar_info) | Returns extension build information |

### read_vertices

#### Signatures
```sql
TABLE read_vertices(VARCHAR graph_path, type VARCHAR);
```

#### DESCRIPTION
Reads and returns a vertex table from a GraphAr dataset.

`graph_path` - Path to the GraphAr YAML schema file describing the graph. \
`type` - The name of the vertex type to load (as defined in the schema).

The function returns `_graphArVertexIndex` (`BIGINT`) and the vertex properties.
The internal GraphAr ID is distinct from any application key stored as a property.
The shared scanner supports projection and native filter pushdown, including
applicable runtime JOIN filters. VID predicates restrict physical vertex ranges
directly; the VID is generated from the physical position without reading a
property file. Predicate groups are read before output-only groups. Application
keys are properties, not indexed GraphAr IDs.

#### Examples
```sql
SELECT *
FROM read_vertices('data/snap-musae-github/graphar/Git.graph.yaml', type='Person');
-- Internal vertex ID and all vertex properties.
```

### read_edges

#### Signature

```sql
TABLE read_edges(VARCHAR graph_path, src VARCHAR, type VARCHAR, dst VARCHAR);
```

#### Description

Returns the edges of a relationship in a GraphAr dataset. `graph_path` is the
GraphInfo YAML path; `src`, `type`, and `dst` are named arguments identifying
its source vertex type, edge type, and destination vertex type. The vertex
types may differ.

Each row represents one stored edge, with `_graphArSrcIndex` and
`_graphArDstIndex` (`BIGINT`) and the declared edge properties. Parallel edges
are retained. Internal vertex IDs belong to their respective vertex types;
they are not necessarily the application's vertex keys.

The same scan implementation is used when querying an edge table from an
attached GraphAr catalog.

#### Filtering and physical access

- Projection pushdown reads the columns required by the output and pushed-down
  predicates, including predicate-only columns.
- Recognized VID predicates (equality, constant `IN`, comparisons and ranges,
  conjunctions/disjunctions, and supported forms of the built-in `list_contains`)
  can narrow the physical scan. Unrecognized forms do not narrow the VID domain.
- The planner chooses an available `ordered_by_source`, `ordered_by_dest`,
  `unordered_by_source`, or `unordered_by_dest` adjacency layout using the
  endpoint constraints. Ordered layouts support CSR range selection;
  unordered layouts allow whole vertex partitions to be skipped.
- Static and runtime JOIN filters supplied by DuckDB are considered at scan
  initialization. Published Bloom and prefix-range filters can further restrict
  candidate VIDs when applicable. These are conservative restrictions, not a
  substitute for the JOIN. DuckDB's execution plan determines whether a usable
  runtime filter is available; `IN (SELECT ...)` does not guarantee exact VID
  selection at the storage layer.
- Native pushed-down predicates are evaluated by DuckDB's vectorized filtering
  machinery. Output-only property data cursors are opened lazily after a window
  has surviving rows.

Layout selection uses the VID domain to estimate selectivity, then runtime
membership and whether the layout is ordered.
With `preserve_insertion_order=true`, batches follow partition, file and
physical row order within the chosen layout. Use `ORDER BY` to guarantee a
specific result order across layouts or plans.

Parquet reads use DuckDB's native single-file reader in the executing query
context. Projected columns are matched by name. Physical row ranges and
exact-type scalar statistics can exclude whole row groups; decoding within a
selected group may extend beyond the CSR selection. Floating-point and nested
statistics are not used for this pruning. For selectively materialized groups,
the scan can tighten an optional runtime filter on `file_row_group_number`
as the required physical rows advance. Query results do not depend on whether
DuckDB applies this optional pruning; prefetch may already have read data.
Physical bounds use exact counts. Without row-group geometry, data scans
retain their requested row bounds and sequential CSR reads use native EOF.

The native adapter uses internal [DuckDB C++ interfaces](https://duckdb.org/docs/stable/clients/cpp)
for the pinned DuckDB release. Single-file partition statistics describe ordered
physical row groups with indices matching `file_row_group_number` when available.
Pruning and splitting require geometry covering the requested ranges. Native
batches arrive in increasing physical row order; an empty batch denotes cursor
exhaustion.

The optional `statistics` value in GraphInfo `extra_info` is a YAML sequence
of relation-to-column mappings. For example, the value can contain:

```yaml
- Person:
    age:
      min: 0
      max: 120
```

Integer min/max statistics must conservatively bound all non-NULL values.
Floating-point YAML bounds are not exported. Files can be split at row-group
boundaries shared by projected groups when more parallelism is needed; this
may open output-group metadata before reading their data.
Arrow reads materialize a projected file table. The explicit CSV topology path
in `two_hop` uses a streaming DuckDB query with file-level parallelism owned by the outer scan.

Full and selective scans prepare data incrementally. Unfiltered `COUNT(*)` and
queries without physical projected or predicate columns can use count metadata
without reading topology or property files. Conservative pruning may read more
data than exact membership selection.

Extension-owned scalable graph state and scan chunks use DuckDB's buffer
allocator but are not independently spillable. GraphAr SDK and Arrow allocations
are not fully accounted for by DuckDB. Schema and native filter metadata also
consume memory. DuckDB's memory limit is not a strict per-query or process-wide
byte budget.

GraphAr files must remain unchanged while attached or in use by a prepared
statement. Reattach or rebind after replacing files.

Attached table names must be unique under DuckDB's
case-insensitive name lookup. A duplicate generated name rejects catalog table
loading as a whole; with lazy loading this may first be reported on catalog
access rather than at `ATTACH`. A view cannot replace an existing table or view;
`CREATE VIEW IF NOT EXISTS` is a no-op on an existing, committed name.
New views can be created only in autocommit mode. They are published on commit
and discarded on rollback; a concurrent creation of the same name is a
transaction conflict. Committed views are visible to subsequent catalog lookups
(including from already active transactions); the GraphAr catalog does not
provide MVCC for view DDL. Replacement, alteration and dropping are not supported.
For transactional view DDL, create views in a regular DuckDB catalog over the
attached GraphAr tables.

Without edge-count metadata, planning reads the vertex count of the first
available adjacency layout and its edge count if it has exactly one partition.
An empty layout has zero edges. For a multi-partition layout, cardinality stays
unknown until a full layout is counted during execution. DuckDB uses its own
fallback estimate in that case. Publish declared totals for large graphs to
give the optimizer an estimate without count-file I/O.
Catalog storage information (`duckdb_tables().estimated_size`) reports a
declared or computed total, or NULL when unknown, without initiating reads.
Counts are emitted through metadata-only scan tasks, preserving pushed predicate
semantics.

#### Optional edge cardinality metadata

Declare edge totals in the graph YAML's `extra_info` sequence using the
extension-specific key `graphar_duck.edge_counts.v1`:

```yaml
extra_info:
  - key: graphar_duck.edge_counts.v1
    value: |-
      [
        ["Person", "knows", "Person", 13],
        ["Person", "likes", "Post", 0]
      ]
```

The JSON string contains `[source type, edge type, destination type, count]`
records. Labels are case-sensitive strings; counts are non-negative signed
64-bit integers. The `graphar_duck.edge_counts.v1` key must occur at most once
in `extra_info`. Missing metadata, unsupported versions, malformed or duplicate
relation records use the bounded planning path for the affected relation.

Publish totals from the completed graph, not input rows before import; keep
metadata consistent with the read-only snapshot. Declared totals avoid cold
partition count reads for cardinality estimation. Declared totals are estimates,
not upper bounds. Once a complete adjacency layout has been counted, its
physical total replaces the estimate and provides an upper bound.

DuckDB profiling reports candidate rows, the selected layout and reader, and
native Parquet metrics. `row_groups_scanned` counts reader work, including CSR
and repeated reads; `total_row_groups_to_scan` reports the initial selected
groups of opened cursors when covering physical geometry is available at
cursor initialization, otherwise the native reader's reported planned count.
`bytes_scanned` reports compressed Parquet column data processed by native
readers, not total physical I/O. It excludes SDK metadata, count files
and Arrow reads. Candidate rows are not decoded rows or physical bytes.

The extension's own timing points (`stage.*`, `bind.*`, `execute.*`, `reader.*`,
`counts.*`, `library.total`, and the query-level `graphar.*` metrics) are
documented in the [profiling metrics guide](metrics.md).

#### Examples

```sql
SELECT *
FROM read_edges('data/snap-musae-github/graphar/Git.graph.yaml',
                src='Person', type='knows', dst='Person');

-- Outgoing edges of selected vertices.
SELECT _graphArSrcIndex, _graphArDstIndex
FROM read_edges('data/snap-musae-github/graphar/Git.graph.yaml',
                src='Person', type='knows', dst='Person')
WHERE _graphArSrcIndex IN (1, 10, 42);

-- Incoming edges; use the destination layout when selected and available.
SELECT _graphArSrcIndex, _graphArDstIndex
FROM read_edges('data/snap-musae-github/graphar/Git.graph.yaml',
                src='Person', type='knows', dst='Person')
WHERE _graphArDstIndex = 42;
```

The following attached-table example selects a batch of vertices and preserves
roots with no matching neighbors. The example uses GraphAr IDs directly;
application keys can first be mapped to IDs using the attached vertex table.

```sql
ATTACH 'data/snap-musae-github/graphar/Git.graph.yaml'
AS git (TYPE duckdb_graphar);

WITH basis(vid) AS (VALUES (1::BIGINT), (10::BIGINT), (42::BIGINT)),
     neighbors AS (
         SELECT _graphArSrcIndex AS src, _graphArDstIndex AS dst
         FROM git.main.Person_knows_Person
         WHERE _graphArSrcIndex IN (SELECT vid FROM basis)
     )
SELECT b.vid, n.dst
FROM basis b
LEFT JOIN neighbors n ON b.vid = n.src;
```

Put neighbor predicates inside `neighbors` (or in the appropriate JOIN
condition) if roots with no qualifying neighbors must remain in the output.
For incoming neighbors, use `_graphArDstIndex` as the constrained endpoint and
join key instead. The physical scan can use a runtime filter when DuckDB
provides one.

### degree

#### Signatures
```sql
TABLE degree(VARCHAR graph_path, src VARCHAR, type VARCHAR, dst VARCHAR);
```

#### DESCRIPTION
Returns the in-degree and out-degree of every vertex of the given source vertex type, computed directly from the edge adjacency-list offset (CSR) files.

`graph_path` - Path to the GraphAr YAML schema file describing the **graph**. \
`src` - The name of the source vertex type. \
`type` - The name of the edge type to load (as defined in the schema). \
`dst` - The name of the destination vertex type.

The function returns one row per vertex with three columns:

| Column               | Type     | Description                                            |
|----------------------|----------|--------------------------------------------------------|
| `_graphArVertexIndex`| `BIGINT` | The vertex id                                          |
| `out_degree`         | `BIGINT` | Out-degree; `NULL` if the edge has no `ordered_by_source` adj-list |
| `in_degree`          | `BIGINT` | In-degree; `NULL` if the edge has no `ordered_by_dest` adj-list or connects different vertex types |

The result is indexed by the source vertex type's VID domain. For an edge
connecting different vertex types, destination VIDs refer to different
vertices, even when both domains have the same size. `in_degree` is therefore
`NULL` for that relationship. Recognized constant VID
filters restrict the requested vertex ranges. Parquet offsets support native
physical-row selection in `auto` and `duckdb` modes. Degree scans with
Arrow-backed offsets use one worker and may read a touched file in full.
Projection pushdown avoids computing degree columns not needed by the query.

#### Examples
```sql
SELECT *
FROM degree('data/snap-musae-github/graphar/Git.graph.yaml', src='Person', type='knows', dst='Person');
-- One row per vertex: _graphArVertexIndex, out_degree, in_degree

SELECT _graphArVertexIndex, out_degree
FROM degree('data/snap-musae-github/graphar/Git.graph.yaml', src='Person', type='knows', dst='Person')
WHERE _graphArVertexIndex = 42;
-- Out-degree of vertex 42

SELECT max(out_degree)
FROM degree('data/snap-musae-github/graphar/Git.graph.yaml', src='Person', type='knows', dst='Person');
-- Maximum out-degree among all vertices
```

### two_hop

#### Call forms

```sql
-- GraphInfo YAML; dst defaults to src.
two_hop(graph_path, src='Person', type='knows', vid=42)
two_hop(graph_path, src='Person', type='knows', dst='Person', vids=[1, 10])
-- EdgeInfo YAML (preferred direct-edge syntax).
two_hop(edgePath=edge_path, vid=42)
-- Attached edge table.
two_hop(edge_table_name, catalog='git', vids=[1, 10])
```

#### Description

Returns the two-hop **edge neighborhood** of one or more root vertices.
The input relationship must have the same source and destination vertex type
and an ordered adjacency list for the requested direction. The result contains only
`_graphArSrcIndex` and `_graphArDstIndex`, both `BIGINT`.

The root selector is shared by the hop functions: `vid` is a `BIGINT`, and
`vids` is a `LIST(BIGINT)` with no NULL elements. Supply either one;
if both are non-NULL, `vids` takes precedence. All three hop functions deduplicate
roots, and an empty list returns no rows.

`direction` defaults to `out` (`ordered_by_source`); `in` uses
`ordered_by_dest`. The returned columns always represent the original directed
edge. `excluded_vids` is an optional `LIST(BIGINT)` without NULL elements.
Excluded vertices are removed from the root set and cannot be reached or
expanded in either phase. The mask applies to both endpoints of every
returned edge.

The traversal has two phases:

1. Return eligible edges incident in the requested direction to all roots and
   collect their distinct opposite endpoints.
2. Exclude the roots from that set and expand the remaining vertices in the
   same direction.

Each expanded vertex is visited once. Self-loops, cycles and parallel edges
are retained in the returned edge multiset, but do not cause repeated
expansion of a vertex. The second phase does not expand its destinations again.
An out-of-domain root selected for expansion causes an error. There is no
guaranteed traversal row order.

**This is not a table of length-two paths.** Each row is a single stored edge,
not a `(root, intermediate, target)` triple. Multiple roots share the same
second-hop frontier. For example, with edges `A → C`, `B → C`, `C → D`, roots
`[A, B]` return those three edges, not two copies of `C → D`. Passing all
vertices as roots does not compute all two-hop paths: the second frontier is
empty after excluding the roots. To compute per-root paths, use an edge
self-join (see below).

An outer `WHERE` filters the returned edges; it does not change this traversal.
Use [read_hop_filtered](#read_hop_filtered) for constraints that must affect
which neighbors are expanded.

#### Examples

```sql
SELECT *
FROM two_hop(edgePath='data/snap-musae-github/graphar/Person_knows_Person.edge.yaml',
             vid=42);

SELECT *
FROM two_hop('data/snap-musae-github/graphar/Git.graph.yaml',
             src='Person', type='knows', vids=[1, 10]);

-- After attaching the graph as git.
SELECT * FROM two_hop('Person_knows_Person', catalog='git', vid=42);
```

The positional EdgeInfo path form (`two_hop(edge_path, vid=42)`) is also supported.
If `catalog` is omitted when using a table name, normal catalog lookup is used.

### read_hop

#### Call forms

```sql
read_hop(graph_path, src='Person', type='knows', vid=42)
read_hop(edgePath=edge_path, vids=[1, 10])
read_hop(edge_table_name, catalog='git', vid=42)
```

#### Description

Returns the same two-hop edge neighborhood as `two_hop`, including edge
properties, using the shared scanner. Use `read_edges` with an endpoint VID
predicate when only immediate neighbors are required. The direction, mask,
root selection and ordered-adjacency requirements are the same as for `two_hop`.
The graph-path form defaults `dst` to `src`. The `vid`/`vids` selector and
positional EdgeInfo compatibility form are as described above.

`WHERE` is applied to the returned rows, not to the frontier. For a predicate
that must restrict traversal itself, use `read_hop_filtered` with an explicit
`edge_filter`.

#### Example

```sql
SELECT *
FROM read_hop('data/snap-musae-github/graphar/Git.graph.yaml',
              src='Person', type='knows', vid=42)
WHERE _graphArDstIndex <> 100;
```

### read_hop_filtered

#### Call forms

```sql
read_hop_filtered(graph_path, src='Person', type='knows', vid=42,
                  edge_filter='SQL boolean expression')
read_hop_filtered(edge_table_name, catalog='git', vids=[1, 10],
                  edge_filter='SQL boolean expression')
```

#### Description

Returns the same kind of two-hop edge neighborhood as `two_hop`, including
edge properties. The direction, mask and ordered-adjacency requirements are
the same as for `two_hop`. The graph-path form accepts `dst` (default: `src`).
The root selector is the same as for `two_hop`. The positional EdgeInfo path compatibility
form is also accepted via the table/path overload when `catalog` is omitted;
there is no separate `edgePath=` overload for `read_hop_filtered`.

`edge_filter` is a required non-NULL `VARCHAR` argument. It contains a
scalar SQL boolean expression over edge columns, bound once during function
binding. Subqueries, parameter placeholders, aggregate/window expressions and
correlated references are not supported inside this expression.

The predicate is evaluated on candidate edges of **both** hops. Only
qualifying first-hop edges contribute opposite endpoints to the second frontier;
roots are excluded from that frontier as in `two_hop`.
An outer `WHERE` is an ordinary result filter and does not
change which vertices are expanded, independently of optimizer pushdown.

Omitting `edge_filter` or setting it to `NULL` is a binding error. Use
`read_hop` for an unfiltered traversal.

#### Examples

```sql
-- Exclude a small set of vertices from the induced traversal subgraph.
-- Both endpoints must be allowed, on both hops.
SELECT *
FROM read_hop_filtered('data/snap-musae-github/graphar/Git.graph.yaml',
                       src='Person', type='knows', vids=[1, 10],
                       excluded_vids=[100, 200], edge_filter='true');

-- The root's outgoing edges contribute to the frontier but are hidden
-- from the result by the outer WHERE.
SELECT *
FROM read_hop_filtered('Person_knows_Person', catalog='git', vid=42,
                       edge_filter='_graphArDstIndex <> 100')
WHERE _graphArSrcIndex <> 42;

-- Incoming two-hop neighborhood with vertex exclusions.
SELECT *
FROM read_hop('Person_knows_Person', catalog='git', vids=[1, 10],
              direction='in', excluded_vids=[100, 200]);
```

Use `excluded_vids` rather than a generated edge expression when excluding
vertices. The typed list is materialized during binding; for very large
SQL-derived exclusion sets, relational filtering and joins remain available.

#### Computing two-edge paths over an induced subgraph

For all-roots path computation (rather than neighborhood extraction), filter
both endpoints first and then join edges. In the example `excluded_vertices`
is an application-supplied table containing internal vertex IDs (`vid BIGINT`)
of the same vertex type. The graph is attached as `git`.

```sql
WITH eligible_edges AS (
    SELECT _graphArSrcIndex AS src, _graphArDstIndex AS dst
    FROM git.main.Person_knows_Person e
    WHERE NOT EXISTS (
        SELECT 1 FROM excluded_vertices x WHERE x.vid = e._graphArSrcIndex
    ) AND NOT EXISTS (
        SELECT 1 FROM excluded_vertices x WHERE x.vid = e._graphArDstIndex
    )
)
SELECT a.src AS root, a.dst AS intermediate, b.dst AS target
FROM eligible_edges a
JOIN eligible_edges b ON a.dst = b.src;
```

This produces one row per matching two-edge combination, including parallel
edge combinations, and retains root provenance. It does not compute shortest
distances. Use `DISTINCT root, target` on the path result if only unique
endpoint pairs are needed. This is a relational formulation of the requested
semantics, not a dedicated all-pairs traversal operator or a guarantee of
physical CSR pruning for the anti-joins.

### shortest_path

#### Signatures
```sql
TABLE shortest_path(BIGINT src_vertex_id, BIGINT dst_vertex_id, VARCHAR edge_table_name);
TABLE shortest_path(BIGINT src_vertex_id, BIGINT dst_vertex_id, VARCHAR graph_path, src VARCHAR, type VARCHAR, dst VARCHAR);
```

#### DESCRIPTION
Returns a table representing the shortest path between two vertices in a GraphAr graph. The result contains two columns: `step_number` (row index) and `_graphArVertexIndex` (vertex ID at that step).

Two signatures are supported:

1. `TABLE shortest_path(BIGINT src_vertex_id, BIGINT dst_vertex_id, VARCHAR edge_table_name)` — uses an edge table name from an attached GraphAr catalog.
2. `TABLE shortest_path(BIGINT src_vertex_id, BIGINT dst_vertex_id, VARCHAR graph_path, src VARCHAR, type VARCHAR, dst VARCHAR)` — uses a YAML schema file path with named parameters `src`, `type`, and `dst` to specify the edge type.

`src` — The source vertex type name. \
`type` — The edge type name. \
`dst` — The destination vertex type name.

The relationship must be directed, with the same source and destination
vertex type. The bidirectional BFS uses both `ordered_by_source` and
`ordered_by_dest` adjacency lists. It returns one shortest path, which may
not be unique when multiple shortest paths exist. Use `ORDER BY step_number`
when consuming the result in path order. A requested vertex outside the domain
returns no path.

The GraphAr SDK initializes adjacency collections across the partition domain
before traversal. With the supported GraphAr SDK, an offset lookup failure in
`find_src()` or `find_dst()` can return the end iterator just as an empty adjacency does;
this function cannot distinguish those cases through that API. An empty result
is therefore not a reliable proof of disconnection if the underlying files
are incomplete or inaccessible.

#### Examples
```sql
SELECT * FROM shortest_path(0, 23977, 'Person_knows_Person');

SELECT * FROM shortest_path(0, 23977,
    'data/snap-musae-github/graphar/Git.graph.yaml',
    src='Person', type='knows', dst='Person');
```

### graphar_info

```sql
SELECT * FROM graphar_info();
```

Returns one row containing `extension_commit` and `build_timestamp`.
Use this information to identify the extension build when comparing query
plans or reporting benchmark results.

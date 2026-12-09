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
Projection pushdown is supported. The existing constant-VID filter path
applies to Parquet vertex property groups.
Arbitrary property predicates and dynamic JOIN filters do not currently use the
new edge scan planner.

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
  machinery. Output-only property groups are opened lazily after a window has
  surviving rows.

Layout selection estimates selectivity from the VID domain, not exact edge
counts for both orientations. Row order is not part of the SQL result contract;
use `ORDER BY` when order matters. CSR selection does not imply exact physical
Parquet row-group pruning: a DuckDB stream may decode intervening rows, while
Arrow reads a projected table for the physical file. The DuckDB backend still
submits an internal SQL query per opened file/group.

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
| `in_degree`          | `BIGINT` | In-degree; `NULL` if the edge has no `ordered_by_dest` adj-list    |

Use a same-type relationship when requesting both degree columns: the result
is indexed by the source vertex type's VID domain. Recognized constant VID
filters (equality, `IN`, and `list_contains`) restrict the requested vertex
ranges, although a touched offset file may still be read in full. Projection
pushdown avoids computing unrequested degree columns.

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

Returns the outgoing two-hop **edge neighborhood** of one or more root vertices.
The input relationship must have the same source and destination vertex type
and an `ordered_by_source` adjacency list. The result contains only
`_graphArSrcIndex` and `_graphArDstIndex`, both `BIGINT`.

The root selector is shared by the hop functions: `vid` is a `BIGINT`, and
`vids` is a non-empty `LIST(BIGINT)` with no NULL elements. Supply either one;
if both are non-NULL, `vids` takes precedence. The roots are deduplicated for
`two_hop` and `read_hop_filtered`.

The traversal has two phases:

1. Return outgoing edges of all roots and collect their distinct destinations.
2. Exclude the roots from that destination set and return outgoing edges of
   the remaining vertices.

Each expanded vertex is visited once. Self-loops, cycles and parallel edges
are retained in the returned edge multiset, but do not cause repeated
expansion of a vertex. The second phase does not expand its destinations again.
There is no guaranteed row order.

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

The positional EdgeInfo path form (`two_hop(edge_path, vid=42)`) is retained
for compatibility; use the named `edgePath` form for new calls. If `catalog`
is omitted when using a table name, normal catalog lookup is used.

### read_hop

#### Call forms

```sql
read_hop(graph_path, src='Person', type='knows', vid=42)
read_hop(edgePath=edge_path, vids=[1, 10])
read_hop(edge_table_name, catalog='git', vid=42)
```

#### Description

Returns the outgoing two-hop edge neighborhood with the edge properties, using
the legacy hop reader. It expands the roots and then their discovered
neighbors; it is not a one-hop-only function and has no hop-depth argument.
Use `read_edges` with a source VID predicate when only the immediate neighbors
are required. Use a same-type relationship with `ordered_by_source` adjacency.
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
edge properties. Requires a same-type relationship with `ordered_by_source`
adjacency. The graph-path form accepts `dst` (default: `src`). The root selector
is the same as for `two_hop`. The positional EdgeInfo path compatibility
form is also accepted via the table/path overload when `catalog` is omitted;
there is no separate `edgePath=` overload for `read_hop_filtered`.

`edge_filter` is an optional `VARCHAR` argument (default `NULL`). It contains a
scalar SQL boolean expression over edge columns, bound once during function
binding. Subqueries, parameter placeholders, aggregate/window expressions and
correlated references are not supported inside this expression.

The predicate is evaluated on candidate edges of **both** hops. Only
qualifying first-hop edges contribute destinations to the second frontier;
roots are excluded from that frontier as in `two_hop`. With a non-NULL
`edge_filter`, an outer `WHERE` is an ordinary result filter and does not
change which vertices are expanded, independently of optimizer pushdown.

For backward compatibility, omitting `edge_filter` (or setting it to `NULL`)
retains the legacy behavior: predicates pushed down from `WHERE` become
traversal predicates. This depends on the optimizer and is not equivalent to
an explicit traversal predicate in every query plan. Prefer `edge_filter`
for new queries that need stable traversal semantics.

#### Examples

```sql
-- Exclude a small set of vertices from the induced traversal subgraph.
-- Both endpoints must be allowed, on both hops.
SELECT *
FROM read_hop_filtered('data/snap-musae-github/graphar/Git.graph.yaml',
                       src='Person', type='knows', vids=[1, 10],
                       edge_filter='_graphArSrcIndex NOT IN (100, 200)
                                    AND _graphArDstIndex NOT IN (100, 200)');

-- The root's outgoing edges contribute to the frontier but are hidden
-- from the result by the outer WHERE.
SELECT *
FROM read_hop_filtered('Person_knows_Person', catalog='git', vid=42,
                       edge_filter='_graphArDstIndex <> 100')
WHERE _graphArSrcIndex <> 42;

-- Legacy optimizer-dependent syntax.
SELECT *
FROM read_hop_filtered('Person_knows_Person', catalog='git', vid=42)
WHERE _graphArDstIndex <> 100;
```

The explicit predicate filters candidate edges, not the initial root set at
CSR planning time. An excluded root may still have its adjacency ranges
read. There is currently no dedicated table-valued exclusion or vertex-mask
argument. Do not encode very large SQL-derived exclusion sets as a generated
list of literals; use relational filtering and joins when computing paths
across the whole graph.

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
when consuming the result in path order.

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

# Benchmarking Queries
The following query scenarios can be used to benchmark the extension:

* **Vertex count** – Returns the total number of vertices.

  ```sql
  SELECT count(*) as 'vertex count' FROM read_vertices('data/snap-musae-github/graphar/Git.graph.yaml', type='Person');
  ```

* **Edge count** – Returns the total number of edges.

  ```sql
  SELECT count(*) as 'edge count' FROM read_edges('data/snap-musae-github/graphar/Git.graph.yaml', src='Person', type='knows', dst='Person');
  ```

* **3 vertices** – Retrieve 3 vertices with all of their properties.

  ```sql
  SELECT * FROM read_vertices('data/snap-musae-github/graphar/Git.graph.yaml', type='Person') LIMIT 3;
  ```

* **1-hop** – Find immediate neighbors of a specific vertex.

  ```sql
  SELECT _graphArDstIndex as 'dst' FROM read_edges('data/snap-musae-github/graphar/Git.graph.yaml', src='Person', type='knows', dst='Person') WHERE _graphArSrcIndex=42;
  ```

* **2-hop** – Return the edge neighborhood of a root and its distinct first-hop neighbors (not individual two-edge paths).

  ```sql
  SELECT _graphArSrcIndex as 'src', _graphArDstIndex as 'dst' FROM two_hop(edgePath='data/snap-musae-github/graphar/Person_knows_Person.edge.yaml', vid=42);
  ```

* **Max degree** – Find the vertex with the highest degree (i.e., most connections).

  ```sql
  SELECT max(out_degree) FROM degree('data/snap-musae-github/graphar/Git.graph.yaml', src='Person', type='knows', dst='Person');
  ```

* **Path existence** – Check whether there is a path between two vertices.

  ```sql
  SELECT EXISTS (
      SELECT * FROM shortest_path(1, 2, 'data/snap-musae-github/graphar/Git.graph.yaml',
                                  src='Person', type='knows', dst='Person')
  );
  ```

Select roots and target vertices deterministically for the chosen dataset snapshot. Record their VIDs and degrees, the SQL text, hardware, software revisions, backend, thread count and memory limit.

## Edge scan measurement methodology

The shared scanner also supports ordinary SQL queries on attached edge tables.
In addition to the single-root examples, compare batched constant VID filters
and SQL-derived VID sets in joins, for both source and destination endpoints.
Include a full scan and a selective scan, with identical projected properties
and predicates. Record the chosen plan and whether a runtime filter reaches
the edge scan; a JOIN alone does not guarantee physical CSR pruning.

Use the [function reference](functions.md#read_edges) for query examples.
Record the presence and values of [optional edge totals](functions.md#optional-edge-cardinality-metadata)
and keep them consistent between runs; differing metadata can change JOIN plans.
Measure cold and warm runs separately and distinguish rows returned, bytes
read, and elapsed time. DuckDB's outer query metrics may not capture all
work performed by GraphAr/Arrow or the explicit CSV compatibility connection.

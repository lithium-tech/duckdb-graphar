# Benchmarking Queries
The extension was tested using a set of simple query scenarios:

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

The historical benchmark description specifies a highest-degree root for
VID-filtered queries. The example root `42` above is illustrative; the exact
root used for each historical measurement is not recorded here.

To select target vertices for path queries, the following procedure was used:

1. A 1-hop query was performed from the high-degree vertex – the first and last vertices from the result were selected.
2. A 1-hop query was performed from the last vertex from the previous step – again, the first and last were selected.
3. This was repeated one more time.

As a result, 6 target vertices were chosen:

* 2 vertices within 1 hop,
* 2 within 2 hops,
* 2 within 3 hops.

**Test Environment:**
All benchmarks were performed on a machine with **16 GB RAM** and **4 CPU cores**.

## Benchmark results

- Social network of [GitHub](benchmarks/git.csv) developers
- Social circles from Twitter
- YouTube online social network
- Social network of Twitch users
- Social circles from Google+
- Pokec online social network
- LiveJournal online social network
- LDBC [sf-30](benchmarks/ldbc-sf-30.csv)
- LDBC sf-300

## Edge scan scenarios for future measurements

The shared scanner also supports ordinary SQL queries on attached edge tables.
In addition to the single-root examples, compare batched constant VID filters
and SQL-derived VID sets in joins, for both source and destination endpoints.
Include a full scan and a selective scan, with identical projected properties
and predicates. Record the chosen plan and whether a runtime filter reaches
the edge scan; a JOIN alone does not guarantee physical CSR pruning.

Use the [function reference](functions.md#read_edges) for query examples.
Measure cold and warm runs separately and distinguish rows returned, bytes
read, and elapsed time. DuckDB's outer query metrics may not capture all
work performed by GraphAr/Arrow or the explicit CSV compatibility connection. No new benchmark
results are supplied here.

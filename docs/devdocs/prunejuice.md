# PruneJuice pattern matching for MetallGraph

## Context
PruneJuice (Reza et al., SC18) finds every vertex and edge that takes part in at least one exact match of a small template graph G0 inside a large background graph G. It does this by **pruning**, not by enumerating matches. Recall is always 100%: nothing that is part of a match is ever removed.

`mg.prunejuice(template, output, where=None)` is the entry point. It currently runs one stage, Local Constraint Checking (LCC, paper Algs. 2–4), which does most of the pruning. The non-local stages (NLCC: cycle and path constraints, template-driven search) will be added behind the same call.

**Paper semantics of LCC.** Each vertex v keeps ω(v) ⊆ V0, the template vertices it could still match. It also keeps ε(v), its active neighbors, each tagged with the ω the neighbor last reported. Each round:
1. Every active vertex sends ω(v) to its active neighbors.
2. **Edge elimination:** drop neighbor v_i if it did not report, or if no pair q∈ω(v), q'∈ω(v_i) is a template edge (the paper's φ).
3. **Vertex refinement:** drop q from ω(v) if v's remaining neighbors cannot cover adj(q). The paper checks this as "a minimum number of distinct neighbors per label".
4. A vertex becomes inactive when ω(v) or ε(v) is empty.

Rounds repeat until no vertex or edge changes.

## Decisions
- **Output: two bool series, `edge.<output>` and `node.<output>`.** Survivors are `true`; every other edge or node selected by `where` is `false`; anything outside `where` gets no value. The explicit `false` lets `~mg.edge.<output>` work as a where clause. Node output is needed because a where clause can't mix node and edge series, so "surviving nodes that are also red" needs `node.<output>`. `output` must be a bare name, and neither series may already exist.
- **Direction:** undirected, as in the paper. Template and background edges are both treated as undirected, and background self-loops are ignored.
- **Templates are multigraphs with named edges.** Every template edge has a name. Parallel edges are edges with different names on the same endpoints. All names share one namespace: no two edges, and no edge and vertex, may have the same name. Each parallel template edge must match a **distinct** background edge. Letting parallel template edges share one background edge is deferred.
- **Templates are connected** and have at least one edge, so at the fixpoint every surviving vertex has a surviving edge. The Python `Template` keeps this true while it is built.
- **Predicates:** each template vertex and edge carries an optional jsonlogic predicate; a missing one matches everything. Predicates use the **existing where-clause semantics**, so each may reference node series or edge series, but not both:
  - **Vertex predicate:** goes through `priv_for_all_nodes(fn, pred)`. A node clause tests the node itself. An edge clause matches nodes that touch a matching edge.
  - **Edge predicate:** goes through `priv_for_all_edges(fn, pred)`. An edge clause tests the edge itself. A node clause matches edges whose two endpoints both match.

  Labels are just the special case `mg.node.color == "red"`.
- **Predicates name series, not graphs.** `mg.edge.weight > 5` serializes as `{">": [{"var": "edge.weight"}, 5]}`, so a template can be run on any graph that has the series it uses.

## Design

### Library API (`include/metalldata/metall_graph.hpp`, `impl/metall_graph_pattern.hpp`)
```cpp
struct pattern_template {
  std::vector<std::string>  vertex_names;   // template vertex ids ("a","b",...)
  std::vector<where_clause> vertex_preds;   // empty clause = wildcard
  struct edge { std::string name; size_t u, v; where_clause pred; };
  std::vector<edge>         edges;          // parallel edges allowed
  result<> validate() const;  // ≤64 vertices & ≤64 edges, ≥1 edge, connected,
                              // unique names (edges and vertices together),
                              // no self loops, endpoints valid, pure predicates
};

struct prunejuice_stats { size_t num_nodes, num_edges, lcc_rounds; };

result<prunejuice_stats> prunejuice(const pattern_template& tmpl,
                                    const series_name& out_edge_series,
                                    const series_name& out_node_series,
                                    const where_clause& where);
```
- `num_nodes` and `num_edges` count survivors globally; parallel background edges count individually.
- Each template has at most 64 vertices and 64 edges, so ω(v), template-edge sets and template-pair sets all fit in a `uint64_t` bitmask.

### LCC implementation (`src/libmetalldata/metall_graph_lcc.cpp`)
This follows the BSP form of Alg. 3.
- **State:** a rank-local `boost::unordered_flat_map<local_node_idx_type, lcc_vertex>` on each node's owner rank.
- **Messages:** sent with `m_comm.async(owner(nl), ...)`, using the static-pointer pattern from `metall_graph_cc.cpp`.
- **Table access:** the node and edge tables are reached only through accessors (`has_series`, `priv_add_*_series`, `pl_set_*_field`, `pl_get_edge_uv_locators`, `priv_for_all_*`), never through `m_pnodes` / `m_pedges` directly.

```cpp
struct lcc_nbr  { node_locator nbr;
                  uint64_t pmask;     // template vertex pairs the parallel edges can serve
                  uint64_t recv;      // ω(nbr) received this round, then φ
                  std::vector<std::pair<edge_locator,uint64_t>> edges; };  // per-edge template-edge masks
struct lcc_vertex { uint64_t omega; bool active; std::vector<lcc_nbr> adj; };
```

1. **Template precompute (local, every rank).** Group template edges by vertex pair: `pair_tmask[p]` is the set of template edges between the two vertices of pair p. `tadj[q]` lists q's distinct template neighbors as (q', p).
2. **Candidate init.** For each template vertex q with a predicate, one `priv_for_all_nodes(fn, vertex_preds[q])` pass sets bit q in ω. Wildcard vertices are added during the adjacency build.
3. **Edge masks.** For each template edge e with a predicate, one `priv_for_all_edges(fn, edges[e].pred)` pass records bit e for that local edge. Edges are stored on their own rank, so no communication is needed.
4. **Adjacency build.** `priv_for_all_edges(fn, where)` skips self-loops and edges whose mask is 0, and sends `{nbr, edge locator, mask}` to both endpoints' owners.
5. **Pair feasibility (once).** Each vertex merges parallel entries per neighbor. For each neighbor and template pair p, it decides whether the parallel background edges can be assigned **one-to-one** to the template edges in `pair_tmask[p]`, each background edge matching its template edge's predicate. Background edges are grouped by mask with counts as capacities, so this is a small bipartite matching (`can_cover`) independent of the number of parallel edges. The result is `pmask`; neighbors with `pmask == 0` are dropped. Edge masks never change, so this is not repeated per round.
6. **Rounds.** Loop until a global `logical_or` reports that nothing changed:
   - **Send:** each active vertex sends ω to every adjacency entry; the receiver finds the entry by locator, so messages from removed neighbors are ignored.
   - **Edge check:** `phi = recv & allowed(ω(v), pmask)`, where `allowed` ORs bit q' over q∈ω(v) and (q',p)∈tadj[q] with bit p in `pmask`. Drop the entry when `phi == 0`; otherwise store `recv = phi`.
   - **Vertex check:** for each q∈ω(v), q's distinct template neighbors need *distinct* background neighbors: the same bipartite matching, with v's neighbors grouped by signature `{q' : q'∈recv and pair (q,q') in pmask}`. Drop q when it fails. This is exact for the one-hop neighborhood and is independent of degree after grouping.
   - **Deactivate** a vertex when ω or adj is empty.
7. **Output.** Inside a `write_guard`: create both bool series, set `false` on every in-scope edge and node, then set `true` on active vertices and, from the smaller endpoint of each adjacency entry, on each background edge that can serve a template edge of some pair (q, q') with q∈ω(v), q'∈φ and the pair in `pmask`.

   The output check is per background edge: a parallel edge whose own mask fails stays `false` even when a sibling survives. It may keep an edge that no complete one-to-one assignment uses; LCC is allowed to over-keep, never to drop a match.

### Clippy front end (`src/clippy/MetallGraph/prunejuice.cpp`)
- **Arguments:** `template` (object, position 0), `output` (string, position 1) and optional `where`. Required arguments are positional in the order they are added.
- **Template JSON:**
  ```json
  {"edges": {"ab": ["a", "b"], "light": ["b", "c", <pred>], "red": ["b", "c", <pred>]},
   "nodes": {"a": <pred>}}
  ```
  Edges are an object keyed by edge name. Template vertices are the edge endpoints, numbered in order of first appearance. `"nodes"` is optional and attaches predicates only to the vertices that need them. A predicate is a serialized jsonlogic expression (`{"expression_type": "jsonlogic", "rule": ...}`); null or `{}` matches everything.
- **Parsing:** `parse_pattern_template` in `utils.cpp` builds the `pattern_template`, rejects a `"nodes"` entry that appears in no edge, then calls `validate()`.
- **Return value:** `{"num_nodes": N, "num_edges": M, "lcc": {"rounds": R}}`. Overall counts are at the top level and per-stage numbers sit under the stage's name, so adding stages doesn't change existing keys.

### Python (`py/metalldata/prunejuice.py`)
`metalldata.Template` builds the template JSON. Passing it to `mg.prunejuice` works through clippy's `_clippy_json` hook (clippy ≥ 0.7.0).
- `add_edge(name, u, v, constraint=None)` adds a named edge; the name must be new. `set_edge_constraint(name, constraint)` and `set_node_constraint(node, constraint)` replace the constraint on an existing edge or node, and `None` clears it. `remove_edge(name)` also drops endpoints left without edges.
- The template stays connected while it is built. Each new edge must touch an existing node, unless it is the first, and a removal that would split the template is refused.
- Local mistakes raise `metalldata.errors.TemplateError` immediately; size limits are checked at serialization.
- `from_networkx(g)` accepts an undirected Graph or MultiGraph and adds edges in breadth-first order.

### Room for NLCC later
The `lcc_vertex` state and the round loop sit inside `prunejuice`. When NLCC is added, move them into a shared helper so the driver can alternate LCC and NLCC the way Alg. 1 does, and report each stage under its own key in the stats. If ω ever needs to be inspected, it can be added as an optional output.

## Verification
- **Build:** `cmake --build build`.
- **Tests:**
  - `test/clippy/tests/test_mg_prunejuice.py` tests the backend with template JSON. It covers wildcards, predicates, multiplicity, iterative pruning, `where` scoping, node output, a recall oracle against brute-force matching, errors, and multigraph templates. For multigraph templates it ingests the test edges twice so every pair has two parallel edges.
  - `test/clippy/tests/test_prunejuice_template.py` covers `Template`.
- **Run:** `cd test/clippy && pytest tests`, plus a multi-rank run (e.g. `mpirun -n 4`) to exercise the async paths.

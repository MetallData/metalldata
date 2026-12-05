# Copyright Lawrence Livermore National Security, LLC and other MetallData
# Project Developers. See the top-level COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

# Tests for prunejuice (currently its LCC stage), using the template JSON
# directly. Templates written below with list-form edges [[u, v], ...] are
# given names by named(); test_prunejuice_template.py covers the Template
# class.
#
# The `metallgraph` fixture graph has 21 nodes and 28 edges in four connected
# components. prunejuice treats every edge as undirected.
#
#   two_triangles, a "bowtie" (edge.graphnum == 0):
#
#       2tri-a                 2tri-d
#         |   \               /   |
#         |     \           /     |
#         |       2tri-c          |
#         |     /           \     |
#         |   /               \   |
#       2tri-b                 2tri-e
#
#   four_clique (edge.graphnum == 1), every pair connected:
#
#       4clique-a ------- 4clique-b
#           |   \         /   |
#           |     \     /     |
#           |       \ /       |
#           |       / \       |
#           |     /     \     |
#           |   /         \   |
#       4clique-c ------- 4clique-d
#
#   five_clique (edge.graphnum == 2): 5clique-a .. 5clique-e, every pair
#   connected (10 edges).
#
#   path_graph (edge.graphnum == 3):
#
#       path-a -- path-b -- path-c -- path-d -- path-e -- path-f -- path-g
#
#   The fixture also sets node.gnum == 3 on the seven path nodes; no other
#   node has node.gnum.
#
# Edge colors (edge.color):
#   bowtie:       a-b, b-c, c-a blue;   c-d, d-e, e-c red
#   four_clique:  a-b, b-c, c-d black;  a-c, b-d orange;  a-d has no color
#   five_clique:  a-c, b-c, c-d red;    a-d, b-d, c-e green;
#                 a-b, a-e, b-e, d-e grey
#   path:         a-b red, b-c orange, c-d yellow, d-e green, e-f blue,
#                 f-g indigo

import itertools

import pytest
from conftest import DATA_DIR
from metalldata.errors import NonZeroReturnCodeError  # type: ignore


def jl(rule) -> dict:
    """Wraps a raw jsonlogic rule the way clippy serializes expressions."""
    return {"expression_type": "jsonlogic", "rule": rule}


def named(tmpl: dict) -> dict:
    """Gives list-form edges [[u, v], [u, v, pred], ...] the names e0, e1, ...

    prunejuice takes edges as an object keyed by edge name.
    """
    edges = tmpl.get("edges")
    if not isinstance(edges, list):
        return tmpl
    return {**tmpl, "edges": {f"e{i}": e for i, e in enumerate(edges)}}


def ids(*names) -> dict:
    """Vertex predicate matching nodes whose id is one of `names`."""
    return jl({"in": [{"var": "node.id"}, list(names)]})


def edge_pairs(mg, where=None):
    kw = {"series_names": [mg.edge.u, mg.edge.v], "limit": 100000}
    if where is not None:
        kw["where"] = where
    return {frozenset((e["edge.u"], e["edge.v"])) for e in mg.select_edges(**kw)}


def surviving(mg, out="m"):
    return edge_pairs(mg, where=getattr(mg.edge, out))


def surviving_nodes(mg, out="m"):
    rows = mg.select_nodes(series_names=[mg.node.id], where=getattr(mg.node, out), limit=100000)
    return {r["node.id"] for r in rows}


def pairs(*ps):
    return {frozenset(p.split()) for p in ps}


BOWTIE = pairs("2tri-a 2tri-b", "2tri-b 2tri-c", "2tri-c 2tri-a",
               "2tri-c 2tri-d", "2tri-d 2tri-e", "2tri-e 2tri-c")
CLIQUE4 = {frozenset(p) for p in itertools.combinations(
    [f"4clique-{c}" for c in "abcd"], 2)}
CLIQUE5 = {frozenset(p) for p in itertools.combinations(
    [f"5clique-{c}" for c in "abcde"], 2)}

TRIANGLE = {"edges": [["a", "b"], ["b", "c"], ["c", "a"]]}


def exact_match_edges(edges, tmpl_nodes, tmpl_edges):
    """Brute-force union of edges in exact matches (wildcard templates only)."""
    adj = {}
    for e in edges:
        u, v = tuple(e)
        adj.setdefault(u, set()).add(v)
        adj.setdefault(v, set()).add(u)
    result = set()
    for verts in itertools.permutations(adj, len(tmpl_nodes)):
        phi = dict(zip(tmpl_nodes, verts))
        if all(phi[b] in adj[phi[a]] for a, b in tmpl_edges):
            result |= {frozenset((phi[a], phi[b])) for a, b in tmpl_edges}
    return result


ALL_EDGES = BOWTIE | CLIQUE4 | CLIQUE5 | pairs(
    "path-a path-b", "path-b path-c", "path-c path-d",
    "path-d path-e", "path-e path-f", "path-f path-g")
RED_EDGES = pairs("2tri-c 2tri-d", "2tri-d 2tri-e", "2tri-e 2tri-c",
                  "5clique-a 5clique-c", "5clique-b 5clique-c",
                  "5clique-c 5clique-d", "path-a path-b")


#
# Basic usage
#

def test_lcc_single_edge_template_keeps_everything(metallgraph):
    # Template:   a -- b      (no predicates)
    #
    # Every edge in the graph (see the drawing at the top of the file) is an
    # a -- b, so all 28 edges and all 21 nodes survive, and nothing is
    # pruned in the first round.
    stats = metallgraph.prunejuice(
        named({"edges": [["a", "b"]]}), "m")
    assert surviving(metallgraph) == ALL_EDGES
    assert stats == {"num_nodes": 21, "num_edges": 28, "lcc": {"rounds": 1}}


def test_lcc_output_series(metallgraph):
    # Template:     a
    #              / \
    #             b - c       (TRIANGLE, no predicates)
    #
    # The bowtie, four_clique and five_clique are all made of triangles, so
    # their 6 + 6 + 10 = 22 edges survive. The path has no triangle, so its
    # 6 edges are pruned:
    #
    #   path-a -- path-b -- path-c -- path-d -- path-e -- path-f -- path-g
    #         false     false     false     false     false     false
    #
    # The output name "m" creates two bool series, edge.m and node.m. Every
    # in-scope edge and node gets a value (true or false), and both show up
    # as keypaths afterwards. The surviving nodes are exactly the endpoints of
    # the surviving edges. A prefixed name is rejected.
    metallgraph.prunejuice(named(TRIANGLE), "m")
    described = metallgraph.describe()
    assert described["nonnull_edge_count"]["edge.m"] == 28
    assert described["nonnull_node_count"]["node.m"] == 21
    assert len(surviving(metallgraph)) == 22
    assert surviving_nodes(metallgraph) == {n for e in surviving(metallgraph) for n in e}

    for bad in ("edge.m2", "node.m2"):
        with pytest.raises(NonZeroReturnCodeError, match="Invalid output name"):
            metallgraph.prunejuice(named(TRIANGLE), bad)


def test_lcc_none_and_empty_predicates_are_wildcards(metallgraph):
    # Template:     a
    #              / \
    #             b - c       (TRIANGLE)
    #
    # Omitting "nodes", a None predicate, and {} all mean "match anything",
    # so spelling the triangle's predicates three different ways gives the
    # same 22 surviving edges as the plain TRIANGLE.
    metallgraph.prunejuice(named(TRIANGLE), "m")
    metallgraph.prunejuice(
        named({"nodes": {"a": None, "b": {}},
               "edges": [["a", "b", None], ["b", "c", {}], ["c", "a"]]}), "m2")
    assert surviving(metallgraph, "m2") == surviving(metallgraph)


def test_lcc_edge_predicate(metallgraph):
    # Template:   a --[edge.color == "red"]-- b
    #
    # An edge predicate is a jsonlogic expression (written here with clippy
    # keypaths) restricting which background edges a template edge matches.
    # The red edges in the graph are:
    #
    #   bowtie:        2tri-c --red-- 2tri-d --red-- 2tri-e --red-- 2tri-c
    #
    #   five_clique:   5clique-a --red-- 5clique-c --red-- 5clique-b
    #                                       |
    #                                      red
    #                                       |
    #                                   5clique-d
    #
    #   path:          path-a --red-- path-b
    #
    # Each red edge is an a -- b match on its own, so exactly these 7 edges
    # survive.
    metallgraph.prunejuice(
        named({"edges": [["a", "b", metallgraph.edge.color == "red"]]}), "m")
    assert surviving(metallgraph) == RED_EDGES


def test_lcc_vertex_predicate(metallgraph):
    # Template:   a -- b      with  a: node.gnum == 3
    #
    # A vertex predicate is a jsonlogic expression (written here with clippy
    # keypaths) restricting which background nodes a template vertex
    # matches. Only the path nodes have node.gnum == 3:
    #
    #   path-a -- path-b -- path-c -- path-d -- path-e -- path-f -- path-g
    #   gnum=3    gnum=3    gnum=3    gnum=3    gnum=3    gnum=3    gnum=3
    #
    # "a" must be a path node and "b" can be any neighbor of it. Path nodes
    # only neighbor other path nodes, so the 6 path edges survive and every
    # other component is pruned.
    metallgraph.prunejuice(
        named({"edges": [["a", "b"]], "nodes": {"a": metallgraph.node.gnum == 3}}), "m")
    assert surviving(metallgraph) == pairs(
        "path-a path-b", "path-b path-c", "path-c path-d",
        "path-d path-e", "path-e path-f", "path-f path-g")


def test_lcc_vertex_predicate_over_edge_series(metallgraph):
    # Template:   a -- b      with  a: edge.color == "indigo"
    #
    # A vertex predicate may reference edge series. As with any where clause,
    # an edge expression used to select *nodes* matches the nodes incident to
    # at least one matching edge.
    #
    # The relevant part of the graph is the end of the path:
    #
    #     path-d --green-- path-e --blue-- path-f --indigo-- path-g
    #
    # Only path-f -- path-g is indigo, so the vertex predicate
    #     "a": edge.color == "indigo"
    # means "a must be a node that touches an indigo edge": path-f or path-g.
    #
    # The predicate constrains which *nodes* can play "a", not which *edges*
    # can play the template edge a -- b. "b" has no predicate, so it can be any
    # neighbor of "a". The template edge therefore matches every edge with
    # path-f or path-g at one end:
    #   - path-f -- path-g  (a = path-f, b = path-g, or vice versa)
    #   - path-e -- path-f  (a = path-f, b = path-e). This edge is blue, but
    #     its color is irrelevant: only "a" is constrained, and path-f
    #     touches an indigo edge (to path-g).
    # path-g has no other neighbors, so nothing else survives.
    metallgraph.prunejuice(
        named({"edges": [["a", "b"]],
              "nodes": {"a": metallgraph.edge.color == "indigo"}}), "m")
    assert surviving(metallgraph) == pairs("path-e path-f", "path-f path-g")

    # Contrast: the same expression as an *edge* predicate constrains the
    # template edge itself, so only the indigo edge survives.
    metallgraph.prunejuice(
        named({"edges": [["a", "b", metallgraph.edge.color == "indigo"]]}), "m2")
    assert surviving(metallgraph, "m2") == pairs("path-f path-g")


def test_lcc_edge_predicate_over_node_series(metallgraph):
    # Template:   a --[node.gnum == 3]-- b
    #
    # An edge predicate may reference node series. As with any where clause,
    # a node expression used to select *edges* matches the edges whose two
    # endpoints both match. Only the path nodes have node.gnum == 3:
    #
    #   path-a -- path-b -- path-c -- path-d -- path-e -- path-f -- path-g
    #   gnum=3    gnum=3    gnum=3    gnum=3    gnum=3    gnum=3    gnum=3
    #
    # Every path edge has both endpoints at gnum=3, so the 6 path edges
    # survive. No other edge has even one such endpoint.
    metallgraph.prunejuice(
        named({"edges": [["a", "b", metallgraph.node.gnum == 3]]}), "m")
    assert surviving(metallgraph) == {
        e for e in ALL_EDGES if all(n.startswith("path-") for n in e)}


def test_lcc_edges_are_undirected(metallgraph):
    # Template:   a -- b      with  a: node.id == "path-g"
    #
    # The last path edge is stored with path-f as the source and path-g as
    # the target:
    #
    #     path-e -- path-f --> path-g
    #
    # LCC ignores direction, so "a" = path-g still matches the edge even
    # though path-g is its target. path-g has no other neighbors, so only
    # path-f -- path-g survives.
    metallgraph.prunejuice(
        named({"edges": [["a", "b"]],
              "nodes": {"a": metallgraph.node.id == "path-g"}}), "m")
    assert surviving(metallgraph) == pairs("path-f path-g")


def test_lcc_star_template(metallgraph):
    # Template:        x
    #                  |
    #             y - hub - z      (no predicates)
    #
    # The hub needs three *distinct* neighbors. Node degrees in the bowtie:
    #
    #     (2) 2tri-a                 2tri-d (2)
    #           |   \               /   |
    #           |     \           /     |
    #           |    (4) 2tri-c          |
    #           |     /           \     |
    #           |   /               \   |
    #     (2) 2tri-b                 2tri-e (2)
    #
    # Only 2tri-c can be the hub, so its 4 edges survive. 2tri-a -- 2tri-b
    # and 2tri-d -- 2tri-e have no hub at either end and are pruned. Every
    # clique node has degree >= 3, so both cliques survive whole. The path's
    # maximum degree is 2, so the whole path is pruned.
    metallgraph.prunejuice(
        named({"edges": [["hub", "x"], ["hub", "y"], ["hub", "z"]]}), "m")
    assert surviving(metallgraph) == pairs(
        "2tri-c 2tri-a", "2tri-c 2tri-b", "2tri-c 2tri-d", "2tri-c 2tri-e",
    ) | CLIQUE4 | CLIQUE5


def test_lcc_no_match(metallgraph):
    # Template:   a --[edge.color == "purple"]-- b
    #
    # No edge in the graph is purple (see the color table at the top of the
    # file), so nothing survives. Every edge is still written, as false.
    stats = metallgraph.prunejuice(
        named({"edges": [["a", "b", metallgraph.edge.color == "purple"]]}), "m")
    assert stats["num_nodes"] == 0 and stats["num_edges"] == 0
    assert surviving(metallgraph) == set()
    assert edge_pairs(metallgraph, where=jl({"!": {"var": "edge.m"}})) == ALL_EDGES


def test_lcc_where_node_clause(metallgraph):
    # Template:   a -- b      (no predicates)
    # where:      node.gnum == 3
    #
    # `where` limits the graph LCC runs on. A node clause keeps edges whose
    # endpoints both match, which here is just the path:
    #
    #   path-a -- path-b -- path-c -- path-d -- path-e -- path-f -- path-g
    #   gnum=3    gnum=3    gnum=3    gnum=3    gnum=3    gnum=3    gnum=3
    #
    # All 6 path edges survive. The other 22 edges are outside the scope, so
    # edge.m is left unset on them (not even false).
    metallgraph.prunejuice(
        named({"edges": [["a", "b"]]}), "m", where=metallgraph.node.gnum == 3)
    path = {e for e in ALL_EDGES if all(n.startswith("path-") for n in e)}
    assert surviving(metallgraph) == path
    assert metallgraph.describe()["nonnull_edge_count"]["edge.m"] == 6


def test_lcc_result_feeds_other_methods(metallgraph):
    # Template:     a
    #              / \
    #             b - c       (TRIANGLE)
    #
    # As in test_lcc_output_series, the bowtie and both cliques survive and
    # the path is pruned. Passing where=edge.m to connected_components runs
    # it on just the surviving edges: 14 nodes (5 + 4 + 5) in 3 components.
    metallgraph.prunejuice(named(TRIANGLE), "m")
    metallgraph.connected_components("cc", where=metallgraph.edge.m)
    ccs = {d["node.id"]: d["node.cc"] for d in metallgraph.select_nodes(
        series_names=[metallgraph.node.id, metallgraph.node.cc],
        where=metallgraph.edge.m)}
    assert len(ccs) == 14
    assert len(set(ccs.values())) == 3


#
# Algorithm behavior
#

def test_lcc_triangle_wildcard(metallgraph):
    stats = metallgraph.prunejuice(named(TRIANGLE), "m")
    assert surviving(metallgraph) == BOWTIE | CLIQUE4 | CLIQUE5
    assert stats["num_edges"] == len(BOWTIE | CLIQUE4 | CLIQUE5)
    assert stats["num_nodes"] == 5 + 4 + 5
    # Non-survivors are explicitly false, so negation works.
    path = edge_pairs(metallgraph, where=jl({"!": {"var": "edge.m"}}))
    assert len(path) == 6 and all(
        all(n.startswith("path-") for n in e) for e in path)


def test_lcc_nodes_from_edges(metallgraph):
    metallgraph.prunejuice(named(TRIANGLE), "m")
    nodes = {d["node.id"] for d in metallgraph.select_nodes(
        series_names=[metallgraph.node.id], where=metallgraph.edge.m)}
    assert nodes == {n for e in BOWTIE | CLIQUE4 | CLIQUE5 for n in e}


def test_lcc_labeled_path(metallgraph):
    # Unique labels on an acyclic template: LCC is exact.
    # path-b is a "B" with an "A" neighbor but no "C" neighbor.
    tmpl = {
        "nodes": {"A": ids("path-c"), "B": ids("path-b", "path-d"),
                  "C": ids("path-e")},
        "edges": [["A", "B"], ["B", "C"]],
    }
    metallgraph.prunejuice(named(tmpl), "m")
    assert surviving(metallgraph) == pairs("path-c path-d", "path-d path-e")


def test_lcc_distinct_neighbors(metallgraph):
    # Star: X with two distinct Y neighbors. path-d has only one Y neighbor.
    tmpl = {
        "nodes": {"x": ids("path-d", "5clique-a"),
                  "y1": ids("path-c", "5clique-b", "5clique-c"),
                  "y2": ids("path-c", "5clique-b", "5clique-c")},
        "edges": [["x", "y1"], ["x", "y2"]],
    }
    metallgraph.prunejuice(named(tmpl), "m")
    assert surviving(metallgraph) == pairs("5clique-a 5clique-b",
                                           "5clique-a 5clique-c")


def test_lcc_edge_predicate_and_rounds(metallgraph):
    light = metallgraph.edge.weight < 3
    tmpl = {"edges": [["a", "b", light], ["b", "c", light], ["c", "a", light]]}
    stats = metallgraph.prunejuice(named(tmpl), "m")
    # The path is peeled from its ends over several rounds.
    assert stats["lcc"]["rounds"] > 3
    # 5clique keeps the light 4-cycle a-b-d-c: a known LCC false positive
    # (cycle constraints are an NLCC concern).
    assert surviving(metallgraph) == pairs(
        "2tri-a 2tri-b", "2tri-b 2tri-c", "2tri-c 2tri-a",
        "4clique-a 4clique-b", "4clique-a 4clique-c", "4clique-b 4clique-c",
        "5clique-a 5clique-b", "5clique-a 5clique-c",
        "5clique-b 5clique-d", "5clique-c 5clique-d")


def test_lcc_where(metallgraph):
    where = metallgraph.edge.graphnum == 1
    metallgraph.prunejuice(named(TRIANGLE), "m", where=where)
    assert surviving(metallgraph) == CLIQUE4
    # Out-of-scope edges are left unset.
    assert edge_pairs(metallgraph, where=jl({"!": {"var": "edge.m"}})) == set()


@pytest.mark.parametrize("tmpl_edges", [
    [["a", "b"]],
    [["a", "b"], ["b", "c"]],
    [["a", "b"], ["b", "c"], ["c", "a"]],
    [["a", "b"], ["b", "c"], ["c", "d"]],
    [["a", "b"], ["a", "c"], ["a", "d"]],
    [["a", "b"], ["b", "c"], ["c", "d"], ["d", "a"]],
])
def test_lcc_recall_oracle(metallgraph, tmpl_edges):
    names = sorted({n for e in tmpl_edges for n in e})
    tmpl = {"edges": tmpl_edges}
    metallgraph.prunejuice(named(tmpl), "m")
    exact = exact_match_edges(edge_pairs(metallgraph), names, tmpl_edges)
    assert exact <= surviving(metallgraph)


@pytest.mark.parametrize("tmpl,msg", [
    ({"edges": []}, "between 1 and"),
    ({"nodes": {"a": None}}, "requires an \"edges\""),
    ({"edges": [["a", "b"], ["c", "d"]]}, "connected"),
    ({"edges": [["a", "a"]]}, "self loop"),
    ({"edges": [["a", "b"]], "nodes": {"z": None}}, "not in any edge"),
    ({"edges": {"e": ["a"]}}, "must be \\[u, v\\]"),
    ({"edges": [["a", "b"]],
      "nodes": {"a": jl({"and": [{"var": "node.id"}, {"var": "edge.weight"}]})}},
     "only node or only edge"),
])
def test_lcc_bad_template(metallgraph, tmpl, msg):
    with pytest.raises(NonZeroReturnCodeError, match=msg):
        metallgraph.prunejuice(named(tmpl), "m")


def test_lcc_list_form_edges_rejected(metallgraph):
    with pytest.raises(NonZeroReturnCodeError, match='requires an "edges" object'):
        metallgraph.prunejuice(TRIANGLE, "m")


def test_lcc_output_exists(metallgraph):
    metallgraph.prunejuice(named(TRIANGLE), "m")
    with pytest.raises(NonZeroReturnCodeError, match="already exists"):
        metallgraph.prunejuice(named(TRIANGLE), "m")
    # Either output series existing is enough to refuse.
    metallgraph.assign("node.n", 1)
    with pytest.raises(NonZeroReturnCodeError, match="node.n already exists"):
        metallgraph.prunejuice(named(TRIANGLE), "n")
    assert "edge.n" not in metallgraph.describe()["nonnull_edge_count"]


def test_node_output_with_where(metallgraph):
    # Nodes outside `where` get no value, like edges.
    metallgraph.prunejuice(named(TRIANGLE), "m", where=metallgraph.edge.graphnum == 1)
    assert surviving_nodes(metallgraph) == {f"4clique-{c}" for c in "abcd"}
    assert metallgraph.describe()["nonnull_node_count"]["node.m"] == 4


#
# Multigraph templates
#
# Parallel template edges must match distinct background edges. The fixture
# graph has no parallel edges; ingesting its edge files a second time gives
# every adjacent pair exactly two parallel edges with identical attributes.
#

PARALLEL = {"edges": {"x": ["a", "b"], "y": ["a", "b"]}}


def doubled(mg):
    mg.ingest_parquet_edges(DATA_DIR + "/test", "s", "t")
    return mg


def test_parallel_template_needs_parallel_edges(metallgraph):
    # Two parallel template edges, but the background has only single edges.
    stats = metallgraph.prunejuice(PARALLEL, "m")
    assert stats["num_edges"] == 0 and stats["num_nodes"] == 0
    assert surviving(metallgraph) == set()


def test_parallel_template_on_doubled_graph(metallgraph):
    mg = doubled(metallgraph)
    stats = mg.prunejuice(PARALLEL, "m")
    assert surviving(mg) == ALL_EDGES
    assert stats["num_edges"] == 56  # both copies of every edge


def test_parallel_constraints_need_distinct_edges(metallgraph):
    # Both template edges must be red. Each red pair has one red edge, which
    # satisfies both constraints, but there is no second edge: pruned.
    red = metallgraph.edge.color == "red"
    tmpl = {"edges": {"x": ["a", "b", red], "y": ["a", "b", red]}}
    assert metallgraph.prunejuice(tmpl, "m")["num_edges"] == 0

    # With every edge doubled, each red pair has two red edges.
    mg = doubled(metallgraph)
    mg.prunejuice(tmpl, "m2")
    assert surviving(mg, "m2") == RED_EDGES


def test_parallel_constraints_unsatisfiable(metallgraph):
    # One parallel edge red, the other blue: both copies of an edge have the
    # same color, so no pair can serve both.
    mg = doubled(metallgraph)
    tmpl = {"edges": {"x": ["a", "b", mg.edge.color == "red"],
                      "y": ["a", "b", mg.edge.color == "blue"]}}
    assert mg.prunejuice(tmpl, "m")["num_edges"] == 0


def test_parallel_and_single_edges(metallgraph):
    # Triangle whose a -- b side is doubled: on the doubled graph the same
    # 22 triangle edges survive (both copies each); on the original graph
    # nothing does.
    tmpl = {"edges": {"ab1": ["a", "b"], "ab2": ["a", "b"], "bc": ["b", "c"], "ca": ["c", "a"]}}
    assert metallgraph.prunejuice(tmpl, "m")["num_edges"] == 0
    mg = doubled(metallgraph)
    stats = mg.prunejuice(tmpl, "m2")
    assert surviving(mg, "m2") == BOWTIE | CLIQUE4 | CLIQUE5
    assert stats["num_edges"] == 44


@pytest.mark.parametrize("tmpl,msg", [
    # JSON objects can't repeat a key, so edge names arrive unique.
    ({"edges": {"": ["a", "b"]}}, "names must not be empty"),
    # Edge and node names share one namespace.
    ({"edges": {"a": ["a", "b"]}}, "a is both an edge and a vertex name"),
    ({"edges": {"e": ["a", "b"], "b": ["b", "c"]}}, "b is both an edge and a vertex name"),
])
def test_bad_names(metallgraph, tmpl, msg):
    with pytest.raises(NonZeroReturnCodeError, match=msg):
        metallgraph.prunejuice(tmpl, "m")

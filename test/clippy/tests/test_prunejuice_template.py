# Copyright Lawrence Livermore National Security, LLC and other MetallData
# Project Developers. See the top-level COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

# Tests for metalldata.Template (PruneJuice pattern templates).
#
# Most tests build constraints from plain jsonlogic variables and need no
# backend. The tests at the end run mg.prunejuice on the `metallgraph`
# fixture (drawn at the top of test_mg_prunejuice.py) and compare a Template
# with the equivalent template JSON.

import json

import jsonlogic as jl
import pytest
from metalldata import Template  # type: ignore
from metalldata._clippy.backends.fs.execution import encode_clippy_json  # type: ignore
from metalldata.errors import TemplateError  # type: ignore

COLOR = jl.Variable("node.color")
WEIGHT = jl.Variable("edge.weight")
RED = COLOR == "red"
HEAVY = WEIGHT > 5


def wire(t):
    """What clippy sends to the backend for `t`."""
    return json.loads(json.dumps(t, default=encode_clippy_json))


def rule(c):
    return {"expression_type": "jsonlogic", "rule": c._prepare()}


def triangle():
    return (Template()
            .add_edge("ab", "a", "b")
            .add_edge("bc", "b", "c")
            .add_edge("ca", "c", "a"))


def path(n):
    """a0 -- a1 -- ... -- a{n}, edges e0 .. e{n-1}."""
    t = Template()
    for i in range(n):
        t.add_edge(f"e{i}", f"a{i}", f"a{i + 1}")
    return t


#
# Building
#

def test_add_edge_creates_nodes_and_chains():
    t = triangle()
    assert t.nodes == ("a", "b", "c")
    assert t.edges == {"ab": ("a", "b"), "bc": ("b", "c"), "ca": ("c", "a")}
    assert (t.num_nodes, t.num_edges) == (3, 3)
    assert t.edge_constraint("ab") is None
    assert t.node_constraint("a") is None


def test_parallel_edges():
    t = Template().add_edge("light", "a", "b", WEIGHT < 5).add_edge("heavy", "b", "a", HEAVY)
    assert t.edges == {"light": ("a", "b"), "heavy": ("b", "a")}
    assert t.edge_constraint("heavy") is HEAVY


def test_add_edge_name_must_be_new():
    t = Template().add_edge("e", "a", "b", HEAVY)
    for u, v in (("a", "b"), ("b", "a"), ("a", "c")):
        with pytest.raises(TemplateError, match="edge 'e' already exists"):
            t.add_edge("e", u, v)
    assert t.edge_constraint("e") is HEAVY


def test_edge_constraint_replace_and_clear():
    t = Template().add_edge("e", "a", "b", HEAVY)
    t.set_edge_constraint("e", WEIGHT < 2)
    assert t.edges == {"e": ("a", "b")}
    assert t.edge_constraint("e")._prepare() == {"<": [{"var": "edge.weight"}, 2]}
    t.set_edge_constraint("e", None)
    assert t.edge_constraint("e") is None


def test_node_constraint_replace_and_clear():
    t = triangle().set_node_constraint("a", RED)
    assert t.node_constraint("a") is RED
    t.set_node_constraint("a", COLOR == "blue")
    assert t.node_constraint("a")._prepare() == {"==": [{"var": "node.color"}, "blue"]}
    t.set_node_constraint("a", None)
    assert t.node_constraint("a") is None


def test_combined_constraint():
    t = Template().add_edge("e", "a", "b", HEAVY & (WEIGHT < 9))
    assert "and" in t.edge_constraint("e")._prepare()


def test_edges_returns_a_copy():
    t = triangle()
    t.edges["zz"] = ("x", "y")
    assert "zz" not in t.edges


#
# Connectivity is kept while building
#

def test_new_edge_must_touch_template():
    t = Template().add_edge("ab", "a", "b")
    with pytest.raises(TemplateError, match="would disconnect"):
        t.add_edge("cd", "c", "d")
    t.add_edge("bc", "b", "c").add_edge("cd", "c", "d")
    assert t.num_edges == 3


def test_remove_leaf_edge_drops_endpoint():
    t = path(2).set_node_constraint("a2", RED)
    t.remove_edge("e1")
    assert (t.nodes, t.edges) == (("a0", "a1"), {"e0": ("a0", "a1")})


def test_remove_bridge_refused():
    t = path(3)
    with pytest.raises(TemplateError, match="would disconnect"):
        t.remove_edge("e1")
    assert t == path(3)


def test_remove_cycle_or_parallel_edge_keeps_nodes():
    t = triangle().set_node_constraint("a", RED).remove_edge("ab")
    assert t.nodes == ("a", "b", "c")
    assert t.node_constraint("a") is RED
    p = Template().add_edge("x", "a", "b").add_edge("y", "a", "b").remove_edge("x")
    assert p.edges == {"y": ("a", "b")}


def test_remove_last_edge_empties_template():
    t = Template().add_edge("e", "a", "b").remove_edge("e")
    assert (t.nodes, t.edges) == ((), {})
    t.add_edge("f", "c", "d")  # empty again: any first edge is fine


#
# Immediate errors
#

@pytest.mark.parametrize(
    "call, msg",
    [
        (lambda t: t.add_edge("aa", "a", "a"), "self-loop"),
        (lambda t: t.add_edge("e", "a", 1), "non-empty str"),
        (lambda t: t.add_edge("", "a", "b"), "non-empty str"),
        (lambda t: t.add_edge(3, "a", "b"), "non-empty str"),
        (lambda t: t.add_edge("e", "a", "b", "edge.weight > 5"), "jsonlogic expression"),
        (lambda t: t.add_edge("ab", "a", "c"), "edge 'ab' already exists"),
        (lambda t: t.set_edge_constraint("zz", HEAVY), "no edge 'zz'"),
        (lambda t: t.set_edge_constraint("ab", "edge.weight > 5"), "jsonlogic expression"),
        (lambda t: t.add_edge("a", "b", "c"), "'a' is already a node name"),
        (lambda t: t.add_edge("x", "x", "a"), "'x' is already a node name"),
        (lambda t: t.add_edge("e", "a", "ab"), "'ab' is already an edge name"),
        (lambda t: t.set_node_constraint("z", RED), "no node 'z'"),
        (lambda t: t.set_node_constraint("a", True), "jsonlogic expression"),
        (lambda t: t.node_constraint("z"), "no node 'z'"),
        (lambda t: t.edge_constraint("zz"), "no edge 'zz'"),
        (lambda t: t.remove_edge("zz"), "no edge 'zz'"),
    ],
)
def test_immediate_errors(call, msg):
    t = triangle()
    with pytest.raises(TemplateError, match=msg):
        call(t)
    assert t == triangle()  # a failed call leaves the template unchanged


def test_template_error_is_value_error():
    with pytest.raises(ValueError):
        Template().add_edge("aa", "a", "a")


#
# Validation and serialization
#

def test_validate_ok():
    triangle().validate()


def test_validate_empty():
    with pytest.raises(TemplateError, match="no edges"):
        Template().validate()


def test_validate_limits():
    star = Template()
    for i in range(64):
        star.add_edge(f"e{i}", "hub", f"leaf{i}")
    with pytest.raises(TemplateError, match="65 nodes"):
        star.validate()

    multi = Template()
    for i in range(65):
        multi.add_edge(f"e{i}", "a", "b")  # parallel edges count individually
    with pytest.raises(TemplateError, match="65 edges"):
        multi.validate()


def test_wire_format():
    t = triangle().set_edge_constraint("bc", HEAVY).set_node_constraint("a", RED)
    assert wire(t) == {
        "edges": {"ab": ["a", "b"], "bc": ["b", "c", rule(HEAVY)], "ca": ["c", "a"]},
        "nodes": {"a": rule(RED)},
    }


def test_wire_format_omits_unconstrained_nodes():
    assert wire(triangle()) == {"edges": {"ab": ["a", "b"], "bc": ["b", "c"], "ca": ["c", "a"]}}


def test_serialization_validates():
    with pytest.raises(TemplateError, match="no edges"):
        wire(Template())


#
# Python protocol
#

def test_equality():
    t1 = triangle().set_node_constraint("a", RED)
    t2 = (Template()
          .add_edge("ca", "a", "c")
          .add_edge("bc", "c", "b")
          .add_edge("ab", "b", "a")
          .set_node_constraint("a", COLOR == "red"))
    assert t1 == t2  # order and orientation don't matter
    assert t1 != triangle()
    assert triangle() != triangle().set_edge_constraint("ab", HEAVY)
    renamed = Template().add_edge("AB", "a", "b").add_edge("bc", "b", "c").add_edge("ca", "c", "a")
    assert triangle() != renamed  # edge names count


def test_not_hashable():
    with pytest.raises(TypeError):
        hash(Template())


def test_repr():
    assert repr(triangle()) == "<Template: 3 nodes, 3 edges>"


def test_str():
    t = triangle().set_edge_constraint("bc", HEAVY).set_node_constraint("a", RED)
    assert str(t) == (
        "Template: 3 nodes, 3 edges\n"
        "  ab: a -- b\n"
        '  bc: b -- c  {">": [{"var": "edge.weight"}, 5]}\n'
        "  ca: c -- a\n"
        '  a           {"==": [{"var": "node.color"}, "red"]}'
    )


#
# from_networkx
#

def test_from_networkx_graph():
    nx = pytest.importorskip("networkx")
    g = nx.Graph()
    g.add_edge(1, 2, constraint=HEAVY)
    g.add_edge(2, 3, name="two-three")
    g.add_edge(3, 1)
    g.nodes[1]["constraint"] = RED
    t = Template.from_networkx(g)
    assert t.edges == {"1--2": ("1", "2"), "1--3": ("1", "3"), "two-three": ("2", "3")}
    assert t.edge_constraint("1--2") is HEAVY
    assert t.node_constraint("1") is RED
    assert t.node_constraint("2") is None


def test_from_networkx_multigraph():
    nx = pytest.importorskip("networkx")
    g = nx.MultiGraph()
    g.add_edge("a", "b", constraint=HEAVY)
    g.add_edge("a", "b", name="light", constraint=WEIGHT < 5)
    t = Template.from_networkx(g)
    assert t.edges == {"a--b--0": ("a", "b"), "light": ("a", "b")}


def test_from_networkx_builds_in_connected_order():
    nx = pytest.importorskip("networkx")
    # Edge order a-b, c-d, b-c: c-d can only be added after b-c.
    g = nx.Graph()
    g.add_nodes_from(["a", "b", "c", "d"])
    g.add_edge("a", "b")
    g.add_edge("c", "d")
    g.add_edge("b", "c")
    assert Template.from_networkx(g).num_edges == 3


def test_from_networkx_custom_attrs():
    nx = pytest.importorskip("networkx")
    g = nx.Graph()
    g.add_edge("a", "b", pred=HEAVY, constraint=WEIGHT < 0, label="e")
    t = Template.from_networkx(g, edge_attr="pred", name_attr="label")
    assert t.edge_constraint("e") is HEAVY


@pytest.mark.parametrize(
    "build, msg",
    [
        (lambda nx: nx.DiGraph([("a", "b")]), "directed"),
        (lambda nx: nx.Graph([(1, "1")]), "both have the name '1'"),
        (lambda nx: (g := nx.Graph([("a", "b")]), g.add_node("c"))[0], "'c' has no edges"),
        (lambda nx: nx.Graph([("a", "b"), ("c", "d")]), "not connected"),
    ],
)
def test_from_networkx_errors(build, msg):
    nx = pytest.importorskip("networkx")
    with pytest.raises(TemplateError, match=msg):
        Template.from_networkx(build(nx))


#
# Running with mg.prunejuice
#

def surviving(mg, out):
    rows = mg.select_edges(series_names=[mg.edge.u, mg.edge.v], where=getattr(mg.edge, out), limit=100000)
    return {frozenset((r["edge.u"], r["edge.v"])) for r in rows}


def test_prunejuice_template_matches_json(metallgraph):
    mg = metallgraph
    red = mg.edge.color == "red"
    gnum3 = mg.node.gnum == 3
    cases = [
        (triangle(), {"edges": {"ab": ["a", "b"], "bc": ["b", "c"], "ca": ["c", "a"]}}),
        (Template().add_edge("e", "a", "b", red), {"edges": {"e": ["a", "b", red]}}),
        (
            Template().add_edge("e", "a", "b").set_node_constraint("a", gnum3),
            {"edges": {"e": ["a", "b"]}, "nodes": {"a": gnum3}},
        ),
    ]
    for i, (t, d) in enumerate(cases):
        st = mg.prunejuice(t, f"t{i}")
        sd = mg.prunejuice(d, f"d{i}")
        assert st == sd
        assert surviving(mg, f"t{i}") == surviving(mg, f"d{i}")
        assert surviving(mg, f"t{i}")  # each case matches something


def test_prunejuice_keyword_arguments(metallgraph):
    mg = metallgraph
    mg.prunejuice(template=triangle(), output="m", where=mg.edge.graphnum == 1)
    assert len(surviving(mg, "m")) == 6  # the four-clique's edges


def test_template_reused_across_graphs(metallgraph, reference_graph_path, tmp_path):
    # Constraints name series, not a particular graph's keypaths.
    from metalldata import MetallGraph, MetallUtils  # type: ignore

    other = str(tmp_path / "other.db")
    MetallUtils().copy(reference_graph_path, other)
    mg2 = MetallGraph(other)
    t = Template().add_edge("e", "a", "b", metallgraph.edge.color == "red")
    assert metallgraph.prunejuice(t, "m") == mg2.prunejuice(t, "m")


def test_invalid_template_fails_before_backend(metallgraph):
    with pytest.raises(TemplateError, match="no edges"):
        metallgraph.prunejuice(Template(), "m")
    assert "edge.m" not in metallgraph.describe()["nonnull_edge_count"]

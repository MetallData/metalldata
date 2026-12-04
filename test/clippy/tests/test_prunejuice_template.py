# Copyright Lawrence Livermore National Security, LLC and other MetallData
# Project Developers. See the top-level COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

# Tests for metalldata.Template and metalldata.BoundTemplate (PruneJuice
# pattern templates).
#
# Template tests need no backend. BoundTemplate tests bind to the
# `metallgraph` fixture (drawn at the top of test_mg_lcc.py), which has the
# series edge.color, edge.graphnum and node.gnum.

import json

import jsonlogic as jl
import pytest
from metalldata import BoundTemplate, MetallGraph, MetallUtils, Template  # type: ignore
from metalldata._clippy.backends.fs.execution import encode_clippy_json  # type: ignore
from metalldata.errors import TemplateError  # type: ignore


def wire(t):
    """What clippy sends to the backend for `t`."""
    return json.loads(json.dumps(t, default=encode_clippy_json))


def rule(c):
    return {"expression_type": "jsonlogic", "rule": c._prepare()}


def triangle():
    return Template().add_edge("a", "b").add_edge("b", "c").add_edge("c", "a")


def surviving(mg, out):
    rows = mg.select_edges(series_names=[mg.edge.u, mg.edge.v], where=getattr(mg.edge, out), limit=100000)
    return {frozenset((r["edge.u"], r["edge.v"])) for r in rows}


#
# Template: building
#

def test_add_edge_creates_nodes_and_chains():
    t = triangle()
    assert t.nodes == ("a", "b", "c")
    assert t.edges == (("a", "b"), ("b", "c"), ("c", "a"))
    assert (t.num_nodes, t.num_edges) == (3, 3)
    assert t.has_node("a") and not t.has_node("z")
    assert t.has_edge("b", "a") and not t.has_edge("a", "z")


def test_edges_are_undirected():
    t = Template().add_edge("a", "b").add_edge("b", "a")  # same edge: no-op
    assert t.edges == (("a", "b"),)


def test_remove_edge_drops_isolated_endpoints():
    t = Template().add_edge("a", "b").add_edge("b", "c")
    t.remove_edge("c", "b")
    assert (t.nodes, t.edges) == (("a", "b"), (("a", "b"),))
    t.remove_edge("a", "b")
    assert (t.nodes, t.edges) == ((), ())


def test_remove_edge_keeps_connected_endpoints():
    t = triangle().remove_edge("a", "b")
    assert t.nodes == ("a", "b", "c")


@pytest.mark.parametrize(
    "call, msg",
    [
        (lambda t: t.add_edge("a", "a"), "self-loop"),
        (lambda t: t.add_edge("a", 1), "must be str"),
        (lambda t: t.remove_edge("a", "z"), "no edge a -- z"),
    ],
)
def test_template_errors(call, msg):
    t = triangle()
    with pytest.raises(TemplateError, match=msg):
        call(t)
    assert t == triangle()  # a failed call leaves the template unchanged


def test_template_error_is_value_error():
    with pytest.raises(ValueError):
        Template().add_edge("a", "a")


#
# Template: validation and serialization
#

def test_validate_ok():
    triangle().validate()


def test_validate_empty():
    with pytest.raises(TemplateError, match="no edges"):
        Template().validate()


def test_validate_disconnected():
    with pytest.raises(TemplateError, match="not connected"):
        Template().add_edge("a", "b").add_edge("c", "d").validate()


def test_validate_after_remove_splits():
    t = Template().add_edge("a", "b").add_edge("b", "c").add_edge("c", "d").remove_edge("b", "c")
    with pytest.raises(TemplateError, match="not connected"):
        t.validate()


def test_validate_limits():
    star = Template()
    for i in range(64):
        star.add_edge("hub", f"leaf{i}")
    with pytest.raises(TemplateError, match="65 nodes"):
        star.validate()

    clique = Template()
    for i in range(12):
        for j in range(i + 1, 12):
            clique.add_edge(f"n{i}", f"n{j}")  # 12 nodes, 66 edges
    with pytest.raises(TemplateError, match="66 edges"):
        clique.validate()


def test_wire_format():
    assert wire(triangle()) == {"edges": [["a", "b"], ["b", "c"], ["c", "a"]]}


def test_serialization_validates():
    with pytest.raises(TemplateError, match="not connected"):
        wire(Template().add_edge("a", "b").add_edge("c", "d"))


#
# Template: Python protocol
#

def test_template_equality_ignores_order_and_orientation():
    assert triangle() == Template().add_edge("a", "c").add_edge("c", "b").add_edge("b", "a")
    assert triangle() != triangle().remove_edge("a", "b")


def test_not_hashable():
    with pytest.raises(TypeError):
        hash(Template())


def test_template_repr_str():
    assert repr(triangle()) == "<Template: 3 nodes, 3 edges>"
    assert str(triangle()) == "Template: 3 nodes, 3 edges\n  a -- b\n  b -- c\n  c -- a"


#
# Template: from_networkx
#

def test_from_networkx():
    nx = pytest.importorskip("networkx")
    t = Template.from_networkx(nx.Graph([(1, 2), (2, 3), (3, 1)]))
    assert t.nodes == ("1", "2", "3")
    assert t.edges == (("1", "2"), ("1", "3"), ("2", "3"))  # networkx edge order


@pytest.mark.parametrize(
    "build, msg",
    [
        (lambda nx: nx.DiGraph([("a", "b")]), "directed"),
        (lambda nx: nx.MultiGraph([("a", "b")]), "multigraph"),
        (lambda nx: nx.Graph([(1, "1")]), "both have the name '1'"),
        (lambda nx: (g := nx.Graph([("a", "b")]), g.add_node("c"))[0], "'c' has no edges"),
    ],
)
def test_from_networkx_errors(build, msg):
    nx = pytest.importorskip("networkx")
    with pytest.raises(TemplateError, match=msg):
        Template.from_networkx(build(nx))


#
# BoundTemplate: building
#

def test_bind_copies_the_shape(metallgraph):
    tri = triangle()
    bt = tri.bind(metallgraph)
    assert isinstance(bt, BoundTemplate)
    assert bt.graph is metallgraph
    tri.remove_edge("a", "b")  # later edits to the shape don't reach the bound template
    assert bt.edges == (("a", "b"), ("b", "c"), ("c", "a"))


def test_template_property(metallgraph):
    mg = metallgraph
    bt = triangle().bind(mg).add_edge_constraint("a", "b", mg.edge.color == "red").add_node_constraint("a", mg.node.gnum == 3)
    t = bt.template
    assert type(t) is Template
    assert t == triangle()
    assert wire(t) == {"edges": [["a", "b"], ["b", "c"], ["c", "a"]]}  # no constraints
    t.remove_edge("a", "b")  # a new object: editing it doesn't touch the bound template
    assert bt.edges == (("a", "b"), ("b", "c"), ("c", "a"))
    assert bt.template is not bt.template


def test_bind_rejects_non_graph():
    with pytest.raises(TemplateError, match="only bind to a MetallGraph"):
        triangle().bind(object())


def test_constraints_set_replace_and_clear(metallgraph):
    mg = metallgraph
    red = mg.edge.color == "red"
    bt = triangle().bind(mg).add_edge_constraint("b", "a", red).add_node_constraint("a", mg.node.gnum == 3)
    assert bt.edge_constraint("a", "b") is red
    assert bt.edge_constraint("b", "c") is None
    assert bt.node_constraint("a")._prepare() == {"==": [{"var": "node.gnum"}, 3]}
    bt.add_edge_constraint("a", "b", mg.edge.color == "blue")
    assert bt.edge_constraint("a", "b")._prepare() == {"==": [{"var": "edge.color"}, "blue"]}
    bt.add_edge_constraint("a", "b", None).add_node_constraint("a", None)
    assert bt.edge_constraint("a", "b") is None
    assert bt.node_constraint("a") is None


def test_combined_constraint(metallgraph):
    mg = metallgraph
    bt = triangle().bind(mg).add_edge_constraint("a", "b", (mg.edge.color == "red") & ~(mg.edge.graphnum == 3))
    assert "and" in bt.edge_constraint("a", "b")._prepare()


def test_stale_keypath_is_accepted(metallgraph):
    # Clippy rebuilds a graph's keypath objects whenever its series change;
    # an expression built before that still belongs to the graph.
    mg = metallgraph
    red = mg.edge.color == "red"
    mg.assign("node.extra", 1)
    triangle().bind(mg).add_edge_constraint("a", "b", red).validate()


@pytest.mark.parametrize(
    "call, msg",
    [
        (lambda bt, mg: bt.add_edge_constraint("a", "z", None), "no edge a -- z"),
        (lambda bt, mg: bt.add_node_constraint("z", None), "no node 'z'"),
        (lambda bt, mg: bt.edge_constraint("a", "z"), "no edge a -- z"),
        (lambda bt, mg: bt.node_constraint("z"), "no node 'z'"),
        (lambda bt, mg: bt.add_node_constraint("a", True), "jsonlogic expression"),
        (lambda bt, mg: bt.add_edge_constraint("a", "b", "edge.color"), "jsonlogic expression"),
        (lambda bt, mg: bt.add_edge_constraint("a", "b", jl.Variable("edge.color") == "red"), "not a keypath of the bound graph"),
    ],
)
def test_bound_errors(metallgraph, call, msg):
    bt = triangle().bind(metallgraph)
    with pytest.raises(TemplateError, match=msg):
        call(bt, metallgraph)


def test_other_graphs_keypath_rejected(metallgraph, reference_graph_path, tmp_path):
    other = str(tmp_path / "other.db")
    MetallUtils().copy(reference_graph_path, other)
    mg2 = MetallGraph(other)
    bt = triangle().bind(metallgraph)
    with pytest.raises(TemplateError, match="not a keypath of the bound graph"):
        bt.add_edge_constraint("a", "b", mg2.edge.color == "red")


def test_dropped_series_caught_at_validate(metallgraph):
    mg = metallgraph
    mg.assign("edge.tmp", 1)
    bt = triangle().bind(mg).add_edge_constraint("a", "b", mg.edge.tmp == 1)
    mg.drop_series(mg.edge.tmp)
    with pytest.raises(TemplateError, match="'edge.tmp' does not exist"):
        bt.validate()
    with pytest.raises(TemplateError, match="'edge.tmp' does not exist"):
        bt.local_constraint_check("m")


#
# BoundTemplate: running
#

def test_bound_template_cannot_be_passed_to_graph_methods(metallgraph):
    bt = triangle().bind(metallgraph)
    with pytest.raises(TemplateError, match="runs only on its own graph"):
        metallgraph.local_constraint_check("m", bt)
    assert "edge.m" not in metallgraph.describe()["nonnull_edge_count"]


def test_bound_template_matches_dict(metallgraph):
    mg = metallgraph
    tri = triangle()
    cases = [
        (tri.bind(mg), {"edges": [["a", "b"], ["b", "c"], ["c", "a"]]}),
        (
            Template().add_edge("a", "b").bind(mg).add_edge_constraint("a", "b", mg.edge.color == "red"),
            {"edges": [["a", "b", mg.edge.color == "red"]]},
        ),
        (
            Template().add_edge("a", "b").bind(mg).add_node_constraint("a", mg.node.gnum == 3),
            {"edges": [["a", "b"]], "nodes": {"a": mg.node.gnum == 3}},
        ),
    ]
    for i, (bt, d) in enumerate(cases):
        sb = bt.local_constraint_check(f"b{i}")
        sd = mg.local_constraint_check(f"d{i}", d)
        assert sb == sd
        assert surviving(mg, f"b{i}") == surviving(mg, f"d{i}")
        assert surviving(mg, f"b{i}")  # each case matches something


def test_bound_template_where(metallgraph):
    mg = metallgraph
    bt = triangle().bind(mg)
    bt.local_constraint_check("m", where=mg.edge.graphnum == 1)
    mg.local_constraint_check("d", {"edges": [["a", "b"], ["b", "c"], ["c", "a"]]}, where=mg.edge.graphnum == 1)
    assert surviving(mg, "m") == surviving(mg, "d")


def test_unbound_template_runs_on_any_graph(metallgraph):
    mg = metallgraph
    mg.local_constraint_check("m", triangle())
    mg.local_constraint_check("d", {"edges": [["a", "b"], ["b", "c"], ["c", "a"]]})
    assert surviving(mg, "m") == surviving(mg, "d")


def test_invalid_template_fails_before_backend(metallgraph):
    with pytest.raises(TemplateError, match="not connected"):
        metallgraph.local_constraint_check("m", Template().add_edge("a", "b").add_edge("c", "d"))
    assert "edge.m" not in metallgraph.describe()["nonnull_edge_count"]


#
# BoundTemplate: Python protocol
#

def test_bound_equality(metallgraph):
    mg = metallgraph
    b1 = triangle().bind(mg).add_node_constraint("a", mg.node.gnum == 3)
    b2 = Template().add_edge("c", "a").add_edge("b", "c").add_edge("a", "b").bind(mg).add_node_constraint("a", mg.node.gnum == 3)
    assert b1 == b2
    assert b1 != triangle().bind(mg)
    assert b1 != triangle().bind(mg).add_node_constraint("a", mg.node.gnum == 2)


def test_bound_repr_str(metallgraph):
    mg = metallgraph
    bt = triangle().bind(mg).add_edge_constraint("b", "c", mg.edge.color == "red").add_node_constraint("a", mg.node.gnum == 3)
    assert repr(bt) == "<BoundTemplate: 3 nodes, 3 edges>"
    assert str(bt) == (
        "BoundTemplate: 3 nodes, 3 edges\n"
        "  a -- b\n"
        '  b -- c  {"==": [{"var": "edge.color"}, "red"]}\n'
        "  c -- a\n"
        '  a       {"==": [{"var": "node.gnum"}, 3]}'
    )

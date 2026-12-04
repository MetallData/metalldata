# Copyright Lawrence Livermore National Security, LLC and other MetallData
# Project Developers. See the top-level COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

"""PruneJuice pattern templates.

A Template is the shape of a pattern: a small undirected graph with no
constraints, usable with any MetallGraph. Binding it to a graph gives a
BoundTemplate, whose nodes and edges may each carry a constraint built from
that graph's keypaths (combine conditions with `&`, `|` and `~`):

    tri = Template().add_edge("a", "b").add_edge("b", "c").add_edge("c", "a")
    mg.local_constraint_check("m", tri)          # unconstrained: any triangle

    bt = (tri.bind(mg)
          .add_edge_constraint("b", "c", mg.edge.weight > 5)
          .add_node_constraint("a", mg.node.color == "red"))
    bt.local_constraint_check("m2")              # runs on mg

A BoundTemplate runs only on its own graph, through its own methods; passing
one to a MetallGraph method raises TemplateError.

Nodes exist only as edge endpoints: add_edge creates them, and remove_edge
drops any endpoint left without edges.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Iterator
from typing import Any

import jsonlogic as jl

from ._clippy.keypaths import Keypath
from .errors import TemplateError

MAX_NODES = 64
MAX_EDGES = 64

Constraint = jl.Operand | None


def _check_name(name: Any) -> None:
    if not isinstance(name, str):
        raise TemplateError(f"node names must be str, got {type(name).__name__}: {name!r}")


def _rule(c: Constraint) -> Any:
    return None if c is None else c._prepare()


def _variables(c: jl.Operand) -> Iterator[jl.Variable]:
    """Every variable (keypath) in expression `c`."""
    if isinstance(c, jl.Variable):
        yield c
    elif isinstance(c, jl.Expression):
        for o in (c.o1, *c.on):
            yield from _variables(o)


def _root(kp: Keypath) -> Keypath:
    while kp._parent is not None:
        kp = kp._parent
    return kp


class Template:
    """The shape of an undirected PruneJuice template, without constraints."""

    def __init__(self) -> None:
        # Both dicts keep insertion order. Edges are keyed by their unordered
        # endpoint pair and remember the orientation they were added with.
        self._nodes: dict[str, None] = {}
        self._edges: dict[frozenset[str], tuple[str, str]] = {}

    def add_edge(self, u: str, v: str) -> Template:
        """Add edge u -- v, creating missing endpoints. Adding an existing edge does nothing."""
        _check_name(u)
        _check_name(v)
        if u == v:
            raise TemplateError(f"self-loop {u} -- {v} is not allowed")
        key = frozenset((u, v))
        if key not in self._edges:
            self._nodes.setdefault(u, None)
            self._nodes.setdefault(v, None)
            self._edges[key] = (u, v)
        return self

    def remove_edge(self, u: str, v: str) -> Template:
        """Remove edge u -- v, and any endpoint left without edges."""
        del self._edges[self._edge_key(u, v)]
        for name in (u, v):
            if not any(name in key for key in self._edges):
                del self._nodes[name]
        return self

    def bind(self, mg: Any) -> BoundTemplate:
        """Return a BoundTemplate for graph `mg`, with a copy of this shape and no constraints yet."""
        return BoundTemplate(self, mg)

    @classmethod
    def from_networkx(cls, g: Any) -> Template:
        """Build a template from the shape of an undirected networkx Graph.

        Node names are converted with str(). networkx itself is not imported.
        """
        if g.is_directed():
            raise TemplateError("directed graphs are not supported; templates are undirected")
        if g.is_multigraph():
            raise TemplateError("multigraphs are not supported")
        names: dict[str, Any] = {}
        for n in g.nodes:
            s = str(n)
            if s in names:
                raise TemplateError(f"nodes {names[s]!r} and {n!r} both have the name {s!r}")
            names[s] = n
            if g.degree(n) == 0:
                raise TemplateError(f"node {n!r} has no edges")
        t = cls()
        for u, v in g.edges:
            t.add_edge(str(u), str(v))
        return t

    @property
    def nodes(self) -> tuple[str, ...]:
        return tuple(self._nodes)

    @property
    def edges(self) -> tuple[tuple[str, str], ...]:
        return tuple(self._edges.values())

    @property
    def num_nodes(self) -> int:
        return len(self._nodes)

    @property
    def num_edges(self) -> int:
        return len(self._edges)

    def has_node(self, name: str) -> bool:
        return name in self._nodes

    def has_edge(self, u: str, v: str) -> bool:
        return frozenset((u, v)) in self._edges

    def validate(self) -> None:
        """Check the properties local_constraint_check requires of a whole template."""
        if not self._edges:
            raise TemplateError("template has no edges")
        if len(self._nodes) > MAX_NODES:
            raise TemplateError(f"template has {len(self._nodes)} nodes; at most {MAX_NODES} are allowed")
        if len(self._edges) > MAX_EDGES:
            raise TemplateError(f"template has {len(self._edges)} edges; at most {MAX_EDGES} are allowed")
        adj: dict[str, set[str]] = {name: set() for name in self._nodes}
        for u, v in self._edges.values():
            adj[u].add(v)
            adj[v].add(u)
        start = next(iter(self._nodes))
        seen = {start}
        stack = [start]
        while stack:
            for nbr in adj[stack.pop()] - seen:
                seen.add(nbr)
                stack.append(nbr)
        if len(seen) != len(self._nodes):
            unreached = sorted(set(self._nodes) - seen)
            raise TemplateError(f"template is not connected; unreachable from {start!r}: {unreached}")

    def _clippy_json(self) -> dict[str, Any]:
        """Serialization hook for clippy: lets a Template be passed to MetallGraph methods."""
        self.validate()
        return {"edges": [[u, v] for u, v in self._edges.values()]}

    def __eq__(self, other: object) -> bool:
        # Insertion order and edge orientation are ignored.
        if type(other) is not Template:
            return NotImplemented
        return self._edges.keys() == other._edges.keys()

    __hash__ = None  # type: ignore[assignment]  # mutable

    def __repr__(self) -> str:
        return f"<Template: {self.num_nodes} nodes, {self.num_edges} edges>"

    def __str__(self) -> str:
        lines = [f"Template: {self.num_nodes} nodes, {self.num_edges} edges"]
        lines += [f"  {u} -- {v}" for u, v in self._edges.values()]
        return "\n".join(lines)

    def _check_node(self, name: str) -> None:
        _check_name(name)
        if name not in self._nodes:
            raise TemplateError(f"no node {name!r}")

    def _edge_key(self, u: str, v: str) -> frozenset[str]:
        _check_name(u)
        _check_name(v)
        key = frozenset((u, v))
        if key not in self._edges:
            raise TemplateError(f"no edge {u} -- {v}")
        return key


class BoundTemplate:
    """A template bound to one MetallGraph, with optional node and edge constraints.

    Create one with Template.bind(mg). Its shape is fixed; constraints must be
    built from that graph's keypaths, and it runs only on that graph.
    """

    def __init__(self, template: Template, mg: Any) -> None:
        if not (isinstance(getattr(mg, "node", None), Keypath) and isinstance(getattr(mg, "edge", None), Keypath)):
            raise TemplateError(f"can only bind to a MetallGraph, got {type(mg).__name__}")
        self._shape = copy.deepcopy(template)
        self._mg = mg
        self._node_c: dict[str, jl.Operand] = {}
        self._edge_c: dict[frozenset[str], jl.Operand] = {}

    def add_edge_constraint(self, u: str, v: str, constraint: Constraint) -> BoundTemplate:
        """Set the constraint on existing edge u -- v, replacing any previous one; None clears it."""
        key = self._shape._edge_key(u, v)
        self._check_constraint(constraint)
        if constraint is None:
            self._edge_c.pop(key, None)
        else:
            self._edge_c[key] = constraint
        return self

    def add_node_constraint(self, name: str, constraint: Constraint) -> BoundTemplate:
        """Set the constraint on existing node `name`, replacing any previous one; None clears it."""
        self._shape._check_node(name)
        self._check_constraint(constraint)
        if constraint is None:
            self._node_c.pop(name, None)
        else:
            self._node_c[name] = constraint
        return self

    def edge_constraint(self, u: str, v: str) -> Constraint:
        return self._edge_c.get(self._shape._edge_key(u, v))

    def node_constraint(self, name: str) -> Constraint:
        self._shape._check_node(name)
        return self._node_c.get(name)

    @property
    def graph(self) -> Any:
        return self._mg

    @property
    def template(self) -> Template:
        """A new, unbound Template with this template's shape and no constraints."""
        return copy.deepcopy(self._shape)

    @property
    def nodes(self) -> tuple[str, ...]:
        return self._shape.nodes

    @property
    def edges(self) -> tuple[tuple[str, str], ...]:
        return self._shape.edges

    @property
    def num_nodes(self) -> int:
        return self._shape.num_nodes

    @property
    def num_edges(self) -> int:
        return self._shape.num_edges

    def validate(self) -> None:
        """Check the shape, and that every series the constraints use still exists on the graph."""
        self._shape.validate()
        for c in (*self._node_c.values(), *self._edge_c.values()):
            self._check_series(c)

    def local_constraint_check(self, output: str, where: Any = None) -> Any:
        """Run PruneJuice LCC with this template on its graph; see MetallGraph.local_constraint_check."""
        self.validate()
        kwargs = {} if where is None else {"where": where}
        return self._mg.local_constraint_check(output, self._to_dict(), **kwargs)

    def _to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "edges": [[u, v] if key not in self._edge_c else [u, v, self._edge_c[key]] for key, (u, v) in self._shape._edges.items()]
        }
        if self._node_c:
            out["nodes"] = {name: self._node_c[name] for name in self._shape._nodes if name in self._node_c}
        return out

    def _clippy_json(self) -> Any:
        raise TemplateError(
            "a BoundTemplate runs only on its own graph; use bt.local_constraint_check(...) "
            "instead of passing it to a MetallGraph method"
        )

    def _check_constraint(self, c: Constraint) -> None:
        if c is None:
            return
        if not isinstance(c, jl.Operand):
            raise TemplateError(f"a constraint must be a jsonlogic expression or None, got {type(c).__name__}")
        for var in _variables(c):
            if not isinstance(var, Keypath) or getattr(self._mg, _root(var)._name, None) is not _root(var):
                raise TemplateError(f"constraint uses {_rule(var)}, which is not a keypath of the bound graph")
        self._check_series(c)

    def _check_series(self, c: jl.Operand) -> None:
        # Walk the graph's current keypaths by name; the keypath objects in `c`
        # may be stale, since clippy rebuilds them when series change.
        for var in _variables(c):
            top, *rest = var._fullname.split(".")
            kp = getattr(self._mg, top, None)
            for part in rest:
                if kp is None:
                    break
                kp = next((sp for sp in kp._subpaths if sp._name == part), None)
            if kp is None:
                raise TemplateError(f"series {var._fullname!r} does not exist on the bound graph")

    def __eq__(self, other: object) -> bool:
        # Constraints are compared by their rules: jsonlogic overloads == to
        # build an expression.
        if not isinstance(other, BoundTemplate):
            return NotImplemented
        return (
            self._mg is other._mg
            and self._shape == other._shape
            and {k: _rule(c) for k, c in self._node_c.items()} == {k: _rule(c) for k, c in other._node_c.items()}
            and {k: _rule(c) for k, c in self._edge_c.items()} == {k: _rule(c) for k, c in other._edge_c.items()}
        )

    __hash__ = None  # type: ignore[assignment]  # mutable

    def __repr__(self) -> str:
        return f"<BoundTemplate: {self.num_nodes} nodes, {self.num_edges} edges>"

    def __str__(self) -> str:
        rows = [(f"{u} -- {v}", self._edge_c.get(key)) for key, (u, v) in self._shape._edges.items()]
        rows += [(name, self._node_c[name]) for name in self._shape._nodes if name in self._node_c]
        width = max((len(label) for label, c in rows if c is not None), default=0)
        lines = [f"BoundTemplate: {self.num_nodes} nodes, {self.num_edges} edges"]
        for label, c in rows:
            lines.append(f"  {label}" if c is None else f"  {label:<{width}}  {json.dumps(_rule(c))}")
        return "\n".join(lines)


__all__ = ["BoundTemplate", "Template"]

# Copyright Lawrence Livermore National Security, LLC and other MetallData
# Project Developers. See the top-level COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

"""PruneJuice pattern templates.

A Template is a small, connected, undirected multigraph. Every edge has a
name, and all names are unique: no two edges, and no edge and node, share
one. Nodes and edges may each carry a constraint: a jsonlogic
expression over node or edge series, such as `mg.node.color == "red"`.
Combine conditions with `&`, `|` and `~`; no constraint matches anything.

    t = (Template()
         .add_edge("ab", "a", "b")
         .add_edge("light", "b", "c", mg.edge.weight < 5)
         .add_edge("red", "b", "c", mg.edge.color == "red")
         .set_node_constraint("a", mg.node.kind == "person"))
    t.set_edge_constraint("light", mg.edge.weight < 3)  # replace a constraint
    mg.prunejuice(t, "m")

Parallel edges ("light" and "red" above) must match distinct background
edges. Constraints refer to series by name only, so a template can be used
with any graph that has the series it mentions.

Nodes exist only as edge endpoints, and the template is kept connected while
it is built: each new edge must touch an existing node (except the first),
and an edge can't be removed if that would split the template.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any

import jsonlogic as jl

from .errors import TemplateError

MAX_NODES = 64
MAX_EDGES = 64

Constraint = jl.Operand | None


def _check_str(kind: str, name: Any) -> None:
    if not isinstance(name, str) or not name:
        raise TemplateError(f"{kind} names must be non-empty str, got {name!r}")


def _check_constraint(c: Any) -> None:
    if c is not None and not isinstance(c, jl.Operand):
        raise TemplateError(f"a constraint must be a jsonlogic expression or None, got {type(c).__name__}")


def _rule(c: Constraint) -> Any:
    return None if c is None else c._prepare()


def _connected(edges: Iterable[tuple[str, str]]) -> bool:
    adj: dict[str, set[str]] = {}
    for u, v in edges:
        adj.setdefault(u, set()).add(v)
        adj.setdefault(v, set()).add(u)
    if not adj:
        return True
    start = next(iter(adj))
    seen = {start}
    stack = [start]
    while stack:
        for nbr in adj[stack.pop()] - seen:
            seen.add(nbr)
            stack.append(nbr)
    return len(seen) == len(adj)


class Template:
    """A connected, undirected PruneJuice template with named edges and optional constraints."""

    def __init__(self) -> None:
        # Insertion-ordered. _edges maps edge name -> (u, v, constraint);
        # _nodes maps node name -> constraint.
        self._nodes: dict[str, Constraint] = {}
        self._edges: dict[str, tuple[str, str, Constraint]] = {}

    #
    # Building
    #

    def add_edge(self, name: str, u: str, v: str, constraint: Constraint = None) -> Template:
        """Add a new edge `name` between u and v, creating missing endpoints.

        `name` must not already be used by an edge or a node: edge and node
        names share one namespace. The edge must touch a node already in the
        template unless it is the first edge. Several names on the same
        endpoints are parallel edges. Use set_edge_constraint to change an
        existing edge's constraint.
        """
        _check_str("edge", name)
        _check_str("node", u)
        _check_str("node", v)
        if u == v:
            raise TemplateError(f"edge {name!r}: self-loop on {u!r} is not allowed")
        _check_constraint(constraint)
        if name in self._edges:
            eu, ev, _ = self._edges[name]
            raise TemplateError(f"edge {name!r} already exists ({eu} -- {ev}); use set_edge_constraint to change it")
        # Edge and node names share one namespace.
        if name in self._nodes or name in (u, v):
            raise TemplateError(f"{name!r} is already a node name; edge and node names must all differ")
        for node in (u, v):
            if node in self._edges:
                raise TemplateError(f"{node!r} is already an edge name; edge and node names must all differ")
        if self._edges and u not in self._nodes and v not in self._nodes:
            raise TemplateError(
                f"edge {name!r} ({u} -- {v}) would disconnect the template; "
                f"add it after an edge that touches {u!r} or {v!r}"
            )
        self._nodes.setdefault(u, None)
        self._nodes.setdefault(v, None)
        self._edges[name] = (u, v, constraint)
        return self

    def set_edge_constraint(self, name: str, constraint: Constraint) -> Template:
        """Set the constraint on existing edge `name`, replacing any previous one; None clears it."""
        self._check_edge(name)
        _check_constraint(constraint)
        u, v, _ = self._edges[name]
        self._edges[name] = (u, v, constraint)
        return self

    def set_node_constraint(self, node: str, constraint: Constraint) -> Template:
        """Set the constraint on existing node `node`, replacing any previous one; None clears it."""
        self._check_node(node)
        _check_constraint(constraint)
        self._nodes[node] = constraint
        return self

    def remove_edge(self, name: str) -> Template:
        """Remove edge `name`, and any endpoint left without edges.

        Raises TemplateError if the removal would split the template.
        """
        self._check_edge(name)
        rest = [(u, v) for n, (u, v, _) in self._edges.items() if n != name]
        if not _connected(rest):
            u, v, _ = self._edges[name]
            raise TemplateError(f"removing edge {name!r} ({u} -- {v}) would disconnect the template")
        u, v, _ = self._edges.pop(name)
        for node in (u, v):
            if not any(node in (a, b) for a, b, _ in self._edges.values()):
                del self._nodes[node]
        return self

    @classmethod
    def from_networkx(
        cls, g: Any, node_attr: str = "constraint", edge_attr: str = "constraint", name_attr: str = "name"
    ) -> Template:
        """Build a template from an undirected networkx Graph or MultiGraph.

        Constraints are read from `node_attr` and `edge_attr`; edge names
        from `name_attr`, defaulting to "u--v" (Graph) or "u--v--key"
        (MultiGraph). Node names are converted with str(). networkx itself
        is not imported.
        """
        if g.is_directed():
            raise TemplateError("directed graphs are not supported; templates are undirected")
        multi = g.is_multigraph()
        names: dict[str, Any] = {}
        for n in g.nodes:
            s = str(n)
            if s in names:
                raise TemplateError(f"nodes {names[s]!r} and {n!r} both have the name {s!r}")
            names[s] = n
            if g.degree(n) == 0:
                raise TemplateError(f"node {n!r} has no edges")
        edges = list(g.edges(keys=True, data=True) if multi else g.edges(data=True))
        if not _connected((str(e[0]), str(e[1])) for e in edges):
            raise TemplateError("graph is not connected")

        # Add edges in breadth-first order, so each one touches the part
        # already built.
        t = cls()
        pending = edges
        while pending:
            later = []
            for e in pending:
                u, v, data = str(e[0]), str(e[1]), e[-1]
                if t._edges and u not in t._nodes and v not in t._nodes:
                    later.append(e)
                    continue
                default = f"{u}--{v}--{e[2]}" if multi else f"{u}--{v}"
                t.add_edge(data.get(name_attr, default), u, v, data.get(edge_attr))
            pending = later
        for n, c in g.nodes(data=node_attr):
            if c is not None:
                t.set_node_constraint(str(n), c)
        return t

    #
    # Inspection
    #

    def edge_constraint(self, name: str) -> Constraint:
        self._check_edge(name)
        return self._edges[name][2]

    def node_constraint(self, node: str) -> Constraint:
        self._check_node(node)
        return self._nodes[node]

    @property
    def nodes(self) -> tuple[str, ...]:
        return tuple(self._nodes)

    @property
    def edges(self) -> dict[str, tuple[str, str]]:
        """Edge name -> (u, v), in insertion order. A new dict on each access."""
        return {name: (u, v) for name, (u, v, _) in self._edges.items()}

    @property
    def num_nodes(self) -> int:
        return len(self._nodes)

    @property
    def num_edges(self) -> int:
        return len(self._edges)

    #
    # Validation and serialization
    #

    def validate(self) -> None:
        """Check the size limits prunejuice requires. Connectivity holds by construction."""
        if not self._edges:
            raise TemplateError("template has no edges")
        if len(self._nodes) > MAX_NODES:
            raise TemplateError(f"template has {len(self._nodes)} nodes; at most {MAX_NODES} are allowed")
        if len(self._edges) > MAX_EDGES:
            raise TemplateError(f"template has {len(self._edges)} edges; at most {MAX_EDGES} are allowed")

    def _clippy_json(self) -> dict[str, Any]:
        """Serialization hook for clippy: lets a Template be passed to MetallGraph methods."""
        self.validate()
        out: dict[str, Any] = {
            "edges": {name: [u, v] if c is None else [u, v, c] for name, (u, v, c) in self._edges.items()}
        }
        nodes = {n: c for n, c in self._nodes.items() if c is not None}
        if nodes:
            out["nodes"] = nodes
        return out

    #
    # Python protocol
    #

    def __eq__(self, other: object) -> bool:
        # Constraints are compared by their rules: jsonlogic overloads == to
        # build an expression. Insertion order and edge orientation are
        # ignored; edge names count.
        if not isinstance(other, Template):
            return NotImplemented

        def key(t: Template) -> tuple[dict[str, Any], dict[str, Any]]:
            return (
                {n: _rule(c) for n, c in t._nodes.items()},
                {name: (frozenset((u, v)), _rule(c)) for name, (u, v, c) in t._edges.items()},
            )

        return key(self) == key(other)

    __hash__ = None  # type: ignore[assignment]  # mutable

    def __repr__(self) -> str:
        return f"<Template: {self.num_nodes} nodes, {self.num_edges} edges>"

    def __str__(self) -> str:
        rows = [(f"{name}: {u} -- {v}", c) for name, (u, v, c) in self._edges.items()]
        rows += [(n, c) for n, c in self._nodes.items() if c is not None]
        width = max((len(label) for label, c in rows if c is not None), default=0)
        lines = [f"Template: {self.num_nodes} nodes, {self.num_edges} edges"]
        for label, c in rows:
            lines.append(f"  {label}" if c is None else f"  {label:<{width}}  {json.dumps(_rule(c))}")
        return "\n".join(lines)

    #
    # Helpers
    #

    def _check_node(self, node: str) -> None:
        _check_str("node", node)
        if node not in self._nodes:
            raise TemplateError(f"no node {node!r}; nodes are created by add_edge")

    def _check_edge(self, name: str) -> None:
        _check_str("edge", name)
        if name not in self._edges:
            raise TemplateError(f"no edge {name!r}")


__all__ = ["Template"]

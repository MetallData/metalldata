// Copyright Lawrence Livermore National Security, LLC and other MetallData
// Project Developers. See the top-level COPYRIGHT file for details.
//
// SPDX-License-Identifier: MIT

// PruneJuice pattern matching. Currently runs Local Constraint Checking (LCC);
// non-local constraint checking will be added as further stages.
// Reza, Ripeanu, Tripoul, Sanders, Pearce. "PruneJuice: Pruning Trillion-edge
// Graphs to a Precise Pattern-Matching Solution", SC18 (Algs. 2-4).
//
// Every background vertex v keeps omega(v), the set of template vertices it
// may still match (a bitmask), and its active neighbors. Each round, active
// vertices send omega to their neighbors; then each vertex
//  - drops neighbors that did not report or that cannot match any template
//    neighbor of any candidate in omega(v) (edge elimination), and
//  - drops candidates q from omega(v) whose template neighbors cannot be
//    covered by distinct remaining neighbors (vertex refinement, checked
//    exactly as a small bipartite matching).
// Rounds repeat until nothing changes. All graphs are treated as undirected.
//
// Templates may be multigraphs. Template edges are grouped by vertex pair;
// a background neighbor can serve a template pair only if its parallel edges
// can be assigned one-to-one to the pair's template edges, each background
// edge matching its template edge's predicate. That is decided once, after
// the adjacency is built, and the rounds then work on template pairs.

#include <algorithm>
#include <bit>
#include <cstdint>
#include <functional>
#include <map>
#include <set>
#include <string_view>
#include <utility>
#include <vector>

#include <boost/unordered/unordered_flat_map.hpp>
#include <ygm/comm.hpp>

#include <metalldata/metall_graph.hpp>

namespace metalldata {

namespace {

using node_locator = metall_graph::node_locator;
using edge_locator = metall_graph::edge_locator;

constexpr uint64_t bit(size_t i) { return uint64_t{1} << i; }

constexpr size_t max_template_edges = metall_graph::pattern_template::max_edges;

template <typename Fn>
void for_each_bit(uint64_t mask, Fn fn) {
  for (; mask != 0; mask &= mask - 1) {
    fn(static_cast<size_t>(std::countr_zero(mask)));
  }
}

struct lcc_nbr {
  node_locator nbr;
  uint64_t     pmask = 0;  ///< template pairs the parallel edges can serve
  uint64_t     recv = 0;   ///< omega(nbr) received this round, then phi
  std::vector<std::pair<edge_locator, uint64_t>> edges;  ///< per-edge masks
};

struct lcc_vertex {
  uint64_t             omega = 0;
  bool                 active = false;
  std::vector<lcc_nbr> adj;  ///< sorted by nbr
};

/// Template adjacency: for each template vertex q, its distinct neighbors
/// (q', p), where p indexes the template vertex pair {q, q'}.
using template_adj = std::vector<std::vector<std::pair<size_t, size_t>>>;

/// Template vertices q' that `nb` may match given our candidates `omega`.
uint64_t compute_phi(const template_adj& tadj, uint64_t omega,
                     const lcc_nbr& nb, uint64_t nb_omega) {
  uint64_t allowed = 0;
  for_each_bit(omega, [&](size_t q) {
    for (const auto& [qp, p] : tadj[q]) {
      if (nb.pmask & bit(p)) {
        allowed |= bit(qp);
      }
    }
  });
  return allowed & nb_omega;
}

/// True if each of the k template neighbors can be assigned a distinct
/// background neighbor. groups holds (signature over k, count) pairs.
bool can_cover(size_t k, const std::vector<std::pair<uint64_t, size_t>>& groups) {
  std::vector<size_t>              used(groups.size(), 0);
  std::vector<std::vector<size_t>> assigned(groups.size());
  std::vector<char>                visited;

  std::function<bool(size_t)> augment = [&](size_t t) -> bool {
    for (size_t g = 0; g < groups.size(); ++g) {
      if (visited[g] || !(groups[g].first & bit(t))) {
        continue;
      }
      visited[g] = 1;
      if (used[g] < groups[g].second) {
        ++used[g];
        assigned[g].push_back(t);
        return true;
      }
      for (auto& other : assigned[g]) {
        if (augment(other)) {
          other = t;
          return true;
        }
      }
    }
    return false;
  };

  for (size_t t = 0; t < k; ++t) {
    visited.assign(groups.size(), 0);
    if (!augment(t)) {
      return false;
    }
  }
  return true;
}

/// Can the template edges in `tmask` be assigned to distinct background edges,
/// given the background edges' template-edge masks grouped as (mask, count)?
bool pair_feasible(uint64_t tmask,
                   const std::vector<std::pair<uint64_t, size_t>>& edge_groups) {
  std::vector<size_t> tedges;
  for_each_bit(tmask, [&](size_t e) { tedges.push_back(e); });
  const size_t k = tedges.size();
  std::vector<std::pair<uint64_t, size_t>> groups;
  for (const auto& [mask, count] : edge_groups) {
    uint64_t sig = 0;
    for (size_t t = 0; t < k; ++t) {
      if (mask & bit(tedges[t])) {
        sig |= bit(t);
      }
    }
    if (sig != 0) {
      groups.emplace_back(sig, std::min(count, k));
    }
  }
  return can_cover(k, groups);
}

/// Can template vertex q be matched at a vertex with neighbors `adj`, whose
/// recv fields hold phi?
bool meets_neighbor_constraints(const template_adj& tadj, size_t q,
                                const std::vector<lcc_nbr>& adj) {
  const auto& tnbrs = tadj[q];
  const size_t k = tnbrs.size();
  if (adj.size() < k) {
    return false;
  }

  boost::unordered_flat_map<uint64_t, size_t> sig_counts;
  uint64_t                                    covered = 0;
  for (const auto& nb : adj) {
    uint64_t sig = 0;
    for (size_t t = 0; t < k; ++t) {
      const auto& [qp, p] = tnbrs[t];
      if ((nb.pmask & bit(p)) && (nb.recv & bit(qp))) {
        sig |= bit(t);
      }
    }
    if (sig != 0) {
      auto& c = sig_counts[sig];
      c = std::min(c + 1, k);
      covered |= sig;
    }
  }
  const uint64_t all = (k == 64) ? ~uint64_t{0} : bit(k) - 1;
  if (covered != all) {
    return false;
  }

  std::vector<std::pair<uint64_t, size_t>> groups(sig_counts.begin(),
                                                  sig_counts.end());
  return can_cover(k, groups);
}

}  // namespace

result<> metall_graph::pattern_template::validate() const {
  const size_t nq = vertex_names.size();
  if (nq == 0 || nq > max_vertices) {
    return std::unexpected(std::format(
      "template must have between 1 and {} vertices", max_vertices));
  }
  if (vertex_preds.size() != nq) {
    return std::unexpected("template vertex predicates mismatch");
  }
  if (edges.empty() || edges.size() > max_edges) {
    return std::unexpected(
      std::format("template must have between 1 and {} edges", max_edges));
  }

  auto check_pred = [](const where_clause& w) {
    return w.empty() || w.is_node_clause() || w.is_edge_clause();
  };
  for (size_t q = 0; q < nq; ++q) {
    if (!check_pred(vertex_preds[q])) {
      return std::unexpected(std::format(
        "template vertex {}: predicate must reference only node or only edge "
        "series",
        vertex_names[q]));
    }
  }

  std::vector<std::vector<size_t>> adj(nq);
  std::set<std::string_view>       names;
  for (const auto& e : edges) {
    if (e.name.empty()) {
      return std::unexpected("template edge names must not be empty");
    }
    if (!names.insert(e.name).second) {
      return std::unexpected(
        std::format("duplicate template edge name {}", e.name));
    }
    if (std::ranges::find(vertex_names, e.name) != vertex_names.end()) {
      return std::unexpected(std::format(
        "template name {} is both an edge and a vertex name", e.name));
    }
    if (e.u >= nq || e.v >= nq) {
      return std::unexpected(
        std::format("template edge {}: endpoint out of range", e.name));
    }
    if (e.u == e.v) {
      return std::unexpected(std::format("template edge {}: self loop on {}",
                                         e.name, vertex_names[e.u]));
    }
    if (!check_pred(e.pred)) {
      return std::unexpected(std::format(
        "template edge {}: predicate must reference only node or only edge "
        "series",
        e.name));
    }
    adj[e.u].push_back(e.v);
    adj[e.v].push_back(e.u);
  }

  std::vector<char>   seen(nq, 0);
  std::vector<size_t> stack{0};
  seen[0] = 1;
  size_t nseen = 1;
  while (!stack.empty()) {
    auto q = stack.back();
    stack.pop_back();
    for (auto qp : adj[q]) {
      if (!seen[qp]) {
        seen[qp] = 1;
        ++nseen;
        stack.push_back(qp);
      }
    }
  }
  if (nseen != nq) {
    return std::unexpected("template must be connected");
  }
  return {};
}

result<metall_graph::prunejuice_stats> metall_graph::prunejuice(
  const pattern_template& tmpl, const series_name& out_edge_name,
  const series_name& out_node_name, const where_clause& where) {
  if (!out_edge_name.is_edge_series()) {
    return std::unexpected(
      std::format("Invalid edge series name: {}", out_edge_name.qualified()));
  }
  if (!out_node_name.is_node_series()) {
    return std::unexpected(
      std::format("Invalid node series name: {}", out_node_name.qualified()));
  }
  for (const auto& name : {out_edge_name, out_node_name}) {
    if (has_series(name)) {
      return std::unexpected(
        std::format("Series {} already exists", name.qualified()));
    }
  }
  if (auto v = tmpl.validate(); !v) {
    return std::unexpected(v.error());
  }

  //
  // Group template edges by vertex pair: pair_tmask[p] holds the template
  // edges between the two vertices of pair p.
  const size_t          nq = tmpl.num_vertices();
  template_adj          tadj(nq);
  std::vector<uint64_t> pair_tmask;
  {
    std::map<std::pair<size_t, size_t>, size_t> pair_idx;
    for (size_t e = 0; e < tmpl.edges.size(); ++e) {
      auto [u, v] = std::minmax(tmpl.edges[e].u, tmpl.edges[e].v);
      auto [it, inserted] = pair_idx.try_emplace({u, v}, pair_tmask.size());
      if (inserted) {
        pair_tmask.push_back(0);
        tadj[u].emplace_back(v, it->second);
        tadj[v].emplace_back(u, it->second);
      }
      pair_tmask[it->second] |= bit(e);
    }
  }

  using state_map = boost::unordered_flat_map<local_node_idx_type, lcc_vertex>;
  state_map         state;
  static state_map* sp_state;
  sp_state = &state;

  //
  // Candidate initialization: omega(v) = template vertices whose predicate v
  // satisfies. Wildcard vertices are applied during the adjacency build.
  uint64_t wild_vmask = 0;
  for (size_t q = 0; q < nq; ++q) {
    if (tmpl.vertex_preds[q].empty()) {
      wild_vmask |= bit(q);
      continue;
    }
    priv_for_all_nodes(
      [&](local_node_idx_type nid) { state[nid].omega |= bit(q); },
      tmpl.vertex_preds[q]);
  }

  //
  // Template edges each local edge may match.
  boost::unordered_flat_map<local_edge_idx_type, uint64_t> edge_masks;
  uint64_t                                                 wild_emask = 0;
  for (size_t e = 0; e < tmpl.edges.size(); ++e) {
    if (tmpl.edges[e].pred.empty()) {
      wild_emask |= bit(e);
      continue;
    }
    priv_for_all_edges(
      [&](local_edge_idx_type eid) { edge_masks[eid] |= bit(e); },
      tmpl.edges[e].pred);
  }

  //
  // Build undirected adjacency on the owners of each endpoint.
  auto add_nbr = [](local_node_idx_type lid, node_locator nbr, edge_locator el,
                    uint64_t emask, uint64_t wild) {
    auto& st = (*sp_state)[lid];
    st.omega |= wild;
    st.adj.push_back(lcc_nbr{nbr, 0, 0, {{el, emask}}});
  };
  priv_for_all_edges(
    [&](local_edge_idx_type eid) {
      auto [u, v] = pl_get_edge_uv_locators(eid);
      if (u == v) {
        return;
      }
      uint64_t emask = wild_emask;
      if (auto it = edge_masks.find(eid); it != edge_masks.end()) {
        emask |= it->second;
      }
      if (emask == 0) {
        return;
      }
      auto el = make_edge_locator(m_comm.rank(), eid);
      m_comm.async(owner(u), add_nbr, local(u), v, el, emask, wild_vmask);
      m_comm.async(owner(v), add_nbr, local(v), u, el, emask, wild_vmask);
    },
    where);
  m_comm.barrier();
  edge_masks.clear();

  // Merge parallel edges into a single neighbor entry, then decide which
  // template pairs each neighbor's parallel edges can serve. Neighbors that
  // can serve none are dropped.
  for (auto& [lid, st] : state) {
    std::ranges::sort(st.adj, {}, &lcc_nbr::nbr);
    std::vector<lcc_nbr> merged;
    for (auto& nb : st.adj) {
      if (!merged.empty() && merged.back().nbr == nb.nbr) {
        merged.back().edges.insert(merged.back().edges.end(), nb.edges.begin(),
                                   nb.edges.end());
      } else {
        merged.push_back(std::move(nb));
      }
    }
    for (auto& nb : merged) {
      boost::unordered_flat_map<uint64_t, size_t> mask_counts;
      for (const auto& [el, emask] : nb.edges) {
        auto& c = mask_counts[emask];
        c = std::min(c + 1, max_template_edges);
      }
      std::vector<std::pair<uint64_t, size_t>> edge_groups(mask_counts.begin(),
                                                           mask_counts.end());
      for (size_t p = 0; p < pair_tmask.size(); ++p) {
        if (pair_feasible(pair_tmask[p], edge_groups)) {
          nb.pmask |= bit(p);
        }
      }
    }
    std::erase_if(merged, [](const lcc_nbr& nb) { return nb.pmask == 0; });
    st.adj = std::move(merged);
    st.active = st.omega != 0 && !st.adj.empty();
  }

  //
  // LCC rounds until fixpoint.
  auto recv_omega = [](local_node_idx_type lid, node_locator sender,
                       uint64_t omega) {
    auto it = sp_state->find(lid);
    if (it == sp_state->end() || !it->second.active) {
      return;
    }
    auto& adj = it->second.adj;
    auto  nit = std::ranges::lower_bound(adj, sender, {}, &lcc_nbr::nbr);
    if (nit != adj.end() && nit->nbr == sender) {
      nit->recv = omega;
    }
  };

  prunejuice_stats stats;
  bool             changed = true;
  while (changed) {
    ++stats.lcc_rounds;
    for (auto& [lid, st] : state) {
      for (auto& nb : st.adj) {
        nb.recv = 0;
      }
    }
    m_comm.barrier();

    for (const auto& [lid, st] : state) {
      if (!st.active) {
        continue;
      }
      auto self = make_node_locator(m_comm.rank(), lid);
      for (const auto& nb : st.adj) {
        m_comm.async(owner(nb.nbr), recv_omega, local(nb.nbr), self, st.omega);
      }
    }
    m_comm.barrier();

    bool local_changed = false;
    for (auto& [lid, st] : state) {
      if (!st.active) {
        continue;
      }
      const auto old_omega = st.omega;
      const auto old_degree = st.adj.size();
      // Edge elimination.
      std::erase_if(st.adj, [&](lcc_nbr& nb) {
        nb.recv = compute_phi(tadj, st.omega, nb, nb.recv);
        return nb.recv == 0;
      });
      // Vertex refinement.
      for_each_bit(st.omega, [&](size_t q) {
        if (!meets_neighbor_constraints(tadj, q, st.adj)) {
          st.omega &= ~bit(q);
        }
      });
      if (st.omega == 0 || st.adj.empty()) {
        st.active = false;
      }
      local_changed |= st.omega != old_omega || st.adj.size() != old_degree;
    }
    changed = ygm::logical_or(local_changed, m_comm);
  }

  //
  // Output: false for every in-scope edge and node, then true for survivors.
  // A background edge survives if it can serve some template edge of a pair
  // its endpoints still match.
  auto edge_survives = [&](const lcc_vertex& st, const lcc_nbr& nb,
                           uint64_t emask) {
    bool ok = false;
    for_each_bit(st.omega, [&](size_t q) {
      for (const auto& [qp, p] : tadj[q]) {
        ok |= (nb.pmask & bit(p)) && (nb.recv & bit(qp)) &&
              (emask & pair_tmask[p]);
      }
    });
    return ok;
  };

  size_t local_nodes = 0;
  size_t local_edges = 0;

  // Writable only while writing the output; the closing barrier must stay
  // inside.
  {
    write_guard wguard(*this);
    auto out_idx = priv_add_edge_series<bool>(out_edge_name.unqualified());
    auto out_node_idx =
      priv_add_node_series<bool>(out_node_name.unqualified());
    priv_for_all_edges(
      [&](local_edge_idx_type eid) { pl_set_edge_field(out_idx, eid, false); },
      where);
    priv_for_all_nodes(
      [&](local_node_idx_type nid) {
        pl_set_node_field(out_node_idx, nid, false);
      },
      where);
    m_comm.barrier();

    for (const auto& [lid, st] : state) {
      if (!st.active) {
        continue;
      }
      ++local_nodes;
      pl_set_node_field(out_node_idx, lid, true);
      auto self = make_node_locator(m_comm.rank(), lid);
      for (const auto& nb : st.adj) {
        if (!(self < nb.nbr)) {
          continue;
        }
        for (const auto& [el, emask] : nb.edges) {
          if (!edge_survives(st, nb, emask)) {
            continue;
          }
          ++local_edges;
          m_comm.async(
            owner(el),
            [](ygm_ptr_type p, local_edge_idx_type eid,
               edge_series_idx_type sidx) {
              p->pl_set_edge_field(sidx, eid, true);
            },
            pthis, local(el), out_idx);
        }
      }
    }
    m_comm.barrier();
  }

  stats.num_nodes = ygm::sum(local_nodes, m_comm);
  stats.num_edges = ygm::sum(local_edges, m_comm);
  sp_state = nullptr;
  return stats;
}

}  // namespace metalldata

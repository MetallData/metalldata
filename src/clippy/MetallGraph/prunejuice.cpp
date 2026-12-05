// Copyright Lawrence Livermore National Security, LLC and other MetallData
// Project Developers. See the top-level COPYRIGHT file for details.
//
// SPDX-License-Identifier: MIT

#define WITH_YGM 1
#include <clippy/clippy.hpp>
#include <stdexcept>
#include <ygm/comm.hpp>
#include <metalldata/metall_graph.hpp>
#include "utils.hpp"

static const std::string method_name = "prunejuice";
static const std::string state_name = "INTERNAL";
static const std::string kp_state_name = "keypaths";

int main(int argc, char **argv) try {
  ygm::comm comm(&argc, &argv);

  clippy::clippy clip{
    method_name,
    "PruneJuice pattern matching: marks the edges and nodes that may "
    "participate in a match of the template. Currently runs local constraint "
    "checking (LCC)."};
  clip.add_required_state<std::string>("path", "Storage path for MetallGraph");
  // Required arguments are positional in the order they are added.
  clip.add_required<boost::json::object>(
    "template",
    "Template: {\"edges\": {name: [u, v] | [u, v, predicate], ...}, "
    "\"nodes\": {u: predicate, ...}}; \"nodes\" is optional");
  clip.add_required<std::string>(
    "output",
    "Output series name; creates bool series edge.<output> and "
    "node.<output>");
  clip.add_optional<boost::json::object>("where", "where clause",
                                         boost::json::object{});

  // no object-state requirements in constructor
  if (clip.parse(argc, argv, comm)) {
    return 0;
  }

  auto path = clip.get_state<std::string>("path");
  auto tmpl_obj = clip.get<boost::json::object>("template");
  auto output = clip.get<std::string>("output");
  auto where = clip.get<boost::json::object>("where");

  metalldata::metall_graph::where_clause where_c;
  if (where.contains("rule")) {
    where_c = metalldata::metall_graph::where_clause(where["rule"]);
  }

  metalldata::metall_graph::series_name sname(output);
  if (!sname.prefix().empty() || sname.unqualified().empty()) {
    comm.cerr0("Invalid output name ", output,
               ": give a bare name; prunejuice creates edge.", output,
               " and node.", output);
    return -1;
  }
  metalldata::metall_graph::series_name edge_name("edge", output);
  metalldata::metall_graph::series_name node_name("node", output);

  auto tmpl = metalldata::parse_pattern_template(tmpl_obj);
  if (!tmpl) {
    comm.cerr0(tmpl.error());
    return -1;
  }

  metalldata::metall_graph mg(comm, path, false);
  auto rc = mg.prunejuice(tmpl.value(), edge_name, node_name, where_c);

  if (!rc) {
    comm.cerr0(rc.error());
    return -1;
  }

  for (const auto &[warn, count] : rc.warnings()) {
    comm.cerr0(std::format("{} : {}", warn, count));
  }

  boost::json::object stats{
    {"num_nodes", rc.value().num_nodes},
    {"num_edges", rc.value().num_edges},
    {"lcc", boost::json::object{{"rounds", rc.value().lcc_rounds}}}};
  clip.to_return(stats);
  clip.update_keypaths(mg.get_keypath_info());
  return 0;
} catch (const std::runtime_error &e) {
  std::cerr << "Error in execution: " << e.what() << "; aborting.\n";
} catch (...) {
  std::cerr << "Unknown error in execution; aborting.\n";
}

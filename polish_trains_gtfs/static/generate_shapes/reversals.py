# SPDX-FileCopyrightText: 2026 Marcin Kasznia
# SPDX-License-Identifier: MIT

from collections import defaultdict
from math import cos, radians

import routx


def is_reversal(previous: routx.Node, via: routx.Node, following: routx.Node) -> bool:
    """Checks if going previous→via→following turns by more than 90 degrees, which a train can't
    do without reversing (e.g. between the two diverging tracks of a switch)."""
    scale = cos(radians(via.lat))
    dx_previous, dy_previous = (previous.lon - via.lon) * scale, previous.lat - via.lat
    dx_following, dy_following = (following.lon - via.lon) * scale, following.lat - via.lat
    return dx_previous * dx_following + dy_previous * dy_following > 0.0


def prevent_reversals_at_switches(graph: routx.Graph) -> int:
    """Makes it impossible for routes to reverse at nodes joining more than two tracks.
    Such nodes get a copy for every side they can be entered from, with edges only to tracks
    on the opposite side, like the copies routx makes for turn restrictions. Routes can still
    start at the original node in any direction, and end at any of the copies.

    Nodes must not be inserted into the graph afterwards, as edges of the copies would
    bypass them. Returns the number of changed nodes."""
    nodes = {node_id: graph[node_id] for node_id in graph}
    incoming = defaultdict[int, set[int]](set)
    for node_id in nodes:
        for edge in graph.get_edges(node_id):
            incoming[edge.to].add(node_id)

    changed = 0
    next_node_id = max(nodes, default=0) + 1
    for via in list(nodes.values()):
        edges = graph.get_edges(via.id)
        neighbors = {nodes[i].osm_id for i in incoming[via.id]}
        neighbors.update(nodes[edge.to].osm_id for edge in edges)
        if len(neighbors) <= 2:
            continue

        entries_by_exits = defaultdict[tuple[routx.Edge, ...], list[int]](list)
        for previous in incoming[via.id]:
            exits = tuple(e for e in edges if not is_reversal(nodes[previous], via, nodes[e.to]))
            entries_by_exits[exits].append(previous)

        for exits, entries in entries_by_exits.items():
            copy = routx.Node(next_node_id, via.osm_id, via.lat, via.lon)
            next_node_id += 1
            graph[copy.id] = nodes[copy.id] = copy
            for edge in exits:
                graph.set_edge(copy.id, *edge)
                incoming[edge.to].add(copy.id)
            for previous in entries:
                graph.set_edge(previous, copy.id, graph.get_edge(previous, via.id))
                graph.delete_edge(previous, via.id)
            incoming[copy.id].update(entries)
        incoming[via.id].clear()
        changed += 1
    return changed

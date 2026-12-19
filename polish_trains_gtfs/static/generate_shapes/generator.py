# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-License-Identifier: MIT

import logging
from collections.abc import Iterable, Mapping, Sequence
from itertools import pairwise

import routx

from .model import GeneratedShape, GraphTag, MatchedNode, Point
from .reversals import is_reversal

logger = logging.getLogger("ShapeGenerator")


class ShapeGenerator:
    MAX_TURNAROUND_AVOIDANCE = 1.5
    MAX_TURNAROUND_AVOIDANCE_KM = 2.0

    def __init__(
        self,
        graphs: Mapping[GraphTag, routx.Graph],
        shape_id_prefix: str = "",
    ) -> None:
        self.graphs = graphs
        self.shape_id_counter = 0
        self.shape_id_prefix = shape_id_prefix
        self.connector_count = 0
        self.max_connector_km = 0.0
        self.turnaround_count = 0

    def _get_next_shape_id(self) -> str:
        id = f"{self.shape_id_prefix}{self.shape_id_counter}"
        self.shape_id_counter += 1
        return id

    def generate(self, nodes: Iterable[MatchedNode]) -> GeneratedShape:
        shape = GeneratedShape(self._get_next_shape_id())
        total_distance = 0.0
        arrived_from: int | None = None  # second-to-last node of the previous leg

        for i, (from_, to) in enumerate(pairwise(nodes)):
            # Record the vertex of the first stop
            if i == 0:
                assert from_.stop_sequence is not None
                shape.stop_vertices.append((from_.stop_sequence, 0))

            if from_.graph is to.graph:
                leg_nodes = self.generate_leg(
                    from_.graph,
                    from_.node_id,
                    to.node_id,
                    None if from_.allow_turnaround else arrived_from,
                )
                if len(leg_nodes) >= 2:
                    arrived_from = leg_nodes[-2]

                # Skip first node, as it's the same as previous leg's last node,
                # except for the very first leg
                offset = 0 if i == 0 else 1
            else:
                # Graph switch: connect the nodes with a straight line, keeping only the
                # second node. The matcher never switches graphs on the first pair, so the
                # first node was already added by the previous leg.
                leg_nodes = [to.node_id]
                offset = 0
                arrived_from = None
                node = self.graphs[to.graph][to.node_id]
                connector_km = shape.points[-1].distance_to_km(node.lat, node.lon)
                self.connector_count += 1
                self.max_connector_km = max(self.max_connector_km, connector_km)
                logger.debug(
                    "Graph switch connector of %.3f km between nodes %d and %d",
                    connector_km,
                    from_.node_id,
                    to.node_id,
                )

            # Save the points of the shape
            graph = self.graphs[to.graph]
            for node_id in leg_nodes[offset:]:
                node = graph[node_id]
                if shape.points:
                    last = shape.points[-1]
                    if (round(last.lat, 6), round(last.lon, 6)) == (
                        round(node.lat, 6),
                        round(node.lon, 6),
                    ):
                        continue
                    total_distance += last.distance_to_km(node.lat, node.lon)
                shape.points.append(Point(node.lat, node.lon, total_distance))

            # Record the vertex of the stop
            if to.stop_sequence is not None:
                shape.stop_vertices.append((to.stop_sequence, len(shape.points) - 1))

        return shape

    def generate_leg(
        self,
        graph: GraphTag,
        from_: int,
        to: int,
        arrived_from: int | None = None,
    ) -> Sequence[int]:
        if graph is GraphTag.RAILWAYS_PBF and arrived_from is not None:
            nodes = self.find_route_without_turning_back(graph, from_, to, arrived_from)
        else:
            nodes = find_route(self.graphs[graph], graph, from_, to)
        if not nodes:
            logger.error("No shape between nodes %d and %d in %s", from_, to, graph.name)
            return [from_, to]

        return nodes

    def find_route_without_turning_back(
        self,
        tag: GraphTag,
        from_: int,
        to: int,
        arrived_from: int,
    ) -> Sequence[int]:
        """Finds a route which doesn't go back towards `arrived_from`. Legs are routed separately,
        so otherwise nothing would prevent trains from turning around at stops. The
        turn-around is only kept if avoiding it takes over MAX_TURNAROUND_AVOIDANCE times or
        MAX_TURNAROUND_AVOIDANCE_KM longer (e.g. trains reversing at a station)."""
        graph = self.graphs[tag]
        nodes = find_route(graph, tag, from_, to)
        previous, via = graph[arrived_from], graph[from_]
        if len(nodes) < 2 or not is_reversal(previous, via, graph[nodes[1]]):
            return nodes

        back_edges = [e for e in graph.get_edges(from_) if is_reversal(previous, via, graph[e.to])]
        for edge in back_edges:
            graph.delete_edge(from_, edge.to)
        try:
            forward_nodes = find_route(graph, tag, from_, to)
        finally:
            for edge in back_edges:
                graph.set_edge(from_, *edge)

        length = self.length_km(tag, nodes)
        if forward_nodes and self.length_km(tag, forward_nodes) <= min(
            self.MAX_TURNAROUND_AVOIDANCE * length,
            self.MAX_TURNAROUND_AVOIDANCE_KM + length,
        ):
            return forward_nodes
        self.turnaround_count += 1
        logger.debug("Shape turns around at node %d towards %d", from_, to)
        return nodes

    def length_km(self, graph: GraphTag, nodes: Sequence[int]) -> float:
        points = [self.graphs[graph][node_id] for node_id in nodes]
        return sum(routx.earth_distance(a.lat, a.lon, b.lat, b.lon) for a, b in pairwise(points))

    def route_length_km(self, graph: GraphTag, from_: int, to: int) -> float | None:
        try:
            nodes = self.graphs[graph].find_route(from_, to)
        except routx.StepLimitExceeded:
            return None
        if not nodes:
            return None
        return self.length_km(graph, nodes)


def find_route(
    graph: routx.Graph,
    tag: GraphTag,
    from_: int,
    to: int,
    step_limit: int = routx.DEFAULT_STEP_LIMIT,
) -> Sequence[int]:
    """Finds the route between two nodes, returning an empty sequence if there is none."""
    try:
        return graph.find_route(
            from_,
            to,
            without_turn_around=(tag is GraphTag.RAILWAYS_PBF),
            step_limit=step_limit,
        )
    except routx.StepLimitExceeded:
        return []

# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-License-Identifier: MIT

from collections import defaultdict
from itertools import pairwise
from typing import ClassVar

import routx
from impuls import Task, TaskRuntime
from impuls.model import Route, Stop

from .abroad import route_nodes
from .model import GeneratedShape, get_stop_times, save_shape, select_trips


class GenerateBusShapes(Task):
    """Generates GTFS shapes for bus trips from geo.osm."""

    MAX_DISTANCE_KM: ClassVar[float] = 0.05

    def __init__(self, graph_resource: str) -> None:
        super().__init__()
        self.graph_resource = graph_resource

    def execute(self, r: TaskRuntime) -> None:
        geo_path = r.resources[self.graph_resource].stored_at
        self.logger.info("Loading routing graph from %s", self.graph_resource)
        graph = routx.Graph()
        graph.add_from_osm_file(geo_path, routx.OsmProfile.BUS)

        self.logger.info("Loading trip matching lookup table")
        with r.db.retrieve_all(Stop) as q:
            stops = list(q)
        stop_coords = {s.id: (s.lat, s.lon) for s in stops}

        kd_tree = routx.KDTree.build(graph)
        stop_to_node = dict[str, int]()
        for stop in stops:
            if "BUS" in stop.id:
                candidate = kd_tree.find_nearest_node(stop.lat, stop.lon)
                distance = routx.earth_distance(stop.lat, stop.lon, candidate.lat, candidate.lon)
                if distance <= self.MAX_DISTANCE_KM:
                    stop_to_node[stop.id] = candidate.id

        self.logger.info("Selecting trips")
        trips = select_trips(r.db, Route.Type.BUS)

        self.logger.debug("Matching %d trips with nodes", len(trips))
        grouped_trips = defaultdict[tuple[tuple[int, int], ...], list[tuple[str, tuple[str, ...]]]](
            list
        )
        skipped_unmatched = list[str]()
        matched_count = 0
        for trip in trips:
            stop_times = get_stop_times(r.db, trip.id)
            if len(stop_times) < 2:
                skipped_unmatched.append(trip.id)
                continue
            nodes = [stop_to_node.get(st.stop_id) for st in stop_times]
            if any(node_id is None for node_id in nodes):
                skipped_unmatched.append(trip.id)
                continue
            key = tuple(
                (node_id, st.stop_sequence)
                for node_id, st in zip(nodes, stop_times, strict=True)
                if node_id is not None
            )
            grouped_trips[key].append((trip.id, tuple(st.stop_id for st in stop_times)))
            matched_count += 1

        self.logger.debug(
            "Matched %d / %d (%.2f %%) trips",
            matched_count,
            len(trips),
            100 * matched_count / max(len(trips), 1),
        )

        self.logger.info("Generating %d shapes", len(grouped_trips))
        with r.db.transaction():
            for shape_idx, (key, group_trips) in enumerate(grouped_trips.items()):
                if shape_idx and shape_idx % 50 == 0:
                    self.logger.info("Generated %d/%d shapes", shape_idx, len(grouped_trips))
                shape = GeneratedShape(f"BUS_{shape_idx}")
                for leg_idx, ((from_node, from_seq), (to_node, to_seq)) in enumerate(pairwise(key)):
                    if leg_idx == 0:
                        shape.stop_vertices.append((from_seq, 0))
                    leg_nodes = route_nodes(graph, from_node, to_node)
                    offset = 0 if leg_idx == 0 else 1
                    for node_id in leg_nodes[offset:]:
                        node = graph[node_id]
                        shape.add_point(node.lat, node.lon)
                    shape.stop_vertices.append((to_seq, len(shape.points) - 1))
                save_shape(r.db, shape, group_trips, stop_coords)

        if skipped_unmatched:
            self.logger.warning(
                "Skipped shapes for %d / %d (%.2f %%) trips "
                "with a stop too far from or missing in the required graph",
                len(skipped_unmatched),
                len(trips),
                100 * len(skipped_unmatched) / len(trips),
            )
            self.logger.warning("Trips with unmatched stops: %s", skipped_unmatched)

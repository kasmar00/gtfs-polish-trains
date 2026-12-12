# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-License-Identifier: MIT

from collections import defaultdict
from collections.abc import Mapping, Sequence
from itertools import pairwise
from math import inf
from typing import ClassVar, cast

import routx
from impuls import DBConnection, Task, TaskRuntime
from impuls.model import Route, Stop, StopTime, Trip
from impuls.tools.types import StrPath
from osmium import FileProcessor
from osmium.osm import NODE, WAY, Node, Way

from .generator import ShapeGenerator
from .matcher import BusMatcher, Matcher, TrainMatcher
from .model import GeneratedShape, GraphTag, MatchedNode, MatchedTrip


class GenerateShapes(Task):
    MAX_STRAIGHT_LINE_DETOUR = 2.0
    MAX_GEO_OSM_DETOUR = 1.5
    AGAINST_PREFERRED_DIRECTION_PENALTY = 1.5
    # Routing profile penalties of service tracks. Not applied to service tracks with
    # a railway=stop node, as trains use them to call at platforms. They must cost more than
    # the slowest main track (1 + MAX_SPEED_PENALTY), otherwise routes leave the main track
    # for a parallel service track and come back.
    SERVICE_PENALTIES: ClassVar[Mapping[str, float]] = {
        "spur": 10.0,
        "siding": 2.0,
        "yard": 2.0,
        "crossover": 2.0,
    }
    # Edges get up to (1 + MAX_SPEED_PENALTY) times more expensive the lower their maxspeed
    # is below REFERENCE_MAXSPEED, so that trains prefer main lines over slower parallel tracks.
    # Service tracks (sidings, spurs, ...) are exempt, as the routing profile penalizes them.
    REFERENCE_MAXSPEED = 160.0
    MAX_SPEED_PENALTY = 0.5

    def __init__(
        self,
        graph_resource: str,
        extra_config_resource: str | None = None,
        pbf_resource: str | None = None,
        turnarounds_resource: str | None = None,
        detours_path: StrPath | None = None,
    ) -> None:
        super().__init__()
        self.graph_resource = graph_resource
        self.extra_config_resource = extra_config_resource
        self.pbf_resource = pbf_resource
        self.turnarounds_resource = turnarounds_resource
        self.detours_path = detours_path
        self.track_services = dict[tuple[int, int], str]()
        self.turnaround_stations = set[str]()

    def execute(self, r: TaskRuntime) -> None:
        # 1. Load resources
        geo_path = r.resources[self.graph_resource].stored_at
        extra_config = (  # type: ignore
            r.resources[self.extra_config_resource].yaml() if self.extra_config_resource else {}
        )
        if self.turnarounds_resource:
            turnarounds = r.resources[self.turnarounds_resource].yaml()
            self.turnaround_stations = {str(i) for i in turnarounds["turnaround_stations"]}

        # 2. Load the graphs
        graphs = dict[GraphTag, routx.Graph]()
        self.logger.info("Loading routing graph from %s", self.graph_resource)
        graphs[GraphTag.GEO_OSM] = self.load_graph(geo_path)
        if self.pbf_resource:
            self.logger.info("Loading routing graph from %s", self.pbf_resource)
            pbf_path = r.resources[self.pbf_resource].stored_at
            graphs[GraphTag.RAILWAYS_PBF] = self.load_graph(pbf_path)
            penalized = self.apply_way_penalties(graphs[GraphTag.RAILWAYS_PBF], pbf_path)
            self.track_services = load_track_services(pbf_path)
            self.logger.info(
                "Adjusted the cost of %d edges for maxspeed, direction or platforms", penalized
            )

        # 3. Load the trip_matcher
        self.logger.info("Loading trip matching lookup table")
        with r.db.retrieve_all(Stop) as q:
            stops = list(q)
        stop_coords = {s.id: (s.lat, s.lon) for s in stops}
        matcher = self.create_matcher()
        matcher.load(graphs, stops, geo_path, extra_config)

        # 4. Select trips to generate shapes for
        self.logger.info("Selecting trips")
        unmatched_trips = self.select_trips(r.db)

        # 5. Match each trips' stops with nodes
        self.logger.debug("Matching %d trips with nodes", len(unmatched_trips))
        matched_trips = self.match_trips(r.db, matcher, unmatched_trips)
        self.logger.debug(
            "Matched %d / %d (%.2f %%) trips",
            len(matched_trips),
            len(unmatched_trips),
            100 * len(matched_trips) / max(len(unmatched_trips), 1),
        )
        matched_ids = {t.trip_id for t in matched_trips}
        skipped_unmatched = [t.id for t in unmatched_trips if t.id not in matched_ids]

        # 6. Group trips by the same sequence of nodes
        self.logger.debug("Grouping trips with the same shape")
        grouped_trips = defaultdict[tuple[MatchedNode, ...], list[MatchedTrip]](list)
        for matched_trip in matched_trips:
            grouped_trips[matched_trip.nodes].append(matched_trip)

        # 7. Generate shapes for every unique sequence of nodes
        self.logger.info("Generating %d shapes", len(grouped_trips))
        generator = ShapeGenerator(graphs, self.get_shape_id_prefix())
        skipped_detour = list[str]()
        detour_polylines = dict[str, str]()
        with r.db.transaction():
            for generated, (nodes, trips) in enumerate(grouped_trips.items()):
                if generated and generated % 50 == 0:
                    self.logger.info("Generated %d/%d shapes", generated, len(grouped_trips))
                shape = generator.generate(nodes)
                if self.should_check_detours() and self.has_detour(generator, shape, trips[0]):
                    trip_ids = [t.trip_id for t in trips]
                    skipped_detour.extend(trip_ids)
                    detour_polylines[shape.shape_id] = shape.encode_polyline()
                    self.logger.warning(
                        "Dropped shape %s with a detour for trips: %s", shape.shape_id, trip_ids
                    )
                    continue
                shape.insert_into(r.db)

                # One shape can serve trips calling at different stops that snapped to the same
                # nodes (e.g. different tracks without a platforms.json point), so stop distances
                # are projected separately for every distinct sequence of stop ids on this shape.
                trips_by_stops = defaultdict[tuple[str, ...], list[str]](list)
                for trip in trips:
                    trips_by_stops[trip.stop_ids].append(trip.trip_id)
                for stop_ids, trip_ids in trips_by_stops.items():
                    stop_distances = shape.project_stops([stop_coords[i] for i in stop_ids])
                    shape.apply_for_many(r.db, trip_ids, stop_distances)

        if generator.connector_count:
            self.logger.info(
                "Inserted %d graph switch connectors, longest %.3f km",
                generator.connector_count,
                generator.max_connector_km,
            )
        if generator.turnaround_count:
            self.logger.info(
                "Kept %d turn-arounds at stops without a reasonable other route",
                generator.turnaround_count,
            )
        self.log_skipped_unmatched(len(unmatched_trips), skipped_unmatched)
        self.log_skipped_detour(len(unmatched_trips), skipped_detour)
        if self.detours_path is not None:
            with open(self.detours_path, "w", encoding="utf-8") as f:
                f.writelines(f"{id}\t{line}\n" for id, line in detour_polylines.items())

    def log_skipped_unmatched(self, total: int, skipped_unmatched: list[str]) -> None:
        if not skipped_unmatched:
            return
        self.logger.warning(
            "Skipped shapes for %d / %d (%.2f %%) trips "
            "with a stop too far from or missing in the required graph",
            len(skipped_unmatched),
            total,
            100 * len(skipped_unmatched) / total,
        )
        self.logger.warning("Trips with unmatched stops: %s", skipped_unmatched)

    def has_detour(
        self,
        generator: ShapeGenerator,
        shape: GeneratedShape,
        trip: MatchedTrip,
    ) -> bool:
        """Checks if any leg of the shape is longer than MAX_STRAIGHT_LINE_DETOUR times the
        straight line between its stops, and also longer than MAX_GEO_OSM_DETOUR times
        the route between them on geo.osm (or there is no such route)."""
        reference_legs = pairwise(trip.reference_nodes)
        for (start, end), (from_node, to_node) in zip(shape.legs(), reference_legs, strict=True):
            length = end.distance - start.distance
            if length <= self.MAX_STRAIGHT_LINE_DETOUR * start.distance_to_km(end.lat, end.lon):
                continue
            if from_node is None or to_node is None:
                return True
            reference = generator.route_length_km(GraphTag.GEO_OSM, from_node, to_node)
            if reference is None or length > self.MAX_GEO_OSM_DETOUR * reference:
                return True
        return False

    def log_skipped_detour(self, total: int, skipped_detour: list[str]) -> None:
        if not skipped_detour:
            return
        self.logger.warning(
            "Dropped shapes for %d / %d (%.2f %%) trips with a leg longer than "
            "%.1fx the straight line and %.1fx the geo.osm route between stops",
            len(skipped_detour),
            total,
            100 * len(skipped_detour) / total,
            self.MAX_STRAIGHT_LINE_DETOUR,
            self.MAX_GEO_OSM_DETOUR,
        )

    def apply_way_penalties(self, graph: routx.Graph, osm_path: StrPath) -> int:
        """Multiplies the cost of edges on ways with a low maxspeed, and of edges against
        the railway:preferred_direction of their way, so that routes keep to the track used
        by trains in their direction (e.g. the right one of a double-track line).
        Removes the profile penalty of service tracks with a railway=stop node.
        Returns the number of changed edges."""
        penalized = 0
        stop_nodes = set[int]()
        for obj in FileProcessor(osm_path, NODE | WAY):  # nodes precede ways in OSM files
            if isinstance(obj, Node):
                if obj.tags.get("railway") == "stop":
                    stop_nodes.add(obj.id)
                continue
            assert isinstance(obj, Way)
            way = obj
            forward_penalty = backward_penalty = self.base_penalty(way, stop_nodes)
            match way.tags.get("railway:preferred_direction"):
                case "forward":
                    backward_penalty *= self.AGAINST_PREFERRED_DIRECTION_PENALTY
                case "backward":
                    forward_penalty *= self.AGAINST_PREFERRED_DIRECTION_PENALTY
                case _:
                    pass
            if forward_penalty == backward_penalty == 1.0:
                continue

            for a, b in pairwise(node.ref for node in way.nodes):
                for from_, to, penalty in ((a, b, forward_penalty), (b, a, backward_penalty)):
                    cost = graph.get_edge(from_, to)
                    if penalty != 1.0 and cost != inf:
                        graph.set_edge(from_, to, cost * penalty)
                        penalized += 1
        return penalized

    def base_penalty(self, way: Way, stop_nodes: set[int]) -> float:
        service = way.tags.get("service")
        if service is None:
            return self.maxspeed_penalty(way.tags.get("maxspeed"))
        profile_penalty = self.SERVICE_PENALTIES.get(service, 1.0)
        if profile_penalty != 1.0 and any(node.ref in stop_nodes for node in way.nodes):
            return 1.0 / profile_penalty
        return 1.0

    def maxspeed_penalty(self, maxspeed: str | None) -> float:
        try:
            speed = int(maxspeed or "")
        except ValueError:
            return 1.0
        if speed <= 0:
            return 1.0
        ratio = min(speed, self.REFERENCE_MAXSPEED) / self.REFERENCE_MAXSPEED
        return 1.0 + self.MAX_SPEED_PENALTY * (1.0 - ratio)

    def load_graph(self, osm_path: StrPath) -> routx.Graph:
        g = routx.Graph()
        g.add_from_osm_file(osm_path, self.get_routx_profile())
        return g

    def get_routx_profile(self) -> routx.OsmProfile | routx.OsmCustomProfile:
        # Like routx.OsmProfile.RAILWAY, but also allows (discouraged) routing over
        # lines under construction, as OSM lags behind reopened lines. Service spurs are
        # heavily discouraged; first match wins, so they must precede railway=rail.
        return routx.OsmCustomProfile(
            name="train",
            penalties=[
                *(routx.OsmPenalty("service", k, v) for k, v in self.SERVICE_PENALTIES.items()),
                routx.OsmPenalty("railway", "rail", 1.0),
                routx.OsmPenalty("railway", "light_rail", 1.0),
                routx.OsmPenalty("railway", "subway", 1.0),
                routx.OsmPenalty("railway", "narrow_gauge", 1.0),
                routx.OsmPenalty("railway", "construction", 2.0),
            ],
            access=["access", "train"],
        )

    def create_matcher(self) -> Matcher:
        return TrainMatcher(self.track_services, self.turnaround_stations)

    def select_trips(self, db: DBConnection) -> list[Trip]:
        return _select_trips_with_route_type(db, Route.Type.RAIL)

    def match_trips(
        self,
        db: DBConnection,
        matcher: Matcher,
        trips: Sequence[Trip],
    ) -> list[MatchedTrip]:
        return [m for trip in trips if (m := matcher.match(trip, _get_stop_times(db, trip.id)))]

    def get_shape_id_prefix(self) -> str:
        return "RAIL_"

    def should_check_detours(self) -> bool:
        return True


class GenerateBusShapes(GenerateShapes):
    def get_routx_profile(self) -> routx.OsmProfile:
        return routx.OsmProfile.BUS

    def select_trips(self, db: DBConnection) -> list[Trip]:
        return _select_trips_with_route_type(db, Route.Type.BUS)

    def create_matcher(self) -> Matcher:
        return BusMatcher()

    def get_shape_id_prefix(self) -> str:
        return "BUS_"

    def should_check_detours(self) -> bool:
        return False


def _select_trips_with_route_type(db: DBConnection, typ: Route.Type) -> list[Trip]:
    with db.raw_execute("SELECT route_id FROM routes WHERE type = ?", (typ.value,)) as q:
        route_ids = [cast(str, i[0]) for i in q]

    trips = list[Trip]()
    for id in route_ids:
        with db.typed_out_execute("SELECT * FROM trips WHERE route_id = ?", Trip, (id,)) as q:
            trips.extend(q)
    return trips


def _get_stop_times(db: DBConnection, trip_id: str) -> list[StopTime]:
    with db.typed_out_execute(
        "SELECT * FROM stop_times WHERE trip_id = ? ORDER BY stop_sequence ASC",
        StopTime,
        (trip_id,),
    ) as query:
        return list(query)


def load_track_services(osm_path: StrPath) -> dict[tuple[int, int], str]:
    """Maps consecutive nodes (in ascending order) of ways with a `service` tag
    (e.g. crossover, siding or spur) to that tag's value."""
    services = dict[tuple[int, int], str]()
    for way in FileProcessor(osm_path, WAY):
        assert isinstance(way, Way)
        if service := way.tags.get("service"):
            for a, b in pairwise(node.ref for node in way.nodes):
                services[min(a, b), max(a, b)] = service
    return services

# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-FileCopyrightText: 2026 Marcin Kasznia
# SPDX-License-Identifier: MIT

import logging
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from itertools import pairwise
from math import cos, floor, inf, radians
from typing import ClassVar, NamedTuple

import routx
from impuls.model import Stop, StopTime
from impuls.tools.types import StrPath

from ...geo import Station, load_stations
from .model import ForceVia, ShapePart, station_id

logger = logging.getLogger(__name__)

# These values belong to a different router and a different map.
# Keep them unchanged so that shapes abroad stay the same.
_SERVICE_PENALTIES: Mapping[str, float] = {
    "spur": 10.0,
    "siding": 2.0,
    "yard": 2.0,
    "crossover": 2.0,
}


def _get_routx_profile() -> routx.OsmCustomProfile:
    return routx.OsmCustomProfile(
        name="train",
        penalties=[
            *(routx.OsmPenalty("service", k, v) for k, v in _SERVICE_PENALTIES.items()),
            routx.OsmPenalty("railway", "rail", 1.0),
            routx.OsmPenalty("railway", "light_rail", 1.0),
            routx.OsmPenalty("railway", "subway", 1.0),
            routx.OsmPenalty("railway", "narrow_gauge", 1.0),
            routx.OsmPenalty("railway", "construction", 2.0),
        ],
        access=["access", "train"],
    )


@dataclass(frozen=True, slots=True)
class _Segment:
    a: routx.Node  # the endpoint with the lower id
    b: routx.Node

    @property
    def key(self) -> tuple[int, int]:
        return self.a.id, self.b.id


class _Projection(NamedTuple):
    distance_km: float
    fraction: float  # position along the segment, 0 at `a` and 1 at `b`
    lat: float
    lon: float
    segment: _Segment


class _TrackIndex:
    """Snaps points to the nearest track of a graph and inserts nodes on segments."""

    CELL_DEG: ClassVar[float] = 0.01
    ENDPOINT_TOLERANCE_KM: ClassVar[float] = 0.002
    FIRST_INSERTED_NODE_ID: ClassVar[int] = 1 << 60

    def __init__(self, graph: routx.Graph) -> None:
        self.graph = graph
        self.cells = defaultdict[tuple[int, int], list[_Segment]](list)
        self.inserted = defaultdict[tuple[int, int], list[tuple[float, int]]](list)
        self.next_node_id = self.FIRST_INSERTED_NODE_ID

        canonical = dict[int, routx.Node]()
        self.turn_restricted = set[int]()  # OSM nodes with copies for turn restrictions
        for node_id in graph:
            node = graph[node_id]
            if node.is_canonical:
                canonical[node_id] = node
            else:
                self.turn_restricted.add(node.osm_id)

        for a in canonical.values():
            for edge in graph.get_edges(a.id):
                b = canonical.get(edge.to)
                if b is None or b.id < a.id and graph.get_edge(b.id, a.id) != inf:
                    continue  # not a track between canonical nodes, or already indexed from `b`
                a_, b_ = (a, b) if a.id < b.id else (b, a)
                segment = _Segment(a_, b_)
                for cell in self._cells_covering(segment):
                    self.cells[cell].append(segment)

    def snap(self, lat: float, lon: float, max_distance_km: float) -> int | None:
        """Returns a node at the nearest point on a track within `max_distance_km`."""
        nearest = min(
            (self._project(segment, lat, lon) for segment in self._nearby(lat, lon)),
            key=lambda p: p.distance_km,
            default=None,
        )
        if nearest is None or nearest.distance_km > max_distance_km:
            return None
        return self._node_at(nearest)

    def _cell(self, lat: float, lon: float) -> tuple[int, int]:
        return floor(lat / self.CELL_DEG), floor(lon / self.CELL_DEG)

    def _cells_covering(self, segment: _Segment) -> Iterator[tuple[int, int]]:
        lat_from, lon_from = self._cell(
            min(segment.a.lat, segment.b.lat), min(segment.a.lon, segment.b.lon)
        )
        lat_to, lon_to = self._cell(
            max(segment.a.lat, segment.b.lat), max(segment.a.lon, segment.b.lon)
        )
        for cell_lat in range(lat_from, lat_to + 1):
            for cell_lon in range(lon_from, lon_to + 1):
                yield cell_lat, cell_lon

    def _nearby(self, lat: float, lon: float) -> set[_Segment]:
        """Returns segments in the 3x3 cells around the point."""
        cell_lat, cell_lon = self._cell(lat, lon)
        return {
            segment
            for d_lat in (-1, 0, 1)
            for d_lon in (-1, 0, 1)
            for segment in self.cells.get((cell_lat + d_lat, cell_lon + d_lon), [])
        }

    @staticmethod
    def _project(segment: _Segment, lat: float, lon: float) -> _Projection:
        a, b = segment.a, segment.b
        scale = cos(radians(lat))
        dx, dy = (b.lon - a.lon) * scale, b.lat - a.lat
        px, py = (lon - a.lon) * scale, lat - a.lat
        length_sq = dx * dx + dy * dy
        t = 0.0 if length_sq == 0 else max(0.0, min(1.0, (px * dx + py * dy) / length_sq))
        p_lat, p_lon = a.lat + t * (b.lat - a.lat), a.lon + t * (b.lon - a.lon)
        return _Projection(routx.earth_distance(lat, lon, p_lat, p_lon), t, p_lat, p_lon, segment)

    def _node_at(self, p: _Projection) -> int:
        """Returns an existing node near the projection, or splits the segment with a new node.
        Do not split segments next to turn-restricted nodes, because edge copies bypass them."""
        a, b = p.segment.a, p.segment.b
        to_a = routx.earth_distance(p.lat, p.lon, a.lat, a.lon)
        to_b = routx.earth_distance(p.lat, p.lon, b.lat, b.lon)
        if min(to_a, to_b) <= self.ENDPOINT_TOLERANCE_KM or not self._splittable(p.segment):
            return a.id if to_a <= to_b else b.id

        inserted = self.inserted[p.segment.key]
        for _, node_id in inserted:
            node = self.graph[node_id]
            if routx.earth_distance(p.lat, p.lon, node.lat, node.lon) <= self.ENDPOINT_TOLERANCE_KM:
                return node_id

        # Find the part of the segment that contains the projection
        points = [(0.0, a.id), *sorted(inserted), (1.0, b.id)]
        before = max((pt for pt in points if pt[0] < p.fraction), key=lambda pt: pt[0])
        after = min((pt for pt in points if pt[0] > p.fraction), key=lambda pt: pt[0])

        node_id = self.next_node_id
        self.next_node_id += 1
        self.graph[node_id] = routx.Node(node_id, node_id, p.lat, p.lon)
        self._split_edge(before[1], after[1], node_id)
        self._split_edge(after[1], before[1], node_id)
        inserted.append((p.fraction, node_id))
        return node_id

    def _splittable(self, segment: _Segment) -> bool:
        return (
            segment.a.osm_id not in self.turn_restricted
            and segment.b.osm_id not in self.turn_restricted
        )

    def _split_edge(self, from_: int, to: int, via: int) -> None:
        """Replaces the edge from_ -> to with from_ -> via -> to and divides its cost."""
        cost = self.graph.get_edge(from_, to)
        if cost == inf:
            return
        f, v, t = self.graph[from_], self.graph[via], self.graph[to]
        first = routx.earth_distance(f.lat, f.lon, v.lat, v.lon)
        second = routx.earth_distance(v.lat, v.lon, t.lat, t.lon)
        share = first / (first + second)
        self.graph.delete_edge(from_, to)
        self.graph.set_edge(from_, via, max(cost * share, first))
        self.graph.set_edge(via, to, max(cost * (1.0 - share), second))


def route_nodes(graph: routx.Graph, from_: int, to: int) -> Sequence[int]:
    """Finds a route between two nodes on geo.osm, or returns `[from_, to]` on failure."""
    try:
        nodes = graph.find_route(from_, to, without_turn_around=False)
    except routx.StepLimitExceeded:
        nodes = list[int]()
    if not nodes:
        logger.error("No shape between nodes %d and %d in GEO_OSM", from_, to)
        return [from_, to]
    return nodes


@dataclass(frozen=True, slots=True)
class AbroadMatch:
    node_ids: tuple[int, ...]
    is_stop: tuple[bool, ...]  # False for a forced point


class AbroadRouter:
    """Matches and routes train legs on geo.osm."""

    MAX_DISTANCE_KM: ClassVar[float] = 0.5

    def __init__(
        self, geo_path: StrPath, stops: Iterable[Stop], force_via: Sequence[ForceVia]
    ) -> None:
        self.graph = routx.Graph()
        self.graph.add_from_osm_file(geo_path, _get_routx_profile())
        index = _TrackIndex(self.graph)

        self.force_via = dict[tuple[str, str], int]()
        for fv in force_via:
            node_id = index.snap(fv.lat, fv.lon, self.MAX_DISTANCE_KM)
            if node_id is None:
                continue
            for pair in fv.pairs:
                self.force_via[pair] = node_id

        stations = load_stations(geo_path)
        self.stop_country = dict[str, str]()
        self.stop_to_node = dict[str, int]()
        self.foreign_stations = dict[str, Station]()

        for stop in stops:
            if "BUS" in stop.id:
                continue
            country = stop.get_extra_field("country") or "PL"
            self.stop_country[stop.id] = country
            if country == "PL":
                if (node_id := index.snap(stop.lat, stop.lon, self.MAX_DISTANCE_KM)) is not None:
                    self.stop_to_node[stop.id] = node_id
            elif station := stations.get(station_id(stop.id)):
                self.foreign_stations[stop.id] = station

    def is_foreign(self, stop_id: str) -> bool:
        return self.stop_country.get(stop_id, "PL") != "PL"

    def locate(self, stop_times: Sequence[StopTime], index: int) -> int | None:
        stop_id = stop_times[index].stop_id
        station = self.foreign_stations.get(stop_id)
        if station is None:
            return self.stop_to_node.get(stop_id)
        return self._resolve_foreign_node(station, stop_times, index)

    def _resolve_foreign_node(
        self,
        station: Station,
        stop_times: Sequence[StopTime],
        index: int,
    ) -> int | None:
        candidates = [p for p in station.stop_positions if p.node_id in self.graph]
        if len(candidates) == 1:
            return candidates[0].node_id

        platform = stop_times[index].platform
        if platform:
            for candidate in candidates:
                if platform in candidate.platforms:
                    return candidate.node_id

        neighbours = {
            station_id(stop_times[i].stop_id)
            for i in (index - 1, index + 1)
            if 0 <= i < len(stop_times)
        }
        for candidate in candidates:
            if neighbours.intersection(candidate.towards):
                return candidate.node_id

        for candidate in candidates:
            if not candidate.towards or "fallback" in candidate.towards:
                return candidate.node_id

        return station.node_id if station.node_id in self.graph else None

    def position(self, node_id: int) -> tuple[float, float]:
        node = self.graph[node_id]
        return node.lat, node.lon

    def match(self, stop_times: Sequence[StopTime], first: int, last: int) -> AbroadMatch | None:
        node_ids = list[int]()
        is_stop = list[bool]()
        for i in range(first, last + 1):
            node_id = self.locate(stop_times, i)
            if node_id is None:
                return None
            if i > first:
                via_pair = (
                    station_id(stop_times[i - 1].stop_id),
                    station_id(stop_times[i].stop_id),
                )
                if (via_node := self.force_via.get(via_pair)) is not None:
                    node_ids.append(via_node)
                    is_stop.append(False)
            node_ids.append(node_id)
            is_stop.append(True)
        return AbroadMatch(tuple(node_ids), tuple(is_stop))

    def build(self, match: AbroadMatch) -> ShapePart:
        points = list[tuple[float, float]]()
        stop_vertices = list[int]()
        if match.is_stop and match.is_stop[0]:
            stop_vertices.append(0)
        for i, (from_node, to_node) in enumerate(pairwise(match.node_ids)):
            leg_nodes = route_nodes(self.graph, from_node, to_node)
            offset = 0 if i == 0 else 1
            for node_id in leg_nodes[offset:]:
                node = self.graph[node_id]
                points.append((node.lat, node.lon))
            if match.is_stop[i + 1]:
                stop_vertices.append(len(points) - 1)
        return ShapePart(tuple(points), tuple(stop_vertices))

    def route_length_km(self, from_: int, to: int) -> float | None:
        try:
            nodes = self.graph.find_route(from_, to)
        except routx.StepLimitExceeded:
            return None
        if not nodes:
            return None
        points = [self.graph[node_id] for node_id in nodes]
        return sum(routx.earth_distance(a.lat, a.lon, b.lat, b.lon) for a, b in pairwise(points))

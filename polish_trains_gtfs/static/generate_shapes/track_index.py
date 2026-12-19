# SPDX-FileCopyrightText: 2026 Marcin Kasznia
# SPDX-License-Identifier: MIT

from collections import defaultdict
from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass
from math import cos, floor, inf, radians
from typing import NamedTuple

import routx

from .reversals import is_reversal


class Candidate(NamedTuple):
    node_id: int
    offset_km: float  # distance from the stop to the node
    extra_cost: float = 0.0  # of choosing this candidate, regardless of its offset


@dataclass(frozen=True, slots=True)
class _Segment:
    a: routx.Node  # the endpoint with the lower id
    b: routx.Node
    service: str | None

    @property
    def key(self) -> tuple[int, int]:
        return self.a.id, self.b.id


class _Projection(NamedTuple):
    distance_km: float
    fraction: float  # position along the segment, 0 at `a` and 1 at `b`
    lat: float
    lon: float
    segment: _Segment


class TrackIndex:
    """Snaps points to the closest tracks of a graph. Railway nodes can be hundreds of meters
    apart on straight lines, so points are projected onto segments between nodes, and new nodes
    are inserted into the graph at the projections."""

    CELL_DEG = 0.01  # at least ~0.65 km in both directions in Poland's latitudes
    ENDPOINT_TOLERANCE_KM = 0.002
    FIRST_INSERTED_NODE_ID = 1 << 60

    def __init__(
        self,
        graph: routx.Graph,
        track_services: Mapping[tuple[int, int], str],
        unsnappable_services: Collection[str],
    ) -> None:
        self.graph = graph
        self.cells = defaultdict[tuple[int, int], list[_Segment]](list)
        self.inserted = defaultdict[tuple[int, int], list[tuple[float, int]]](list)
        self.next_node_id = self.FIRST_INSERTED_NODE_ID

        canonical = dict[int, routx.Node]()
        self.turn_restricted = set[int]()  # OSM nodes with copies due to turn restrictions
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
                service = track_services.get((a_.id, b_.id))
                if service in unsnappable_services:
                    continue
                segment = _Segment(a_, b_, service)
                for cell in self._cells_covering(segment):
                    self.cells[cell].append(segment)

    def snap(
        self,
        lat: float,
        lon: float,
        max_distance_km: float,
        radius_km: float,
        max_candidates: int,
    ) -> tuple[Candidate, ...]:
        """Returns a node at the closest point of every track near the point, nearest first.
        A track is a connected group of segments of the same kind (main line or a specific
        service), within `radius_km` beyond the closest one, so that e.g. two main line tracks
        joined by a crossover are separate candidates."""
        projections = sorted(
            (self._project(segment, lat, lon) for segment in self._nearby(lat, lon)),
            key=lambda p: p.distance_km,
        )
        if not projections or projections[0].distance_km > max_distance_km:
            return ()

        limit = projections[0].distance_km + radius_km
        in_radius = [p for p in projections if p.distance_km <= limit]
        by_node = defaultdict[int, list[_Segment]](list)
        for p in in_radius:
            by_node[p.segment.a.id].append(p.segment)
            by_node[p.segment.b.id].append(p.segment)

        covered = set[tuple[int, int]]()
        candidates = list[Candidate]()
        for p in in_radius:
            if len(candidates) == max_candidates:
                break
            if p.segment.key in covered:
                continue
            candidates.append(Candidate(self._node_at(p), p.distance_km))
            covered.update(s.key for s in _connected_track(p.segment, by_node))
        return tuple(candidates)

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
        """Returns segments crossing the 3x3 cells around the point."""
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
        """Returns a node at the projection - an existing node within ENDPOINT_TOLERANCE_KM,
        or a new one splitting the segment. Segments next to turn-restricted nodes are never
        split, as their edges have copies which would bypass the new node."""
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

        # Find the (possibly already split) part of the segment containing the projection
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
        """Replaces the from_→to edge (if it exists) by from_→via→to, dividing its cost
        proportionally to the distances."""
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


def _connected_track(start: _Segment, by_node: Mapping[int, list[_Segment]]) -> Iterator[_Segment]:
    """Yields segments of the same service which a train can reach from `start` (through
    the `by_node` mapping) without reversing, so that tracks joined by a switch are separate."""
    yield start
    seen = {start.key}
    queue = [(start.a, start.b), (start.b, start.a)]
    while queue:
        previous, via = queue.pop()
        for segment in by_node[via.id]:
            following = segment.b if segment.a.id == via.id else segment.a
            if (
                segment.key in seen
                or segment.service != start.service
                or is_reversal(previous, via, following)
            ):
                continue
            seen.add(segment.key)
            queue.append((via, following))
            yield segment

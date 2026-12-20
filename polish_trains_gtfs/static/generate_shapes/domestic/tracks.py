# SPDX-FileCopyrightText: 2026 Marcin Kasznia
# SPDX-License-Identifier: MIT

from collections import defaultdict, deque
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from itertools import pairwise
from math import asin, atan2, cos, degrees, floor, radians, sin, sqrt
from pathlib import Path
from typing import NamedTuple

from impuls.tools.types import StrPath
from osmium import FileProcessor
from osmium.osm import NODE, WAY, Node, Way

EARTH_RADIUS_M = 6_371_008.8
# 0.012 deg of longitude at 55 N is about 0.77 km, so 3x3 cells cover more than 0.65 km.
CELL_DEG = 0.012
MAX_DISTANCE_KM = 0.5
CANDIDATE_RADIUS_KM = 0.15
MAX_CANDIDATES = 10
UNSNAPPABLE_SERVICES = frozenset({"crossover"})

CLEARANCE_DIST_M = 1.5
CLEARANCE_ANGLE_DEG = 20.0
SWITCH_NODE_CLEARANCE_M = 0.5
STEP_M = 5.0
MAX_SHIFT_M = 150.0

type Coord = tuple[float, float]  # (lon, lat)


# routx.earth_distance takes 32-bit inputs and can be wrong by up to 0.6 m.
def distance_m(a: Coord, b: Coord) -> float:
    """Return great-circle distance in metres between two (lon, lat) coordinates."""
    lon1, lat1 = radians(a[0]), radians(a[1])
    lon2, lat2 = radians(b[0]), radians(b[1])
    dlon = lon2 - lon1
    dlat = lat2 - lat1
    h = sin(dlat * 0.5) ** 2 + cos(lat1) * cos(lat2) * sin(dlon * 0.5) ** 2
    return 2.0 * EARTH_RADIUS_M * asin(min(1.0, sqrt(h)))


def bearing_deg(a: Coord, b: Coord) -> float:
    """Return initial bearing in degrees [0, 360) clockwise from north."""
    lon1, lat1 = radians(a[0]), radians(a[1])
    lon2, lat2 = radians(b[0]), radians(b[1])
    dlon = lon2 - lon1
    x = sin(dlon) * cos(lat2)
    y = cos(lat1) * sin(lat2) - sin(lat1) * cos(lat2) * cos(dlon)
    return degrees(atan2(x, y)) % 360.0


def is_reversal(previous: Coord, via: Coord, following: Coord) -> bool:
    """Return True if the turn from previous to following at via is above 90 degrees."""
    scale = cos(radians(via[1]))
    dx_previous = (previous[0] - via[0]) * scale
    dy_previous = previous[1] - via[1]
    dx_following = (following[0] - via[0]) * scale
    dy_following = following[1] - via[1]
    return dx_previous * dx_following + dy_previous * dy_following > 0.0


def _angle_diff_deg(b1: float, b2: float) -> float:
    diff = (b1 - b2) % 360.0
    return 360.0 - diff if diff > 180.0 else diff


def _parallel_angle_diff_deg(b1: float, b2: float) -> float:
    return min(_angle_diff_deg(b1, b2), _angle_diff_deg((b1 + 180.0) % 360.0, b2))


def _interpolate_coord(a: Coord, b: Coord, fraction: float) -> Coord:
    return a[0] + fraction * (b[0] - a[0]), a[1] + fraction * (b[1] - a[1])


def _point_to_segment(p: Coord, a: Coord, b: Coord) -> tuple[float, float, Coord]:
    scale = cos(radians(p[1]))
    dx = (b[0] - a[0]) * scale
    dy = b[1] - a[1]
    px = (p[0] - a[0]) * scale
    py = p[1] - a[1]
    len_sq = dx * dx + dy * dy
    t = 0.0 if len_sq == 0.0 else max(0.0, min(1.0, (px * dx + py * dy) / len_sq))
    proj = (a[0] + t * (b[0] - a[0]), a[1] + t * (b[1] - a[1]))
    return distance_m(p, proj), t, proj


@dataclass(frozen=True, slots=True)
class Candidate:
    position: Coord
    bearing: float
    offset_km: float
    origin: Coord
    walk: tuple[int, ...]  # node IDs from origin to position


@dataclass(frozen=True, slots=True)
class _Segment:
    node_a: int
    node_b: int
    a: Coord
    b: Coord
    length_m: float
    bearing: float
    service: str | None
    key: tuple[int, int]


class _Projection(NamedTuple):
    distance_km: float
    fraction: float
    position: Coord
    segment: _Segment


class RailwayTracks:
    """Spatial index of railway track segments from an OSM file."""

    nodes: Mapping[int, Coord]

    def __init__(self, railways_path: StrPath) -> None:
        nodes = dict[int, Coord]()
        self.nodes = nodes
        self._cells = defaultdict[tuple[int, int], list[_Segment]](list)
        self._node_segments = defaultdict[int, list[_Segment]](list)

        seen_keys = set[tuple[int, int]]()
        all_segments = list[_Segment]()

        for obj in FileProcessor(Path(railways_path), NODE | WAY):
            if isinstance(obj, Node):
                if obj.location.valid():
                    nodes[obj.id] = (obj.location.lon, obj.location.lat)
            elif isinstance(obj, Way):
                railway = obj.tags.get("railway")
                if railway not in ("rail", "construction"):
                    continue
                # Keep this construction filter identical to rail.lua.
                if railway == "construction":
                    construction = obj.tags.get("construction")
                    if construction is not None and construction not in ("rail", "railway"):
                        continue
                service = obj.tags.get("service")
                node_ids = [n.ref for n in obj.nodes if n.ref in nodes]
                for u, v in pairwise(node_ids):
                    if u == v:
                        continue
                    key = (min(u, v), max(u, v))
                    if key in seen_keys:
                        continue
                    seen_keys.add(key)
                    a, b = nodes[u], nodes[v]
                    length_m = distance_m(a, b)
                    if length_m <= 0.0:
                        continue
                    seg = _Segment(
                        node_a=u,
                        node_b=v,
                        a=a,
                        b=b,
                        length_m=length_m,
                        bearing=bearing_deg(a, b),
                        service=service,
                        key=key,
                    )
                    all_segments.append(seg)
                    self._node_segments[u].append(seg)
                    self._node_segments[v].append(seg)
                    for cell in self._cells_covering(a, b, length_m):
                        self._cells[cell].append(seg)

        self._switch_nodes = {
            nid: nodes[nid] for nid, segs in self._node_segments.items() if len(segs) >= 3
        }
        self._chain_of = self._build_chains(all_segments)

    def _build_chains(self, segments: list[_Segment]) -> dict[tuple[int, int], int]:
        chain_of = dict[tuple[int, int], int]()
        next_chain = 0

        for seg in segments:
            if seg.key in chain_of:
                continue
            cid = next_chain
            next_chain += 1
            chain_of[seg.key] = cid
            queue = [(seg, seg.node_a, seg.node_b), (seg, seg.node_b, seg.node_a)]
            while queue:
                cur, prev_nid, via_nid = queue.pop()
                if via_nid in self._switch_nodes:
                    continue
                prev_coord = self.nodes[prev_nid]
                via_coord = self.nodes[via_nid]
                for nxt in self._node_segments[via_nid]:
                    if nxt.key in chain_of or nxt.key == cur.key:
                        continue
                    nxt_nid = nxt.node_b if nxt.node_a == via_nid else nxt.node_a
                    if is_reversal(prev_coord, via_coord, self.nodes[nxt_nid]):
                        continue
                    chain_of[nxt.key] = cid
                    queue.append((nxt, via_nid, nxt_nid))

        return chain_of

    @staticmethod
    def _cell(lat: float, lon: float) -> tuple[int, int]:
        return floor(lat / CELL_DEG), floor(lon / CELL_DEG)

    def _cells_covering(self, a: Coord, b: Coord, length_m: float) -> Iterator[tuple[int, int]]:
        lat_from, lon_from = self._cell(min(a[1], b[1]), min(a[0], b[0]))
        lat_to, lon_to = self._cell(max(a[1], b[1]), max(a[0], b[0]))
        if (lat_to - lat_from + 1) * (lon_to - lon_from + 1) <= 64:
            for cy in range(lat_from, lat_to + 1):
                for cx in range(lon_from, lon_to + 1):
                    yield cy, cx
        else:
            steps = int(length_m / 500.0) + 1
            seen = set[tuple[int, int]]()
            for s in range(steps + 1):
                pt = _interpolate_coord(a, b, s / steps)
                cell = self._cell(pt[1], pt[0])
                if cell not in seen:
                    seen.add(cell)
                    yield cell

    def _nearby_segments(self, lat: float, lon: float) -> set[_Segment]:
        cy, cx = self._cell(lat, lon)
        out = set[_Segment]()
        for dy in (-1, 0, 1):
            for dx in (-1, 0, 1):
                out.update(self._cells.get((cy + dy, cx + dx), ()))
        return out

    def snap(self, lat: float, lon: float) -> tuple[Candidate, ...]:
        """Return track candidates near (lat, lon), nearest first."""
        target: Coord = (lon, lat)
        projections = list[_Projection]()
        for seg in self._nearby_segments(lat, lon):
            if seg.service in UNSNAPPABLE_SERVICES:
                continue
            dist_m, frac, pos = _point_to_segment(target, seg.a, seg.b)
            projections.append(_Projection(dist_m / 1000.0, frac, pos, seg))

        projections.sort(key=lambda p: (p.distance_km, p.segment.key))
        if not projections or projections[0].distance_km > MAX_DISTANCE_KM:
            return ()

        limit_km = projections[0].distance_km + CANDIDATE_RADIUS_KM
        in_radius = [p for p in projections if p.distance_km <= limit_km]

        by_node = defaultdict[int, list[_Segment]](list)
        for p in in_radius:
            by_node[p.segment.node_a].append(p.segment)
            by_node[p.segment.node_b].append(p.segment)

        covered = set[tuple[int, int]]()
        candidates = list[Candidate]()
        for p in in_radius:
            if len(candidates) >= MAX_CANDIDATES:
                break
            if p.segment.key in covered:
                continue
            candidates.append(self._make_candidate(target, p))
            covered.update(s.key for s in self._connected_track(p.segment, by_node))
        return tuple(candidates)

    def _connected_track(
        self, start: _Segment, by_node: Mapping[int, list[_Segment]]
    ) -> Iterator[_Segment]:
        yield start
        seen = {start.key}
        queue = [(start.node_a, start.node_b), (start.node_b, start.node_a)]
        while queue:
            prev_nid, via_nid = queue.pop()
            prev_coord = self.nodes[prev_nid]
            via_coord = self.nodes[via_nid]
            for seg in by_node[via_nid]:
                if seg.key in seen or seg.service != start.service:
                    continue
                nxt_nid = seg.node_b if seg.node_a == via_nid else seg.node_a
                if is_reversal(prev_coord, via_coord, self.nodes[nxt_nid]):
                    continue
                seen.add(seg.key)
                queue.append((via_nid, nxt_nid))
                yield seg

    def _has_clearance(self, pos: Coord, seg: _Segment) -> bool:
        # Near a switch, two tracks are only centimetres apart with the same bearing,
        # so OSRM can select the wrong track.
        chain_id = self._chain_of[seg.key]
        for other in self._nearby_segments(pos[1], pos[0]):
            if other.key == seg.key:
                continue
            if self._chain_of[other.key] == chain_id:
                continue
            if _parallel_angle_diff_deg(seg.bearing, other.bearing) > CLEARANCE_ANGLE_DEG:
                continue
            dist_m, _, _ = _point_to_segment(pos, other.a, other.b)
            if dist_m < CLEARANCE_DIST_M:
                return False

        # Keep the position at least 0.5 m from a node where three or more segments meet.
        for nid in (seg.node_a, seg.node_b):
            sw = self._switch_nodes.get(nid)
            if sw is not None and distance_m(pos, sw) < SWITCH_NODE_CLEARANCE_M:
                return False
        for other in self._nearby_segments(pos[1], pos[0]):
            for nid in (other.node_a, other.node_b):
                sw = self._switch_nodes.get(nid)
                if sw is not None and distance_m(pos, sw) < SWITCH_NODE_CLEARANCE_M:
                    return False

        return True

    def _walk_steps(
        self, start_seg: _Segment, start_frac: float, forward: bool
    ) -> dict[int, list[tuple[Coord, _Segment, tuple[int, ...]]]]:
        results = defaultdict[int, list[tuple[Coord, _Segment, tuple[int, ...]]]](list)
        max_steps = int(MAX_SHIFT_M // STEP_M)

        if forward:
            start_dist_along = start_frac * start_seg.length_m
            init_item = (start_seg, True, -start_dist_along, ())
        else:
            start_dist_from_b = (1.0 - start_frac) * start_seg.length_m
            init_item = (start_seg, False, -start_dist_from_b, ())

        visited = set[tuple[tuple[int, int], bool]]()
        queue = deque[tuple[_Segment, bool, float, tuple[int, ...]]]([init_item])

        while queue:
            seg, from_a, base_dist, walk_nodes = queue.popleft()
            state_key = (seg.key, from_a)
            if state_key in visited:
                continue
            visited.add(state_key)

            seg_start = max(0.0, base_dist)
            seg_end = base_dist + seg.length_m
            first_step = max(1, int(seg_start // STEP_M) + (1 if seg_start % STEP_M > 0 else 0))
            if base_dist < 0.0:
                first_step = 1
            for step_idx in range(first_step, max_steps + 1):
                d = step_idx * STEP_M
                if d > seg_end:
                    break
                dist_on_seg = d - base_dist
                frac = dist_on_seg / seg.length_m
                if not from_a:
                    frac = 1.0 - frac
                frac = max(0.0, min(1.0, frac))
                pos = _interpolate_coord(seg.a, seg.b, frac)
                results[step_idx].append((pos, seg, walk_nodes))

            if seg_end >= MAX_SHIFT_M:
                continue

            exit_nid = seg.node_b if from_a else seg.node_a
            prev_nid = seg.node_a if from_a else seg.node_b
            prev_coord = self.nodes[prev_nid]
            via_coord = self.nodes[exit_nid]
            next_walk = (*walk_nodes, exit_nid)

            for nxt in self._node_segments[exit_nid]:
                if nxt.key == seg.key or nxt.service != seg.service:
                    continue
                nxt_other = nxt.node_b if nxt.node_a == exit_nid else nxt.node_a
                if is_reversal(prev_coord, via_coord, self.nodes[nxt_other]):
                    continue
                nxt_from_a = nxt.node_a == exit_nid
                queue.append((nxt, nxt_from_a, seg_end, next_walk))

        return results

    def _make_candidate(self, target: Coord, proj: _Projection) -> Candidate:
        seg = proj.segment
        if self._has_clearance(proj.position, seg):
            return Candidate(
                position=proj.position,
                bearing=seg.bearing,
                offset_km=proj.distance_km,
                origin=proj.position,
                walk=(),
            )

        fwd_steps = self._walk_steps(seg, proj.fraction, forward=True)
        bwd_steps = self._walk_steps(seg, proj.fraction, forward=False)
        max_steps = int(MAX_SHIFT_M // STEP_M)
        for step_idx in range(1, max_steps + 1):
            candidates_at_d = fwd_steps.get(step_idx, []) + bwd_steps.get(step_idx, [])
            valid = [
                (pos, s, walk) for pos, s, walk in candidates_at_d if self._has_clearance(pos, s)
            ]
            if valid:
                best_pos, best_seg, best_walk = min(
                    valid, key=lambda item: distance_m(target, item[0])
                )
                return Candidate(
                    position=best_pos,
                    bearing=best_seg.bearing,
                    offset_km=proj.distance_km,
                    origin=proj.position,
                    walk=best_walk,
                )

        return Candidate(
            position=proj.position,
            bearing=seg.bearing,
            offset_km=proj.distance_km,
            origin=proj.position,
            walk=(),
        )

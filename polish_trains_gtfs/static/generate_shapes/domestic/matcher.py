# SPDX-FileCopyrightText: 2026 Marcin Kasznia
# SPDX-License-Identifier: MIT

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from itertools import pairwise
from math import inf

from impuls.model import Stop

from ..model import ForceVia, ShapePart, station_id
from .router import DomesticRouter, OsrmError, RoutePoint
from .tracks import Candidate, Coord, RailwayTracks, distance_m

OFFSET_COST_PER_KM = 800.0
OTHER_TRACK_COST_S = 500.0
REVERSAL_COST_S = 240.0
CONNECTOR_COST_PER_KM = 100.0
NO_ROUTE_COST_S = 1_000_000.0

END_MATCH_TOLERANCE_M = 0.01
_MIN_POINT_STEP_M = 1e-9


@dataclass(frozen=True, slots=True)
class DomesticStop:
    """Stop in a domestic part of a train trip."""

    stop_id: str
    is_waypoint: bool


@dataclass(frozen=True, slots=True)
class MatchedSlot:
    """Selected track candidate and travel directions for one stop or forced point."""

    candidate: Candidate
    arrival: int | None  # 0: along the bearing, 1: opposite; None at the first slot
    departure: int | None  # None at the last slot
    is_stop: bool  # False for a forced point

    @property
    def reverses(self) -> bool:
        """Return whether the train changes travel direction at this slot."""
        return (
            self.arrival is not None
            and self.departure is not None
            and self.arrival != self.departure
        )


@dataclass(frozen=True, slots=True)
class DomesticMatch:
    """Matched sequence of track candidates and directions for a domestic trip part."""

    slots: tuple[MatchedSlot, ...]


@dataclass(frozen=True, slots=True)
class _Slot:
    candidates: tuple[Candidate, ...]
    has_exact_pos: bool
    allow_reversal: bool
    is_stop: bool


def _state_bearing(cand: Candidate, direction: int) -> float:
    return cand.bearing if direction == 0 else (cand.bearing + 180.0) % 360.0


def _route_points(from_slot: MatchedSlot, to_slot: MatchedSlot) -> tuple[RoutePoint, RoutePoint]:
    if from_slot.departure is None or to_slot.arrival is None:
        raise ValueError("Adjacent matched slots must have departure and arrival directions")
    return (
        RoutePoint(
            from_slot.candidate.position,
            _state_bearing(from_slot.candidate, from_slot.departure),
        ),
        RoutePoint(
            to_slot.candidate.position,
            _state_bearing(to_slot.candidate, to_slot.arrival),
        ),
    )


def _dedupe_coords(coords: Sequence[Coord]) -> list[Coord]:
    out: list[Coord] = []
    for coord in coords:
        if not out or distance_m(out[-1], coord) > _MIN_POINT_STEP_M:
            out.append(coord)
    return out


def _apply_departure_end(
    leg: list[Coord],
    origin: Coord,
    walk: Sequence[Coord],
    position: Coord,
) -> list[Coord]:
    walk_points = (origin, *walk, position)
    walk_length_m = sum(distance_m(a, b) for a, b in pairwise(walk_points))
    run_m = 0.0

    for i, (a, b) in enumerate(pairwise(leg)):
        seg_m = distance_m(a, b)
        if seg_m > 0.0 and run_m + seg_m >= walk_length_m - _MIN_POINT_STEP_M:
            frac = max(0.0, min(1.0, (walk_length_m - run_m) / seg_m))
            cut_pos: Coord = (a[0] + frac * (b[0] - a[0]), a[1] + frac * (b[1] - a[1]))
            if distance_m(cut_pos, origin) < END_MATCH_TOLERANCE_M:
                next_idx = i + 1
                # Keep the opposite end of the leg even if it is close to the origin.
                if (
                    next_idx < len(leg) - 1
                    and distance_m(origin, leg[next_idx]) < END_MATCH_TOLERANCE_M
                ):
                    next_idx += 1
                return _dedupe_coords([origin, *leg[next_idx:]])
            return _dedupe_coords([origin, *walk, *leg])
        run_m += seg_m

    return _dedupe_coords([origin, *walk, *leg])


class TrackMatcher:
    """Selects domestic track candidates and directions and builds shape geometry."""

    def __init__(
        self,
        router: DomesticRouter,
        tracks: RailwayTracks,
        stops: Iterable[Stop],
        force_via: Sequence[ForceVia],
    ) -> None:
        self._router = router
        self._tracks = tracks
        self._stop_candidates: dict[str, tuple[Candidate, ...]] = {}
        self._stop_has_exact: dict[str, bool] = {}

        for stop in stops:
            if "BUS" in stop.id:
                continue
            country = stop.get_extra_field("country") or "PL"
            if country != "PL":
                continue
            rail_lat = stop.get_extra_field("rail_lat")
            rail_lon = stop.get_extra_field("rail_lon")
            if rail_lat and rail_lon:
                lat, lon = float(rail_lat), float(rail_lon)
                has_exact = True
            else:
                lat, lon = stop.lat, stop.lon
                has_exact = False
            self._stop_candidates[stop.id] = tracks.snap(lat, lon)
            self._stop_has_exact[stop.id] = has_exact

        self._force_via: dict[tuple[str, str], tuple[Candidate, ...]] = {}
        for via in force_via:
            cands = tracks.snap(via.lat, via.lon)
            if not cands:
                continue
            for pair in via.pairs:
                self._force_via[pair] = cands

    def _candidate_cost(
        self,
        slot: _Slot,
        rank: int,
        anchor: Coord | None,
    ) -> float:
        cand = slot.candidates[rank]
        cost = cand.offset_km * OFFSET_COST_PER_KM
        if slot.has_exact_pos and rank > 0:
            cost += OTHER_TRACK_COST_S
        if anchor is not None:
            cost += (distance_m(cand.position, anchor) / 1000.0) * CONNECTOR_COST_PER_KM
        return cost

    def _node_coord(self, node_id: int) -> Coord:
        coord = self._tracks.nodes.get(node_id)
        if coord is None:
            raise OsrmError(f"OSM node {node_id} from OSRM route is missing from railway tracks")
        return coord

    def _build_slots(self, stops: Sequence[DomesticStop]) -> list[_Slot] | None:
        slots: list[_Slot] = []
        for i, stop in enumerate(stops):
            cands = self._stop_candidates.get(stop.stop_id, ())
            if not cands:
                return None
            if i > 0:
                prev_st = station_id(stops[i - 1].stop_id)
                cur_st = station_id(stop.stop_id)
                via_cands = self._force_via.get((prev_st, cur_st))
                if via_cands:
                    # Trains do not stop at forced points, so they cannot reverse there.
                    slots.append(
                        _Slot(
                            candidates=via_cands,
                            has_exact_pos=False,
                            allow_reversal=False,
                            is_stop=False,
                        )
                    )
            # Trains do not stop at waypoints, so they cannot reverse there.
            slots.append(
                _Slot(
                    candidates=cands,
                    has_exact_pos=self._stop_has_exact.get(stop.stop_id, False),
                    allow_reversal=not stop.is_waypoint,
                    is_stop=True,
                )
            )
        return slots

    def match(
        self,
        stops: Sequence[DomesticStop],
        start_anchor: tuple[float, float] | None,
        end_anchor: tuple[float, float] | None,
    ) -> DomesticMatch | None:
        """Select the lowest-cost track candidate and direction for each stop and forced point."""
        if len(stops) < 2:
            return None

        slots = self._build_slots(stops)
        if slots is None:
            return None

        start_coord: Coord | None = (
            None if start_anchor is None else (start_anchor[1], start_anchor[0])
        )
        end_coord: Coord | None = None if end_anchor is None else (end_anchor[1], end_anchor[0])

        dp = [
            self._candidate_cost(slots[0], rank, start_coord)
            for rank in range(len(slots[0].candidates))
            for _ in (0, 1)
        ]
        back: list[list[tuple[int, int]]] = []

        for k in range(1, len(slots)):
            prev_slot = slots[k - 1]
            cur_slot = slots[k]
            sources = tuple(
                RoutePoint(c.position, _state_bearing(c, d))
                for c in prev_slot.candidates
                for d in (0, 1)
            )
            destinations = tuple(
                RoutePoint(c.position, _state_bearing(c, d))
                for c in cur_slot.candidates
                for d in (0, 1)
            )
            table = self._router.table(sources, destinations)

            is_last = k == len(slots) - 1
            n_prev = len(sources)
            n_cur = len(destinations)
            slot_anchor = end_coord if is_last else None

            best_arr_cost = [inf] * n_cur
            best_arr_prev = [-1] * n_cur
            for arr_s in range(n_cur):
                cand_cost = self._candidate_cost(cur_slot, arr_s // 2, slot_anchor)
                b_cost = inf
                b_prev = -1
                for prev_s in range(n_prev):
                    cell = table[prev_s][arr_s]
                    step_cost = NO_ROUTE_COST_S if cell is None else cell
                    total = dp[prev_s] + step_cost + cand_cost
                    if total < b_cost:
                        b_cost = total
                        b_prev = prev_s
                best_arr_cost[arr_s] = b_cost
                best_arr_prev[arr_s] = b_prev

            if is_last:
                dp = best_arr_cost
                back.append([(best_arr_prev[arr_s], arr_s) for arr_s in range(n_cur)])
            else:
                new_dp = [inf] * n_cur
                pointers = [(-1, -1)] * n_cur
                for dep_s in range(n_cur):
                    rank = dep_s // 2
                    dep_dir = dep_s % 2
                    same_arr = rank * 2 + dep_dir
                    opp_arr = rank * 2 + (1 - dep_dir)

                    best_cost = best_arr_cost[same_arr]
                    best_arr = same_arr
                    if cur_slot.allow_reversal:
                        rev_cost = best_arr_cost[opp_arr] + REVERSAL_COST_S
                        if rev_cost < best_cost:
                            best_cost = rev_cost
                            best_arr = opp_arr

                    new_dp[dep_s] = best_cost
                    pointers[dep_s] = (best_arr_prev[best_arr], best_arr)
                dp = new_dp
                back.append(pointers)

        chosen = min(range(len(dp)), key=dp.__getitem__)
        arr_states = [-1] * len(slots)
        dep_states = [-1] * len(slots)
        arr_states[-1] = chosen
        for k in range(len(slots) - 1, 0, -1):
            prev_dep, cur_arr = back[k - 1][chosen]
            arr_states[k] = cur_arr
            dep_states[k - 1] = prev_dep
            chosen = prev_dep

        matched_slots: list[MatchedSlot] = []
        for k, slot in enumerate(slots):
            state = dep_states[k] if k < len(slots) - 1 else arr_states[k]
            cand = slot.candidates[state // 2]
            matched_slots.append(
                MatchedSlot(
                    candidate=cand,
                    arrival=None if k == 0 else arr_states[k] % 2,
                    departure=None if k == len(slots) - 1 else dep_states[k] % 2,
                    is_stop=slot.is_stop,
                )
            )

        for k in range(len(matched_slots) - 1):
            start_pt, end_pt = _route_points(matched_slots[k], matched_slots[k + 1])
            if self._router.route(start_pt, end_pt) is None:
                return None

        return DomesticMatch(slots=tuple(matched_slots))

    def build(self, match: DomesticMatch) -> ShapePart | None:
        """Build shape points and stop vertex indices from a matched domestic trip part."""
        if len(match.slots) < 2:
            return None

        legs: list[list[Coord]] = []
        leg_stops: list[tuple[MatchedSlot, MatchedSlot]] = []
        cur_points: list[Coord] = []
        leg_start_slot: MatchedSlot | None = None

        for k in range(len(match.slots) - 1):
            from_slot = match.slots[k]
            to_slot = match.slots[k + 1]
            if leg_start_slot is None:
                leg_start_slot = from_slot

            start_pt, end_pt = _route_points(from_slot, to_slot)
            route = self._router.route(start_pt, end_pt)
            if route is None:
                return None

            sub_points = [
                from_slot.candidate.position,
                *(self._node_coord(nid) for nid in route.node_ids),
                to_slot.candidate.position,
            ]
            if not cur_points:
                cur_points.extend(sub_points)
            else:
                cur_points.extend(sub_points[1:])

            if to_slot.is_stop:
                legs.append(cur_points)
                leg_stops.append((leg_start_slot, to_slot))
                cur_points = []
                leg_start_slot = None

        if not legs:
            return None

        # Routing uses a position that is moved away from switches.
        # At the first stop, the last stop, and each reversal, the shape must start, end, or turn
        # at the original position on the selected track.
        # Cut the leg there if it goes past this position.
        # Otherwise, add the track between the two positions.
        adjusted_legs: list[list[Coord]] = []
        for idx, (leg, (start_slot, end_slot)) in enumerate(zip(legs, leg_stops, strict=True)):
            cur = leg
            start_cand = start_slot.candidate
            start_moves = idx == 0 or start_slot.reverses
            if start_moves and start_cand.origin != start_cand.position:
                start_walk = [self._node_coord(nid) for nid in start_cand.walk]
                cur = _apply_departure_end(cur, start_cand.origin, start_walk, start_cand.position)

            end_cand = end_slot.candidate
            end_moves = idx == len(legs) - 1 or end_slot.reverses
            if end_moves and end_cand.origin != end_cand.position:
                end_walk = [self._node_coord(nid) for nid in end_cand.walk]
                cur = _apply_departure_end(cur[::-1], end_cand.origin, end_walk, end_cand.position)[
                    ::-1
                ]

            adjusted_legs.append(cur)

        points: list[tuple[float, float]] = [(pt[1], pt[0]) for pt in adjusted_legs[0]]
        stop_vertices: list[int] = [0]
        for leg in adjusted_legs[1:]:
            stop_vertices.append(len(points) - 1)
            points.extend((pt[1], pt[0]) for pt in leg[1:])
        stop_vertices.append(len(points) - 1)

        return ShapePart(points=tuple(points), stop_vertices=tuple(stop_vertices))

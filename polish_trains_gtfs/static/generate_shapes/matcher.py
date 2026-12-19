# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-License-Identifier: MIT

from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from itertools import chain, pairwise, product
from typing import Any, Protocol, cast

import routx
from impuls.model import Stop, StopTime, Trip
from impuls.tools.types import StrPath

from ...geo import Station, load_stations
from .generator import find_route
from .model import GraphTag, MatchedNode, MatchedTrip
from .reversals import prevent_reversals_at_switches
from .track_index import Candidate, TrackIndex


class Matcher(Protocol):
    def load(
        self,
        graphs: Mapping[GraphTag, routx.Graph],
        stops: Iterable[Stop],
        osm_path: StrPath,
        extra_config: Any,
    ) -> None: ...
    def match(self, trip: Trip, stop_times: Sequence[StopTime]) -> MatchedTrip | None: ...


@dataclass(frozen=True)
class _Slot:
    graph: GraphTag
    candidates: tuple[Candidate, ...]
    stop_sequence: int | None = None
    allow_turnaround: bool = False


class TrainMatcher(Matcher):
    MAX_DISTANCE_KM = 0.5

    # Without an exact track position (e.g. fallback stops or waypoints), every track
    # within this distance beyond the nearest one is a candidate, as the stop location
    # can't tell which track (e.g. through or platform) a train uses. The candidates
    # yielding the cheapest route through the whole trip are chosen.
    CANDIDATE_RADIUS_KM = 0.15
    MAX_CANDIDATES = 6
    OFFSET_COST_FACTOR = 8.0
    # Added to the cost of other tracks than the exact one of a stop. They are only meant for
    # exact tracks which can't be reached without reversing or a long loop (e.g. due to
    # a crossover missing in OSM, or a train using a different track than its platform's).
    OTHER_TRACK_COST = 5.0
    # Routes costing this many times more than the straight line (plus OTHER_TRACK_COST) may be
    # loops, so only there are the other tracks considered, as checking all of them is slow
    MAX_STRAIGHT_LINE_COST = 1.5
    UNREACHABLE_COST = 10_000.0
    # Trains don't stop in the middle of these tracks - snapping there would force them
    # to switch tracks at the stop
    UNSNAPPABLE_SERVICES = frozenset({"crossover"})
    # Exhausting the default step limit on routes between unreachable candidates
    # (e.g. requiring a turn-around) is slow, while all real legs fit well below this
    CANDIDATE_STEP_LIMIT = 250_000

    graphs: Mapping[GraphTag, routx.Graph]
    geo_graph: routx.Graph

    def __init__(
        self,
        track_services: Mapping[tuple[int, int], str],
        turnaround_stations: Collection[str] = (),
    ) -> None:
        self.track_services = track_services
        self.turnaround_stations = turnaround_stations
        self.force_via = dict[GraphTag, dict[tuple[str, str], tuple[Candidate, ...]]]()
        self.stop_to_candidates = dict[GraphTag, dict[str, tuple[Candidate, ...]]]()
        self.stop_country = dict[str, str]()
        self.foreign_stations = dict[str, Station]()
        self.route_costs = dict[tuple[GraphTag, int, int], float]()

    def load(
        self,
        graphs: Mapping[GraphTag, routx.Graph],
        stops: Iterable[Stop],
        osm_path: StrPath,
        extra_config: Any,
    ) -> None:
        self.force_via.clear()
        self.stop_to_candidates.clear()
        self.stop_country.clear()
        self.foreign_stations.clear()
        self.route_costs.clear()
        self.graphs = graphs
        self.geo_graph = graphs[GraphTag.GEO_OSM]

        if GraphTag.RAILWAYS_PBF not in graphs:
            raise ValueError("TrainMatcher requires the railways.osm.pbf graph")

        indexes = dict[GraphTag, TrackIndex]()
        for tag, graph in graphs.items():
            self.stop_to_candidates[tag] = {}
            services = (
                self.track_services
                if tag is GraphTag.RAILWAYS_PBF
                else dict[tuple[int, int], str]()
            )
            indexes[tag] = TrackIndex(graph, services, self.UNSNAPPABLE_SERVICES)
            max_candidates = self.MAX_CANDIDATES if tag is GraphTag.RAILWAYS_PBF else 1
            self.force_via[tag] = self.load_force_via(indexes[tag], extra_config, max_candidates)

        stations = load_stations(osm_path)
        for stop in stops:
            if "BUS" in stop.id:
                continue

            country = stop.get_extra_field("country") or "PL"
            self.stop_country[stop.id] = country

            if country == "PL":
                rail_lat = stop.get_extra_field("rail_lat")
                rail_lon = stop.get_extra_field("rail_lon")
                if rail_lat and rail_lon:
                    pbf_position = float(rail_lat), float(rail_lon)
                    other_track_cost = self.OTHER_TRACK_COST
                else:
                    pbf_position = stop.lat, stop.lon
                    other_track_cost = 0.0
                self._snap(
                    GraphTag.RAILWAYS_PBF,
                    indexes,
                    stop.id,
                    *pbf_position,
                    self.MAX_CANDIDATES,
                    other_track_cost,
                )
                self._snap(GraphTag.GEO_OSM, indexes, stop.id, stop.lat, stop.lon, 1)
            elif station := stations.get(_extract_station_id(stop.id)):
                self.foreign_stations[stop.id] = station

        # Only after snapping, as it inserts nodes into the graph
        prevent_reversals_at_switches(graphs[GraphTag.RAILWAYS_PBF])

    def _snap(
        self,
        tag: GraphTag,
        indexes: Mapping[GraphTag, TrackIndex],
        stop_id: str,
        lat: float,
        lon: float,
        max_candidates: int,
        other_track_cost: float = 0.0,
    ) -> None:
        if candidates := indexes[tag].snap(
            lat, lon, self.MAX_DISTANCE_KM, self.CANDIDATE_RADIUS_KM, max_candidates
        ):
            nearest, *others = candidates
            self.stop_to_candidates[tag][stop_id] = (
                nearest,
                *(c._replace(extra_cost=other_track_cost) for c in others),
            )

    def load_force_via(
        self,
        index: TrackIndex,
        extra_config: Any,
        max_candidates: int,
    ) -> dict[tuple[str, str], tuple[Candidate, ...]]:
        """Snaps the via points like stops without an exact track position, so that routes
        pass them on whichever of the nearby tracks fits the trip best."""
        force_via = dict[tuple[str, str], tuple[Candidate, ...]]()
        for cfg in extra_config.get("force_via", []):
            lat, lon = cfg["via"]
            candidates = index.snap(
                lat, lon, self.MAX_DISTANCE_KM, self.CANDIDATE_RADIUS_KM, max_candidates
            )
            if not candidates:
                continue  # outside of this graph's area (e.g. abroad, only in geo.osm)
            from_ids = cast(list[str], _ensure_list(cfg["from"]))
            to_ids = cast(list[str], _ensure_list(cfg["to"]))
            pairs = (
                product(from_ids, to_ids)
                if cfg.get("oneway", False)
                else chain(product(from_ids, to_ids), product(to_ids, from_ids))
            )

            for from_, to in pairs:
                force_via[from_, to] = candidates
        return force_via

    def match(self, trip: Trip, stop_times: Sequence[StopTime]) -> MatchedTrip | None:
        if len(stop_times) < 2:
            return None

        slots = list[_Slot]()
        previous_graph: GraphTag | None = None
        for i in range(1, len(stop_times)):
            prev, cur = stop_times[i - 1], stop_times[i]
            graph = self.leg_graph(prev.stop_id, cur.stop_id)
            prev_candidates = self.resolve_candidates(graph, stop_times, i - 1)
            cur_candidates = self.resolve_candidates(graph, stop_times, i)
            if not prev_candidates or not cur_candidates:
                return None  # Don't generate a shape without a matched node in the graph

            if previous_graph is None:
                slots.append(self._stop_slot(graph, prev_candidates, prev))
            elif graph != previous_graph:
                slots.append(_Slot(graph, prev_candidates))

            via_pair = (_extract_station_id(prev.stop_id), _extract_station_id(cur.stop_id))
            if via_candidates := self.force_via[graph].get(via_pair):
                slots.append(_Slot(graph, via_candidates))

            slots.append(self._stop_slot(graph, cur_candidates, cur))
            previous_graph = graph

        stop_ids = tuple(st.stop_id for st in stop_times)
        reference_nodes = tuple(
            candidates[0].node_id
            if (candidates := self.resolve_candidates(GraphTag.GEO_OSM, stop_times, i))
            else None
            for i in range(len(stop_times))
        )
        return MatchedTrip(trip.id, self.choose_nodes(slots), stop_ids, reference_nodes)

    def _stop_slot(
        self,
        graph: GraphTag,
        candidates: tuple[Candidate, ...],
        stop_time: StopTime,
    ) -> _Slot:
        allow_turnaround = _extract_station_id(stop_time.stop_id) in self.turnaround_stations
        return _Slot(graph, candidates, stop_time.stop_sequence, allow_turnaround)

    def choose_nodes(self, slots: Sequence[_Slot]) -> tuple[MatchedNode, ...]:
        """Picks a candidate for every slot, considering candidates with an extra cost only next
        to possible loops."""
        free_slots = [
            replace(slot, candidates=tuple(c for c in slot.candidates if not c.extra_cost))
            for slot in slots
        ]
        nodes = self.choose_cheapest_nodes(free_slots)
        next_to_loops = {
            slot_index
            for i, (from_, to) in enumerate(pairwise(nodes))
            if self.may_be_loop(from_, to)
            for slot_index in (i, i + 1)
        }
        if not next_to_loops:
            return nodes
        return self.choose_cheapest_nodes(
            [
                slot if i in next_to_loops else free_slot
                for i, (slot, free_slot) in enumerate(zip(slots, free_slots))
            ]
        )

    def may_be_loop(self, from_: MatchedNode, to: MatchedNode) -> bool:
        if from_.graph is not to.graph:
            return False
        graph = self.graphs[from_.graph]
        a, b = graph[from_.node_id], graph[to.node_id]
        straight_line = routx.earth_distance(a.lat, a.lon, b.lat, b.lon)
        return (
            self.route_cost(from_.graph, from_.node_id, to.node_id)
            > self.MAX_STRAIGHT_LINE_COST * straight_line + self.OTHER_TRACK_COST
        )

    def choose_cheapest_nodes(self, slots: Sequence[_Slot]) -> tuple[MatchedNode, ...]:
        """Picks a candidate for every slot, minimizing the total cost of routes between them
        and offsets of candidates from their stops (Viterbi algorithm). Ties are resolved
        in favor of candidates closer to their stops."""
        costs = [self.candidate_cost(c) for c in slots[0].candidates]
        back_pointers = list[list[int]]()
        for prev, cur in pairwise(slots):
            new_costs = list[float]()
            pointers = list[int]()
            for candidate in cur.candidates:
                options = (
                    costs[i]
                    + self.transition_cost(prev.graph, prev_candidate, cur.graph, candidate)
                    for i, prev_candidate in enumerate(prev.candidates)
                )
                best, best_cost = min(enumerate(options), key=lambda i: i[1])
                new_costs.append(best_cost + self.candidate_cost(candidate))
                pointers.append(best)
            costs = new_costs
            back_pointers.append(pointers)

        chosen = min(range(len(costs)), key=costs.__getitem__)
        nodes = [_matched_node(slots[-1], chosen)]
        for slot, pointers in zip(reversed(slots[:-1]), reversed(back_pointers)):
            chosen = pointers[chosen]
            nodes.append(_matched_node(slot, chosen))
        nodes.reverse()
        return tuple(nodes)

    def candidate_cost(self, candidate: Candidate) -> float:
        return candidate.offset_km * self.OFFSET_COST_FACTOR + candidate.extra_cost

    def transition_cost(
        self,
        from_graph: GraphTag,
        from_: Candidate,
        to_graph: GraphTag,
        to: Candidate,
    ) -> float:
        if from_graph is not to_graph:
            a = self.graphs[from_graph][from_.node_id]
            b = self.graphs[to_graph][to.node_id]
            return routx.earth_distance(a.lat, a.lon, b.lat, b.lon)
        return self.route_cost(from_graph, from_.node_id, to.node_id)

    def route_cost(self, tag: GraphTag, from_: int, to: int) -> float:
        key = (tag, from_, to)
        if (cost := self.route_costs.get(key)) is None:
            graph = self.graphs[tag]
            nodes = find_route(graph, tag, from_, to, self.CANDIDATE_STEP_LIMIT)
            if nodes:
                cost = sum(graph.get_edge(a, b) for a, b in pairwise(nodes))
            else:
                cost = self.UNREACHABLE_COST
            self.route_costs[key] = cost
        return cost

    def resolve_candidates(
        self,
        graph: GraphTag,
        stop_times: Sequence[StopTime],
        index: int,
    ) -> tuple[Candidate, ...]:
        stop_time = stop_times[index]
        station = self.foreign_stations.get(stop_time.stop_id)
        if station is None:
            return self.stop_to_candidates[graph].get(stop_time.stop_id, ())
        node_id = self.resolve_foreign_node(station, stop_times, index)
        return () if node_id is None else (Candidate(node_id, 0.0),)

    def resolve_foreign_node(
        self,
        station: Station,
        stop_times: Sequence[StopTime],
        index: int,
    ) -> int | None:
        candidates = [p for p in station.stop_positions if p.node_id in self.geo_graph]
        if len(candidates) == 1:
            return candidates[0].node_id

        platform = stop_times[index].platform
        if platform:
            for candidate in candidates:
                if platform in candidate.platforms:
                    return candidate.node_id

        neighbours = {
            _extract_station_id(stop_times[i].stop_id)
            for i in (index - 1, index + 1)
            if 0 <= i < len(stop_times)
        }
        for candidate in candidates:
            if neighbours.intersection(candidate.towards):
                return candidate.node_id

        for candidate in candidates:
            if not candidate.towards or "fallback" in candidate.towards:
                return candidate.node_id

        return station.node_id if station.node_id in self.geo_graph else None

    def leg_graph(self, from_stop_id: str, to_stop_id: str) -> GraphTag:
        if self.stop_country.get(from_stop_id, "PL") != "PL":
            return GraphTag.GEO_OSM
        if self.stop_country.get(to_stop_id, "PL") != "PL":
            return GraphTag.GEO_OSM
        return GraphTag.RAILWAYS_PBF


class BusMatcher(Matcher):
    MAX_DISTANCE_KM = 0.05

    def __init__(self) -> None:
        self.stop_to_node = dict[str, int]()

    def load(
        self,
        graphs: Mapping[GraphTag, routx.Graph],
        stops: Iterable[Stop],
        osm_path: StrPath,
        extra_config: Any,
    ) -> None:
        kd_tree = routx.KDTree.build(graphs[GraphTag.GEO_OSM])
        self.stop_to_node.clear()
        for stop in stops:
            if "BUS" in stop.id:
                candidate = kd_tree.find_nearest_node(stop.lat, stop.lon)
                distance = routx.earth_distance(stop.lat, stop.lon, candidate.lat, candidate.lon)
                if distance <= self.MAX_DISTANCE_KM:
                    self.stop_to_node[stop.id] = candidate.id

    def match(self, trip: Trip, stop_times: Sequence[StopTime]) -> MatchedTrip | None:
        matched_nodes = list[MatchedNode]()
        for stop_time in stop_times:
            if node_id := self.stop_to_node.get(stop_time.stop_id):
                matched_nodes.append(
                    MatchedNode(node_id, GraphTag.GEO_OSM, stop_time.stop_sequence)
                )
            else:
                return None  # Don't generate a shape without a matched node in the graph
        return MatchedTrip(
            trip.id,
            tuple(matched_nodes),
            tuple(st.stop_id for st in stop_times),
            tuple(n.node_id for n in matched_nodes),
        )


def _matched_node(slot: _Slot, chosen: int) -> MatchedNode:
    return MatchedNode(
        slot.candidates[chosen].node_id, slot.graph, slot.stop_sequence, slot.allow_turnaround
    )


def _ensure_list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else [value]  # type: ignore


def _extract_station_id(x: str) -> str:
    return x.partition("_")[0]

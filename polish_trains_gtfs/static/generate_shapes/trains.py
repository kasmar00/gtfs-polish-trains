# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-FileCopyrightText: 2026 Marcin Kasznia
# SPDX-License-Identifier: MIT

from collections.abc import Sequence
from dataclasses import dataclass
from typing import ClassVar

from impuls import Task, TaskRuntime
from impuls.model import Route, Stop, StopTime
from impuls.tools.types import StrPath

from .abroad import AbroadMatch, AbroadRouter
from .domestic.matcher import DomesticMatch, DomesticStop, TrackMatcher
from .domestic.router import DomesticRouter, NoSegmentError
from .domestic.tracks import RailwayTracks
from .model import (
    GeneratedShape,
    ShapePart,
    get_stop_times,
    load_force_via,
    save_shape,
    select_trips,
)

type _PartMatch = DomesticMatch | AbroadMatch
type _MatchKey = tuple[tuple[str, int, str, bool], ...]
type _ShapeKey = tuple[tuple[_PartMatch, ...], tuple[int, ...]]


@dataclass(slots=True)
class _ShapeGroup:
    first_stop_times: tuple[StopTime, ...]
    trips: list[tuple[str, tuple[str, ...]]]


def _split_leg_runs(
    abroad: AbroadRouter,
    stop_times: Sequence[StopTime],
) -> list[tuple[bool, int, int]]:
    """Group adjacent legs with the same abroad/domestic status into (is_abroad, first, last)."""
    runs: list[tuple[bool, int, int]] = []
    cur_abroad = abroad.is_foreign(stop_times[0].stop_id) or abroad.is_foreign(
        stop_times[1].stop_id
    )
    first = 0
    for i in range(1, len(stop_times) - 1):
        leg_abroad = abroad.is_foreign(stop_times[i].stop_id) or abroad.is_foreign(
            stop_times[i + 1].stop_id
        )
        if leg_abroad != cur_abroad:
            runs.append((cur_abroad, first, i))
            cur_abroad = leg_abroad
            first = i
    runs.append((cur_abroad, first, len(stop_times) - 1))
    return runs


def _match_trip(
    abroad: AbroadRouter,
    domestic: TrackMatcher,
    stop_times: Sequence[StopTime],
) -> tuple[_PartMatch, ...] | None:
    runs = _split_leg_runs(abroad, stop_times)
    parts: list[_PartMatch] = []
    for is_abroad, first, last in runs:
        if is_abroad:
            part = abroad.match(stop_times, first, last)
            if part is None:
                return None
            parts.append(part)
        else:
            start_anchor: tuple[float, float] | None = None
            if first > 0:
                node_id = abroad.locate(stop_times, first)
                if node_id is None:
                    return None
                start_anchor = abroad.position(node_id)

            end_anchor: tuple[float, float] | None = None
            if last < len(stop_times) - 1:
                node_id = abroad.locate(stop_times, last)
                if node_id is None:
                    return None
                end_anchor = abroad.position(node_id)

            dom_stops = [
                DomesticStop(st.stop_id, st.platform == "WAYPOINT")
                for st in stop_times[first : last + 1]
            ]
            part = domestic.match(dom_stops, start_anchor, end_anchor)
            if part is None:
                return None
            parts.append(part)
    return tuple(parts)


class GenerateTrainShapes(Task):
    """Generate GTFS shapes for train trips with OSRM domestically and geo.osm abroad."""

    MAX_STRAIGHT_LINE_DETOUR: ClassVar[float] = 2.0
    MAX_GEO_OSM_DETOUR: ClassVar[float] = 1.5

    def __init__(
        self,
        graph_resource: str,
        railways_resource: str,
        extra_config_resource: str,
        detours_path: StrPath,
    ) -> None:
        super().__init__()
        self.graph_resource = graph_resource
        self.railways_resource = railways_resource
        self.extra_config_resource = extra_config_resource
        self.detours_path = detours_path

    def execute(self, r: TaskRuntime) -> None:
        geo_path = r.resources[self.graph_resource].stored_at
        railways_path = r.resources[self.railways_resource].stored_at
        extra_config = r.resources[self.extra_config_resource].yaml()
        force_via = load_force_via(extra_config)

        # Prepare the OSRM graph before loading geo.osm so OSRM errors fail fast.
        self.logger.info("Preparing the OSRM graph from %s", self.railways_resource)
        with DomesticRouter(railways_path) as router:
            self.logger.info("Loading railway tracks from %s", self.railways_resource)
            tracks = RailwayTracks(railways_path)

            with r.db.retrieve_all(Stop) as q:
                stops = list(q)
            stop_coords = {s.id: (s.lat, s.lon) for s in stops}

            self.logger.info("Loading routing graph from %s", self.graph_resource)
            abroad = AbroadRouter(geo_path, stops, force_via)
            domestic = TrackMatcher(router, tracks, stops, force_via)

            self.logger.info("Selecting trips")
            trips = select_trips(r.db, Route.Type.RAIL)

            self.logger.debug("Matching %d trips with tracks", len(trips))
            match_cache: dict[_MatchKey, tuple[_PartMatch, ...] | None] = {}
            shape_groups: dict[_ShapeKey, _ShapeGroup] = {}
            skipped_unmatched: list[str] = []
            matched_count = 0

            for trip in trips:
                stop_times = tuple(get_stop_times(r.db, trip.id))
                if len(stop_times) < 2:
                    skipped_unmatched.append(trip.id)
                    continue

                match_key: _MatchKey = tuple(
                    (
                        st.stop_id,
                        st.stop_sequence,
                        st.platform if abroad.is_foreign(st.stop_id) else "",
                        st.platform == "WAYPOINT",
                    )
                    for st in stop_times
                )
                if match_key not in match_cache:
                    try:
                        match_cache[match_key] = _match_trip(abroad, domestic, stop_times)
                    except NoSegmentError as exc:
                        self.logger.warning("Cannot match trip %s: %s", trip.id, exc)
                        match_cache[match_key] = None
                parts = match_cache[match_key]
                if parts is None:
                    skipped_unmatched.append(trip.id)
                    continue

                stop_sequences = tuple(st.stop_sequence for st in stop_times)
                shape_key: _ShapeKey = (parts, stop_sequences)
                trip_entry = (trip.id, tuple(st.stop_id for st in stop_times))
                group = shape_groups.get(shape_key)
                if group is None:
                    shape_groups[shape_key] = _ShapeGroup(stop_times, [trip_entry])
                else:
                    group.trips.append(trip_entry)
                matched_count += 1

            self.logger.debug(
                "Matched %d / %d (%.2f %%) trips",
                matched_count,
                len(trips),
                100 * matched_count / max(len(trips), 1),
            )

            self.logger.info("Generating %d shapes", len(shape_groups))
            connector_count = 0
            max_connector_km = 0.0
            skipped_detour: list[str] = []
            detour_polylines: dict[str, str] = {}

            with r.db.transaction():
                for shape_idx, ((parts, stop_sequences), group) in enumerate(shape_groups.items()):
                    if shape_idx and shape_idx % 50 == 0:
                        self.logger.info("Generated %d/%d shapes", shape_idx, len(shape_groups))

                    shape_id = f"RAIL_{shape_idx}"
                    try:
                        built_parts = self._build_parts(abroad, domestic, parts)
                    except NoSegmentError as exc:
                        self.logger.warning("Cannot build shape %s: %s", shape_id, exc)
                        built_parts = None
                    if built_parts is None:
                        skipped_unmatched.extend(trip_id for trip_id, _ in group.trips)
                        continue

                    shape, group_connectors, group_max_km = self._join_parts(
                        shape_id, built_parts, stop_sequences
                    )
                    connector_count += group_connectors
                    max_connector_km = max(max_connector_km, group_max_km)

                    if self._has_detour(abroad, shape, group.first_stop_times):
                        trip_ids = [trip_id for trip_id, _ in group.trips]
                        skipped_detour.extend(trip_ids)
                        detour_polylines[shape.shape_id] = shape.encode_polyline()
                        self.logger.warning(
                            "Dropped shape %s with a detour for trips: %s",
                            shape.shape_id,
                            trip_ids,
                        )
                        continue

                    save_shape(r.db, shape, group.trips, stop_coords)

            if connector_count:
                self.logger.info(
                    "Inserted %d graph switch connectors, longest %.3f km",
                    connector_count,
                    max_connector_km,
                )
            self._log_skipped_unmatched(len(trips), skipped_unmatched)
            self._log_skipped_detour(len(trips), skipped_detour)
            with open(self.detours_path, "w", encoding="utf-8") as f:
                f.writelines(f"{shape_id}\t{line}\n" for shape_id, line in detour_polylines.items())

    @staticmethod
    def _build_parts(
        abroad: AbroadRouter,
        domestic: TrackMatcher,
        parts: tuple[_PartMatch, ...],
    ) -> list[ShapePart] | None:
        built: list[ShapePart] = []
        for part in parts:
            if isinstance(part, DomesticMatch):
                built_part = domestic.build(part)
                if built_part is None:
                    return None
                built.append(built_part)
            else:
                built.append(abroad.build(part))
        return built

    def _join_parts(
        self,
        shape_id: str,
        parts: Sequence[ShapePart],
        stop_sequences: tuple[int, ...],
    ) -> tuple[GeneratedShape, int, float]:
        shape = GeneratedShape(shape_id)
        connector_count = 0
        max_connector_km = 0.0
        stop_idx = 0

        for part_idx, part in enumerate(parts):
            if part_idx > 0:
                connector_km = shape.points[-1].distance_to_km(*part.points[0])
                connector_count += 1
                max_connector_km = max(max_connector_km, connector_km)
                self.logger.debug("Graph switch connector of %.3f km", connector_km)

            point_indices = [shape.add_point(lat, lon) for lat, lon in part.points]
            # Each border stop is in two parts and keeps the vertex from the first one.
            vertex_start = 0 if part_idx == 0 else 1
            for vertex in part.stop_vertices[vertex_start:]:
                shape.stop_vertices.append((stop_sequences[stop_idx], point_indices[vertex]))
                stop_idx += 1

        return shape, connector_count, max_connector_km

    def _has_detour(
        self,
        abroad: AbroadRouter,
        shape: GeneratedShape,
        stop_times: Sequence[StopTime],
    ) -> bool:
        for i, (start, end) in enumerate(shape.legs()):
            length = end.distance - start.distance
            if length <= self.MAX_STRAIGHT_LINE_DETOUR * start.distance_to_km(end.lat, end.lon):
                continue
            from_node = abroad.locate(stop_times, i)
            to_node = abroad.locate(stop_times, i + 1)
            if from_node is None or to_node is None:
                return True
            reference = abroad.route_length_km(from_node, to_node)
            if reference is None or length > self.MAX_GEO_OSM_DETOUR * reference:
                return True
        return False

    def _log_skipped_unmatched(self, total: int, skipped_unmatched: list[str]) -> None:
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

    def _log_skipped_detour(self, total: int, skipped_detour: list[str]) -> None:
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

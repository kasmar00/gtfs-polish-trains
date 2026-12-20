# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-License-Identifier: MIT

from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from itertools import chain, pairwise, product
from math import cos, nan, radians
from typing import Any, ClassVar, NamedTuple, cast

import polyline
from impuls import DBConnection
from impuls.model import Route, StopTime, Trip
from routx import earth_distance


@dataclass(frozen=True)
class ShapePart:
    points: tuple[tuple[float, float], ...]  # (lat, lon)
    stop_vertices: tuple[int, ...]


@dataclass(frozen=True)
class ForceVia:
    lat: float
    lon: float
    pairs: tuple[tuple[str, str], ...]  # (from station ID, to station ID)


class Point(NamedTuple):
    lat: float
    lon: float
    distance: float = nan

    def distance_to_km(self, lat: float, lon: float) -> float:
        return earth_distance(self.lat, self.lon, lat, lon)


@dataclass
class GeneratedShape:
    shape_id: str
    points: list[Point] = field(default_factory=list[Point])
    stop_vertices: list[tuple[int, int]] = field(default_factory=list[tuple[int, int]])

    # Keeps distances of consecutive stops strictly increasing after rounding to 6 decimals
    MIN_DISTANCE_STEP_KM: ClassVar[float] = 2e-6

    def add_point(self, lat: float, lon: float) -> int:
        if self.points:
            last_lat, last_lon, last_distance = self.points[-1]
            # Only close points can be equal after rounding, and round() is slow.
            if (
                abs(lat - last_lat) < 2e-6
                and abs(lon - last_lon) < 2e-6
                and (round(last_lat, 6), round(last_lon, 6)) == (round(lat, 6), round(lon, 6))
            ):
                return len(self.points) - 1
            distance = last_distance + earth_distance(last_lat, last_lon, lat, lon)
        else:
            distance = 0.0
        self.points.append(Point(lat, lon, distance))
        return len(self.points) - 1

    def insert_into(self, db: DBConnection) -> None:
        db.raw_execute("INSERT INTO shapes (shape_id) VALUES (?)", (self.shape_id,))
        db.raw_execute_many(
            "INSERT INTO shape_points (shape_id, sequence, lat, lon, shape_dist_traveled) "
            "VALUES (?, ?, ?, ?, ?)",
            (
                (self.shape_id, i, round(pt.lat, 6), round(pt.lon, 6), round(pt.distance, 6))
                for i, pt in enumerate(self.points)
            ),
        )

    def legs(self) -> Iterator[tuple[Point, Point]]:
        """Yields the matched vertices of every pair of consecutive stops."""
        for (_, from_vertex), (_, to_vertex) in pairwise(self.stop_vertices):
            yield self.points[from_vertex], self.points[to_vertex]

    def encode_polyline(self) -> str:
        return polyline.encode([(pt.lat, pt.lon) for pt in self.points], 5)

    def project_stops(self, stop_coords: Sequence[tuple[float, float]]) -> dict[int, float]:
        """Calculates shape_dist_traveled of every stop by projecting its location onto
        the closest segment between the matched vertices of the previous and next stop.
        Distances never decrease along the trip, and differently located stops never share
        a distance. `stop_coords` must be aligned with `stop_vertices`.
        """
        distances = dict[int, float]()
        last_segment = len(self.points) - 2
        previous = 0.0
        previous_coords: tuple[float, float] | None = None
        for i, ((stop_sequence, _), coords) in enumerate(
            zip(self.stop_vertices, stop_coords, strict=True)
        ):
            first = self.stop_vertices[i - 1][1] if i > 0 else 0
            if i + 1 < len(self.stop_vertices):
                last = self.stop_vertices[i + 1][1] - 1
            else:
                last = last_segment
            first = min(first, last_segment)
            last = min(max(first, last), last_segment)
            _, distance = min(
                (self._project(segment, *coords) for segment in range(first, last + 1)),
                default=(0.0, self.points[self.stop_vertices[i][1]].distance),
            )
            if distance > previous or previous_coords in (None, coords):
                previous = max(previous, distance)
            else:
                previous += self.MIN_DISTANCE_STEP_KM
            distances[stop_sequence] = previous
            previous_coords = coords
        return distances

    def _project(self, segment: int, lat: float, lon: float) -> tuple[float, float]:
        """Projects a location onto the segment between points `segment` and `segment + 1`.
        Returns the squared (planar approximation) offset and distance along the shape."""
        a, b = self.points[segment], self.points[segment + 1]
        scale = cos(radians(a.lat))
        dx, dy = (b.lon - a.lon) * scale, b.lat - a.lat
        px, py = (lon - a.lon) * scale, lat - a.lat
        length_sq = dx * dx + dy * dy
        t = 0.0 if length_sq == 0 else max(0.0, min(1.0, (px * dx + py * dy) / length_sq))
        offset_sq = (px - t * dx) ** 2 + (py - t * dy) ** 2
        return offset_sq, a.distance + t * (b.distance - a.distance)

    def apply_for_many(
        self,
        db: DBConnection,
        trip_ids: Sequence[str],
        stop_distances: Mapping[int, float],
    ) -> None:
        db.raw_execute_many(
            "UPDATE trips SET shape_id = ? WHERE trip_id = ?",
            ((self.shape_id, trip_id) for trip_id in trip_ids),
        )
        db.raw_execute_many(
            "UPDATE stop_times SET shape_dist_traveled = ? WHERE trip_id = ? AND stop_sequence = ?",
            (
                (round(dist, 6), trip_id, stop_seq)
                for trip_id in trip_ids
                for stop_seq, dist in stop_distances.items()
            ),
        )


def _ensure_str_list(value: Any) -> list[str]:
    items = cast(list[Any], value) if isinstance(value, list) else [value]
    return [str(item) for item in items]


def load_force_via(config: Any) -> list[ForceVia]:
    if not config:
        return []
    result = list[ForceVia]()
    raw_entries = cast(list[Mapping[str, Any]], config.get("force_via") or [])
    for cfg in raw_entries:
        lat, lon = cast(Sequence[float], cfg["via"])
        from_ids = _ensure_str_list(cfg["from"])
        to_ids = _ensure_str_list(cfg["to"])
        pairs = (
            tuple(product(from_ids, to_ids))
            if cfg.get("oneway", False)
            else tuple(chain(product(from_ids, to_ids), product(to_ids, from_ids)))
        )
        result.append(ForceVia(float(lat), float(lon), pairs))
    return result


def station_id(stop_id: str) -> str:
    return stop_id.partition("_")[0]


def select_trips(db: DBConnection, route_type: Route.Type) -> list[Trip]:
    with db.raw_execute("SELECT route_id FROM routes WHERE type = ?", (route_type.value,)) as q:
        route_ids = [cast(str, i[0]) for i in q]

    trips = list[Trip]()
    for id in route_ids:
        with db.typed_out_execute("SELECT * FROM trips WHERE route_id = ?", Trip, (id,)) as q:
            trips.extend(q)
    return trips


def get_stop_times(db: DBConnection, trip_id: str) -> list[StopTime]:
    with db.typed_out_execute(
        "SELECT * FROM stop_times WHERE trip_id = ? ORDER BY stop_sequence ASC",
        StopTime,
        (trip_id,),
    ) as query:
        return list(query)


def save_shape(
    db: DBConnection,
    shape: GeneratedShape,
    trips: Sequence[tuple[str, tuple[str, ...]]],
    stop_coords: Mapping[str, tuple[float, float]],
) -> None:
    shape.insert_into(db)
    trips_by_stops = defaultdict[tuple[str, ...], list[str]](list)
    for trip_id, stop_ids in trips:
        trips_by_stops[stop_ids].append(trip_id)
    for stop_ids, trip_ids in trips_by_stops.items():
        stop_distances = shape.project_stops([stop_coords[i] for i in stop_ids])
        shape.apply_for_many(db, trip_ids, stop_distances)

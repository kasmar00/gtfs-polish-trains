# SPDX-FileCopyrightText: 2026 Marcin Kasznia
# SPDX-License-Identifier: MIT

import re
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Protocol, Self, cast

import osrm  # pyright: ignore[reportMissingTypeStubs]
from impuls.tools.types import StrPath

from .tracks import Coord

BEARING_RANGE_DEG = 10
SNAP_RADIUS_M = 1.0
_COORDINATE_INDEX_RE = re.compile(r"coordinate\s+(\d+)", re.IGNORECASE)


class _OsrmObject(Protocol):
    def __getitem__(self, key: str, /) -> object: ...


class _OsrmArray(Protocol):
    def __len__(self) -> int: ...
    def __getitem__(self, index: int, /) -> object: ...


class _Validatable(Protocol):
    def IsValid(self) -> bool: ...


class _OsrmEngine(Protocol):
    def Table(self, params: _Validatable, /) -> _OsrmObject: ...
    def Route(self, params: _Validatable, /) -> _OsrmObject: ...


class _OsrmModule(Protocol):
    def OSRM(
        self,
        *,
        algorithm: str,
        storage_config: str,
        use_shared_memory: bool,
    ) -> _OsrmEngine: ...

    def TableParameters(
        self,
        *,
        coordinates: Sequence[tuple[float, float]],
        sources: Sequence[int],
        destinations: Sequence[int],
        bearings: Sequence[tuple[int, int] | None],
        radiuses: Sequence[float | None],
        annotations: Sequence[str],
    ) -> _Validatable: ...

    def RouteParameters(
        self,
        *,
        coordinates: Sequence[tuple[float, float]],
        bearings: Sequence[tuple[int, int] | None],
        radiuses: Sequence[float | None],
        overview: str,
        annotations: Sequence[str],
    ) -> _Validatable: ...


_osrm = cast(_OsrmModule, osrm)


class OsrmError(Exception):
    """Error from OSRM data preparation or a routing call."""


class NoSegmentError(OsrmError):
    """OSRM cannot find a track segment near a given position."""


@dataclass(frozen=True, slots=True)
class RoutePoint:
    position: Coord
    bearing: float


@dataclass(frozen=True, slots=True)
class Route:
    cost_s: float
    node_ids: tuple[int, ...]  # without the two ends


def _run_osrm_step(step: str, args: Sequence[str]) -> None:
    proc = subprocess.run(
        [sys.executable, "-m", "osrm", step, *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        lines = (proc.stdout or "").splitlines()
        tail = "\n".join(lines[-30:])
        raise OsrmError(
            f"OSRM {step} failed with exit code {proc.returncode}. Last output:\n{tail}"
        )


def _osrm_base_name(filename: str) -> str:
    return f"{filename.removesuffix('.pbf').removesuffix('.osm')}.osrm"


def _opt_field(obj: _OsrmObject, key: str) -> object | None:
    try:
        return obj[key]
    except (KeyError, IndexError):
        return None


def _req_field(obj: _OsrmObject, key: str) -> object:
    val = _opt_field(obj, key)
    if val is None:
        raise OsrmError(f"Missing field {key!r} in OSRM response")
    return val


def _as_seq(val: object) -> list[object]:
    arr = cast(_OsrmArray, val)
    try:
        return [arr[i] for i in range(len(arr))]
    except TypeError as exc:
        raise OsrmError(f"Expected sequence from OSRM, got {type(val).__name__}") from exc


def _as_float(val: object, label: str) -> float:
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return float(val)
    raise OsrmError(f"Expected numeric {label} from OSRM, got {type(val).__name__}")


def _as_int(val: object, label: str) -> int:
    # The OSRM package returns all numbers as float.
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    if isinstance(val, float) and val.is_integer():
        return int(val)
    raise OsrmError(f"Expected integer {label} from OSRM, got {type(val).__name__}: {val!r}")


def _bearing_arg(point: RoutePoint) -> tuple[int, int]:
    return round(point.bearing) % 360, BEARING_RANGE_DEG


def _format_coord(coord: Coord) -> str:
    return f"({coord[0]:.6f}, {coord[1]:.6f})"


def _no_segment_error(detail: str, points: Sequence[RoutePoint]) -> NoSegmentError:
    match = _COORDINATE_INDEX_RE.search(detail)
    if match is not None:
        idx = int(match.group(1))
        if 0 <= idx < len(points):
            pos = _format_coord(points[idx].position)
            return NoSegmentError(f"OSRM could not find a segment near {pos}: {detail}")
    positions = ", ".join(_format_coord(p.position) for p in points)
    return NoSegmentError(f"OSRM could not find a segment for positions [{positions}]: {detail}")


def _is_no_segment(text: str) -> bool:
    return "NoSegment" in text or "Could not find a matching segment" in text


def _is_no_route(text: str) -> bool:
    return "NoRoute" in text or "Impossible route" in text


class DomesticRouter:
    """Context manager that prepares and queries an OSRM CH railway graph."""

    def __init__(self, railways_path: StrPath) -> None:
        self._railways_path = Path(railways_path)
        self._temp_dir: Path | None = None
        self._engine: _OsrmEngine | None = None
        self._table_cache: dict[
            tuple[tuple[RoutePoint, ...], tuple[RoutePoint, ...]],
            tuple[tuple[float | None, ...], ...],
        ] = {}
        self._route_cache: dict[tuple[RoutePoint, RoutePoint], Route | None] = {}

    def __enter__(self) -> Self:
        profile_path = Path(__file__).resolve().with_name("rail.lua")
        temp_dir = Path(tempfile.mkdtemp(prefix="polish-trains-osrm-"))
        try:
            # Copy the railway file into the temporary folder so OSRM writes only there.
            copied_osm = temp_dir / self._railways_path.name
            shutil.copyfile(self._railways_path, copied_osm)
            osrm_base = temp_dir / _osrm_base_name(copied_osm.name)
            _run_osrm_step("extract", ["-p", str(profile_path), str(copied_osm)])
            _run_osrm_step("contract", [str(osrm_base)])
            try:
                self._engine = _osrm.OSRM(
                    algorithm="CH",
                    storage_config=str(osrm_base),
                    use_shared_memory=False,
                )
            except RuntimeError as exc:
                raise OsrmError(f"Failed to open OSRM graph: {exc}") from exc
        except BaseException:
            shutil.rmtree(temp_dir, ignore_errors=True)
            raise
        self._temp_dir = temp_dir
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        try:
            self._engine = None
        finally:
            if self._temp_dir is not None:
                shutil.rmtree(self._temp_dir, ignore_errors=True)
                self._temp_dir = None

    def table(
        self,
        sources: tuple[RoutePoint, ...],
        destinations: tuple[RoutePoint, ...],
    ) -> list[list[float | None]]:
        """Return travel durations in seconds for each source and destination pair."""
        if not sources or not destinations:
            return [[] for _ in sources]

        cache_key = (sources, destinations)
        cached = self._table_cache.get(cache_key)
        if cached is not None:
            return [list(row) for row in cached]

        engine = self._require_engine()
        all_points = sources + destinations
        params = _osrm.TableParameters(
            coordinates=[(float(p.position[0]), float(p.position[1])) for p in all_points],
            sources=list(range(len(sources))),
            destinations=list(range(len(sources), len(all_points))),
            bearings=[_bearing_arg(p) for p in all_points],
            radiuses=[SNAP_RADIUS_M] * len(all_points),
            annotations=["duration"],
        )
        if not params.IsValid():
            raise OsrmError("Invalid OSRM TableParameters")

        try:
            res = engine.Table(params)
        except RuntimeError as exc:
            text = str(exc)
            if _is_no_segment(text):
                raise _no_segment_error(text, all_points) from exc
            raise OsrmError(f"OSRM Table failed: {exc}") from exc

        code = _opt_field(res, "code")
        if code != "Ok":
            code_str = str(code)
            if code_str == "NoSegment":
                raise _no_segment_error(code_str, all_points)
            raise OsrmError(f"OSRM Table failed with code {code!r}")

        raw_durations = _req_field(res, "durations")
        rows: list[tuple[float | None, ...]] = []
        for raw_row in _as_seq(raw_durations):
            row: list[float | None] = []
            for cell in _as_seq(raw_row):
                row.append(None if cell is None else _as_float(cell, "duration"))
            rows.append(tuple(row))

        result = tuple(rows)
        self._table_cache[cache_key] = result
        return [list(row) for row in result]

    def route(self, start: RoutePoint, end: RoutePoint) -> Route | None:
        """Return the route cost and internal OSM node IDs, or None if no route exists."""
        cache_key = (start, end)
        if cache_key in self._route_cache:
            return self._route_cache[cache_key]

        engine = self._require_engine()
        points = (start, end)
        params = _osrm.RouteParameters(
            coordinates=[
                (float(start.position[0]), float(start.position[1])),
                (float(end.position[0]), float(end.position[1])),
            ],
            bearings=[_bearing_arg(start), _bearing_arg(end)],
            radiuses=[SNAP_RADIUS_M, SNAP_RADIUS_M],
            overview="false",
            annotations=["nodes"],
        )
        if not params.IsValid():
            raise OsrmError("Invalid OSRM RouteParameters")

        try:
            res = engine.Route(params)
        except RuntimeError as exc:
            text = str(exc)
            if _is_no_route(text):
                self._route_cache[cache_key] = None
                return None
            if _is_no_segment(text):
                raise _no_segment_error(text, points) from exc
            raise OsrmError(f"OSRM Route failed: {exc}") from exc

        code = _opt_field(res, "code")
        if code == "NoRoute":
            self._route_cache[cache_key] = None
            return None
        if code == "NoSegment":
            raise _no_segment_error(str(code), points)
        if code != "Ok":
            raise OsrmError(f"OSRM Route failed with code {code!r}")

        start_pos = _format_coord(start.position)
        end_pos = _format_coord(end.position)
        routes = _as_seq(_req_field(res, "routes"))
        if not routes:
            raise OsrmError(f"OSRM Route returned no routes from {start_pos} to {end_pos}")

        route0 = cast(_OsrmObject, routes[0])
        duration = _as_float(_req_field(route0, "duration"), "duration")

        legs = _as_seq(_req_field(route0, "legs"))
        if len(legs) != 1:
            raise OsrmError(
                f"Expected 1 leg in OSRM route from {start_pos} to {end_pos}, got {len(legs)}"
            )

        leg = cast(_OsrmObject, legs[0])
        ann = cast(_OsrmObject, _req_field(leg, "annotation"))
        raw_nodes = _req_field(ann, "nodes")
        node_ids = [_as_int(n, "node ID") for n in _as_seq(raw_nodes)]
        if len(node_ids) < 2:
            raise OsrmError(
                f"Expected at least 2 nodes in OSRM route from {start_pos} to {end_pos}, "
                f"got {len(node_ids)}"
            )

        # Remove the two end nodes that lie behind the start and end positions.
        result = Route(cost_s=duration, node_ids=tuple(node_ids[1:-1]))
        self._route_cache[cache_key] = result
        return result

    def _require_engine(self) -> _OsrmEngine:
        if self._engine is None:
            raise OsrmError("DomesticRouter is not open")
        return self._engine

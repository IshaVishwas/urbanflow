"""Shared geometry validation helpers for link_points and encoded_poly_line."""

from __future__ import annotations

import math
from dataclasses import dataclass

# Bounding box covering NYC 5 boroughs + nearby bridge/tunnel approaches
NYC_LAT_MIN, NYC_LAT_MAX = 40.45, 40.95
NYC_LON_MIN, NYC_LON_MAX = -74.30, -73.65


@dataclass(frozen=True)
class GeometryCheck:
    """Validation result for a raw link_points or encoded_poly_line string."""

    is_valid: bool
    points: list[tuple[float, float]]
    error_reason: str | None = None


@dataclass(frozen=True)
class GeometryFlags:
    """Combined basic geometry validity flags for a traffic observation."""

    is_link_points_valid: bool
    link_points_error: str | None
    is_encoded_polyline_valid: bool
    encoded_polyline_error: str | None

    @property
    def has_valid_geometry(self) -> bool:
        return self.is_link_points_valid or self.is_encoded_polyline_valid


def decode_encoded_polyline(encoded: str | None) -> GeometryCheck:
    """Decode a Google Encoded Polyline string into (lat, lon) pairs."""
    if not encoded or not isinstance(encoded, str):
        return GeometryCheck(False, [], "empty_or_null")

    points: list[tuple[float, float]] = []
    index = 0
    lat = 0
    lng = 0
    length = len(encoded)

    try:
        while index < length:
            for is_lng in (False, True):
                shift = 0
                result = 0
                while True:
                    if index >= length:
                        return GeometryCheck(False, points, "truncated_polyline")
                    b = ord(encoded[index]) - 63
                    index += 1
                    result |= (b & 0x1F) << shift
                    shift += 5
                    if b < 0x20:
                        break
                delta = ~(result >> 1) if (result & 1) else (result >> 1)
                if is_lng:
                    lng += delta
                else:
                    lat += delta

            lat_deg = lat / 1e5
            lng_deg = lng / 1e5
            if not (NYC_LAT_MIN <= lat_deg <= NYC_LAT_MAX and NYC_LON_MIN <= lng_deg <= NYC_LON_MAX):
                return GeometryCheck(
                    False,
                    points,
                    f"out_of_nyc_bounds({lat_deg:.5f},{lng_deg:.5f})",
                )
            points.append((lat_deg, lng_deg))
    except Exception as exc:  # pragma: no cover - defensive guard
        return GeometryCheck(False, points, f"decode_error:{exc}")

    if len(points) < 2:
        return GeometryCheck(False, points, "fewer_than_2_points")
    return GeometryCheck(True, points)


def parse_link_points(raw_points: str | None) -> GeometryCheck:
    """Validate and parse space-delimited 'lat,lon' pairs from link_points."""
    if not raw_points or not isinstance(raw_points, str):
        return GeometryCheck(False, [], "empty_or_null")

    tokens = raw_points.strip().split()
    points: list[tuple[float, float]] = []

    for token in tokens:
        parts = token.split(",")
        if len(parts) != 2:
            return GeometryCheck(False, points, f"malformed_pair:{token[:40]}")
        try:
            lat = float(parts[0])
            lon = float(parts[1])
        except ValueError:
            return GeometryCheck(False, points, f"non_numeric_coord:{token[:40]}")

        if not (NYC_LAT_MIN <= lat <= NYC_LAT_MAX and NYC_LON_MIN <= lon <= NYC_LON_MAX):
            return GeometryCheck(
                False,
                points,
                f"out_of_nyc_bounds({lat:.5f},{lon:.5f})",
            )
        points.append((lat, lon))

    if len(points) < 2:
        return GeometryCheck(False, points, "fewer_than_2_points")
    return GeometryCheck(True, points)


def evaluate_geometry_flags(
    link_points: str | None,
    encoded_poly_line: str | None,
) -> GeometryFlags:
    """Evaluate basic validity flags for both raw geometry representations."""
    lp = parse_link_points(link_points)
    ep = decode_encoded_polyline(encoded_poly_line)
    return GeometryFlags(
        is_link_points_valid=lp.is_valid,
        link_points_error=lp.error_reason,
        is_encoded_polyline_valid=ep.is_valid,
        encoded_polyline_error=ep.error_reason,
    )


def haversine_miles(points: list[tuple[float, float]]) -> float:
    """Calculate total polyline length in statute miles."""
    if len(points) < 2:
        return 0.0
    earth_radius_miles = 3958.7613
    total = 0.0
    for (lat1, lon1), (lat2, lon2) in zip(points, points[1:]):
        phi1, phi2 = math.radians(lat1), math.radians(lat2)
        dphi = math.radians(lat2 - lat1)
        dlambda = math.radians(lon2 - lon1)
        a = (
            math.sin(dphi / 2) ** 2
            + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
        )
        total += 2 * earth_radius_miles * math.asin(min(1.0, math.sqrt(a)))
    return total

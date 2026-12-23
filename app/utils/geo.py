from __future__ import annotations

import math

EARTH_RADIUS_KM = 6371.0088

# Redis GEO (EPSG:3857 Web Mercator) enforces strict latitude bounds.
REDIS_GEO_MIN_LAT = -85.05112878
REDIS_GEO_MAX_LAT = 85.05112878


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance between two WGS-84 points in kilometers."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    a = (
        math.sin(d_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return EARTH_RADIUS_KM * c


def validate_coordinates(lat: float, lng: float, *, for_redis_geo: bool = False) -> None:
    if not (math.isfinite(lat) and math.isfinite(lng)):
        raise ValueError("Coordinates must be finite numbers.")
    if lat < -90.0 or lat > 90.0:
        raise ValueError("Latitude must be between -90 and 90.")
    if lng < -180.0 or lng > 180.0:
        raise ValueError("Longitude must be between -180 and 180.")
    if for_redis_geo and (lat < REDIS_GEO_MIN_LAT or lat > REDIS_GEO_MAX_LAT):
        raise ValueError(
            f"Latitude {lat} is outside Redis GEO supported bounds "
            f"[{REDIS_GEO_MIN_LAT}, {REDIS_GEO_MAX_LAT}]."
        )


def zone_id_for_coords(lat: float, lng: float, grid_degrees: float = 0.02) -> str:
    """Compute a deterministic geospatial grid cell identifier (~2km at 0.02 deg)."""
    row = math.floor(lat / grid_degrees)
    col = math.floor(lng / grid_degrees)
    return f"z:{row}:{col}"


def zone_bounds(zone_id: str, grid_degrees: float = 0.02) -> dict[str, float]:
    _, row_s, col_s = zone_id.split(":")
    row, col = int(row_s), int(col_s)
    return {
        "min_lat": round(row * grid_degrees, 6),
        "max_lat": round((row + 1) * grid_degrees, 6),
        "min_lng": round(col * grid_degrees, 6),
        "max_lng": round((col + 1) * grid_degrees, 6),
        "center_lat": round((row + 0.5) * grid_degrees, 6),
        "center_lng": round((col + 0.5) * grid_degrees, 6),
    }

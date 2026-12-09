# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

import math
import re
from typing import Any, Dict, List, Optional, Tuple

from osbenchmark.workload_insights.analyzers.base import Analyzer
from osbenchmark.workload_insights.models import BoundingBox, FieldStats, GeoPointStats

_GEOHASH_ALPHABET = "0123456789bcdefghjkmnpqrstuvwxyz"
_WKT_POINT = re.compile(r"^\s*POINT\s*(?:Z\s*)?\(\s*(\S+)\s+(\S+)(?:\s+(\S+))?\s*\)\s*$", re.IGNORECASE)
# OpenSearch decodes the first 12 characters of a geohash and ignores the rest
_GEOHASH_MAX_LENGTH = 12


class GeoPointAnalyzer(Analyzer):
    """
    Analyzes geo_point fields. Counted per point, so every point of an array of points counts.

    Reports the bounding box of the points as the smallest and largest latitude and longitude. A box around points on both sides of the
    antimeridian therefore spans the globe. The coordinates are real values from the samples, but only the four extremes are kept.

    All representations that OpenSearch accepts for a point are understood, and only these, as OpenSearch parses them (with ``ignore_z_value``
    enabled, the default): an object with exactly ``lat`` and ``lon`` (numbers or numbers as strings), an object with only ``geohash``, a
    GeoJSON point (exactly ``type`` and ``coordinates``), an array of two or three numbers ``[lon, lat, altitude]``, the string
    ``"lat,lon"`` or ``"lat,lon,altitude"``, a WKT point and a lower case geohash. A geohash is decoded to the bottom-left corner of its
    cell, as OpenSearch indexes it. Points outside the valid range of latitude and longitude and values that are not points are ignored.
    """

    def __init__(self, field_type: str = "", definition: Optional[Dict[str, Any]] = None, capture_values: bool = False):
        super().__init__(field_type, definition, capture_values)
        self._min_lat: Optional[float] = None
        self._max_lat: Optional[float] = None
        self._min_lon: Optional[float] = None
        self._max_lon: Optional[float] = None

    def _add_values(self, values: List[Any]) -> None:
        for value in values:
            point = self._to_point(value)
            if point is None:
                self.logger.debug("Ignoring invalid value of type [%s] in geo_point field.", type(value).__name__)
                continue
            lat, lon = point
            self._extend(lat, lat, lon, lon)

    def _merge_values(self, other: "GeoPointAnalyzer") -> None:  # pylint: disable=arguments-renamed
        # pylint: disable=protected-access
        if other._min_lat is not None:
            self._extend(other._min_lat, other._max_lat, other._min_lon, other._max_lon)

    def _extend(self, min_lat: float, max_lat: float, min_lon: float, max_lon: float) -> None:
        if self._min_lat is None:
            self._min_lat, self._max_lat, self._min_lon, self._max_lon = min_lat, max_lat, min_lon, max_lon
        else:
            self._min_lat, self._max_lat = min(self._min_lat, min_lat), max(self._max_lat, max_lat)
            self._min_lon, self._max_lon = min(self._min_lon, min_lon), max(self._max_lon, max_lon)

    def result(self) -> FieldStats:
        box = None
        if self._min_lat is not None:
            box = BoundingBox(min_lat=self._min_lat, max_lat=self._max_lat, min_lon=self._min_lon, max_lon=self._max_lon)
        return GeoPointStats(type=self.field_type, **self._common_stats(), bounding_box=box)

    @staticmethod
    def _to_point(value: Any) -> Optional[Tuple[float, float]]:
        """:return: The point as (latitude, longitude), or None if the value is not a valid point."""
        if isinstance(value, dict):
            coordinates = GeoPointAnalyzer._from_object(value)
        elif isinstance(value, list):
            coordinates = GeoPointAnalyzer._from_array(value)
        elif isinstance(value, str):
            coordinates = GeoPointAnalyzer._from_string(value)
        else:
            coordinates = None
        if coordinates is None:
            return None
        lat, lon = coordinates
        if -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0:
            return lat, lon
        return None

    @staticmethod
    def _from_object(value: Dict[str, Any]) -> Optional[Tuple[float, float]]:
        # OpenSearch rejects objects with other keys than exactly one of these combinations
        keys = set(value)
        if keys == {"lat", "lon"}:
            lat, lon = GeoPointAnalyzer._to_float(value["lat"]), GeoPointAnalyzer._to_float(value["lon"])
            return (lat, lon) if lat is not None and lon is not None else None
        if keys == {"geohash"}:
            return GeoPointAnalyzer._from_geohash(value["geohash"]) if isinstance(value["geohash"], str) else None
        # GeoJSON: {"type": "Point", "coordinates": [lon, lat]}
        if keys == {"type", "coordinates"} and isinstance(value["type"], str) and value["type"].lower() == "point":
            return GeoPointAnalyzer._from_array(value["coordinates"]) if isinstance(value["coordinates"], list) else None
        return None

    @staticmethod
    def _from_array(value: List[Any]) -> Optional[Tuple[float, float]]:
        # [lon, lat] like GeoJSON, an optional third element is the altitude. OpenSearch only accepts JSON numbers in the array, no
        # strings, and not more than three.
        if not 2 <= len(value) <= 3 or not all(GeoPointAnalyzer._is_number(element) for element in value):
            return None
        lon, lat = GeoPointAnalyzer._to_float(value[0]), GeoPointAnalyzer._to_float(value[1])
        return (lat, lon) if lat is not None and lon is not None else None

    @staticmethod
    def _from_string(value: str) -> Optional[Tuple[float, float]]:
        # the same order of checks as OpenSearch: a string with "point" is WKT, one with a comma coordinates, anything else a geohash
        if "point" in value.lower():
            return GeoPointAnalyzer._from_wkt(value)
        if "," in value:
            return GeoPointAnalyzer._from_coordinates(value)
        return GeoPointAnalyzer._from_geohash(value)

    @staticmethod
    def _from_coordinates(value: str) -> Optional[Tuple[float, float]]:
        parts = value.split(",")
        # like Java's String.split, trailing empty parts are dropped
        while parts and parts[-1] == "":
            parts.pop()
        if not 2 <= len(parts) <= 3:
            return None
        lat, lon = GeoPointAnalyzer._to_float(parts[0]), GeoPointAnalyzer._to_float(parts[1])
        if lat is None or lon is None or (len(parts) == 3 and GeoPointAnalyzer._to_float(parts[2]) is None):
            return None
        return lat, lon

    @staticmethod
    def _from_wkt(value: str) -> Optional[Tuple[float, float]]:
        match = _WKT_POINT.match(value)
        if not match:
            return None
        lon, lat = GeoPointAnalyzer._to_float(match.group(1)), GeoPointAnalyzer._to_float(match.group(2))
        if lat is None or lon is None or (match.group(3) is not None and GeoPointAnalyzer._to_float(match.group(3)) is None):
            return None
        return lat, lon

    @staticmethod
    def _from_geohash(geohash: str) -> Optional[Tuple[float, float]]:
        # OpenSearch only knows lower case geohashes. It decodes the first 12 characters, ignores any further ones, and indexes the
        # bottom-left corner of the cell.
        geohash = geohash[:_GEOHASH_MAX_LENGTH]
        if not geohash or any(char not in _GEOHASH_ALPHABET for char in geohash):
            return None
        lat_range, lon_range = [-90.0, 90.0], [-180.0, 180.0]
        is_lon = True
        for char in geohash:
            bits = _GEOHASH_ALPHABET.index(char)
            for mask in (16, 8, 4, 2, 1):
                bounds = lon_range if is_lon else lat_range
                middle = (bounds[0] + bounds[1]) / 2
                if bits & mask:
                    bounds[0] = middle
                else:
                    bounds[1] = middle
                is_lon = not is_lon
        return lat_range[0], lon_range[0]

    @staticmethod
    def _is_number(value: Any) -> bool:
        return isinstance(value, (int, float)) and not isinstance(value, bool)

    @staticmethod
    def _to_float(value: Any) -> Optional[float]:
        # coordinates can be numbers or numbers as strings; booleans are not numbers
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            return None
        try:
            number = float(value)
        except (ValueError, OverflowError):
            # not a number, or an integer that is too large for a float
            return None
        return number if math.isfinite(number) else None

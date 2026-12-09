# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

"""
Output models of the workload insights analyzers.

An analysis result is keyed by field path. Every field carries the common statistics of :class:`FieldStats`; fields of a supported
mapping type carry additional, type specific statistics.
"""

from typing import Annotated, Dict, List, Literal, Optional, Union

from pydantic import BaseModel, ConfigDict, Field


class _Model(BaseModel):
    # fail early on schema mistakes instead of silently dropping or accepting unknown statistics
    model_config = ConfigDict(extra="forbid")


class CountStats(_Model):
    """Minimum, maximum and mean of a count or a length."""
    min: float
    max: float
    mean: float


class ValueCount(_Model):
    """A real value that occurs in the samples and how often it occurs."""
    value: str
    count: int


class FieldStats(_Model):
    """
    Statistics that every field has, also fields of an unsupported mapping type.

    :param type: The mapping type of the field.
    :param sample_size: The number of sampled documents. Counted per document.
    :param null_ratio: The ratio of sampled documents in which the field is missing, null or empty. Counted per document.
    :param values_per_doc: The number of values per document. Only set if at least one document has more than one value for the field,
                           i.e. an array. Only documents that have the field are considered.
    """
    type: str
    sample_size: int
    null_ratio: float
    values_per_doc: Optional[CountStats] = None


class NumericStats(FieldStats):
    """
    Statistics of numeric fields. Counted per value, i.e. every element of an array counts.

    min and max are integers for integer types so that values above 2^53 stay exact; the other statistics are floats.
    """
    type: Literal["long", "integer", "short", "byte", "unsigned_long", "double", "float", "half_float", "scaled_float"]
    min: Optional[Union[int, float]] = None
    max: Optional[Union[int, float]] = None
    mean: Optional[float] = None
    stddev: Optional[float] = None
    percentiles: Dict[str, float] = {}


class KeywordStats(FieldStats):
    """
    Statistics of keyword fields. Counted per value.

    :param top_values: The most frequent values. Copies real values from the samples, so it is empty unless capturing values has been
                       requested.
    :param length: The distribution of the length of the values.
    """
    type: Literal["keyword"]
    cardinality: int = 0
    top_values: List[ValueCount] = []
    length: Optional[CountStats] = None


class DateStats(FieldStats):
    """
    Statistics of date fields. Counted per value.

    :param min: The earliest value as ISO 8601 timestamp in UTC.
    :param max: The latest value as ISO 8601 timestamp in UTC.
    :param format: The format of the values: the format of the mapping if it defines one, otherwise inferred from the values.
    :param granularity: The finest unit in which the values differ from midnight: one of millisecond (any sub-second precision),
                        second, minute, hour or day.
    """
    type: Literal["date", "date_nanos"]
    min: Optional[str] = None
    max: Optional[str] = None
    format: Optional[str] = None
    granularity: Optional[str] = None


# Validation picks the most specific model first and falls back to the basic FieldStats, so that a serialized result can be loaded
# back. A new type specific model has to be added here, before FieldStats.
class TextStats(FieldStats):
    """
    Statistics of text fields. Counted per value. No real values are copied.

    :param length: The distribution of the number of characters of the values.
    :param token_count: The distribution of the number of tokens (words) of the values. The tokens are approximated, as the analyzer of
                        the field is not applied.
    """
    type: Literal["text", "match_only_text"]
    length: Optional[CountStats] = None
    token_count: Optional[CountStats] = None


class BooleanStats(FieldStats):
    """
    Statistics of boolean fields. Counted per value.

    :param true_ratio: The ratio of the values that are true. None if the field has no valid value.
    """
    type: Literal["boolean"]
    true_ratio: Optional[float] = None


class IpStats(FieldStats):
    """
    Statistics of ip fields. Counted per value.

    :param ipv4_ratio: The ratio of the values that are IPv4 addresses. IPv4-mapped IPv6 addresses count as IPv4, as OpenSearch indexes
                       them. None if the field has no valid value.
    :param ipv6_ratio: The ratio of the values that are IPv6 addresses. None if the field has no valid value.
    :param cardinality: The number of distinct addresses.
    """
    type: Literal["ip"]
    ipv4_ratio: Optional[float] = None
    ipv6_ratio: Optional[float] = None
    cardinality: int = 0


class BoundingBox(_Model):
    """The smallest box around geo points, in degrees. A box around points on both sides of the antimeridian spans the globe."""
    min_lat: float
    max_lat: float
    min_lon: float
    max_lon: float


class GeoPointStats(FieldStats):
    """
    Statistics of geo_point fields. Counted per point, so every point of an array of points counts.

    :param bounding_box: The smallest box around all valid points. None if the field has no valid point.
    """
    type: Literal["geo_point"]
    bounding_box: Optional[BoundingBox] = None


class KnnVectorStats(FieldStats):
    """
    Statistics of knn_vector fields. A vector is one value.

    :param dimension: The dimension of the mapping, or the most frequent length of the vectors if the mapping does not define it.
    :param min_value: The smallest component of all vectors.
    :param max_value: The largest component of all vectors.
    """
    type: Literal["knn_vector"]
    dimension: Optional[int] = None
    min_value: Optional[float] = None
    max_value: Optional[float] = None


class SparseVectorStats(FieldStats):
    """
    Statistics of sparse_vector fields. A vector is one value.

    :param non_zero_count: The distribution of the number of entries with a weight other than zero per vector.
    :param min_value: The smallest weight of all vectors.
    :param max_value: The largest weight of all vectors.
    """
    type: Literal["sparse_vector"]
    non_zero_count: Optional[CountStats] = None
    min_value: Optional[float] = None
    max_value: Optional[float] = None


AnyFieldStats = Annotated[Union[NumericStats, KeywordStats, DateStats, TextStats, BooleanStats, IpStats, GeoPointStats,
                                KnnVectorStats, SparseVectorStats, FieldStats],
                         Field(union_mode="left_to_right")]


class AnalyzerResult(_Model):
    """The statistics of all analyzed fields, keyed by field path."""
    fields: Dict[str, AnyFieldStats]

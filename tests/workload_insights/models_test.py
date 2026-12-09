# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

import pytest
from pydantic import ValidationError

from osbenchmark.workload_insights.models import (AnalyzerResult, BooleanStats, BoundingBox, CountStats, DateStats, FieldStats,
                                                  GeoPointStats, IpStats, KeywordStats, KnnVectorStats, NumericStats,
                                                  SparseVectorStats, TextStats, ValueCount)


def test_unknown_statistics_are_rejected():
    with pytest.raises(ValidationError):
        FieldStats(type="binary", sample_size=1, null_ratio=0.0, unknown=1)


def test_numeric_stats_only_accept_numeric_types():
    with pytest.raises(ValidationError):
        NumericStats(type="keyword", sample_size=1, null_ratio=0.0)


def test_result_serializes_type_specific_statistics():
    result = AnalyzerResult(fields={
        "count": NumericStats(type="long", sample_size=2, null_ratio=0.0, min=1, max=2),
        "name": KeywordStats(type="keyword", sample_size=2, null_ratio=0.5, cardinality=1, top_values=[ValueCount(value="a", count=1)]),
        "other": FieldStats(type="binary", sample_size=2, null_ratio=0.0),
    })

    dumped = result.model_dump()

    assert dumped["fields"]["count"]["max"] == 2
    assert dumped["fields"]["name"]["top_values"] == [{"value": "a", "count": 1}]
    assert dumped["fields"]["other"] == {"type": "binary", "sample_size": 2, "null_ratio": 0.0, "values_per_doc": None}


def _result():
    return AnalyzerResult(fields={
        "count": NumericStats(type="long", sample_size=2, null_ratio=0.0, min=2 ** 62, max=2 ** 62 + 1, mean=1.5, percentiles={"50": 1.0}),
        "name": KeywordStats(type="keyword", sample_size=2, null_ratio=0.5, cardinality=1, top_values=[ValueCount(value="a", count=1)]),
        "created": DateStats(type="date_nanos", sample_size=2, null_ratio=0.0, min="2024-01-01T00:00:00+00:00", granularity="day"),
        "notes": TextStats(type="text", sample_size=2, null_ratio=0.0, length=CountStats(min=1, max=9, mean=5.0),
                           token_count=CountStats(min=1, max=2, mean=1.5)),
        "active": BooleanStats(type="boolean", sample_size=2, null_ratio=0.0, true_ratio=0.5),
        "client": IpStats(type="ip", sample_size=2, null_ratio=0.0, ipv4_ratio=0.5, ipv6_ratio=0.5, cardinality=2),
        "location": GeoPointStats(type="geo_point", sample_size=2, null_ratio=0.0,
                                  bounding_box=BoundingBox(min_lat=-1.5, max_lat=2.5, min_lon=-3.0, max_lon=4.0)),
        "embedding": KnnVectorStats(type="knn_vector", sample_size=2, null_ratio=0.0, dimension=3, min_value=-1.0, max_value=1.0),
        "tokens": SparseVectorStats(type="sparse_vector", sample_size=2, null_ratio=0.0, non_zero_count=CountStats(min=1, max=2, mean=1.5),
                                    min_value=0.1, max_value=2.0),
        "other": FieldStats(type="binary", sample_size=2, null_ratio=0.0),
    })


def test_result_round_trips_through_a_dict():
    result = _result()

    loaded = AnalyzerResult.model_validate(result.model_dump())

    assert loaded == result
    assert [type(stats) for stats in loaded.fields.values()] == [NumericStats, KeywordStats, DateStats, TextStats, BooleanStats, IpStats,
                                                                   GeoPointStats, KnnVectorStats, SparseVectorStats, FieldStats]


def test_result_round_trips_through_json():
    result = _result()

    loaded = AnalyzerResult.model_validate_json(result.model_dump_json())

    assert loaded == result
    assert loaded.fields["count"].max == 2 ** 62 + 1


def test_numeric_stats_keep_integers_exact():
    stats = NumericStats(type="long", sample_size=1, null_ratio=0.0, min=9007199254740993)

    assert stats.min == 9007199254740993 and isinstance(stats.min, int)


def test_new_type_specific_models_only_accept_their_types():
    with pytest.raises(ValidationError):
        TextStats(type="keyword", sample_size=1, null_ratio=0.0)
    with pytest.raises(ValidationError):
        BooleanStats(type="ip", sample_size=1, null_ratio=0.0)
    with pytest.raises(ValidationError):
        IpStats(type="boolean", sample_size=1, null_ratio=0.0)
    with pytest.raises(ValidationError):
        GeoPointStats(type="keyword", sample_size=1, null_ratio=0.0)
    with pytest.raises(ValidationError):
        KnnVectorStats(type="sparse_vector", sample_size=1, null_ratio=0.0)
    with pytest.raises(ValidationError):
        SparseVectorStats(type="knn_vector", sample_size=1, null_ratio=0.0)

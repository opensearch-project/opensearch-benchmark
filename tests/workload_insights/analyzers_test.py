# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

import pytest

from osbenchmark.workload_insights.analyzers import ANALYZERS, analyze, create_analyzer
from osbenchmark.workload_insights.analyzers.base import Analyzer, CountAccumulator
from osbenchmark.workload_insights.analyzers.boolean import BooleanAnalyzer
from osbenchmark.workload_insights.analyzers.date import DateAnalyzer
from osbenchmark.workload_insights.analyzers.geo_point import GeoPointAnalyzer
from osbenchmark.workload_insights.analyzers.ip import IpAnalyzer
from osbenchmark.workload_insights.analyzers.keyword import KeywordAnalyzer
from osbenchmark.workload_insights.analyzers.numeric import NumericAnalyzer
from osbenchmark.workload_insights.analyzers.text import TextAnalyzer
from osbenchmark.workload_insights.analyzers.vector import KnnVectorAnalyzer, SparseVectorAnalyzer


class TestBaseAnalyzer:
    def test_counts_per_document(self):
        stats = Analyzer().analyze("binary", {}, [["a"], [], ["b", "c"], []])

        assert stats.type == "binary"
        assert stats.sample_size == 4
        assert stats.null_ratio == 0.5
        # documents that have the field: one with a single value, one with an array of two
        assert stats.values_per_doc.min == 1 and stats.values_per_doc.max == 2 and stats.values_per_doc.mean == 1.5

    def test_values_per_doc_is_only_set_for_arrays(self):
        assert Analyzer().analyze("binary", {}, [["a"], ["b"]]).values_per_doc is None

    def test_without_samples(self):
        stats = Analyzer().analyze("binary", {}, [])

        assert stats.sample_size == 0
        assert stats.null_ratio == 0.0

    def test_all_values_missing(self):
        assert Analyzer().analyze("binary", {}, [[], []]).null_ratio == 1.0


class TestCountAccumulator:
    def test_minimum_maximum_and_mean(self):
        accumulator = CountAccumulator()
        for value in (4, 1, 7):
            accumulator.add(value)

        stats = accumulator.stats()

        assert (stats.min, stats.max, stats.mean) == (1.0, 7.0, 4.0)

    def test_no_numbers(self):
        assert CountAccumulator().stats() is None

    def test_zero_is_a_number(self):
        accumulator = CountAccumulator()
        accumulator.add(0)

        assert (accumulator.stats().min, accumulator.stats().max) == (0.0, 0.0)

    def test_merging(self):
        first, second = CountAccumulator(), CountAccumulator()
        first.add(2)
        second.add(10)
        second.add(0)

        first.merge(second)

        stats = first.stats()
        assert (stats.min, stats.max, stats.mean) == (0.0, 10.0, 4.0)

    def test_merging_with_an_empty_accumulator(self):
        first, empty = CountAccumulator(), CountAccumulator()
        first.add(3)

        first.merge(empty)
        empty.merge(first)

        assert first.stats() == empty.stats()
        assert (first.stats().min, first.stats().max) == (3.0, 3.0)


class TestNumericAnalyzer:
    def test_statistics_are_per_value(self):
        stats = NumericAnalyzer().analyze("long", {}, [[1], [2, 3], [4]])

        assert (stats.min, stats.max, stats.mean) == (1.0, 4.0, 2.5)
        assert stats.stddev == pytest.approx(1.118034, rel=1e-5)
        assert stats.percentiles == {"50": 2.5, "90": pytest.approx(3.7), "99": pytest.approx(3.97), "99.9": pytest.approx(3.997)}
        assert stats.values_per_doc.max == 2

    def test_numbers_as_strings_are_accepted_and_invalid_values_ignored(self):
        stats = NumericAnalyzer().analyze("double", {}, [["1.5"], [True], ["x"], [2]])

        assert (stats.min, stats.max, stats.mean) == (1.5, 2.0, 1.75)
        assert stats.sample_size == 4

    @pytest.mark.parametrize("bad", ["NaN", "nan", "inf", "-Infinity", float("nan"), float("inf")])
    def test_non_finite_values_are_ignored(self, bad):
        stats = NumericAnalyzer().analyze("double", {}, [[1], [bad], [3]])

        assert (stats.min, stats.max, stats.mean) == (1.0, 3.0, 2.0)
        assert stats.stddev == 1.0
        assert stats.sample_size == 3

    def test_only_non_finite_values(self):
        stats = NumericAnalyzer().analyze("double", {}, [["NaN"]])

        assert stats.min is None and stats.percentiles == {}

    @pytest.mark.parametrize("field_type", ["long", "unsigned_long"])
    def test_integers_above_2_pow_53_stay_exact(self, field_type):
        stats = NumericAnalyzer().analyze(field_type, {}, [[9007199254740993], [9007199254740995]])

        assert stats.min == 9007199254740993 and stats.max == 9007199254740995
        assert isinstance(stats.min, int)

    def test_fractions_of_integer_fields_are_truncated_like_opensearch_coerces_them(self):
        stats = NumericAnalyzer().analyze("long", {}, [[1.5], [-1.5], ["2.7"], [3.0], ["4"]])

        assert (stats.min, stats.max, stats.mean) == (-1, 4, 1.8)
        assert isinstance(stats.min, int) and isinstance(stats.max, int)

    @pytest.mark.parametrize("coerce", [False, "false", "False"])
    def test_fractions_of_integer_fields_are_invalid_without_coercion(self, coerce):
        stats = NumericAnalyzer().analyze("integer", {"coerce": coerce}, [[1.5], [2.0], ["2.7"], ["3"]])

        assert (stats.min, stats.max) == (2, 3)
        assert stats.sample_size == 4

    def test_coercion_can_be_enabled_explicitly(self):
        assert NumericAnalyzer().analyze("short", {"coerce": True}, [[1.9]]).max == 1

    def test_fractions_of_float_fields_are_kept(self):
        stats = NumericAnalyzer().analyze("double", {"coerce": False}, [[1.5], ["2.5"]])

        assert (stats.min, stats.max) == (1.5, 2.5)

    @pytest.mark.parametrize("huge", [10 ** 400, -10 ** 400, "1" + "0" * 400, 1e300])
    def test_values_too_large_for_any_integer_type_do_not_break_the_analysis(self, huge):
        stats = NumericAnalyzer().analyze("long", {}, [[huge], [5]])

        assert (stats.min, stats.max) == (5, 5)
        assert stats.sample_size == 2

    @pytest.mark.parametrize("integer", [True, False])
    @pytest.mark.parametrize("value", [10 ** 400, -10 ** 400, "1" + "0" * 400, float("inf"), float("-inf"), float("nan"), "inf", "nan",
                                       "Infinity", 1e400])
    def test_numbers_that_a_float_cannot_hold_are_never_converted(self, value, integer):
        # without relying on the range of the field type
        assert NumericAnalyzer._to_number(value, integer) is None  # pylint: disable=protected-access

    @pytest.mark.parametrize("value", [2 ** 63 - 1, -2 ** 63, "9007199254740993", 10 ** 300])
    def test_integers_that_a_float_can_hold_are_converted_exactly(self, value):
        assert NumericAnalyzer._to_number(value, True) == int(value)  # pylint: disable=protected-access

    @pytest.mark.parametrize("huge", [10 ** 400, -10 ** 400, 1e400, "inf"])
    def test_values_too_large_for_a_float_do_not_break_float_fields(self, huge):
        stats = NumericAnalyzer().analyze("double", {}, [[huge], [5]])

        assert (stats.min, stats.max) == (5.0, 5.0)

    @pytest.mark.parametrize("field_type,valid,invalid", [
        ("byte", [-128, 127], [-129, 128]),
        ("short", [-32768, 32767], [-32769, 32768]),
        ("integer", [-2 ** 31, 2 ** 31 - 1], [-2 ** 31 - 1, 2 ** 31]),
        ("long", [-2 ** 63, 2 ** 63 - 1], [-2 ** 63 - 1, 2 ** 63]),
        ("unsigned_long", [0, 2 ** 64 - 1], [-1, 2 ** 64]),
    ])
    def test_integer_values_outside_of_the_range_of_the_type_are_invalid(self, field_type, valid, invalid):
        stats = NumericAnalyzer().analyze(field_type, {}, [[value] for value in valid + invalid])

        assert (stats.min, stats.max) == (min(valid), max(valid))
        assert stats.sample_size == 4

    def test_long_bounds_stay_exact(self):
        stats = NumericAnalyzer().analyze("long", {}, [[-2 ** 63], [2 ** 63 - 1]])

        assert (stats.min, stats.max) == (-2 ** 63, 2 ** 63 - 1)

    def test_unsigned_long_above_long_max(self):
        stats = NumericAnalyzer().analyze("unsigned_long", {}, [[2 ** 64 - 1, "18446744073709551614"]])

        assert (stats.min, stats.max) == (18446744073709551614, 2 ** 64 - 1)

    def test_integer_strings_stay_exact_and_float_types_stay_float(self):
        assert NumericAnalyzer().analyze("long", {}, [["9007199254740993"]]).max == 9007199254740993
        stats = NumericAnalyzer().analyze("double", {}, [[1], [2]])
        assert stats.max == 2.0 and isinstance(stats.max, float)

    def test_no_values(self):
        stats = NumericAnalyzer().analyze("integer", {}, [[], []])

        assert stats.min is None and stats.percentiles == {}
        assert stats.null_ratio == 1.0


class TestKeywordAnalyzer:
    VALUES = [["a", "b"], ["a"], ["ccc"], []]

    def test_values_are_not_captured_by_default(self):
        stats = KeywordAnalyzer().analyze("keyword", {}, self.VALUES)

        assert stats.cardinality == 3
        assert stats.top_values == []
        assert (stats.length.min, stats.length.max, stats.length.mean) == (1.0, 3.0, 1.5)

    def test_top_values_are_captured_on_request(self):
        stats = KeywordAnalyzer(capture_values=True).analyze("keyword", {}, self.VALUES)

        assert [(v.value, v.count) for v in stats.top_values] == [("a", 2), ("b", 1), ("ccc", 1)]

    def test_booleans_are_counted_as_opensearch_indexes_them(self):
        stats = KeywordAnalyzer(capture_values=True).analyze("keyword", {}, [[True], ["true"], [False], ["false"], ["False"]])

        assert stats.cardinality == 3
        assert {v.value: v.count for v in stats.top_values} == {"true": 2, "false": 2, "False": 1}

    def test_numbers_are_counted_like_their_string_form(self):
        stats = KeywordAnalyzer(capture_values=True).analyze("keyword", {}, [[1], ["1"], [1.5]])

        assert stats.cardinality == 2
        assert stats.top_values[0].value == "1" and stats.top_values[0].count == 2

    def test_top_values_are_limited(self):
        stats = KeywordAnalyzer(capture_values=True).analyze("keyword", {}, [[str(i)] for i in range(50)])

        assert stats.cardinality == 50
        assert len(stats.top_values) == 10

    def test_no_values(self):
        stats = KeywordAnalyzer().analyze("keyword", {}, [[]])

        assert stats.cardinality == 0 and stats.length is None


class TestDateAnalyzer:
    def test_iso_strings(self):
        stats = DateAnalyzer().analyze("date", {}, [["2024-03-01T10:20:30Z"], ["2024-01-01T00:00:00+00:00"], ["2024-02-01"]])

        assert stats.min == "2024-01-01T00:00:00+00:00"
        assert stats.max == "2024-03-01T10:20:30+00:00"
        assert stats.format == "strict_date_optional_time"
        assert stats.granularity == "second"

    def test_epoch_millis(self):
        stats = DateAnalyzer().analyze("date", {}, [[1700000040000], [1700000100000]])

        assert stats.format == "epoch_millis"
        assert stats.granularity == "minute"

    def test_epoch_second_format_of_the_mapping(self):
        stats = DateAnalyzer().analyze("date", {"format": "epoch_second"}, [[1609459200]])

        assert stats.min == stats.max == "2021-01-01T00:00:00+00:00"
        assert stats.format == "epoch_second"
        assert stats.granularity == "day"

    def test_first_epoch_format_of_the_mapping_applies_to_numbers(self):
        analyzer = DateAnalyzer()

        assert analyzer.analyze("date", {"format": "epoch_second||epoch_millis"}, [[1609459200]]).min == "2021-01-01T00:00:00+00:00"
        assert analyzer.analyze("date", {"format": "strict_date_optional_time||epoch_millis"}, [[1609459200000]]).min == \
            "2021-01-01T00:00:00+00:00"

    @pytest.mark.parametrize("value,expected", [
        ("2021-01-01T00:00:00.12Z", "2021-01-01T00:00:00.120000+00:00"),
        ("2021-01-01T00:00:00.1Z", "2021-01-01T00:00:00.100000+00:00"),
        ("2021-01-01T00:00:00.123456789Z", "2021-01-01T00:00:00.123456+00:00"),
        ("2021-01-01T00:00:00,5Z", "2021-01-01T00:00:00.500000+00:00"),
        ("2021-01-01T00:00:00+0000", "2021-01-01T00:00:00+00:00"),
        ("2021-01-01T05:30:00+05:30", "2021-01-01T00:00:00+00:00"),
        ("2021-01-01T00:00:00-0130", "2021-01-01T01:30:00+00:00"),
        ("2021-01-01T10:15", "2021-01-01T10:15:00+00:00"),
        ("2021-01-01T10", "2021-01-01T10:00:00+00:00"),
        ("2021-03", "2021-03-01T00:00:00+00:00"),
        ("2021", "2021-01-01T00:00:00+00:00"),
        ("2021-01-01 07:08:09", "2021-01-01T07:08:09+00:00"),
    ])
    def test_iso_8601_variants(self, value, expected):
        assert DateAnalyzer._parse(value)[0].isoformat() == expected  # pylint: disable=protected-access

    @pytest.mark.parametrize("value,expected", [
        ("2021-01-01T00:00:00+18:00", "2020-12-31T06:00:00+00:00"),
        ("2021-01-01T00:00:00-18:00", "2021-01-01T18:00:00+00:00"),
        ("2021-01-01T00:00:00+1800", "2020-12-31T06:00:00+00:00"),
        ("2021-01-01T00:00:00+00:59", "2020-12-31T23:01:00+00:00"),
    ])
    def test_offsets_up_to_18_hours(self, value, expected):
        assert DateAnalyzer._parse(value)[0].isoformat() == expected  # pylint: disable=protected-access

    @pytest.mark.parametrize("value", ["2021-01-01T00:00:00+18:01", "2021-01-01T00:00:00-1801", "2021-01-01T00:00:00+2400",
                                       "2021-01-01T00:00:00+23:00", "2021-01-01T00:00:00+0160", "2021-01-01T00:00:00+00:60",
                                       "2021-01-01T00:00:00+9999",
                                       "2021-01-01T00:00:00+05:3", "2021-01-01T00:00:00+5:30"])
    def test_offsets_that_java_does_not_accept_are_invalid(self, value):
        assert DateAnalyzer._parse(value) is None  # pylint: disable=protected-access

    @pytest.mark.parametrize("value", ["2021-13-01", "2021-02-30", "2021-01-01T25:00:00Z", "20210101T000000Z", "yesterday", "",
                                       "2021-01-01T00:00:00+99:99"])
    def test_invalid_iso_8601_values(self, value):
        assert DateAnalyzer._parse(value) is None  # pylint: disable=protected-access

    def test_mapping_format_wins_and_mixed_formats_are_not_inferred(self):
        assert DateAnalyzer().analyze("date", {"format": "yyyy-MM-dd"}, [["2024-01-01"]]).format == "yyyy-MM-dd"
        assert DateAnalyzer().analyze("date", {}, [["2024-01-01"], [1700000000000]]).format is None

    @pytest.mark.parametrize("values,granularity", [
        (["2024-01-01", "2024-01-05"], "day"),
        (["2024-01-01T05:00:00Z"], "hour"),
        (["2024-01-01T05:07:00Z"], "minute"),
        (["2024-01-01T05:07:09Z"], "second"),
        (["2024-01-01T05:07:09.250Z"], "millisecond"),
    ])
    def test_granularity(self, values, granularity):
        assert DateAnalyzer().analyze("date", {}, [[v] for v in values]).granularity == granularity

    def test_unparseable_values_are_ignored(self):
        stats = DateAnalyzer().analyze("date", {}, [["not a date"], [True], ["2024-01-01"]])

        assert stats.min == stats.max == "2024-01-01T00:00:00+00:00"
        assert stats.sample_size == 3

    def test_no_values(self):
        stats = DateAnalyzer().analyze("date", {}, [[]])

        assert stats.min is None and stats.granularity is None


class TestTextAnalyzer:
    def test_length_and_token_count(self):
        stats = TextAnalyzer().analyze("text", {}, [["hello world"], ["one"], ["a b c d"]])

        assert (stats.length.min, stats.length.max) == (3.0, 11.0)
        assert stats.length.mean == pytest.approx((11 + 3 + 7) / 3)
        assert (stats.token_count.min, stats.token_count.max, stats.token_count.mean) == (1.0, 4.0, pytest.approx(7 / 3))

    def test_every_value_of_an_array_counts(self):
        stats = TextAnalyzer().analyze("text", {}, [["ab", "abcd"], []])

        assert stats.sample_size == 2 and stats.null_ratio == 0.5
        assert stats.values_per_doc.max == 2
        assert (stats.length.min, stats.length.max, stats.length.mean) == (2.0, 4.0, 3.0)

    def test_punctuation_and_unicode(self):
        stats = TextAnalyzer().analyze("text", {}, [["Hello, world! It's 42."], ["naïve café"], ["!!!"]])

        # Hello, world, It, s, 42 / naïve, café / none
        assert (stats.token_count.min, stats.token_count.max) == (0.0, 5.0)

    def test_numbers_and_booleans_are_counted_as_their_string_form(self):
        stats = TextAnalyzer().analyze("text", {}, [[12345], [True], [1.5]])

        assert (stats.length.min, stats.length.max) == (3.0, 5.0)

    def test_objects_arrays_and_null_are_ignored(self):
        stats = TextAnalyzer().analyze("text", {}, [[{"a": 1}], [["nested"]], [None], ["ok"]])

        assert stats.length.min == 2.0 and stats.length.max == 2.0

    def test_empty_string_is_a_value_of_length_zero(self):
        stats = TextAnalyzer().analyze("text", {}, [[""], ["a"]])

        assert stats.length.min == 0.0 and stats.token_count.min == 0.0

    def test_no_values(self):
        stats = TextAnalyzer().analyze("text", {}, [[], []])

        assert stats.length is None and stats.token_count is None and stats.null_ratio == 1.0

    def test_real_values_are_never_copied(self):
        stats = TextAnalyzer(capture_values=True).analyze("text", {}, [["secret text"]])

        assert "secret" not in stats.model_dump_json()

    def test_match_only_text_gets_text_statistics(self):
        stats = analyze({"properties": {"f": {"type": "match_only_text"}}}, [{"f": "a b"}]).fields["f"]

        assert stats.type == "match_only_text" and stats.token_count.max == 2.0


class TestBooleanAnalyzer:
    def test_true_ratio(self):
        stats = BooleanAnalyzer().analyze("boolean", {}, [[True], [True], [False], [True]])

        assert stats.true_ratio == 0.75

    def test_strings_true_and_false_are_booleans(self):
        stats = BooleanAnalyzer().analyze("boolean", {}, [["true"], ["false"], [True], [False]])

        assert stats.true_ratio == 0.5

    def test_an_empty_string_is_false_as_opensearch_indexes_it(self):
        stats = BooleanAnalyzer().analyze("boolean", {}, [[True], [""]])

        assert stats.true_ratio == 0.5

    def test_a_string_with_only_whitespace_is_not_a_boolean(self):
        stats = BooleanAnalyzer().analyze("boolean", {}, [[True], [" "]])

        assert stats.true_ratio == 1.0

    def test_every_value_of_an_array_counts(self):
        stats = BooleanAnalyzer().analyze("boolean", {}, [[True, True, False], []])

        assert stats.true_ratio == pytest.approx(2 / 3)
        assert stats.values_per_doc.max == 3 and stats.null_ratio == 0.5

    @pytest.mark.parametrize("invalid", ["yes", "True", 1, 0, 1.0, {"a": True}, ["true"], None])
    def test_other_values_are_ignored(self, invalid):
        stats = BooleanAnalyzer().analyze("boolean", {}, [[True], [invalid]])

        assert stats.true_ratio == 1.0

    def test_no_valid_value(self):
        assert BooleanAnalyzer().analyze("boolean", {}, [["yes"], []]).true_ratio is None
        assert BooleanAnalyzer().analyze("boolean", {}, []).true_ratio is None

    def test_all_false(self):
        assert BooleanAnalyzer().analyze("boolean", {}, [[False], ["false"]]).true_ratio == 0.0


class TestIpAnalyzer:
    def test_ratios_and_cardinality(self):
        stats = IpAnalyzer().analyze("ip", {}, [["10.0.0.1"], ["10.0.0.2"], ["::1"], ["10.0.0.1"]])

        assert stats.ipv4_ratio == 0.75 and stats.ipv6_ratio == 0.25
        assert stats.cardinality == 3

    def test_an_ipv4_mapped_ipv6_address_is_the_ipv4_address(self):
        stats = IpAnalyzer().analyze("ip", {}, [["10.0.0.1"], ["::ffff:10.0.0.1"], ["::ffff:a00:1"]])

        assert stats.ipv4_ratio == 1.0 and stats.ipv6_ratio == 0.0
        assert stats.cardinality == 1

    def test_different_spellings_of_an_ipv6_address_are_one_address(self):
        stats = IpAnalyzer().analyze("ip", {}, [["2001:db8::1"], ["2001:0db8:0000:0000:0000:0000:0000:0001"], ["2001:DB8::1"]])

        assert stats.cardinality == 1 and stats.ipv6_ratio == 1.0

    def test_every_value_of_an_array_counts(self):
        stats = IpAnalyzer().analyze("ip", {}, [["10.0.0.1", "::1"], []])

        assert stats.ipv4_ratio == 0.5 and stats.values_per_doc.max == 2 and stats.null_ratio == 0.5

    @pytest.mark.parametrize("invalid", ["not an ip", "10.0.0", "10.0.0.256", "10.0.0.0/24", "", 167772161, None, ["10.0.0.1"]])
    def test_invalid_values_are_ignored(self, invalid):
        stats = IpAnalyzer().analyze("ip", {}, [["10.0.0.1"], [invalid]])

        assert stats.ipv4_ratio == 1.0 and stats.cardinality == 1

    def test_no_valid_value(self):
        stats = IpAnalyzer().analyze("ip", {}, [["nope"], []])

        assert stats.ipv4_ratio is None and stats.ipv6_ratio is None and stats.cardinality == 0

    def test_addresses_are_not_copied_into_the_result(self):
        stats = IpAnalyzer(capture_values=True).analyze("ip", {}, [["10.0.0.1"]])

        assert "10.0.0.1" not in stats.model_dump_json()

    def test_merging_batches_counts_distinct_addresses_once(self):
        first, second = IpAnalyzer("ip", {}), IpAnalyzer("ip", {})
        first.add(["10.0.0.1", "::1"])
        second.add(["10.0.0.1", "10.0.0.2"])

        first.merge(second)

        assert first.result().cardinality == 3


class TestGeoPointAnalyzer:
    @staticmethod
    def _box(*points):
        return GeoPointAnalyzer().analyze("geo_point", {}, [[point] for point in points]).bounding_box

    def test_bounding_box_of_points(self):
        box = self._box({"lat": 10.0, "lon": 20.0}, {"lat": -5.5, "lon": 30.0}, {"lat": 7.0, "lon": -45.25})

        assert (box.min_lat, box.max_lat, box.min_lon, box.max_lon) == (-5.5, 10.0, -45.25, 30.0)

    def test_an_array_is_longitude_then_latitude(self):
        box = self._box([10.0, 50.0])

        assert (box.min_lat, box.max_lat, box.min_lon, box.max_lon) == (50.0, 50.0, 10.0, 10.0)

    def test_a_string_is_latitude_then_longitude(self):
        box = self._box("50.0,10.0", " 51.5 , -0.25 ")

        assert (box.min_lat, box.max_lat, box.min_lon, box.max_lon) == (50.0, 51.5, -0.25, 10.0)

    def test_well_known_text_is_longitude_then_latitude(self):
        box = self._box("POINT (10.0 50.0)", "point(11 51 100)")

        assert (box.min_lat, box.max_lat, box.min_lon, box.max_lon) == (50.0, 51.0, 10.0, 11.0)

    def test_geojson_point(self):
        box = self._box({"type": "Point", "coordinates": [10.0, 50.0]})

        assert (box.min_lat, box.min_lon) == (50.0, 10.0)

    def test_geohash(self):
        box = self._box("u4pruydqqvj")

        assert box.min_lat == pytest.approx(57.64911, abs=1e-4) and box.min_lon == pytest.approx(10.40744, abs=1e-4)

    def test_an_array_of_altitude_is_ignored(self):
        box = self._box([10.0, 50.0, 1234.5])

        assert (box.min_lat, box.min_lon) == (50.0, 10.0)

    def test_numbers_as_strings_are_accepted_in_objects(self):
        box = self._box({"lat": "40.5", "lon": "-70"})

        assert (box.min_lat, box.min_lon) == (40.5, -70.0)

    def test_an_object_with_a_geohash(self):
        box = self._box({"geohash": "u4pruydqqvj"})

        assert box.min_lat == pytest.approx(57.64911, abs=1e-4) and box.min_lon == pytest.approx(10.40744, abs=1e-4)

    def test_a_geohash_is_the_bottom_left_corner_of_its_cell_as_opensearch_indexes_it(self):
        # the cell of "u4" spans latitudes 56.25 to 61.875 and longitudes 0 to 11.25
        for geohash in ("u4", {"geohash": "u4"}):
            box = self._box(geohash)

            assert (box.min_lat, box.min_lon) == (56.25, 0.0)

    def test_only_the_first_twelve_characters_of_a_geohash_count(self):
        assert self._box("u4pruydqqvjb") == self._box("u4pruydqqvjbzzzz-")

    def test_an_altitude_is_accepted_in_strings_and_wkt(self):
        for value in ("5.5,6.5,100", "5.5, 6.5 , -3.25", "POINT (6.5 5.5 100)", "POINT Z (6.5 5.5 100)", "point(6.5 5.5)"):
            box = self._box(value)

            assert (box.min_lat, box.min_lon) == (5.5, 6.5), value

    def test_trailing_empty_parts_of_a_string_are_dropped_like_opensearch_does(self):
        box = self._box("5.5,6.5,")

        assert (box.min_lat, box.min_lon) == (5.5, 6.5)

    @pytest.mark.parametrize("invalid", [
        {"lat": 91, "lon": 0}, {"lat": 0, "lon": 181}, {"lat": -90.1, "lon": 0}, {"lat": "x", "lon": 0}, {"lat": 1}, {"lat": None, "lon": 1},
        {"lat": True, "lon": 1}, {"lat": float("nan"), "lon": 0}, [1], [], ["a", "b"], [0, 200], "x,y", "POINT EMPTY", "POINT (1)",
        "not a point!", "", " ", "ailo", 5, 1.5, True, {"type": "Polygon", "coordinates": [[0, 0]]},
        {"lat": 10 ** 400, "lon": 0}, {"lat": 0, "lon": -10 ** 400}, [10 ** 400, 0], [0, 10 ** 400],
        # OpenSearch rejects these
        "5,6,x", "5,6,7,8", ",", "U4PRUYDQQVJ", " u4pruydqqvj", "u4pruydqqvj ", "POINT (10 20 garbage)", "POINT (10)",
        [5, 6, 7, 8], ["10", "50"], [10, "50"], [10, 50, "5"], [True, False],
        {"lat": 5, "lon": 6, "extra": 1}, {"lat": 5, "lon": 6, "geohash": "u4pruydqqvj"}, {"geohash": 5}, {"geohash": "U4"},
        {"geohash": "u4pruydqqvj", "extra": 1}, {"type": "Point", "coordinates": ["10", "50"]}, {"type": "Point", "coordinates": [10, 50, 1, 2]},
        {"type": "Point", "coordinates": [10, 50], "extra": 1}, {"type": "Point", "coordinates": "10,50"}, {"type": 5, "coordinates": [10, 50]}])
    def test_invalid_values_are_ignored(self, invalid):
        box = GeoPointAnalyzer().analyze("geo_point", {}, [[{"lat": 1.0, "lon": 2.0}], [invalid]]).bounding_box

        assert (box.min_lat, box.max_lat, box.min_lon, box.max_lon) == (1.0, 1.0, 2.0, 2.0)

    def test_limits_of_the_valid_range(self):
        box = self._box({"lat": 90, "lon": 180}, {"lat": -90, "lon": -180})

        assert (box.min_lat, box.max_lat, box.min_lon, box.max_lon) == (-90.0, 90.0, -180.0, 180.0)

    def test_every_point_of_an_array_of_points_counts(self):
        stats = GeoPointAnalyzer().analyze("geo_point", {}, [[{"lat": 1, "lon": 2}, {"lat": 3, "lon": 4}], []])

        assert stats.values_per_doc.max == 2 and stats.null_ratio == 0.5
        assert (stats.bounding_box.min_lat, stats.bounding_box.max_lat) == (1.0, 3.0)

    def test_no_valid_point(self):
        assert GeoPointAnalyzer().analyze("geo_point", {}, [["nope"], []]).bounding_box is None
        assert GeoPointAnalyzer().analyze("geo_point", {}, []).bounding_box is None

    def test_merging_batches_extends_the_box(self):
        first, second = GeoPointAnalyzer("geo_point", {}), GeoPointAnalyzer("geo_point", {})
        first.add([{"lat": 1, "lon": 1}])
        second.add([{"lat": 5, "lon": -5}])

        first.merge(second)

        box = first.result().bounding_box
        assert (box.min_lat, box.max_lat, box.min_lon, box.max_lon) == (1.0, 5.0, -5.0, 1.0)

    def test_merging_into_an_analyzer_without_points(self):
        first, second = GeoPointAnalyzer("geo_point", {}), GeoPointAnalyzer("geo_point", {})
        second.add([{"lat": 5, "lon": -5}])

        first.merge(second)

        assert first.result().bounding_box.min_lat == 5.0


class TestKnnVectorAnalyzer:
    def test_dimension_and_value_range(self):
        stats = KnnVectorAnalyzer().analyze("knn_vector", {"dimension": 3}, [[[0.5, -1.0, 2.0]], [[1, 2, 3]]])

        assert stats.dimension == 3
        assert (stats.min_value, stats.max_value) == (-1.0, 3.0)

    def test_the_dimension_of_the_mapping_wins(self):
        assert KnnVectorAnalyzer().analyze("knn_vector", {"dimension": 8}, [[[1.0, 2.0]]]).dimension == 8

    def test_without_a_dimension_in_the_mapping_the_most_frequent_length_is_used(self):
        stats = KnnVectorAnalyzer().analyze("knn_vector", {}, [[[1.0, 2.0]], [[1.0, 2.0, 3.0]], [[0.0, 0.0]]])

        assert stats.dimension == 2

    def test_a_vector_is_one_value(self):
        stats = KnnVectorAnalyzer().analyze("knn_vector", {}, [[[1.0] * 768], [[2.0] * 768]])

        assert stats.sample_size == 2 and stats.values_per_doc is None and stats.dimension == 768

    @pytest.mark.parametrize("invalid", ["1,2,3", 5, None, {"a": 1}, [], [1.0, "x"], [1.0, None], [1.0, True], [float("nan")], [float("inf")], [1.0, 10 ** 400], [-10 ** 400]])
    def test_invalid_vectors_are_ignored(self, invalid):
        stats = KnnVectorAnalyzer().analyze("knn_vector", {}, [[[1.0, 2.0]], [invalid]])

        assert stats.dimension == 2 and (stats.min_value, stats.max_value) == (1.0, 2.0)

    def test_no_valid_vector(self):
        stats = KnnVectorAnalyzer().analyze("knn_vector", {}, [["x"], []])

        assert stats.dimension is None and stats.min_value is None and stats.max_value is None

    def test_the_dimension_of_the_mapping_is_reported_without_vectors(self):
        assert KnnVectorAnalyzer().analyze("knn_vector", {"dimension": 4}, []).dimension == 4

    def test_merging_batches(self):
        first, second = KnnVectorAnalyzer("knn_vector", {}), KnnVectorAnalyzer("knn_vector", {})
        first.add([[1.0, 2.0]])
        second.add([[-3.0, 9.0]])
        second.add([[0.0, 1.0]])

        first.merge(second)

        stats = first.result()
        assert (stats.dimension, stats.min_value, stats.max_value) == (2, -3.0, 9.0)


class TestSparseVectorAnalyzer:
    def test_non_zero_count_and_weight_range(self):
        stats = SparseVectorAnalyzer().analyze("sparse_vector", {}, [[{"a": 1.5, "b": 0.0, "c": 3}], [{"d": -0.5}]])

        assert (stats.non_zero_count.min, stats.non_zero_count.max, stats.non_zero_count.mean) == (1.0, 2.0, 1.5)
        assert (stats.min_value, stats.max_value) == (-0.5, 3.0)

    def test_a_vector_is_one_value(self):
        stats = SparseVectorAnalyzer().analyze("sparse_vector", {}, [[{"a": 1, "b": 2, "c": 3}], []])

        assert stats.values_per_doc is None and stats.null_ratio == 0.5

    def test_an_empty_object_is_a_vector_without_entries(self):
        stats = SparseVectorAnalyzer().analyze("sparse_vector", {}, [[{}], [{"a": 1.0}]])

        assert (stats.non_zero_count.min, stats.non_zero_count.max) == (0.0, 1.0)
        assert (stats.min_value, stats.max_value) == (1.0, 1.0)

    @pytest.mark.parametrize("invalid", ["a:1", 5, None, [1.0], {"a": "x"}, {"a": True}, {"a": float("inf")}, {"a": 10 ** 400}, {"a": -10 ** 400}, {"a": [1.0]},
                                         {"a": {"b": 1}}, {"a": "inf"}, {"a": ""}])
    def test_invalid_vectors_are_ignored(self, invalid):
        stats = SparseVectorAnalyzer().analyze("sparse_vector", {}, [[{"a": 2.0}], [invalid]])

        assert stats.non_zero_count.max == 1.0 and (stats.min_value, stats.max_value) == (2.0, 2.0)

    def test_null_weights_are_skipped_like_opensearch_does(self):
        stats = SparseVectorAnalyzer().analyze("sparse_vector", {}, [[{"a": 0.5, "b": None, "c": 2.0}], [{"d": None}]])

        assert (stats.non_zero_count.min, stats.non_zero_count.max, stats.non_zero_count.mean) == (0.0, 2.0, 1.0)
        assert (stats.min_value, stats.max_value) == (0.5, 2.0)

    def test_weights_can_be_numbers_as_strings(self):
        stats = SparseVectorAnalyzer().analyze("sparse_vector", {}, [[{"a": "0.5", "b": 2, "c": "3e0"}]])

        assert stats.non_zero_count.max == 3.0 and (stats.min_value, stats.max_value) == (0.5, 3.0)

    def test_no_valid_vector(self):
        stats = SparseVectorAnalyzer().analyze("sparse_vector", {}, [["x"], []])

        assert stats.non_zero_count is None and stats.min_value is None and stats.max_value is None

    def test_merging_batches(self):
        first, second = SparseVectorAnalyzer("sparse_vector", {}), SparseVectorAnalyzer("sparse_vector", {})
        first.add([{"a": 1.0}])
        second.add([{"b": 5.0, "c": 0.0, "d": -2.0}])

        first.merge(second)

        stats = first.result()
        assert (stats.non_zero_count.min, stats.non_zero_count.max, stats.non_zero_count.mean) == (1.0, 2.0, 1.5)
        assert (stats.min_value, stats.max_value) == (-2.0, 5.0)

    def test_merging_into_an_analyzer_without_vectors(self):
        first, second = SparseVectorAnalyzer("sparse_vector", {}), SparseVectorAnalyzer("sparse_vector", {})
        second.add([{"b": 5.0}])

        first.merge(second)

        assert first.result().non_zero_count.max == 1.0


class TestAnalyze:
    MAPPING = {"mappings": {"properties": {
        "count": {"type": "long"},
        "name": {"type": "keyword"},
        "created": {"type": "date", "format": "strict_date_optional_time"},
        "notes": {"type": "text"},
        "embedding": {"type": "knn_vector", "dimension": 2},
    }}}

    def test_registry_covers_the_supported_types(self):
        assert set(ANALYZERS) == {"long", "integer", "short", "byte", "unsigned_long", "double", "float", "half_float", "scaled_float",
                                  "keyword", "date", "date_nanos", "text", "match_only_text", "boolean", "ip", "geo_point",
                                  "knn_vector", "sparse_vector"}

    @pytest.mark.parametrize("field_type", ["half_float", "scaled_float", "unsigned_long"])
    def test_all_numeric_types_get_numeric_statistics(self, field_type):
        mapping = {"properties": {"f": {"type": field_type}}}

        first = 1 if field_type == "unsigned_long" else 1.5

        stats = analyze(mapping, [{"f": first}, {"f": 2}]).fields["f"]

        assert stats.type == field_type
        assert (stats.min, stats.max) == (first, 2)
        assert stats.percentiles

    def test_date_nanos_gets_date_statistics(self):
        mapping = {"properties": {"f": {"type": "date_nanos"}}}

        stats = analyze(mapping, [{"f": "2015-01-01T12:10:30.123456789Z"}]).fields["f"]

        assert stats.type == "date_nanos"
        assert stats.min == "2015-01-01T12:10:30.123456+00:00"
        assert stats.granularity == "millisecond"

    def test_analyzes_every_mapped_field(self):
        docs = [
            {"count": 1, "name": "a", "created": "2024-01-01T00:00:00Z", "notes": "hello", "embedding": [0.1, 0.2], "dynamic": 1},
            {"count": 3, "name": "b", "created": "2024-01-02T00:00:00Z"},
        ]

        result = analyze(self.MAPPING, docs)

        assert sorted(result.fields) == ["count", "created", "embedding", "name", "notes"]
        assert result.fields["count"].mean == 2.0
        assert result.fields["name"].cardinality == 2
        assert result.fields["created"].granularity == "day"
        assert result.fields["notes"].type == "text" and result.fields["notes"].null_ratio == 0.5
        assert result.fields["notes"].length.max == 5
        assert result.fields["embedding"].null_ratio == 0.5 and result.fields["embedding"].dimension == 2
        assert (result.fields["embedding"].min_value, result.fields["embedding"].max_value) == (0.1, 0.2)

    def test_geo_points_and_vectors_are_analyzed_through_the_flattener(self):
        mapping = {"properties": {"loc": {"type": "geo_point"}, "emb": {"type": "knn_vector", "dimension": 2}, "sp": {"type": "sparse_vector"}}}
        docs = [
            {"loc": [{"lat": 1, "lon": 2}, "3,4"], "emb": [0.5, 1.5], "sp": {"a": 1.0, "b": 2.0}},
            {"loc": [10.0, 20.0], "emb": [-1.0, 0.0], "sp": {"c": 0.5}},
            {},
        ]

        fields = analyze(mapping, docs).fields

        assert fields["loc"].values_per_doc.max == 2 and fields["loc"].null_ratio == pytest.approx(1 / 3)
        assert (fields["loc"].bounding_box.min_lat, fields["loc"].bounding_box.max_lat) == (1.0, 20.0)
        assert fields["emb"].dimension == 2 and fields["emb"].values_per_doc is None
        assert (fields["emb"].min_value, fields["emb"].max_value) == (-1.0, 1.5)
        assert fields["sp"].non_zero_count.max == 2.0

    def test_real_values_are_only_captured_on_request(self):
        docs = [{"name": "secret"}]

        assert analyze(self.MAPPING, docs).fields["name"].top_values == []
        assert [v.value for v in analyze(self.MAPPING, docs, capture_values=True).fields["name"].top_values] == ["secret"]

    def test_samples_can_be_a_generator(self):
        result = analyze(self.MAPPING, ({"count": i} for i in range(4)))

        assert result.fields["count"].sample_size == 4

    def test_without_samples(self):
        result = analyze(self.MAPPING, [])

        assert all(stats.sample_size == 0 for stats in result.fields.values())

    def test_skipped_fields_are_logged(self, caplog):
        with caplog.at_level("INFO"):
            analyze(self.MAPPING, [{"count": 1, "x": 1, "y": 2}])

        assert "Skipped [2] fields" in caplog.text


class TestIncrementalAnalysis:
    # (field type, mapping definition, one list of values per document)
    CASES = {
        "base": ("binary", {}, [["a"], [], ["b", "c"], [], ["d"]]),
        "long": ("long", {}, [[1], [2, 3], [], [9007199254740993], ["4"], ["x"], [5.5]]),
        "double": ("double", {}, [[1.5], [], [2.5, -3.0], ["NaN"], [10 ** 6]]),
        "keyword": ("keyword", {}, [["a", "b"], ["a"], [], [True], ["true"], ["longer"]]),
        "date": ("date", {}, [["2024-01-01T10:20:30Z"], [], [1700000040000], ["2024-02-01"], ["not a date"], ["2024-03-01T00:00:00.5Z"]]),
        "text": ("text", {}, [["a quick brown fox"], [], ["one", "two words"], [42, True], [{"x": 1}], ["ünïcode wörds"]]),
        "boolean": ("boolean", {}, [[True], ["false"], [], [True, False], ["yes"], [1]]),
        "ip": ("ip", {}, [["10.0.0.1"], ["::1", "10.0.0.1"], [], ["::ffff:10.0.0.1"], ["not an ip"], [7], ["2001:db8::1"]]),
        "geo_point": ("geo_point", {}, [[{"lat": 10, "lon": 20}], [], [[30.5, -40.25], "u4pruydqqvj"], ["POINT (1 2)"], [{"lat": 99, "lon": 0}], ["x"]]),
        "knn_vector": ("knn_vector", {}, [[[0.5, -1.0, 2.0]], [], [[1, 2, 3], [4, 5, 6]], [[1.0]], ["not a vector"], [[float("nan")]]]),
        "sparse_vector": ("sparse_vector", {}, [[{"a": 1.5, "b": 0.0}], [], [{"c": 2.0, "d": 0.25, "e": 4}], [{}], ["no"], [{"f": "x"}]]),
    }

    @staticmethod
    def _analyzer(field_type, definition):
        return create_analyzer(field_type, definition, capture_values=True)

    @pytest.mark.parametrize("case", CASES)
    def test_adding_documents_one_by_one_equals_analyzing_them_at_once(self, case):
        field_type, definition, docs = self.CASES[case]
        analyzer = self._analyzer(field_type, definition)

        for values in docs:
            analyzer.add(values)

        assert analyzer.result() == self._analyzer(field_type, definition).analyze(field_type, definition, docs)

    @pytest.mark.parametrize("case", CASES)
    @pytest.mark.parametrize("split", [0, 1, 3, 100])
    def test_merging_batches_equals_analyzing_all_documents(self, case, split):
        field_type, definition, docs = self.CASES[case]
        first, second = self._analyzer(field_type, definition), self._analyzer(field_type, definition)
        for values in docs[:split]:
            first.add(values)
        for values in docs[split:]:
            second.add(values)

        first.merge(second)

        expected = self._analyzer(field_type, definition).analyze(field_type, definition, docs)
        merged = first.result()
        # the running mean and stddev are combined with a different order of operations
        assert merged.model_dump(exclude={"mean", "stddev"}) == expected.model_dump(exclude={"mean", "stddev"})
        if case in ("long", "double"):
            assert merged.mean == pytest.approx(expected.mean, rel=1e-12)
            assert merged.stddev == pytest.approx(expected.stddev, rel=1e-12)

    def test_result_can_be_read_while_documents_are_still_added(self):
        analyzer = NumericAnalyzer("long", {})
        analyzer.add([1])
        assert analyzer.result().max == 1

        analyzer.add([5])

        assert analyzer.result().max == 5 and analyzer.result().sample_size == 2

    def test_merging_does_not_modify_the_other_analyzer(self):
        first, second = NumericAnalyzer("long", {}), NumericAnalyzer("long", {})
        first.add([1])
        second.add([2, 3])
        before = second.result()

        first.merge(second)

        assert second.result() == before

    @pytest.mark.parametrize("field_type", ["long", "keyword", "date"])
    def test_merging_an_analyzer_without_documents(self, field_type):
        analyzer = create_analyzer(field_type, {})
        analyzer.add(["1"])
        expected = analyzer.result()

        analyzer.merge(create_analyzer(field_type, {}))
        assert analyzer.result() == expected

        empty = create_analyzer(field_type, {})
        empty.merge(analyzer)
        assert empty.result() == expected

    def test_analyzers_of_different_types_cannot_be_merged(self):
        with pytest.raises(TypeError):
            NumericAnalyzer("long", {}).merge(KeywordAnalyzer("keyword", {}))

    def test_analyzers_of_different_field_types_cannot_be_merged(self):
        with pytest.raises(TypeError):
            NumericAnalyzer("long", {}).merge(NumericAnalyzer("double", {}))

    def test_running_statistics_are_precise_for_large_values_with_a_small_spread(self):
        # the sum of squares of these values is far beyond what a float64 can distinguish: the naive formula returns 0 or garbage
        values = [1e9 + offset for offset in (0.0, 1.0, 2.0, 3.0, 4.0)]
        analyzer, other = NumericAnalyzer("double", {}), NumericAnalyzer("double", {})
        for value in values[:2]:
            analyzer.add([value])
        for value in values[2:]:
            other.add([value])

        analyzer.merge(other)

        stats = analyzer.result()
        assert stats.mean == pytest.approx(1e9 + 2.0, rel=1e-15)
        assert stats.stddev == pytest.approx(2 ** 0.5, rel=1e-9)

    def test_integers_above_2_pow_53_stay_exact_when_merged(self):
        first, second = NumericAnalyzer("long", {}), NumericAnalyzer("long", {})
        first.add([9007199254740993])
        second.add([9007199254740995])

        first.merge(second)

        stats = first.result()
        assert (stats.min, stats.max) == (9007199254740993, 9007199254740995)
        assert isinstance(stats.min, int) and isinstance(stats.max, int)

    def test_date_granularity_is_the_finest_of_all_batches(self):
        coarse, fine = DateAnalyzer("date", {}), DateAnalyzer("date", {})
        coarse.add(["2024-01-01"])
        fine.add(["2024-01-01T00:00:01Z"])

        coarse.merge(fine)

        assert coarse.result().granularity == "second"

    def test_date_format_is_not_inferred_if_batches_disagree(self):
        iso, epoch = DateAnalyzer("date", {}), DateAnalyzer("date", {})
        iso.add(["2024-01-01"])
        epoch.add([1700000000000])

        iso.merge(epoch)

        assert iso.result().format is None

    def test_analyze_does_not_hold_the_documents(self):
        consumed = []

        def samples():
            for i in range(3):
                consumed.append(i)
                yield {"count": i}

        result = analyze({"properties": {"count": {"type": "long"}}}, samples())

        assert consumed == [0, 1, 2]
        assert result.fields["count"].sample_size == 3

    def test_create_analyzer_falls_back_to_the_basic_analyzer(self):
        assert type(create_analyzer("binary", {})) is Analyzer  # pylint: disable=unidiomatic-typecheck
        assert isinstance(create_analyzer("long", {}), NumericAnalyzer)

# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.
# Licensed to Elasticsearch B.V. under one or more contributor
# license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright
# ownership. Elasticsearch B.V. licenses this file to you under
# the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#	http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from unittest import TestCase
from unittest.mock import Mock, patch

from osbenchmark import publisher

# pylint: disable=protected-access
class FormatterTests(TestCase):
    def setUp(self):
        self.empty_header = ["Header"]
        self.empty_data = []

        self.metrics_header = ["Metric", "Task", "Baseline", "Contender", "Diff", "Unit"]
        self.metrics_data = [
            ["Min Throughput", "index", "17300", "18000", "700", "ops/s"],
            ["Median Throughput", "index", "17500", "18500", "1000", "ops/s"],
            ["Max Throughput", "index", "17700", "19000", "1300", "ops/s"]
        ]
        self.numbers_align = "right"

    def test_formats_as_markdown(self):
        formatted = publisher.format_as_markdown(self.empty_header, self.empty_data, self.numbers_align)
        # 1 header line, 1 separation line + 0 data lines
        self.assertEqual(1 + 1 + 0, len(formatted.splitlines()))

        formatted = publisher.format_as_markdown(self.metrics_header, self.metrics_data, self.numbers_align)
        # 1 header line, 1 separation line + 3 data lines
        self.assertEqual(1 + 1 + 3, len(formatted.splitlines()))

    def test_formats_as_csv(self):
        formatted = publisher.format_as_csv(self.empty_header, self.empty_data)
        # 1 header line, no separation line + 0 data lines
        self.assertEqual(1 + 0, len(formatted.splitlines()))

        formatted = publisher.format_as_csv(self.metrics_header, self.metrics_data)
        # 1 header line, no separation line + 3 data lines
        self.assertEqual(1 + 3, len(formatted.splitlines()))

    @patch('osbenchmark.publisher.convert.to_bool')
    def test_publish_throughput_handles_different_metrics(self, mock_to_bool):
        config = Mock()

        # Configure mock to return appropriate values for different calls
        def config_opts_side_effect(*args, **kwargs):
            if args[0] == "reporting":
                if args[1] == "output.processingtime":
                    return False
                elif args[1] == "percentiles":
                    return None
            return Mock()

        config.opts.side_effect = config_opts_side_effect

        comparison_publisher = publisher.ComparisonPublisher(config)

        # Mock for regular test run
        regular_stats = Mock()
        regular_stats.metrics.return_value = {
            "throughput": {
                "min": 100,
                "max": 200,
                "mean": 150,
                "median": 160,
                "unit": "ops/s"
            }
        }

        # Mock for aggregated test run
        aggregated_stats = Mock()
        aggregated_stats.metrics.return_value = {
            "throughput": {
                "overall_min": 95,
                "overall_max": 205,
                "min": 100,
                "max": 200,
                "mean": 150,
                "median": 160,
                "unit": "ops/s"
            }
        }

        # Test with regular stats
        result_regular = comparison_publisher._publish_throughput(regular_stats, regular_stats, "test_task")
        self.assertEqual(len(result_regular), 4)
        self.assertEqual(result_regular[0][2], 100)  # baseline min
        self.assertEqual(result_regular[3][3], 200)  # contender max

        # Test with aggregated stats
        result_aggregated = comparison_publisher._publish_throughput(aggregated_stats, aggregated_stats, "test_task")
        self.assertEqual(len(result_aggregated), 4)
        self.assertEqual(result_aggregated[0][2], 95)  # baseline overall_min
        self.assertEqual(result_aggregated[3][3], 205)  # contender overall_max


class SummaryResultsPublisherTotalIndexingTimeTests(TestCase):
    def _publisher(self, values="available"):
        config = Mock()

        def opts(section, key, mandatory=True, default_value=None):
            if (section, key) == ("reporting", "values"):
                return values
            if (section, key) == ("reporting", "output.processingtime"):
                return False
            return default_value

        config.opts.side_effect = opts
        return publisher.SummaryResultsPublisher(Mock(), config)

    def test_bulk_task_publishes_bulk_task_duration_in_minutes(self):
        lines = self._publisher()._publish_bulk_task_duration({"duration": 150000, "operation-type": "bulk"}, "bulk-index")

        self.assertEqual([["Bulk task duration", "bulk-index", 2.5, "min"]], lines)

    def test_all_bulk_operation_types_publish_bulk_task_duration(self):
        for op_type in ["bulk", "bulk-vector-data-set", "proto-bulk", "proto-bulk-vector-data-set"]:
            with self.subTest(operation_type=op_type):
                lines = self._publisher()._publish_bulk_task_duration({"duration": 60000, "operation-type": op_type}, "ingest")

                self.assertEqual([["Bulk task duration", "ingest", 1.0, "min"]], lines)

    def test_non_bulk_task_publishes_nothing(self):
        self.assertEqual([], self._publisher()._publish_bulk_task_duration({"duration": 60000, "operation-type": "search"}, "query"))

    def test_task_without_operation_type_publishes_nothing(self):
        self.assertEqual([], self._publisher()._publish_bulk_task_duration({"duration": 60000}, "query"))

    def test_bulk_task_without_duration_publishes_nothing_even_when_publishing_all_values(self):
        self.assertEqual([], self._publisher(values="all")._publish_bulk_task_duration({"operation-type": "bulk"}, "bulk-index"))


class ComparisonPublisherTests(TestCase):
    def setUp(self):
        self.publisher = publisher.ComparisonPublisher(Mock(opts=lambda *_, default_value=None, **__: default_value))
        self.publisher.plain = True

    def test_percentage_is_not_affected_by_unit_conversion(self):
        line = self.publisher._line("Store size", 1024 ** 3, 2 * 1024 ** 3, "", "GB", treat_increase_as_improvement=False,
                                    formatter=lambda b: b / 1024 ** 3)

        self.assertEqual(["Store size", "", 1.0, 2.0, "+100.00% :red_circle:", "+1.00000", "GB"], line)

    def test_marks_improvements_green_and_regressions_red(self):
        for baseline, contender, treat_increase_as_improvement, circle in [
            (100, 200, True, "green"), (100, 200, False, "red"), (200, 100, True, "red"), (200, 100, False, "green")]:
            with self.subTest(contender=contender, treat_increase_as_improvement=treat_increase_as_improvement):
                percentage_diff, _ = self.publisher._diff(baseline, contender, treat_increase_as_improvement)
                self.assertTrue(percentage_diff.endswith(f":{circle}_circle:"))

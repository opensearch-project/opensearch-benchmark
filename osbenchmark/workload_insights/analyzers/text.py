# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

import re
from typing import Any, Dict, List, Optional

from osbenchmark.workload_insights.analyzers.base import Analyzer, CountAccumulator
from osbenchmark.workload_insights.models import FieldStats, TextStats

# The real tokens depend on the analyzer of the field. A run of word characters is a close approximation of what the standard analyzer
# produces for most text and does not need the cluster.
TOKEN_PATTERN = re.compile(r"\w+")


class TextAnalyzer(Analyzer):
    """
    Analyzes text and match_only_text fields. Counted per value.

    The length is the number of characters of a value and the token count the number of words in it. Only counters are kept, no
    values, so the result never contains real values from the samples.
    """

    def __init__(self, field_type: str = "", definition: Optional[Dict[str, Any]] = None, capture_values: bool = False):
        super().__init__(field_type, definition, capture_values)
        self._length = CountAccumulator()
        self._token_count = CountAccumulator()

    def _add_values(self, values: List[Any]) -> None:
        for value in values:
            text = self._to_text(value)
            if text is None:
                self.logger.debug("Ignoring value of type [%s] in text field.", type(value).__name__)
                continue
            self._length.add(len(text))
            self._token_count.add(len(TOKEN_PATTERN.findall(text)))

    def _merge_values(self, other: "TextAnalyzer") -> None:  # pylint: disable=arguments-renamed
        # pylint: disable=protected-access
        self._length.merge(other._length)
        self._token_count.merge(other._token_count)

    def result(self) -> FieldStats:
        return TextStats(type=self.field_type, **self._common_stats(), length=self._length.stats(), token_count=self._token_count.stats())

    @staticmethod
    def _to_text(value: Any) -> Optional[str]:
        # text fields accept numbers and booleans in _source and index their string form, objects and arrays are invalid
        if isinstance(value, str):
            return value
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, (int, float)):
            return str(value)
        return None

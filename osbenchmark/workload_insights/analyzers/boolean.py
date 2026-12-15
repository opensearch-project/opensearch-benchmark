# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

from typing import Any, Dict, List, Optional

from osbenchmark.workload_insights.analyzers.base import Analyzer
from osbenchmark.workload_insights.models import BooleanStats, FieldStats


class BooleanAnalyzer(Analyzer):
    """Analyzes boolean fields. Counted per value."""

    def __init__(self, field_type: str = "", definition: Optional[Dict[str, Any]] = None, capture_values: bool = False):
        super().__init__(field_type, definition, capture_values)
        self._true = 0
        self._false = 0

    def _add_values(self, values: List[Any]) -> None:
        for value in values:
            boolean = self._to_boolean(value)
            if boolean is None:
                self.logger.debug("Ignoring invalid value of type [%s] in boolean field.", type(value).__name__)
            elif boolean:
                self._true += 1
            else:
                self._false += 1

    def _merge_values(self, other: "BooleanAnalyzer") -> None:  # pylint: disable=arguments-renamed
        # pylint: disable=protected-access
        self._true += other._true
        self._false += other._false

    def result(self) -> FieldStats:
        total = self._true + self._false
        return BooleanStats(type=self.field_type, **self._common_stats(), true_ratio=self._true / total if total else None)

    @staticmethod
    def _to_boolean(value: Any) -> Optional[bool]:
        # OpenSearch accepts JSON booleans and the strings "true" and "false", and indexes an empty string as false
        if isinstance(value, bool):
            return value
        if value == "true":
            return True
        if value in ("false", ""):
            return False
        return None

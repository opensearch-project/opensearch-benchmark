# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

import math
from collections import Counter
from typing import Any, Dict, List, Optional

from osbenchmark.workload_insights.analyzers.base import Analyzer
from osbenchmark.workload_insights.models import CountStats, FieldStats, KnnVectorStats, SparseVectorStats


def _finite_number(value: Any, numeric_strings: bool = False) -> Optional[float]:
    """
    :param numeric_strings: Whether a number as a string is a number (sparse_vector weights are coerced from strings).
    :return: The value as float, or None if it is not a finite number.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float) + ((str,) if numeric_strings else ())):
        return None
    try:
        number = float(value)
    except (ValueError, OverflowError):
        # an integer that is too large for a float
        return None
    return number if math.isfinite(number) else None


class _Range:
    """The smallest and the largest of the numbers added to it."""

    def __init__(self):
        self.min: Optional[float] = None
        self.max: Optional[float] = None

    def add(self, low: float, high: float) -> None:
        self.min = low if self.min is None else min(self.min, low)
        self.max = high if self.max is None else max(self.max, high)

    def merge(self, other: "_Range") -> None:
        if other.min is not None:
            self.add(other.min, other.max)


class KnnVectorAnalyzer(Analyzer):
    """
    Analyzes knn_vector fields. A vector is one value, not one value per component.

    Reports the dimension and the range of the components of all vectors. The dimension is the one of the mapping and, if the mapping
    does not define it, the most frequent length of the vectors. A value that is not a non-empty array of finite numbers is ignored.
    """

    def __init__(self, field_type: str = "", definition: Optional[Dict[str, Any]] = None, capture_values: bool = False):
        super().__init__(field_type, definition, capture_values)
        self._lengths: Counter = Counter()
        self._range = _Range()

    def _add_values(self, values: List[Any]) -> None:
        for value in values:
            components = [_finite_number(component) for component in value] if isinstance(value, list) and value else None
            if not components or any(component is None for component in components):
                self.logger.debug("Ignoring invalid value of type [%s] in knn_vector field.", type(value).__name__)
                continue
            self._lengths[len(components)] += 1
            self._range.add(min(components), max(components))

    def _merge_values(self, other: "KnnVectorAnalyzer") -> None:  # pylint: disable=arguments-renamed
        # pylint: disable=protected-access
        self._lengths.update(other._lengths)
        self._range.merge(other._range)

    def result(self) -> FieldStats:
        dimension = self.definition.get("dimension")
        if not isinstance(dimension, int) or isinstance(dimension, bool):
            dimension = self._lengths.most_common(1)[0][0] if self._lengths else None
        return KnnVectorStats(type=self.field_type, **self._common_stats(), dimension=dimension,
                              min_value=self._range.min, max_value=self._range.max)


class SparseVectorAnalyzer(Analyzer):
    """
    Analyzes sparse_vector fields. A vector is one value, an object of token weights.

    Reports the distribution of the number of non-zero entries of the vectors and the range of the weights. Like OpenSearch, entries with a
    null weight are skipped and a weight can be a number as a string. A value that is not an object of such weights is ignored.
    """

    def __init__(self, field_type: str = "", definition: Optional[Dict[str, Any]] = None, capture_values: bool = False):
        super().__init__(field_type, definition, capture_values)
        self._vectors = 0
        self._non_zero_total = 0
        self._non_zero_min: Optional[int] = None
        self._non_zero_max: Optional[int] = None
        self._range = _Range()

    def _add_values(self, values: List[Any]) -> None:
        for value in values:
            # like OpenSearch, skip null weights and accept numbers as strings
            weights = [_finite_number(weight, numeric_strings=True) for weight in value.values() if weight is not None] \
                if isinstance(value, dict) else None
            if weights is None or any(weight is None for weight in weights):
                self.logger.debug("Ignoring invalid value of type [%s] in sparse_vector field.", type(value).__name__)
                continue
            non_zero = sum(1 for weight in weights if weight != 0)
            self._vectors += 1
            self._non_zero_total += non_zero
            self._non_zero_min = non_zero if self._non_zero_min is None else min(self._non_zero_min, non_zero)
            self._non_zero_max = non_zero if self._non_zero_max is None else max(self._non_zero_max, non_zero)
            if weights:
                self._range.add(min(weights), max(weights))

    def _merge_values(self, other: "SparseVectorAnalyzer") -> None:  # pylint: disable=arguments-renamed
        # pylint: disable=protected-access
        if other._vectors:
            self._non_zero_min = other._non_zero_min if not self._vectors else min(self._non_zero_min, other._non_zero_min)
            self._non_zero_max = other._non_zero_max if not self._vectors else max(self._non_zero_max, other._non_zero_max)
            self._non_zero_total += other._non_zero_total
            self._vectors += other._vectors
        self._range.merge(other._range)

    def result(self) -> FieldStats:
        non_zero = None
        if self._vectors:
            non_zero = CountStats(min=self._non_zero_min, max=self._non_zero_max, mean=self._non_zero_total / self._vectors)
        return SparseVectorStats(type=self.field_type, **self._common_stats(), non_zero_count=non_zero,
                                 min_value=self._range.min, max_value=self._range.max)

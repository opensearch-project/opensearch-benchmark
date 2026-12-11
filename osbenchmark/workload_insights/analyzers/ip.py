# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

import ipaddress
from typing import Any, Dict, List, Optional

from osbenchmark.workload_insights.analyzers.base import Analyzer
from osbenchmark.workload_insights.models import FieldStats, IpStats


class IpAnalyzer(Analyzer):
    """
    Analyzes ip fields. Counted per value.

    An IPv4-mapped IPv6 address (``::ffff:1.2.3.4``) is counted as the IPv4 address, as OpenSearch indexes it. Memory grows with the
    cardinality of the field, as for keyword fields: the distinct addresses are kept as integers, not as strings.
    """

    def __init__(self, field_type: str = "", definition: Optional[Dict[str, Any]] = None, capture_values: bool = False):
        super().__init__(field_type, definition, capture_values)
        self._ipv4_count = 0
        self._ipv6_count = 0
        self._ipv4: set = set()
        self._ipv6: set = set()

    def _add_values(self, values: List[Any]) -> None:
        for value in values:
            address = self._to_address(value)
            if address is None:
                self.logger.debug("Ignoring invalid value of type [%s] in ip field.", type(value).__name__)
            elif address.version == 4:
                self._ipv4_count += 1
                self._ipv4.add(int(address))
            else:
                self._ipv6_count += 1
                self._ipv6.add(int(address))

    def _merge_values(self, other: "IpAnalyzer") -> None:  # pylint: disable=arguments-renamed
        # pylint: disable=protected-access
        self._ipv4_count += other._ipv4_count
        self._ipv6_count += other._ipv6_count
        self._ipv4 |= other._ipv4
        self._ipv6 |= other._ipv6

    def result(self) -> FieldStats:
        total = self._ipv4_count + self._ipv6_count
        return IpStats(
            type=self.field_type,
            **self._common_stats(),
            ipv4_ratio=self._ipv4_count / total if total else None,
            ipv6_ratio=self._ipv6_count / total if total else None,
            cardinality=len(self._ipv4) + len(self._ipv6)
        )

    @staticmethod
    def _to_address(value: Any):
        if not isinstance(value, str):
            return None
        try:
            address = ipaddress.ip_address(value)
        except ValueError:
            return None
        if address.version == 6 and address.ipv4_mapped is not None:
            return address.ipv4_mapped
        return address

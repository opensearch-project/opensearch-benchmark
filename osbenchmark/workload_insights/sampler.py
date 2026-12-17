# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

"""
Samples the documents of an index for the workload insights analyzers.

The sampler delivers what :func:`osbenchmark.workload_insights.analyzers.analyze` needs: the mapping of the index, as returned by
GET /<index>/_mapping, and a bounded sample of the ``_source`` of its documents. It neither analyzes the documents nor builds the profile.
"""

import logging
import random
from typing import Any, Dict, List, Optional

from opensearchpy.exceptions import NotFoundError

DEFAULT_SAMPLE_SIZE = 10000
# The default of the index setting index.max_result_window. A request cannot return more documents than this.
DEFAULT_MAX_RESULT_WINDOW = 10000
MAX_RESULT_WINDOW_SETTING = "index.max_result_window"
SEED_UPPER_BOUND = 2 ** 31 - 1


class SamplerError(Exception):
    """Raised when an index cannot be sampled."""


class Sampler:
    """
    Draws a uniform random sample of documents from an index.

    The sample is taken with a single search request that orders the documents by a random score (``random_score``). The seed and the
    ``_seq_no`` field make the score a function of the document, so the same seed returns the same sample as long as the documents do not
    change, even after segments have been merged.
    """

    def __init__(self, client):
        """
        :param client: A synchronous OpenSearch client, e.g. ``OsClientFactory(hosts, client_options).create()``.
        """
        self._client = client
        self._logger = logging.getLogger(__name__)

    def mapping(self, index: str) -> Dict[str, Any]:
        """
        Returns the mapping of an index or alias in the form ``{"mappings": {...}}``, which the analyzers accept.

        :param index: An index, alias or data stream. If it covers several indices, their mappings have to be identical.
        """
        response = self._request(index, self._client.indices.get_mapping, index=index)
        mappings = {name: (body or {}).get("mappings", {}) for name, body in (response or {}).items()}
        if not mappings:
            raise SamplerError("Index [%s] does not exist or has no mapping." % index)
        names = sorted(mappings)
        first = mappings[names[0]]
        different = [name for name in names[1:] if mappings[name] != first]
        if different:
            raise SamplerError(
                "[%s] covers [%d] indices with different mappings (%s differs from %s). Please sample one index."
                % (index, len(names), ", ".join(different), names[0])
            )
        return {"mappings": first}

    def sample(self, index: str, size: int = DEFAULT_SAMPLE_SIZE, seed: Optional[int] = None,
               query: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """
        Returns the ``_source`` of a random sample of the documents of an index.

        :param index: An index, alias or data stream.
        :param size: The number of documents. It cannot exceed ``index.max_result_window`` of the index (10,000 by default). An index with
                     fewer documents returns all of them.
        :param seed: Makes the sample reproducible. A random seed is used (and logged) if it is not given.
        :param query: An optional query to sample from a subset of the documents. All documents are sampled by default.
        :return: The ``_source`` of the sampled documents.
        """
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise SamplerError("The sample size has to be a positive integer but was [%s]." % (size,))
        window = self._max_result_window(index)
        if size > window:
            raise SamplerError(
                "A sample of [%d] documents is larger than %s [%d] of [%s]. Please request at most [%d] documents."
                % (size, MAX_RESULT_WINDOW_SETTING, window, index, window)
            )
        if seed is None:
            seed = random.SystemRandom().randrange(SEED_UPPER_BOUND)
        body = {
            "size": size,
            "track_total_hits": False,
            "_source": True,
            "query": {
                "function_score": {
                    "query": query if query is not None else {"match_all": {}},
                    "random_score": {"seed": seed, "field": "_seq_no"},
                    "boost_mode": "replace",
                }
            },
        }
        response = self._request(index, self._client.search, index=index, body=body, allow_partial_search_results=False)
        hits = response.get("hits", {}).get("hits", [])
        if any("_source" not in hit for hit in hits):
            raise SamplerError("Index [%s] does not store the _source of its documents (_source is disabled), so it cannot be sampled." % index)
        self._logger.info("Sampled [%d] documents of the requested [%d] from index [%s] with seed [%d].", len(hits), size, index, seed)
        return [hit["_source"] for hit in hits]

    def _max_result_window(self, index: str) -> int:
        response = self._request(index, self._client.indices.get_settings, index=index, name=MAX_RESULT_WINDOW_SETTING,
                                 include_defaults=True, flat_settings=True)
        windows = []
        for body in (response or {}).values():
            value = (body.get("settings") or {}).get(MAX_RESULT_WINDOW_SETTING)
            if value is None:
                value = (body.get("defaults") or {}).get(MAX_RESULT_WINDOW_SETTING)
            windows.append(int(value) if value is not None else DEFAULT_MAX_RESULT_WINDOW)
        return min(windows) if windows else DEFAULT_MAX_RESULT_WINDOW

    @staticmethod
    def _request(target: str, call, **kwargs):
        try:
            return call(**kwargs)
        except NotFoundError as e:
            raise SamplerError("Index [%s] does not exist." % target) from e

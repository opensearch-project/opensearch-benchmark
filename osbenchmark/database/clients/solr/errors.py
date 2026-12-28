# Copyright OpenSearch Contributors
# SPDX-License-Identifier: Apache-2.0

"""The error of a failed Solr request."""

import opensearchpy

from osbenchmark import exceptions


class SolrError(opensearchpy.TransportError, exceptions.BenchmarkError):
    """A request that Solr refused. It is a ``TransportError``, so that the executor records it as a failed request and
    ``--on-error`` decides what happens, as with OpenSearch."""

    def __init__(self, status, message):
        # neither base initializer takes TransportError's (status_code, error, info) arguments
        # pylint: disable=super-init-not-called,non-parent-init-called
        Exception.__init__(self, status, message, None)
        self.message = message
        self.cause = None

    def __str__(self):
        return self.args[1]

# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.

import logging
import os

from osbenchmark import paths
from osbenchmark.utils import console
from osbenchmark.workload import workload as osb_workload
from osbenchmark.database.clients.solr.telemetry import (SolrIndexStats, SolrJvmStatsSummary, SolrNodeStats,
                                                        SolrSegmentStats, SolrShardStats)
from osbenchmark.database.clients.solr.client import SolrClientFactory
from osbenchmark.database.clients.solr.helpers import wait_for_solr
from osbenchmark.database.engine import Engine


def _read_collections_as_indices():
    """
    A Solr workload's Python code reads ``workload.collections``. OSB's workload object calls the same list ``indices``,
    so the Solr engine gives the class a read-only ``collections`` that returns it. This runs when the engine is
    imported, which every process of a run does, so the parameter sources of a workload find it in the workers too.
    """
    if not hasattr(osb_workload.Workload, "collections"):
        osb_workload.Workload.collections = property(lambda self: self.indices)


_read_collections_as_indices()


class SolrEngine(Engine):
    """
    Apache Solr, over its HTTP APIs.

    The client answers the calls OSB's built-in runners make (bulk, search, create and delete index, refresh,
    force-merge, cluster health, index stats), so those runners are used as they are. The engine adds the Solr-native
    operations and turns the operations that only configure OpenSearch into no-ops.
    """

    name = "solr"
    display_name = "Apache Solr"
    default_distribution_version = "10.1.0"

    #: Operation types a Solr workload uses, and the built-in operation type that runs each of them.
    OPERATION_TYPE_ALIASES = {
        "bulk-index": "bulk",
        "commit": "refresh",
        "optimize": "force-merge",
        # same name as an OSB operation, different meaning (cursorMark pages, not a scroll): a name of its own
        # keeps it off the stock search parameter source
        "paginated-search": "solr-paginated-search",
    }

    def normalize_workload_specification(self, specification, workload_dir):
        """
        Reads a Solr workload: ``collections`` are OSB's ``indices``, the Solr operation types are mapped, an operation
        that names its ``collection`` also gets it as ``index`` (the name the built-in runners read), and a
        ``configset-path`` becomes absolute.
        """
        if "collections" in specification and "indices" not in specification:
            specification["indices"] = [{"name": c["name"]} for c in specification.pop("collections")]
        self._normalize_corpora(specification)
        indices = specification.get("indices") or []
        default = indices[0]["name"] if len(indices) == 1 else None
        self._normalize_operations(specification, workload_dir, default)
        return specification

    @staticmethod
    def _normalize_corpora(specification):
        """A corpus names the collection it is loaded into as ``target-collection``: OSB's ``target-index``."""
        for corpus in specification.get("corpora") or []:
            for node in [corpus] + list(corpus.get("documents") or []):
                if "target-collection" in node:
                    node.setdefault("target-index", node.pop("target-collection"))

    #: Operations that act on one collection, and take the workload's only collection when they name none.
    TARGETED = frozenset({"search", "solr-paginated-search", "sampled-search", "refresh", "force-merge",
                          "collection-metrics"})

    def _normalize_operations(self, node, workload_dir, default=None):
        if isinstance(node, dict):
            operation_type = node.get("operation-type")
            if operation_type is not None:
                node["operation-type"] = self.OPERATION_TYPE_ALIASES.get(operation_type, operation_type)
                if "collection" in node and "index" not in node:
                    node["index"] = node["collection"]
                if default and "index" not in node and node["operation-type"] in self.TARGETED:
                    node["index"] = default
                path = node.get("configset-path")
                if path and not os.path.isabs(path):
                    node["configset-path"] = os.path.normpath(os.path.join(workload_dir, path))
            for value in node.values():
                self._normalize_operations(value, workload_dir, default)
        elif isinstance(node, list):
            for value in node:
                self._normalize_operations(value, workload_dir, default)

    def create_client(self, hosts, client_options):
        return SolrClientFactory(hosts, client_options).create()

    def create_async_client(self, hosts, client_options, cfg):
        return SolrClientFactory(hosts, client_options).create_async()

    async def close_async_client(self, client):
        await client.close()

    def telemetry_devices(self, cfg, clients, metrics_store, workload):
        collections = [index.name for index in workload.indices] if workload.indices else None
        params = cfg.opts("telemetry", "params")
        devices = [
            SolrJvmStatsSummary(clients["default"], metrics_store),
            SolrIndexStats(clients["default"], metrics_store, collections=collections),
            SolrNodeStats(params, clients, metrics_store),
            SolrShardStats(params, clients, metrics_store),
            SolrSegmentStats(paths.test_execution_root(cfg), clients["default"]),
        ]
        supported = {device.command for device in devices if not device.internal}
        unsupported = sorted(set(cfg.opts("telemetry", "devices", mandatory=False, default_value=[]) or []) - supported)
        if unsupported:
            console.warn(f"Solr has no telemetry device {', '.join(unsupported)}: nothing is collected for it. "
                         f"The devices for Solr are {', '.join(sorted(supported))}.", logger=logging.getLogger(__name__))
        return devices

    def wait_for_rest_layer(self, client, max_attempts=40):
        # the probe is a node endpoint: no collection exists yet when OSB asks
        return wait_for_solr(client, max_attempts=max_attempts)

    def cluster_info(self, client):
        return client.info()

    def runners(self):
        # imported here because the runners depend on the worker coordinator
        from osbenchmark.worker_coordinator.runners import solr  # pylint: disable=import-outside-toplevel
        return solr.runners()

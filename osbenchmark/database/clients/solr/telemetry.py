# Copyright OpenSearch Contributors
# SPDX-License-Identifier: Apache-2.0
"""Telemetry devices for Solr.

``SolrJvmStatsSummary`` and ``SolrIndexStats`` run with every execution. ``node-stats``, ``shard-stats`` and ``segment-stats``
run when ``--telemetry`` names them. All write the names that OSB's devices of the same purpose write, so the report and the
dashboards built on them read them as they are. A metric is written only where Solr measures the same thing: its update
request times include commits and optimize and are not OpenSearch's indexing time, opening a searcher is not a refresh, and
its thread pools are not OpenSearch's, so none of these are reported.
"""

import logging
import os
import re

from osbenchmark import exceptions, metrics, telemetry
from osbenchmark.utils import console

_SAMPLE = re.compile(r"^([a-zA-Z_:][\w:]*)(?:\{(.*)\})?\s+(\S+)")
_LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')


def parse_samples(text):
    """``(name, labels, value)`` for every sample line of a Prometheus text response."""
    samples = []
    for line in text.splitlines():
        match = None if line.startswith("#") else _SAMPLE.match(line)
        if match:
            samples.append((match[1], dict(_LABEL.findall(match[2] or "")), float(match[3])))
    return samples


_TLOG_SIZE = "solr_core_update_log_size_remaining_bytes"


def _node_name(url):
    return url.split("://", 1)[-1]


def _generation(collector):
    """``young``, ``old`` or None for a collector name such as ``G1 Young Generation`` or ``PS MarkSweep``. Concurrent phases
    (``G1 Concurrent GC``, ``ZGC Major Cycles``) are not pauses and belong to neither generation.
    """
    if _is_concurrent(collector):
        return None
    if re.search("Young|Minor|^PS Scavenge$|^Copy$", collector):
        return "young"
    return "old" if re.search("Old|Major|^PS MarkSweep$|^MarkSweepCompact$|^(ZGC|Shenandoah) Pauses$", collector) else None


def _is_concurrent(collector):
    return re.search("Concurrent|Cycles", collector) is not None


class SolrJvmStatsSummary(telemetry.InternalTelemetryDevice):
    """Young and old generation collections and their time, on every node, over the whole run."""

    def __init__(self, client, metrics_store):
        super().__init__()
        self.client = client
        self.metrics_store = metrics_store
        self.at_start = {}

    def on_benchmark_start(self):
        self.at_start = self._gc_stats()

    def on_benchmark_stop(self):
        at_end = self._gc_stats()
        totals = dict.fromkeys(("young_gen_gc_time", "young_gen_gc_count", "old_gen_gc_time", "old_gen_gc_count"), 0)
        measured = set()
        for node, end in at_end.items():
            if node not in self.at_start:
                self.logger.warning("Cannot determine GC times of [%s]: it was not read at the start of the benchmark.", node)
                continue
            measured.add(node)
            for key in totals:
                value = max(end[key] - self.at_start[node][key], 0)
                totals[key] += value
                self.metrics_store.put_value_node_level(node, f"node_{key}", value, *(["ms"] if key.endswith("time") else []))
        # a total of nothing would read as a run without garbage collection, and a total of some nodes as that of the cluster
        if not measured:
            return
        try:
            expected = {_node_name(url) for url in self.client.node_urls()} | set(self.at_start)
        except Exception:  # pylint: disable=broad-except
            self.logger.exception("Could not retrieve the nodes of the cluster: no cluster totals of GC times.")
            return
        if measured != expected:
            self.logger.warning("No cluster totals of GC times: %s could not be read at both ends of the benchmark.",
                                ", ".join(sorted(expected - measured)))
            return
        for key, value in totals.items():
            self.metrics_store.put_value_cluster_level(f"node_total_{key}", value, *(["ms"] if key.endswith("time") else []))

    def _gc_stats(self):
        stats = {}
        try:
            urls = self.client.node_urls()
        except Exception:  # pylint: disable=broad-except
            self.logger.exception("Could not retrieve GC times.")
            return stats
        for url in urls:
            try:
                node = self._node_gc_stats(url)
            except Exception:  # pylint: disable=broad-except
                self.logger.exception("Could not retrieve GC times of [%s].", _node_name(url))
                continue
            if node is not None:
                stats[_node_name(url)] = node
        return stats

    def _node_gc_stats(self, url):
        node = {"young_gen_gc_time": 0, "young_gen_gc_count": 0, "old_gen_gc_time": 0, "old_gen_gc_count": 0}
        recognised, unknown = False, set()
        for name, labels, value in parse_samples(self.client.admin_get("/solr/admin/metrics", base_url=url).text):
            if name not in ("jvm_gc_duration_seconds_count", "jvm_gc_duration_seconds_sum"):
                continue
            collector = labels.get("jvm_gc_name", "")
            generation = _generation(collector)
            if not generation:
                if not _is_concurrent(collector):
                    unknown.add(collector)
                continue
            recognised = True
            if name.endswith("_count"):
                node[f"{generation}_gen_gc_count"] += int(value)
            else:
                node[f"{generation}_gen_gc_time"] += round(value * 1000)
        if unknown:
            self.logger.warning("[%s] has garbage collectors of no known generation: %s.", _node_name(url), ", ".join(sorted(unknown)))
        return None if unknown and not recognised else node


class SolrIndexStats(telemetry.InternalTelemetryDevice):
    """Merge time and count, flushes, segments, documents and size of the workload's collections at the end of the run.

    As in OSB's ``IndexStats``, times and counts are those of the shard leaders since their cores were opened, and the size
    is that of every replica.
    """

    #: metric -> the Prometheus sample that counts it
    COUNTERS = {
        "merges_total_time": "solr_core_indexwriter_merge_time_milliseconds_sum",
        "merges_total_count": "solr_core_indexwriter_merge_time_milliseconds_count",
        "flush_total_count": "solr_core_indexwriter_flushes_total",
    }

    def __init__(self, client, metrics_store, collections=None):
        super().__init__()
        self.client = client
        self.metrics_store = metrics_store
        self.collections = collections
        self.first_time = True

    def on_benchmark_start(self):
        if not self.first_time:
            return
        self.first_time = False
        try:
            merged = sum(self._per_shard(self._leaders())["merges_total_time"])
        except Exception:  # pylint: disable=broad-except
            self.logger.exception("Could not retrieve index stats.")
            return
        if merged > 0:
            console.warn(f"merges_total_time is {merged} ms indicating that the cluster is not in a defined clean state. Recorded "
                         "index time metrics may be misleading.", logger=self.logger)

    def on_benchmark_stop(self):
        try:
            leaders = self._leaders()
            if not leaders:
                self.logger.warning("No collection of the workload is there at the end of the benchmark: no index stats.")
                return
            per_shard = self._per_shard(leaders)
            for name, values in per_shard.items():
                doc = {"name": name, "value": sum(values)}
                if name.endswith("time"):
                    doc.update({"unit": "ms", "per-shard": values})
                self.metrics_store.put_doc(doc=doc, level=metrics.MetaInfoScope.cluster)
            primaries, total, collections = [0, 0], 0, set(leaders.values())
            statuses = [item for url in self.client.node_urls() for item in _core_statuses(self.client, url).items()]
            for core, status in statuses:
                index = status.get("index") or {}
                if core in leaders:
                    primaries = [primaries[0] + int(index.get("segmentCount") or 0), primaries[1] + int(index.get("numDocs") or 0)]
                if (status.get("cloud") or {}).get("collection") in collections:
                    total += int(index.get("sizeInBytes") or 0)
            self.metrics_store.put_value_cluster_level("segments_count", primaries[0])
            self.metrics_store.put_value_cluster_level("docs_count", primaries[1])
            self.metrics_store.put_value_cluster_level("store_size_in_bytes", total, "byte")
            translog = self._translog_size(collections)
            if translog is not None:
                self.metrics_store.put_value_cluster_level("translog_size_in_bytes", translog, "byte")
        except Exception:  # pylint: disable=broad-except
            self.logger.exception("Could not retrieve index stats.")

    def _translog_size(self, collections):
        """The update logs of every replica. Solr describes the gauge as what remains to be replayed; it records the size of
        all logs the core holds. None when no core reports it.
        """
        sizes = [value for url in self.client.node_urls()
                 for sample, labels, value in parse_samples(self.client.admin_get("/solr/admin/metrics", base_url=url).text)
                 if sample == _TLOG_SIZE and labels.get("collection") in collections]
        return int(sum(sizes)) if sizes else None

    def _leaders(self):
        """``{leader core: collection}`` of the workload's collections."""
        return {replica["core"]: name for name, _, replica in _replicas(self.client)
                if (not self.collections or name in self.collections) and str(replica.get("leader")).lower() == "true"}

    def _per_shard(self, leaders):
        """Each counter's value on every leader core, in the order of the core names."""
        found = {name: dict.fromkeys(leaders, 0) for name in self.COUNTERS}
        for url in self.client.node_urls():
            for sample, labels, value in parse_samples(self.client.admin_get("/solr/admin/metrics", base_url=url).text):
                for name, wanted in self.COUNTERS.items():
                    if sample == wanted and labels.get("core") in leaders:
                        found[name][labels["core"]] += int(value)
        return {name: [values[core] for core in sorted(values)] for name, values in found.items()}


def _solr_url(url):
    return url.rsplit("/solr", 1)[0]


def _replicas(client):
    """``(collection, shard, replica)`` for every replica of the cluster."""
    cluster = client.admin_get("/solr/admin/collections", params={"action": "CLUSTERSTATUS", "wt": "json"}).json()["cluster"]
    for name, collection in (cluster.get("collections") or {}).items():
        for shard_name, shard in collection["shards"].items():
            for replica in shard["replicas"].values():
                yield name, shard_name, replica


def _core_statuses(client, url):
    status = client.admin_get("/solr/admin/cores", params={"action": "STATUS", "wt": "json"}, base_url=url).json()
    return status.get("status") or {}


def _positive_interval(telemetry_params, name, default):
    interval = telemetry_params.get(name, default)
    if interval <= 0:
        raise exceptions.SystemSetupError(f"The telemetry parameter '{name}' must be greater than zero but was {interval}.")
    return interval


class _SampledDevice(telemetry.TelemetryDevice):
    """Samples each cluster from a thread of its own while the benchmark runs."""

    internal = False

    def __init__(self, clients, metrics_store, sample_interval):
        super().__init__()
        self.clients = clients
        self.metrics_store = metrics_store
        self.sample_interval = sample_interval
        self.samplers = []

    def recorder(self, cluster_name, client):
        raise NotImplementedError

    def on_benchmark_start(self):
        for cluster_name, client in self.clients.items():
            sampler = telemetry.SamplerThread(self.recorder(cluster_name, client))
            sampler.daemon = True
            self.samplers.append(sampler)
            sampler.start()

    def on_benchmark_stop(self):
        for sampler in self.samplers:
            sampler.finish()


class SolrNodeStats(_SampledDevice):
    """One ``node-stats`` document per node and sample, with the field names of OSB's device."""

    command = "node-stats"
    human_name = "Node Stats"
    help = "Regularly samples node stats"

    def __init__(self, telemetry_params, clients, metrics_store):
        super().__init__(clients, metrics_store, _positive_interval(telemetry_params, "node-stats-sample-interval", 1))
        self.telemetry_params = telemetry_params

    def recorder(self, cluster_name, client):
        return SolrNodeStatsRecorder(self.telemetry_params, cluster_name, client, self.metrics_store, self.sample_interval)


class SolrNodeStatsRecorder:
    #: the sections of ``node-stats-include-indices-metrics`` that Solr has numbers for
    INDICES = ("docs", "store", "merges", "segments", "flush", "translog")

    def __init__(self, telemetry_params, cluster_name, client, metrics_store, sample_interval):
        self.client = client
        self.cluster_name = cluster_name
        self.metrics_store = metrics_store
        self.sample_interval = sample_interval
        self.include = {name: telemetry_params.get(f"node-stats-include-{name}", True)
                        for name in ("buffer-pools", "mem", "gc", "process")}
        sections = telemetry_params.get("node-stats-include-indices-metrics")
        if sections:
            self.sections = [section.strip() for section in sections.split(",")]
        else:
            self.sections = list(self.INDICES) if telemetry_params.get("node-stats-include-indices", False) else []

    def __str__(self):
        return "node stats"

    def record(self):
        # an exception that leaves this method ends the sampling thread for the rest of the run
        try:
            urls = self.client.node_urls()
        except Exception:  # pylint: disable=broad-except
            logging.getLogger(__name__).exception("Could not retrieve node stats.")
            return
        for url in urls:
            try:
                self._record_node(url)
            except Exception:  # pylint: disable=broad-except
                logging.getLogger(__name__).exception("Could not retrieve node stats of [%s].", _node_name(url))

    def _record_node(self, url):
        node_name = _node_name(url)
        doc = {"name": "node-stats"}
        samples = parse_samples(self.client.admin_get("/solr/admin/metrics", base_url=url).text)
        if self.sections:
            doc.update(self._indices(url, samples))
        if self.include["buffer-pools"]:
            doc.update(self._buffer_pools(samples))
        if self.include["mem"]:
            doc.update(self._jvm_mem(samples))
        if self.include["gc"]:
            doc.update(self._gc(samples))
        if self.include["mem"] or self.include["process"]:
            info = self.client.admin_get("/api/node/system", base_url=url).json()
            system = info.get("system") or {}
            if self.include["mem"]:
                doc.update(self._os_mem(system))
                doc.update(self._heap_max(info, doc))
            if self.include["process"]:
                doc.update(self._process(system))
        meta = {"cluster": self.cluster_name, "node_name": node_name, "roles": []}
        self.metrics_store.put_doc(doc, level=metrics.MetaInfoScope.node, node_name=node_name, meta_data=meta)

    def _indices(self, url, samples):
        statuses = _core_statuses(self.client, url).values()
        indexes = [status.get("index") or {} for status in statuses]

        def total(name):
            return int(sum(value for sample, _, value in samples if sample == name))

        values = {
            "docs": {"indices_docs_count": sum(int(i.get("numDocs") or 0) for i in indexes)},
            "store": {"indices_store_size_in_bytes": sum(int(i.get("sizeInBytes") or 0) for i in indexes)},
            "segments": {"indices_segments_count": sum(int(i.get("segmentCount") or 0) for i in indexes)},
            "merges": {"indices_merges_total": total("solr_core_indexwriter_merge_time_milliseconds_count"),
                       "indices_merges_total_time_in_millis": total("solr_core_indexwriter_merge_time_milliseconds_sum")},
            "flush": {"indices_flush_total": total("solr_core_indexwriter_flushes_total")},
            "translog": {"indices_translog_size_in_bytes": total(_TLOG_SIZE)},
        }
        return {key: value for section in self.sections for key, value in values.get(section, {}).items()}

    @staticmethod
    def _buffer_pools(samples):
        fields = {"jvm_buffer_count": "count", "jvm_buffer_memory_used_bytes": "used_in_bytes",
                  "jvm_buffer_memory_limit_bytes": "total_capacity_in_bytes"}
        # the whole name, as OSB has it: "mapped - 'non-volatile memory'" is a pool of its own, not "mapped"
        return {f"jvm_buffer_pools_{labels['jvm_buffer_pool_name']}_{fields[name]}": int(value)
                for name, labels, value in samples if name in fields}

    @staticmethod
    def _jvm_mem(samples):
        fields = {"jvm_memory_used_bytes": "used", "jvm_memory_committed_bytes": "committed", "jvm_memory_limit_bytes": "max"}
        totals = {}
        for name, labels, value in samples:
            if name in fields:
                key = f"jvm_mem_{labels.get('jvm_memory_type')}_{fields[name]}_in_bytes"
                totals[key] = totals.get(key, 0) + int(value)
        # OSB has the heap maximum only; a pool without a limit would make a non-heap sum meaningless
        totals.pop("jvm_mem_non_heap_max_in_bytes", None)
        if totals.get("jvm_mem_heap_max_in_bytes"):
            totals["jvm_mem_heap_used_percent"] = int(100 * totals["jvm_mem_heap_used_in_bytes"] / totals["jvm_mem_heap_max_in_bytes"])
        return totals

    @staticmethod
    def _heap_max(info, mem):
        """The heap maximum of the JVM. The limits of the pools do not add up to it: with ZGC each generation has the whole
        heap as its limit, and with G1 two pools have none.
        """
        maximum = (((info.get("jvm") or {}).get("memory") or {}).get("raw") or {}).get("max")
        used = mem.get("jvm_mem_heap_used_in_bytes")
        if not maximum or used is None:
            return {}
        return {"jvm_mem_heap_max_in_bytes": maximum, "jvm_mem_heap_used_percent": int(100 * used / maximum)}

    @staticmethod
    def _gc(samples):
        result = {}
        for name, labels, value in samples:
            if name not in ("jvm_gc_duration_seconds_count", "jvm_gc_duration_seconds_sum"):
                continue
            generation = _generation(labels.get("jvm_gc_name", ""))
            if generation:
                prefix = f"jvm_gc_collectors_{generation}_collection_"
                key, number = (("count", int(value)) if name.endswith("_count") else ("time_in_millis", round(value * 1000)))
                result[prefix + key] = result.get(prefix + key, 0) + number
        return result

    @staticmethod
    def _os_mem(system):
        total, free = system.get("totalPhysicalMemorySize"), system.get("freePhysicalMemorySize")
        if total is None or free is None:
            return {}
        return {"os_mem_total_in_bytes": total, "os_mem_free_in_bytes": free, "os_mem_used_in_bytes": total - free}

    @staticmethod
    def _process(system):
        result = {}
        if system.get("processCpuLoad") is not None:
            result["process_cpu_percent"] = int(system["processCpuLoad"] * 100)
        if system.get("processCpuTime") is not None:
            result["process_cpu_total_in_millis"] = system["processCpuTime"] // 1000000
        return result


class SolrShardStats(_SampledDevice):
    """One ``shard-stats`` document per replica and sample."""

    command = "shard-stats"
    human_name = "Shard Stats"
    help = "Regularly samples nodes stats at shard level"

    def __init__(self, telemetry_params, clients, metrics_store):
        super().__init__(clients, metrics_store, _positive_interval(telemetry_params, "shard-stats-sample-interval", 60))

    def recorder(self, cluster_name, client):
        return SolrShardStatsRecorder(cluster_name, client, self.metrics_store, self.sample_interval)


class SolrShardStatsRecorder:

    def __init__(self, cluster_name, client, metrics_store, sample_interval):
        self.cluster_name = cluster_name
        self.client = client
        self.metrics_store = metrics_store
        self.sample_interval = sample_interval

    def __str__(self):
        return "shard stats"

    def record(self):
        # an exception that leaves this method ends the sampling thread for the rest of the run
        try:
            self._record()
        except Exception:  # pylint: disable=broad-except
            logging.getLogger(__name__).exception("Could not retrieve shard stats.")

    def _record(self):
        statuses, added, failed = {}, {}, set()
        urls = self.client.node_urls()
        for url in urls:
            try:
                statuses.update(_core_statuses(self.client, url))
                for sample, labels, value in parse_samples(self.client.admin_get("/solr/admin/metrics", base_url=url).text):
                    if sample == "solr_core_update_cumulative_ops" and labels.get("ops") == "adds":
                        added[labels.get("core")] = int(value)
            except Exception:  # pylint: disable=broad-except
                failed.add(_node_name(url))
                logging.getLogger(__name__).exception("Could not retrieve shard stats of [%s].", _node_name(url))
        for collection, shard, replica in _replicas(self.client):
            # no document rather than one that says nothing about a replica whose node did not answer
            if len(failed) == len(urls) or _node_name(_solr_url(replica.get("base_url", ""))) in failed:
                continue
            index = (statuses.get(replica["core"]) or {}).get("index") or {}
            doc = {
                "name": "shard-stats",
                "shard-id": shard,
                "index": collection,
                "primary": str(replica.get("leader")).lower() == "true",
                "docs": index.get("numDocs", -1),
                "store": index.get("sizeInBytes", -1),
                "segments-count": index.get("segmentCount", -1),
                "node": _node_name(_solr_url(replica.get("base_url", ""))),
                "index-total-size": added.get(replica["core"], -1),
            }
            self.metrics_store.put_doc(doc, level=metrics.MetaInfoScope.cluster, meta_data={"cluster": self.cluster_name})


class SolrSegmentStats(telemetry.TelemetryDevice):
    """Writes every segment of every replica to ``segment_stats.log`` at the end of the run."""

    internal = False
    command = "segment-stats"
    human_name = "Segment Stats"
    help = "Determines segment stats at the end of the benchmark."

    def __init__(self, log_root, client):
        super().__init__()
        self.log_root = log_root
        self.client = client

    def on_benchmark_stop(self):
        try:
            rows = [("index", "shard", "prirep", "segment", "docs.count", "docs.deleted", "size", "version", "node")]
            for collection, shard, replica in sorted(_replicas(self.client), key=lambda r: (r[0], r[1], r[2]["core"])):
                url = _solr_url(replica["base_url"])
                # one node: the address the run uses, the one the node reports may not be reachable from here
                if len(self.client.node_urls()) == 1:
                    url = None
                try:
                    answer = self.client.admin_get(f"/solr/{replica['core']}/admin/segments", params={"wt": "json"},
                                                   base_url=url).json()
                except Exception:  # pylint: disable=broad-except
                    self.logger.exception("Could not retrieve segment stats of [%s].", replica["core"])
                    continue
                for name, segment in sorted(answer.get("segments", {}).items()):
                    rows.append((collection, shard, "p" if str(replica.get("leader")).lower() == "true" else "r", name,
                                 segment["size"] - segment["delCount"], segment["delCount"], segment["sizeInBytes"],
                                 segment["version"], _node_name(_solr_url(replica["base_url"]))))
            widths = [max(len(str(row[i])) for row in rows) for i in range(len(rows[0]))]
            os.makedirs(self.log_root, exist_ok=True)
            stats_file = os.path.join(self.log_root, "segment_stats.log")
            console.info(f"{self.human_name}: Writing segment stats to [{stats_file}]", logger=self.logger)
            with open(stats_file, "wt", encoding="utf-8") as f:
                for row in rows:
                    f.write(" ".join(str(value).ljust(width) for value, width in zip(row, widths)).rstrip() + "\n")
        except Exception:  # pylint: disable=broad-except
            self.logger.exception("Could not retrieve segment stats.")

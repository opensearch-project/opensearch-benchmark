# Copyright OpenSearch Contributors
# SPDX-License-Identifier: Apache-2.0
"""Tests for the Solr telemetry devices."""

import os
import tempfile
from unittest import TestCase, mock

from osbenchmark import exceptions
from osbenchmark.database.clients.solr.client import SolrClient
from osbenchmark.database.clients.solr.engine import SolrEngine
from osbenchmark.database.clients.solr.telemetry import (SolrIndexStats, SolrJvmStatsSummary, SolrNodeStats, SolrSegmentStats,
                                                        SolrShardStats, parse_samples)

NODES = ["http://a:8983", "http://b:8983"]


def _gc(young_count, young_seconds, old_count=0, old_seconds=0.0):
    lines = ["# TYPE jvm_gc_duration_seconds histogram"]
    for name, count, seconds in (("G1 Young Generation", young_count, young_seconds), ("G1 Old Generation", old_count, old_seconds),
                                 ("G1 Concurrent GC", 99, 9.0)):
        lines.append('jvm_gc_duration_seconds_count{jvm_gc_action="x, y",jvm_gc_name="%s"} %s' % (name, count))
        lines.append('jvm_gc_duration_seconds_sum{jvm_gc_action="x, y",jvm_gc_name="%s"} %s' % (name, seconds))
    return "\n".join(lines)


def _core_metrics(core, merge_ms, merges, flushes):
    label = '{category="INDEX",core="%s"}' % core
    return "\n".join([f"solr_core_indexwriter_merge_time_milliseconds_sum{label} {merge_ms}",
                      f"solr_core_indexwriter_merge_time_milliseconds_count{label} {merges}",
                      f"solr_core_indexwriter_flushes_total{label} {flushes}"])


def _replica(core, leader):
    return {"core": core, "leader": "true" if leader else "false"}


CLUSTER = {"cluster": {"collections": {
    "c": {"shards": {"shard1": {"replicas": {"r1": _replica("c_1_leader", True), "r2": _replica("c_1_copy", False)}},
                     "shard2": {"replicas": {"r3": _replica("c_2_leader", True)}}}},
    "other": {"shards": {"shard1": {"replicas": {"r4": _replica("other_leader", True)}}}}}}}

CORES = {
    NODES[0]: {"c_1_leader": ("c", 10, 2, 1000), "other_leader": ("other", 7, 1, 500)},
    NODES[1]: {"c_1_copy": ("c", 10, 3, 1100), "c_2_leader": ("c", 20, 4, 2000)},
}


def _client(metrics_by_node, cores=None):
    """A client whose two nodes answer with ``metrics_by_node``: a text per node, or a list of texts read in turn."""
    client = mock.Mock()
    client.node_urls.return_value = NODES

    def admin_get(path, params=None, base_url=None):
        response = mock.Mock()
        if path == "/solr/admin/metrics":
            answer = metrics_by_node[base_url]
            response.text = answer.pop(0) if isinstance(answer, list) else answer
        elif path == "/solr/admin/collections":
            response.json.return_value = CLUSTER
        else:
            response.json.return_value = {"status": {
                core: {"cloud": {"collection": name}, "index": {"numDocs": docs, "segmentCount": segments, "sizeInBytes": size}}
                for core, (name, docs, segments, size) in (cores or CORES)[base_url].items()}}
        return response

    client.admin_get.side_effect = admin_get
    return client


class ParseSamplesTests(TestCase):

    def test_reads_labels_with_commas_and_skips_comments(self):
        samples = parse_samples('# HELP x y\nx_total{a="1, 2",b="c"} 3.0\nplain 4')
        self.assertEqual(samples, [("x_total", {"a": "1, 2", "b": "c"}, 3.0), ("plain", {}, 4.0)])


class SolrJvmStatsSummaryTests(TestCase):

    def test_reports_the_difference_over_the_run_summed_over_nodes(self):
        client = _client({NODES[0]: [_gc(2, 0.010), _gc(5, 0.070, 1, 0.200)], NODES[1]: [_gc(1, 0.005), _gc(2, 0.015)]})
        store = mock.Mock()
        device = SolrJvmStatsSummary(client, store)
        device.on_benchmark_start()
        device.on_benchmark_stop()
        totals = {c.args[0]: c.args[1] for c in store.put_value_cluster_level.call_args_list}
        self.assertEqual(totals, {"node_total_young_gen_gc_count": 4, "node_total_young_gen_gc_time": 70,
                                  "node_total_old_gen_gc_count": 1, "node_total_old_gen_gc_time": 200})
        store.put_value_node_level.assert_any_call("a:8983", "node_young_gen_gc_time", 60, "ms")

    def test_writes_no_totals_when_nothing_could_be_read(self):
        client = mock.Mock()
        client.node_urls.side_effect = OSError("refused")
        store = mock.Mock()
        device = SolrJvmStatsSummary(client, store)
        with self.assertLogs(level="ERROR"):
            device.on_benchmark_start()
            device.on_benchmark_stop()
        store.put_value_cluster_level.assert_not_called()


class SolrIndexStatsTests(TestCase):

    def _metrics(self):
        return {NODES[0]: "\n".join([_core_metrics("c_1_leader", 30, 2, 5), _core_metrics("other_leader", 999, 9, 9)]),
                NODES[1]: "\n".join([_core_metrics("c_1_copy", 888, 8, 8), _core_metrics("c_2_leader", 12, 1, 4)])}

    def test_times_and_counts_are_those_of_the_leaders_and_size_that_of_every_replica(self):
        store = mock.Mock()
        SolrIndexStats(_client(self._metrics()), store, collections=["c"]).on_benchmark_stop()
        docs = {c.kwargs["doc"]["name"]: c.kwargs["doc"] for c in store.put_doc.call_args_list}
        self.assertEqual(docs["merges_total_time"], {"name": "merges_total_time", "value": 42, "unit": "ms", "per-shard": [30, 12]})
        self.assertEqual(docs["merges_total_count"]["value"], 3)
        self.assertEqual(docs["flush_total_count"]["value"], 9)
        values = {c.args[0]: c.args[1] for c in store.put_value_cluster_level.call_args_list}
        self.assertEqual(values, {"segments_count": 6, "docs_count": 30, "store_size_in_bytes": 4100})

    def test_writes_nothing_without_a_collection_of_the_workload(self):
        store = mock.Mock()
        with self.assertLogs(level="WARNING"):
            SolrIndexStats(_client({}), store, collections=["gone"]).on_benchmark_stop()
        store.put_doc.assert_not_called()
        store.put_value_cluster_level.assert_not_called()

    def test_warns_once_about_merges_made_before_the_run(self):
        device = SolrIndexStats(_client(self._metrics()), mock.Mock(), collections=["c"])
        with mock.patch("osbenchmark.database.clients.solr.telemetry.console.warn") as warn:
            device.on_benchmark_start()
            device.on_benchmark_start()
        self.assertEqual(warn.call_count, 1)
        self.assertIn("42 ms", warn.call_args.args[0])


class NodeUrlsTests(TestCase):

    def _urls(self, live_nodes):
        client = SolrClient([{"host": "proxy", "port": 9000}], {})
        with mock.patch.object(client, "admin_get") as admin_get:
            admin_get.return_value.json.return_value = {"cluster": {"live_nodes": live_nodes}}
            return client.node_urls()

    def test_one_node_is_asked_at_the_address_the_run_uses(self):
        self.assertEqual(self._urls(["internal:8983_solr"]), ["http://proxy:9000"])

    def test_several_nodes_are_asked_at_their_own_addresses(self):
        self.assertEqual(self._urls(["b:8983_solr", "a:8983_solr"]), NODES)


class SolrNodeStatsTests(TestCase):

    TEXT = "\n".join([
        _gc(3, 0.030),
        'jvm_memory_used_bytes{jvm_memory_type="heap",jvm_memory_pool_name="a"} 100',
        'jvm_memory_used_bytes{jvm_memory_type="heap",jvm_memory_pool_name="b"} 50',
        'jvm_memory_limit_bytes{jvm_memory_type="heap",jvm_memory_pool_name="b"} 600',
        'jvm_memory_limit_bytes{jvm_memory_type="non_heap",jvm_memory_pool_name="c"} 10',
        'jvm_buffer_count{jvm_buffer_pool_name="direct"} 7',
        'solr_core_indexwriter_flushes_total{core="x"} 4',
        'solr_core_update_log_size_remaining_bytes{core="x",collection="c"} 321',
    ])
    SYSTEM = {"system": {"totalPhysicalMemorySize": 100, "freePhysicalMemorySize": 40, "processCpuLoad": 0.25,
                         "processCpuTime": 5_000_000}}

    def _record(self, params):
        client = mock.Mock()
        client.node_urls.return_value = NODES[:1]

        def admin_get(path, params=None, base_url=None):
            response = mock.Mock()
            response.text = self.TEXT
            response.json.return_value = self.SYSTEM if path == "/api/node/system" else {"status": {
                "x": {"index": {"numDocs": 5, "sizeInBytes": 900, "segmentCount": 2}}}}
            return response

        client.admin_get.side_effect = admin_get
        store = mock.Mock()
        SolrNodeStats(params, {"default": client}, store).recorder("default", client).record()
        return store.put_doc.call_args

    def test_writes_the_field_names_of_osb(self):
        call = self._record({})
        doc = call.args[0]
        expected = {"name": "node-stats", "jvm_mem_heap_used_in_bytes": 150, "jvm_mem_heap_max_in_bytes": 600,
                    "jvm_mem_heap_used_percent": 25, "jvm_buffer_pools_direct_count": 7,
                    "jvm_gc_collectors_young_collection_count": 3, "jvm_gc_collectors_young_collection_time_in_millis": 30,
                    "os_mem_total_in_bytes": 100, "os_mem_free_in_bytes": 40, "os_mem_used_in_bytes": 60,
                    "process_cpu_percent": 25, "process_cpu_total_in_millis": 5}
        self.assertEqual({key: doc.get(key) for key in expected}, expected)
        self.assertNotIn("jvm_mem_non_heap_max_in_bytes", doc)
        self.assertFalse([key for key in doc if key.startswith("indices_")])
        self.assertEqual(call.kwargs["node_name"], "a:8983")

    def test_index_sections_are_off_until_asked_for(self):
        doc = self._record({"node-stats-include-indices": True}).args[0]
        self.assertEqual((doc["indices_docs_count"], doc["indices_flush_total"], doc["indices_translog_size_in_bytes"]), (5, 4, 321))
        doc = self._record({"node-stats-include-indices-metrics": "docs"}).args[0]
        self.assertEqual([key for key in doc if key.startswith("indices_")], ["indices_docs_count"])

    def test_interval_must_be_positive(self):
        with self.assertRaises(exceptions.SystemSetupError):
            SolrNodeStats({"node-stats-sample-interval": 0}, {}, mock.Mock())


class SolrShardAndSegmentStatsTests(TestCase):

    def _client(self):
        client = mock.Mock()
        client.node_urls.return_value = NODES[:1]
        cluster = {"cluster": {"collections": {"c": {"shards": {"shard1": {"replicas": {
            "r1": {"core": "c_1", "leader": "true", "base_url": "http://a:8983/solr"}}}}}}}}

        def admin_get(path, params=None, base_url=None):
            response = mock.Mock()
            response.text = 'solr_core_update_cumulative_ops{core="c_1",ops="adds"} 12'
            if path == "/solr/admin/collections":
                response.json.return_value = cluster
            elif path == "/solr/admin/cores":
                response.json.return_value = {"status": {"c_1": {"index": {"numDocs": 9, "sizeInBytes": 700, "segmentCount": 1}}}}
            else:
                response.json.return_value = {"segments": {"_0": {"size": 10, "delCount": 1, "sizeInBytes": 700, "version": "10.4.0"}}}
            return response

        client.admin_get.side_effect = admin_get
        return client

    def test_shard_stats_document_per_replica(self):
        client, store = self._client(), mock.Mock()
        SolrShardStats({}, {"default": client}, store).recorder("default", client).record()
        self.assertEqual(store.put_doc.call_args.args[0], {
            "name": "shard-stats", "shard-id": "shard1", "index": "c", "primary": True, "docs": 9, "store": 700,
            "segments-count": 1, "node": "a:8983", "index-total-size": 12})

    def test_segment_stats_file(self):
        with tempfile.TemporaryDirectory() as directory:
            SolrSegmentStats(directory, self._client()).on_benchmark_stop()
            with open(os.path.join(directory, "segment_stats.log"), encoding="utf-8") as f:
                rows = [line.split() for line in f]
        self.assertEqual(rows[1], ["c", "shard1", "p", "_0", "9", "1", "700", "10.4.0", "a:8983"])


class EngineDevicesTests(TestCase):

    def test_names_a_device_solr_does_not_have(self):
        cfg = mock.Mock()
        cfg.opts.side_effect = lambda section, key, **kwargs: {"params": {}, "devices": ["node-stats", "ccr-stats"]}.get(key)
        with mock.patch("osbenchmark.database.clients.solr.engine.console.warn") as warn, \
                mock.patch("osbenchmark.database.clients.solr.engine.paths.test_execution_root", return_value="/tmp/x"):
            devices = SolrEngine().telemetry_devices(cfg, {"default": mock.Mock()}, mock.Mock(),
                                                             mock.Mock(indices=[]))
        self.assertIn("ccr-stats", warn.call_args.args[0])
        self.assertEqual({d.command for d in devices if not d.internal}, {"node-stats", "shard-stats", "segment-stats"})


def _named_gc(*collectors, count=2):
    lines = []
    for name in collectors:
        lines.append('jvm_gc_duration_seconds_count{jvm_gc_name="%s"} %s' % (name, count))
        lines.append('jvm_gc_duration_seconds_sum{jvm_gc_name="%s"} 0.5' % name)
    return "\n".join(lines)


class CollectorNameTests(TestCase):

    def _totals(self, *collectors):
        client = _client({NODES[0]: ["", _named_gc(*collectors)], NODES[1]: ["", ""]})
        store = mock.Mock()
        device = SolrJvmStatsSummary(client, store)
        device.on_benchmark_start()
        device.on_benchmark_stop()
        return {c.args[0]: c.args[1] for c in store.put_value_cluster_level.call_args_list}

    def test_every_hotspot_collector_has_a_generation(self):
        for young, old in (("PS Scavenge", "PS MarkSweep"), ("Copy", "MarkSweepCompact"), ("ZGC Minor Pauses", "ZGC Major Pauses")):
            totals = self._totals(young, old)
            self.assertEqual((totals["node_total_young_gen_gc_count"], totals["node_total_old_gen_gc_count"]), (2, 2), young)
        for only_old in ("ZGC Pauses", "Shenandoah Pauses"):
            self.assertEqual(self._totals(only_old)["node_total_old_gen_gc_count"], 2, only_old)

    def test_concurrent_cycles_are_not_pauses(self):
        totals = self._totals("ZGC Minor Cycles", "ZGC Major Cycles", "Shenandoah Cycles", "ZGC Cycles", "G1 Concurrent GC")
        self.assertEqual(set(totals.values()), {0})

    def test_an_unknown_collector_is_not_a_run_without_collections(self):
        with self.assertLogs(level="WARNING"):
            self.assertEqual(self._totals("Epsilon Heap"), {})


class PartialClusterTests(TestCase):

    def test_no_cluster_total_when_a_node_cannot_be_read_at_the_end(self):
        client = _client({NODES[0]: [_gc(1, 0.1), _gc(2, 0.2)], NODES[1]: [_gc(1, 0.1)]})
        store = mock.Mock()
        device = SolrJvmStatsSummary(client, store)
        device.on_benchmark_start()
        with self.assertLogs(level="WARNING"):
            device.on_benchmark_stop()
        store.put_value_cluster_level.assert_not_called()
        store.put_value_node_level.assert_any_call("a:8983", "node_young_gen_gc_time", 100, "ms")

    def _failing(self, client, fails):
        answer = client.admin_get.side_effect

        def admin_get(path, params=None, base_url=None):
            if fails(path, base_url):
                raise OSError("timed out")
            return answer(path, params=params, base_url=base_url)

        client.admin_get.side_effect = admin_get
        return client

    def test_node_stats_goes_on_after_a_node_that_fails(self):
        client = _client({NODES[1]: _gc(1, 0.1)})
        self._failing(client, lambda path, url: url == NODES[0])
        store = mock.Mock()
        params = {"node-stats-include-mem": False, "node-stats-include-process": False}
        with self.assertLogs(level="ERROR"):
            SolrNodeStats(params, {"default": client}, store).recorder("default", client).record()
        self.assertEqual([c.kwargs["node_name"] for c in store.put_doc.call_args_list], ["b:8983"])

    def test_sampling_outlives_a_cluster_that_does_not_answer(self):
        client = mock.Mock()
        client.node_urls.side_effect = OSError("refused")
        for device in (SolrNodeStats, SolrShardStats):
            with self.assertLogs(level="ERROR"):
                device({}, {"default": client}, mock.Mock()).recorder("default", client).record()

    def test_segment_stats_keeps_the_replicas_that_answer(self):
        client = _client({})
        answer = client.admin_get.side_effect

        def admin_get(path, params=None, base_url=None):
            if path.endswith("/admin/segments"):
                if "copy" in path:
                    raise OSError("down")
                response = mock.Mock()
                response.json.return_value = {"segments": {"_0": {"size": 3, "delCount": 0, "sizeInBytes": 5, "version": "10"}}}
                return response
            return answer(path, params=params, base_url=base_url)

        client.admin_get.side_effect = admin_get
        cluster = {"cluster": {"collections": {"c": {"shards": {"shard1": {"replicas": {
            "r1": {"core": "c_leader", "leader": "true", "base_url": "http://a:8983/solr"},
            "r2": {"core": "c_copy", "base_url": "http://b:8983/solr"}}}}}}}}
        with tempfile.TemporaryDirectory() as directory, mock.patch.dict(CLUSTER, cluster), self.assertLogs(level="ERROR"):
            SolrSegmentStats(directory, client).on_benchmark_stop()
            with open(os.path.join(directory, "segment_stats.log"), encoding="utf-8") as f:
                rows = f.read().splitlines()
        self.assertEqual(len(rows), 2)


class NodeStatsJvmTests(SolrNodeStatsTests):

    TEXT = "\n".join([
        'jvm_memory_used_bytes{jvm_memory_type="heap",jvm_memory_pool_name="ZGC Young Generation"} 100',
        'jvm_memory_limit_bytes{jvm_memory_type="heap",jvm_memory_pool_name="ZGC Young Generation"} 400',
        'jvm_memory_used_bytes{jvm_memory_type="heap",jvm_memory_pool_name="ZGC Old Generation"} 100',
        'jvm_memory_limit_bytes{jvm_memory_type="heap",jvm_memory_pool_name="ZGC Old Generation"} 400',
        'jvm_buffer_count{jvm_buffer_pool_name="mapped"} 16',
        "jvm_buffer_count{jvm_buffer_pool_name=\"mapped - 'non-volatile memory'\"} 0",
    ])
    # the shape of /api/node/system: "jvm" stands beside "system", not inside it
    SYSTEM = {"jvm": {"memory": {"raw": {"max": 400}}}, "system": {}}

    def test_heap_maximum_is_that_of_the_jvm(self):
        doc = self._record({}).args[0]
        self.assertEqual((doc["jvm_mem_heap_max_in_bytes"], doc["jvm_mem_heap_used_percent"]), (400, 50))

    def test_pools_with_the_same_first_word_stay_apart(self):
        doc = self._record({}).args[0]
        self.assertEqual(doc["jvm_buffer_pools_mapped_count"], 16)
        self.assertEqual(doc["jvm_buffer_pools_mapped - 'non-volatile memory'_count"], 0)

    test_writes_the_field_names_of_osb = test_index_sections_are_off_until_asked_for = test_interval_must_be_positive = None

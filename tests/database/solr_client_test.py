# Copyright OpenSearch Contributors
# SPDX-License-Identifier: Apache-2.0
"""Tests for the Apache Solr client."""
# pylint: disable=protected-access,import-outside-toplevel,redefined-builtin

import json
import types
import uuid
from unittest import TestCase, mock
from unittest.async_case import IsolatedAsyncioTestCase

import opensearchpy

from osbenchmark import exceptions
from osbenchmark.database.clients.solr import documents
from osbenchmark.database.clients.solr.errors import SolrError
from osbenchmark.database.clients.solr.client import (
    SolrClient,
    SolrClientFactory,
    _NodesProxy,
    _error_reason,
    _flatten_params,
)

HOSTS = [{"host": "localhost", "port": 8995}]

CORE_STATUS_TWO_COLLECTIONS = {
    "responseHeader": {"status": 0, "QTime": 0},
    "initFailures": {},
    "status": {
        "osbsolr_shard1_replica_n1": {
            "name": "osbsolr_shard1_replica_n1",
            "cloud": {"collection": "osbsolr", "shard": "shard1", "replica": "core_node2",
                      "replicaType": "NRT"},
            "index": {"numDocs": 12055, "maxDoc": 12055, "deletedDocs": 0, "segmentCount": 1,
                      "current": True, "sizeInBytes": 524141, "size": "511.86 KB"},
        },
        "osbsolr2_shard1_replica_n1": {
            "name": "osbsolr2_shard1_replica_n1",
            "cloud": {"collection": "osbsolr2", "shard": "shard1", "replica": "core_node2",
                      "replicaType": "NRT"},
            "index": {"numDocs": 3, "maxDoc": 3, "deletedDocs": 0, "segmentCount": 1,
                      "current": True, "sizeInBytes": 4096, "size": "4 KB"},
        },
    },
}

SELECT_RESPONSE = {
    "responseHeader": {"zkConnected": True, "status": 0, "QTime": 4},
    "response": {"numFound": 55, "start": 0, "numFoundExact": True,
                 "docs": [{"title": ["doc 0"], "id": "d0", "score": 1.74}]},
}

CLUSTER_STATUS = {
    "responseHeader": {"status": 0, "QTime": 1},
    "cluster": {"live_nodes": ["172.17.0.2:8983_solr"],
                "collections": {"osbsolr": {"shards": {"shard1": {"replicas": {
                    "core_node2": {"state": "active", "leader": "true"}}, "state": "active"}}}}},
}

NODE_SYSTEM = {"lucene": {"solr-spec-version": "11.0.0", "lucene-spec-version": "11.0.0"}}


def _client(**options):
    return SolrClient(HOSTS, options)


class _RequestRecorder:
    def __init__(self, response=None, responses=None, error=None):
        self.calls = []
        self._response = response if response is not None else {}
        self._responses = list(responses) if responses else None
        self._error = error

    async def __call__(self, method, path, *, params=None, json_body=None, data=None,
                       headers=None, timeout=None, base_url=None):
        self.calls.append({"method": method, "path": path, "params": params,
                           "json_body": json_body, "data": data, "headers": headers})
        if self._error:
            raise self._error
        if self._responses:
            return self._responses.pop(0)
        return self._response

    @property
    def last(self):
        return self.calls[-1]


class SolrClientConstructionTests(TestCase):

    def test_default_host_and_port(self):
        c = SolrClient([], {})
        self.assertEqual(c.base_url, "http://localhost:8983")

    def test_dict_host(self):
        self.assertEqual(_client().base_url, "http://localhost:8995")

    def test_string_host_with_port(self):
        c = SolrClient(["solr.example:9000"], {})
        self.assertEqual(c.base_url, "http://solr.example:9000")

    def test_string_host_without_port_falls_back_to_8983(self):
        c = SolrClient(["solr.example"], {})
        self.assertEqual(c.base_url, "http://solr.example:8983")

    def test_use_ssl_switches_scheme(self):
        self.assertTrue(_client(use_ssl=True).base_url.startswith("https://"))

    def test_none_client_options_is_a_dict(self):
        self.assertEqual(SolrClient(HOSTS, None).client_options, {})

    def test_basic_auth_from_client_options(self):
        c = _client(basic_auth_user="u", basic_auth_password="p")
        self.assertEqual(c._basic_auth, ("u", "p"))

    def test_no_basic_auth_by_default(self):
        self.assertIsNone(_client()._basic_auth)


class TimeoutCoercionTests(TestCase):
    def test_string_timeout_becomes_int(self):
        self.assertEqual(_client(timeout="1800").request_timeout, 1800)

    def test_float_string_is_truncated(self):
        self.assertEqual(_client(timeout="1.9").request_timeout, 1)

    def test_missing_timeout_uses_default(self):
        self.assertEqual(_client().request_timeout, 60)

    def test_non_numeric_timeout_warns_and_falls_back(self):
        with self.assertLogs("osbenchmark.database.clients.solr.client", level="WARNING") as logs:
            c = _client(timeout="soon")
        self.assertEqual(c.request_timeout, 60)
        self.assertIn("timeout", logs.output[0])

    def test_none_is_the_default(self):
        self.assertEqual(SolrClient._as_timeout(None, default=42), 42)


class NamespaceProxyTests(TestCase):
    """The duck-typing that lets OSB's stock runners work unchanged."""

    def test_indices_cluster_transport_are_self(self):
        c = _client()
        self.assertIs(c.indices, c)
        self.assertIs(c.cluster, c)
        self.assertIs(c.transport, c)

    def test_nodes_is_a_separate_proxy(self):
        c = _client()
        self.assertIsInstance(c.nodes, _NodesProxy)
        self.assertIsNot(c.nodes, c)

    def test_runner_style_attribute_paths_resolve(self):
        c = _client()
        for path in ("indices.create", "indices.delete", "indices.exists", "indices.refresh",
                     "indices.forcemerge", "indices.stats", "cluster.health",
                     "cluster.put_settings", "nodes.stats", "transport.perform_request"):
            obj = c
            for part in path.split("."):
                obj = getattr(obj, part)
            self.assertTrue(callable(obj), path)


class NodesProxyTests(IsolatedAsyncioTestCase):

    async def test_stats_delegates_and_is_awaitable(self):
        parent = mock.Mock()
        parent.node_stats = mock.AsyncMock(return_value={"nodes": {}})
        self.assertEqual(await _NodesProxy(parent).stats(), {"nodes": {}})

    async def test_stats_ignores_the_metric_arguments_runners_pass(self):
        parent = mock.Mock()
        parent.node_stats = mock.AsyncMock(return_value={"nodes": {}})
        await _NodesProxy(parent).stats(metric="_all", level="shards")

    async def test_info_delegates(self):
        parent = mock.Mock()
        parent.info = mock.Mock(return_value={"version": {}})
        self.assertEqual(await _NodesProxy(parent).info(), {"version": {}})


class FlattenParamsTests(TestCase):
    def test_list_becomes_repeated_keys(self):
        self.assertEqual(_flatten_params({"fq": ["a:1", "b:2"]}),
                         [("fq", "a:1"), ("fq", "b:2")])

    def test_scalar(self):
        self.assertEqual(_flatten_params({"rows": 10}), [("rows", "10")])

    def test_bool_is_lowercase(self):
        self.assertEqual(_flatten_params({"commit": True, "waitSearcher": False}),
                         [("commit", "true"), ("waitSearcher", "false")])

    def test_dict_is_json_encoded_for_json_facet(self):
        out = dict(_flatten_params({"json.facet": {"n": "sum(x)"}}))
        self.assertEqual(out["json.facet"], '{"n": "sum(x)"}')

    def test_none_value_is_dropped(self):
        self.assertEqual(_flatten_params({"a": None, "b": 1}), [("b", "1")])

    def test_empty_and_none(self):
        self.assertIsNone(_flatten_params({}))
        self.assertIsNone(_flatten_params(None))

    def test_tuple_behaves_like_a_list(self):
        self.assertEqual(_flatten_params({"fq": ("a", "b")}), [("fq", "a"), ("fq", "b")])


class BulkTests(IsolatedAsyncioTestCase):

    async def test_posts_documents_to_the_collection_update_handler(self):
        c = _client()
        rec = _RequestRecorder()
        c._request = rec
        result = await c.bulk(body='{"index":{"_id":"1"}}\n{"a":1}', index="coll")
        self.assertEqual(rec.last["path"], "/solr/coll/update")
        self.assertEqual(rec.last["json_body"], [{"id": "1", "a": 1}])
        self.assertFalse(result["errors"])
        self.assertEqual(len(result["items"]), 1)

    async def test_missing_collection_is_an_error_naming_the_parameter(self):
        c = _client()
        c._request = _RequestRecorder()
        with self.assertRaises(exceptions.DataError) as ctx:
            await c.bulk(body='{"a":1}')
        self.assertIn("collection", str(ctx.exception))

    async def test_collection_can_come_from_kwargs_or_params(self):
        for kwargs in ({"collection": "c"}, {"params": {"index": "c"}}):
            c = _client()
            rec = _RequestRecorder()
            c._request = rec
            await c.bulk(body='{"a":1}', **kwargs)
            self.assertEqual(rec.last["path"], "/solr/c/update")

    async def test_empty_body_makes_no_request(self):
        c = _client()
        rec = _RequestRecorder()
        c._request = rec
        result = await c.bulk(body="", index="c")
        self.assertEqual(rec.calls, [])
        self.assertEqual(result["items"], [])

    async def test_documents_without_ids_are_assigned_one(self):
        c = _client()
        rec = _RequestRecorder()
        c._request = rec
        await c.bulk(body='{"a":1}\n{"a":2}', index="c")
        ids = [d["id"] for d in rec.last["json_body"]]
        self.assertEqual(len(set(ids)), 2)
        # random ids: two load workers, or two load hosts, cannot make the same one
        self.assertEqual([uuid.UUID(i).version for i in ids], [4, 4])

    async def test_generated_ids_differ_between_batches(self):
        c = _client()
        seen = set()
        for _ in range(3):
            rec = _RequestRecorder()
            c._request = rec
            await c.bulk(body='{"a":1}', index="c")
            seen.add(rec.last["json_body"][0]["id"])
        self.assertEqual(len(seen), 3)

    async def test_supplied_ids_are_not_overwritten(self):
        c = _client()
        rec = _RequestRecorder()
        c._request = rec
        await c.bulk(body='{"index":{"_id":"mine"}}\n{"a":1}', index="c")
        self.assertEqual(rec.last["json_body"][0]["id"], "mine")

    async def test_pipeline_becomes_an_update_chain(self):
        c = _client()
        rec = _RequestRecorder()
        c._request = rec
        await c.bulk(body='{"a":1}', index="c", params={"pipeline": "mychain"})
        self.assertEqual(rec.last["params"]["update.chain"], "mychain")

    async def test_no_update_chain_param_when_no_pipeline(self):
        c = _client()
        rec = _RequestRecorder()
        c._request = rec
        await c.bulk(body='{"a":1}', index="c")
        self.assertNotIn("update.chain", rec.last["params"])

    async def test_failure_is_reported_as_a_failed_batch_not_raised(self):
        # OSB's bulk runner reads `errors` and counts items; raising here would end the
        # run where OpenSearch would have recorded an error rate.
        c = _client()
        c._request = _RequestRecorder(error=exceptions.BenchmarkError("500 from Solr"))
        result = await c.bulk(body='{"index":{"_id":"1"}}\n{"a":1}', index="c")
        self.assertTrue(result["errors"])
        self.assertEqual(result["items"][0]["index"]["status"], 500)
        self.assertIn("500 from Solr", result["items"][0]["index"]["error"]["reason"])

    async def test_took_is_reported_on_failure_too(self):
        c = _client()
        c._request = _RequestRecorder(error=exceptions.BenchmarkError("boom"))
        self.assertIn("took", await c.bulk(body='{"a":1}', index="c"))


class IndexTests(IsolatedAsyncioTestCase):

    async def test_single_document_index(self):
        c = _client()
        rec = _RequestRecorder()
        c._request = rec
        result = await c.index(index="c", body={"a": 1}, id="7")
        self.assertEqual(rec.last["path"], "/solr/c/update")
        self.assertEqual(rec.last["json_body"], [{"a": 1, "id": "7"}])
        self.assertEqual(result["_id"], "7")

    async def test_nested_body_is_flattened(self):
        c = _client()
        rec = _RequestRecorder()
        c._request = rec
        await c.index(index="c", body={"p": {"n": "x"}}, id="1")
        self.assertEqual(rec.last["json_body"][0]["p_n"], "x")


class SearchTests(IsolatedAsyncioTestCase):

    async def test_query_reaches_the_select_handler(self):
        c = _client()
        rec = _RequestRecorder(SELECT_RESPONSE)
        c._request = rec
        result = await c.search(index="coll", body={"query": "title:doc", "rows": 5})
        self.assertEqual(rec.last["path"], "/solr/coll/select")
        self.assertEqual(rec.last["params"]["q"], "title:doc")
        self.assertEqual(rec.last["params"]["rows"], 5)
        self.assertEqual(result["hits"]["total"]["value"], 55)

    async def test_wt_json_is_set(self):
        c = _client()
        rec = _RequestRecorder(SELECT_RESPONSE)
        c._request = rec
        await c.search(index="c", body={"query": "*:*"})
        self.assertEqual(rec.last["params"]["wt"], "json")

    async def test_request_handler_goes_in_the_url_path(self):
        c = _client()
        rec = _RequestRecorder(SELECT_RESPONSE)
        c._request = rec
        await c.search(index="c", body={"query": "*:*", "request-handler": "myhandler"})
        self.assertEqual(rec.last["path"], "/solr/c/myhandler")
        self.assertNotIn("qt", rec.last["params"])

    async def test_leading_slash_on_handler_is_not_doubled(self):
        c = _client()
        rec = _RequestRecorder(SELECT_RESPONSE)
        c._request = rec
        await c.search(index="c", body={"query": "*:*", "request-handler": "/sql"})
        self.assertEqual(rec.last["path"], "/solr/c/sql")

    async def test_missing_collection_is_an_error(self):
        c = _client()
        with self.assertRaises(exceptions.DataError):
            await c.search(body={"query": "*:*"})

    async def test_a_query_object_goes_to_solr_as_a_json_request(self):
        """{"query": {"bool": ...}} is Solr's own JSON query syntax: it is posted as it stands, and an OpenSearch query
        such as {"match": ...} is refused by Solr itself, which names no such query parser."""
        c = _client()
        rec = _RequestRecorder(SELECT_RESPONSE)
        c._request = rec
        body = {"query": {"bool": {"must": "a:b", "must_not": "c:d"}}}
        await c.search(index="c", body=body)
        self.assertEqual((rec.last["method"], rec.last["path"]), ("POST", "/solr/c/query"))
        self.assertEqual(rec.last["json_body"], body)

    async def test_a_combiner_request_goes_to_the_combined_handler(self):
        c = _client()
        rec = _RequestRecorder(SELECT_RESPONSE)
        c._request = rec
        await c.search(index="c", body={"queries": {"a": {"lucene": {"query": "x"}}}, "params": {"combiner": "true"}})
        self.assertEqual(rec.last["path"], "/solr/c/combined")

    async def test_explicit_params_override_the_body(self):
        c = _client()
        rec = _RequestRecorder(SELECT_RESPONSE)
        c._request = rec
        await c.search(index="c", body={"query": "*:*", "rows": 1}, params={"rows": 99})
        self.assertEqual(rec.last["params"]["rows"], 99)

    async def test_stock_query_runners_search_path_is_translated(self):
        c = _client()
        rec = _RequestRecorder(SELECT_RESPONSE)
        c._request = rec
        result = await c.transport.perform_request("GET", "/coll/_search",
                                                  body={"query": "title:doc"})
        self.assertEqual(rec.last["path"], "/solr/coll/select")
        self.assertEqual(result["hits"]["total"]["value"], 55)

    async def test_scroll_continuation_is_not_treated_as_a_search(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.transport.perform_request("GET", "/_search/scroll", body={"scroll_id": "x"})
        self.assertEqual(rec.last["path"], "/_search/scroll")

    async def test_a_solr_path_is_not_mistaken_for_a_search(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.transport.perform_request("GET", "/solr/coll/select", params={"q": "*:*"})
        self.assertEqual(rec.last["path"], "/solr/coll/select")


class CreateCollectionTests(IsolatedAsyncioTestCase):

    async def test_create_uses_the_collections_api(self):
        c = _client()
        rec = _RequestRecorder({"responseHeader": {"status": 0}})
        c._request = rec
        result = await c.indices.create(index="coll", params={"configset": "cs"})
        self.assertEqual(rec.last["path"], "/solr/admin/collections")
        self.assertEqual(rec.last["params"]["action"], "CREATE")
        self.assertEqual(rec.last["params"]["name"], "coll")
        self.assertEqual(rec.last["params"]["collection.configName"], "cs")
        self.assertTrue(result["acknowledged"])

    async def test_shards_and_replicas_from_either_spelling(self):
        for params, shards, replicas in (
            ({"num-shards": 3, "replication-factor": 2}, 3, 2),
            ({"number_of_shards": 4, "number_of_replicas": 5}, 4, 5),
        ):
            c = _client()
            rec = _RequestRecorder({})
            c._request = rec
            await c.indices.create(index="c", params=dict(params, configset="cs"))
            self.assertEqual(rec.last["params"]["numShards"], shards)
            self.assertEqual(rec.last["params"]["replicationFactor"], replicas)

    async def test_defaults_to_one_shard_one_replica(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.indices.create(index="c", params={"configset": "cs"})
        self.assertEqual(rec.last["params"]["numShards"], 1)
        self.assertEqual(rec.last["params"]["replicationFactor"], 1)

    async def test_opensearch_mapping_body_is_refused(self):
        c = _client()
        c._request = _RequestRecorder({})
        with self.assertRaises(exceptions.BenchmarkError) as ctx:
            await c.indices.create(index="c", body={"mappings": {"properties": {}}})
        self.assertIn("configset", str(ctx.exception))

    async def test_settings_only_body_is_also_refused(self):
        c = _client()
        c._request = _RequestRecorder({})
        with self.assertRaises(exceptions.BenchmarkError):
            await c.indices.create(index="c", body={"settings": {"index": {"number_of_shards": 1}}})

    async def test_configset_in_body_is_accepted(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.indices.create(index="c", body={"configset": "from-body"})
        self.assertEqual(rec.last["params"]["collection.configName"], "from-body")

    async def test_missing_name_is_an_error(self):
        c = _client()
        with self.assertRaises(exceptions.DataError):
            await c.indices.create()

    async def test_a_defaulted_configset_name_warns(self):
        c = _client()
        c._request = _RequestRecorder({})
        with self.assertLogs("osbenchmark.database.clients.solr.client", level="WARNING") as logs:
            await c.indices.create(index="geonames")
        message = " ".join(logs.output)
        self.assertIn("geonames", message)
        self.assertIn("configset", message)

    async def test_a_named_configset_does_not_warn(self):
        c = _client()
        c._request = _RequestRecorder({})
        with mock.patch.object(c.logger, "warning") as warn:
            await c.indices.create(index="geonames", params={"configset": "cs"})
        warn.assert_not_called()

    async def test_configset_path_is_refused_rather_than_ignored(self):
        c = _client()
        c._request = _RequestRecorder({})
        with self.assertRaises(exceptions.BenchmarkError) as ctx:
            await c.indices.create(index="geonames",
                                   params={"configset-path": "configsets/geonames"})
        message = str(ctx.exception)
        self.assertIn("configset-path", message)
        self.assertIn("not implemented", message)

    async def test_request_params_carries_the_configset_through_the_stock_runner(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.indices.create(index="geonames", params={"configset": "geonames-cs"})
        self.assertEqual(rec.last["params"]["collection.configName"], "geonames-cs")


class DeleteCollectionTests(IsolatedAsyncioTestCase):

    async def test_delete_names_the_collection(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        self.assertTrue((await c.indices.delete(index="c"))["acknowledged"])
        self.assertEqual(rec.last["params"], {"action": "DELETE", "name": "c"})

    async def test_wildcard_and_all_are_refused(self):
        for name in ("_all", "*"):
            c = _client()
            with self.assertRaises(exceptions.DataError):
                await c.indices.delete(index=name)

    async def test_missing_collection_is_not_an_error(self):
        c = _client()
        c._request = _RequestRecorder(
            error=exceptions.BenchmarkError("Could not find collection : gone"))
        self.assertTrue((await c.indices.delete(index="gone"))["acknowledged"])

    async def test_other_errors_still_raise(self):
        c = _client()
        c._request = _RequestRecorder(error=exceptions.BenchmarkError("Solr responded 500"))
        with self.assertRaises(exceptions.BenchmarkError):
            await c.indices.delete(index="c")


class ExistsTests(IsolatedAsyncioTestCase):

    async def test_present_collection(self):
        c = _client()
        c._request = _RequestRecorder({"collections": ["a", "b"]})
        self.assertTrue(await c.indices.exists(index="a"))

    async def test_absent_collection(self):
        c = _client()
        c._request = _RequestRecorder({"collections": ["a"]})
        self.assertFalse(await c.indices.exists(index="zzz"))

    async def test_no_collections_key(self):
        c = _client()
        c._request = _RequestRecorder({})
        self.assertFalse(await c.indices.exists(index="a"))

    async def test_no_substring_match(self):
        # `osbsolr` must not answer for `osbsolr2`.
        c = _client()
        c._request = _RequestRecorder({"collections": ["osbsolr2"]})
        self.assertFalse(await c.indices.exists(index="osbsolr"))


class RefreshTests(IsolatedAsyncioTestCase):

    async def test_commit_with_wait_searcher(self):
        # A commit is Solr's refresh; without waitSearcher the documents are not yet
        # visible to the next query, and a search would measure an emptier index.
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        result = await c.indices.refresh(index="c")
        self.assertEqual(rec.last["path"], "/solr/c/update")
        self.assertEqual(rec.last["params"], {"commit": "true", "waitSearcher": "true"})
        self.assertEqual(result["_shards"]["failed"], 0)

    async def test_missing_collection_is_an_error(self):
        c = _client()
        with self.assertRaises(exceptions.DataError):
            await c.indices.refresh()


class ForceMergeTests(IsolatedAsyncioTestCase):

    async def test_optimize_with_max_segments(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.indices.forcemerge(index="c", params={"max_num_segments": 5})
        self.assertEqual(rec.last["params"]["optimize"], "true")
        self.assertEqual(rec.last["params"]["maxSegments"], 5)

    async def test_all_three_spellings_are_honoured(self):
        for key in ("max_num_segments", "max-num-segments", "maxSegments"):
            c = _client()
            rec = _RequestRecorder({})
            c._request = rec
            await c.indices.forcemerge(index="c", params={key: 3})
            self.assertEqual(rec.last["params"]["maxSegments"], 3, key)

    async def test_defaults_to_one_segment(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.indices.forcemerge(index="c")
        self.assertEqual(rec.last["params"]["maxSegments"], 1)

    async def test_missing_collection_is_an_error(self):
        c = _client()
        with self.assertRaises(exceptions.DataError):
            await c.indices.forcemerge()


class IndexStatsTests(IsolatedAsyncioTestCase):
    async def test_named_collection_excludes_a_longer_sibling_name(self):
        c = _client()
        c._request = _RequestRecorder(CORE_STATUS_TWO_COLLECTIONS)
        stats = await c.indices.stats(index="osbsolr")
        self.assertEqual(stats["_all"]["total"]["docs"]["count"], 12055)
        self.assertEqual(stats["_all"]["total"]["segments"]["count"], 1)

    async def test_the_longer_name_gets_only_its_own_documents(self):
        c = _client()
        c._request = _RequestRecorder(CORE_STATUS_TWO_COLLECTIONS)
        stats = await c.indices.stats(index="osbsolr2")
        self.assertEqual(stats["_all"]["total"]["docs"]["count"], 3)

    async def test_all_sums_every_collection(self):
        c = _client()
        c._request = _RequestRecorder(CORE_STATUS_TWO_COLLECTIONS)
        stats = await c.indices.stats(index="_all")
        self.assertEqual(stats["_all"]["total"]["docs"]["count"], 12058)
        self.assertEqual(stats["_all"]["total"]["segments"]["count"], 2)

    async def test_no_collection_named_sums_every_collection(self):
        c = _client()
        c._request = _RequestRecorder(CORE_STATUS_TWO_COLLECTIONS)
        stats = await c.indices.stats()
        self.assertEqual(stats["_all"]["total"]["docs"]["count"], 12058)

    async def test_standalone_core_without_a_cloud_block_matches_on_core_name(self):
        # A standalone Solr has no `cloud` block, and there the core name IS the
        # addressable name — so an exact match on it is right.
        c = _client()
        c._request = _RequestRecorder({"status": {
            "mycore": {"name": "mycore", "index": {"numDocs": 9, "sizeInBytes": 10,
                                                   "segmentCount": 1}}}})
        stats = await c.indices.stats(index="mycore")
        self.assertEqual(stats["_all"]["total"]["docs"]["count"], 9)

    async def test_store_size_is_summed(self):
        c = _client()
        c._request = _RequestRecorder(CORE_STATUS_TWO_COLLECTIONS)
        stats = await c.indices.stats(index="osbsolr")
        self.assertEqual(stats["_all"]["total"]["store"]["size_in_bytes"], 524141)

    async def test_primaries_and_total_agree(self):
        c = _client()
        c._request = _RequestRecorder(CORE_STATUS_TWO_COLLECTIONS)
        stats = await c.indices.stats(index="osbsolr")
        self.assertEqual(stats["_all"]["primaries"], stats["_all"]["total"])

    async def test_unknown_collection_reports_zero_not_everything(self):
        c = _client()
        c._request = _RequestRecorder(CORE_STATUS_TWO_COLLECTIONS)
        stats = await c.indices.stats(index="nope")
        self.assertEqual(stats["_all"]["total"]["docs"]["count"], 0)

    async def test_empty_status(self):
        c = _client()
        c._request = _RequestRecorder({})
        self.assertEqual((await c.indices.stats(index="c"))["_all"]["total"]["docs"]["count"], 0)


class ClusterHealthTests(IsolatedAsyncioTestCase):

    async def test_health_from_clusterstatus(self):
        c = _client()
        rec = _RequestRecorder(CLUSTER_STATUS)
        c._request = rec
        health = await c.cluster.health(index="osbsolr")
        self.assertEqual(rec.last["params"]["action"], "CLUSTERSTATUS")
        self.assertEqual(rec.last["params"]["collection"], "osbsolr")
        self.assertEqual(health["status"], "green")

    async def test_all_does_not_become_a_collection_parameter(self):
        c = _client()
        rec = _RequestRecorder(CLUSTER_STATUS)
        c._request = rec
        await c.cluster.health(index="_all")
        self.assertNotIn("collection", rec.last["params"])


class PutSettingsTests(IsolatedAsyncioTestCase):

    async def test_acknowledges_and_says_why_in_the_log(self):
        c = _client()
        with self.assertLogs("osbenchmark.database.clients.solr.client", level="INFO") as logs:
            result = await c.cluster.put_settings(body={"persistent": {}})
        self.assertTrue(result["acknowledged"])
        self.assertIn("configset", " ".join(logs.output))


class NodeStatsTests(IsolatedAsyncioTestCase):
    def _session_returning(self, status, text):
        response = mock.AsyncMock()
        response.status = status
        response.text = mock.AsyncMock(return_value=text)
        ctx = mock.MagicMock()
        ctx.__aenter__ = mock.AsyncMock(return_value=response)
        ctx.__aexit__ = mock.AsyncMock(return_value=False)
        session = mock.MagicMock()
        session.get = mock.MagicMock(return_value=ctx)
        return session

    async def test_prometheus_text_is_parsed_into_series(self):
        c = _client()
        session = self._session_returning(200, 'solr_jvm_memory{a="b"} 5.0\nsolr_x 1\n')
        c._ensure_session = mock.AsyncMock(return_value=session)
        stats = await c.node_stats()
        metrics = stats["nodes"]["solr"]["solr_metrics"]
        self.assertEqual(metrics['solr_jvm_memory{a="b"}'], 5.0)
        self.assertEqual(metrics["solr_x"], 1.0)

    async def test_the_shape_is_what_the_nodestats_telemetry_device_reads(self):
        c = _client()
        c._ensure_session = mock.AsyncMock(return_value=self._session_returning(200, "a 1"))
        stats = await c.node_stats()
        self.assertIn("nodes", stats)
        self.assertEqual(stats["nodes"]["solr"]["name"], "localhost")

    async def test_no_wt_json_is_requested(self):
        # Asking for JSON is the 400 that aborted the first live run.
        c = _client()
        session = self._session_returning(200, "a 1")
        c._ensure_session = mock.AsyncMock(return_value=session)
        await c.node_stats()
        url = session.get.call_args.args[0]
        self.assertTrue(url.endswith("/solr/admin/metrics"), url)
        self.assertNotIn("wt=", url)

    async def test_error_status_raises_with_solr_s_own_message(self):
        c = _client()
        c._ensure_session = mock.AsyncMock(return_value=self._session_returning(
            400, '{"msg":"Only Prometheus and OpenMetrics metric formats supported."}'))
        with self.assertRaises(exceptions.BenchmarkError) as ctx:
            await c.node_stats()
        self.assertIn("Prometheus", str(ctx.exception))


class PerformRequestTests(IsolatedAsyncioTestCase):

    async def test_path_is_normalised(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.perform_request("get", "solr/c/select")
        self.assertEqual(rec.last["path"], "/solr/c/select")

    async def test_method_is_upper_cased(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.perform_request("post", "/solr/c/update", body=[{"id": "1"}])
        self.assertEqual(rec.last["method"], "POST")

    async def test_string_body_goes_as_data_not_json(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.perform_request("POST", "/solr/c/stream", body="expr=search(c)")
        self.assertEqual(rec.last["data"], "expr=search(c)")
        self.assertIsNone(rec.last["json_body"])

    async def test_dict_body_goes_as_json(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.perform_request("POST", "/solr/c/update", body=[{"id": "1"}])
        self.assertEqual(rec.last["json_body"], [{"id": "1"}])
        self.assertIsNone(rec.last["data"])

    async def test_headers_are_passed_through(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.perform_request("POST", "/x", headers={"Content-Type": "text/plain"})
        self.assertEqual(rec.last["headers"], {"Content-Type": "text/plain"})


class InfoTests(TestCase):
    def test_version_is_read_from_node_system(self):
        c = _client()
        with mock.patch("osbenchmark.database.clients.solr.client.requests") as requests:
            requests.get.return_value.json.return_value = NODE_SYSTEM
            info = c.info()
        self.assertEqual(info["version"]["number"], "11.0.0")
        self.assertEqual(info["version"]["distribution"], "solr")

    def test_probes_the_node_endpoint_not_a_collection(self):
        # At this point in a run no collection exists, so a collection-scoped probe
        # answers 404 and would read as "never ready".
        c = _client()
        with mock.patch("osbenchmark.database.clients.solr.client.requests") as requests:
            requests.get.return_value.json.return_value = NODE_SYSTEM
            c.info()
        self.assertTrue(requests.get.call_args.args[0].endswith("/api/node/system"))

    def test_unknown_version_rather_than_a_key_error(self):
        c = _client()
        with mock.patch("osbenchmark.database.clients.solr.client.requests") as requests:
            requests.get.return_value.json.return_value = {}
            self.assertEqual(c.info()["version"]["number"], "unknown")

    def test_info_is_not_a_coroutine(self):
        import inspect
        self.assertFalse(inspect.iscoroutinefunction(SolrClient.info))


class IsReachableTests(TestCase):

    def test_200_is_reachable(self):
        c = _client()
        with mock.patch("osbenchmark.database.clients.solr.client.requests") as requests:
            requests.get.return_value.status_code = 200
            self.assertTrue(c.is_reachable())

    def test_non_200_is_not_reachable(self):
        c = _client()
        with mock.patch("osbenchmark.database.clients.solr.client.requests") as requests:
            requests.get.return_value.status_code = 503
            self.assertFalse(c.is_reachable())

    def test_rejected_credentials_are_named_instead_of_retried(self):
        for status in (401, 403):
            with mock.patch("osbenchmark.database.clients.solr.client.requests") as requests:
                requests.get.return_value.status_code = status
                with self.assertRaisesRegex(exceptions.SystemSetupError, f"{status}.*basic_auth_password"):
                    _client().is_reachable()

    def test_connection_error_is_not_reachable_rather_than_raising(self):
        c = _client()
        with mock.patch("osbenchmark.database.clients.solr.client.requests") as requests:
            requests.get.side_effect = OSError("refused")
            self.assertFalse(c.is_reachable())

    def test_probe_timeout_is_capped(self):
        # A 1800s request timeout must not make the readiness probe hang for 30 minutes.
        c = _client(timeout="1800")
        with mock.patch("osbenchmark.database.clients.solr.client.requests") as requests:
            requests.get.return_value.status_code = 200
            c.is_reachable()
        self.assertLessEqual(requests.get.call_args.kwargs["timeout"], 10)


class HostRotationTests(TestCase):

    def test_clients_do_not_all_start_at_the_first_host(self):
        hosts = [{"host": "a", "port": 8983}, {"host": "b", "port": 8983}]
        first = {next(SolrClient(hosts, {})._next_base_url) for _ in range(64)}
        self.assertEqual(first, {"http://a:8983", "http://b:8983"})


class SessionLifecycleTests(IsolatedAsyncioTestCase):

    async def test_close_without_a_session_is_a_no_op(self):
        await _client().close()

    async def test_close_closes_and_clears_the_session(self):
        c = _client()
        session = mock.AsyncMock()
        c._session = session
        await c.close()
        session.close.assert_awaited_once()
        self.assertIsNone(c._session)

    async def test_missing_aiohttp_names_the_install_command(self):
        c = _client()
        with mock.patch("osbenchmark.database.clients.solr.client.AIOHTTP_AVAILABLE", False):
            with self.assertRaises(exceptions.SystemSetupError) as ctx:
                await c._ensure_session()
        self.assertIn("aiohttp", str(ctx.exception))

    async def test_session_is_created_once(self):
        c = _client()
        with mock.patch("osbenchmark.database.clients.solr.client.aiohttp") as aiohttp:
            aiohttp.ClientSession.return_value = mock.MagicMock()
            first = await c._ensure_session()
            second = await c._ensure_session()
        self.assertIs(first, second)
        self.assertEqual(aiohttp.ClientSession.call_count, 1)

    async def test_context_manager_closes(self):
        c = _client()
        c._ensure_session = mock.AsyncMock()
        c.close = mock.AsyncMock()
        async with c:
            pass
        c.close.assert_awaited_once()


class SolrClientFactoryTests(TestCase):

    def test_create_returns_a_client(self):
        self.assertIsInstance(SolrClientFactory(HOSTS, {}).create(), SolrClient)

    def test_create_async_returns_a_client(self):
        self.assertIsInstance(SolrClientFactory(HOSTS, {}).create_async(), SolrClient)

    def test_create_and_create_async_are_distinct_instances(self):
        factory = SolrClientFactory(HOSTS, {})
        self.assertIsNot(factory.create(), factory.create_async())

    def test_options_reach_the_client(self):
        c = SolrClientFactory(HOSTS, {"timeout": "120"}).create()
        self.assertEqual(c.request_timeout, 120)

    def test_wait_for_rest_layer_delegates_to_wait_for_solr(self):
        factory = SolrClientFactory(HOSTS, {})
        with mock.patch("osbenchmark.database.clients.solr.helpers.wait_for_solr",
                        return_value=True) as wait:
            self.assertTrue(factory.wait_for_rest_layer(max_attempts=3))
        self.assertEqual(wait.call_args.kwargs["max_attempts"], 3)


class RawResponseTests(IsolatedAsyncioTestCase):
    async def test_bulk_returns_a_seekable_stream_when_raw_is_requested(self):
        c = _client()
        c._request = _RequestRecorder({})
        async with c.new_request_context():
            c.return_raw_response()
            result = await c.bulk(body='{"index":{"_index":"coll","_id":"1"}}\n{"a":1}')
        result.seek(0)
        self.assertFalse(json.loads(result.getvalue())["errors"])

    async def test_search_returns_a_seekable_stream_when_raw_is_requested(self):
        c = _client()
        c._request = _RequestRecorder(SELECT_RESPONSE)
        async with c.new_request_context():
            c.return_raw_response()
            result = await c.search(index="coll", body={"query": "*:*"})
        result.seek(0)
        self.assertEqual(json.loads(result.getvalue())["hits"]["total"]["value"], 55)

    async def test_a_dict_is_returned_when_raw_was_not_requested(self):
        c = _client()
        c._request = _RequestRecorder(SELECT_RESPONSE)
        async with c.new_request_context():
            result = await c.search(index="coll", body={"query": "*:*"})
        self.assertIsInstance(result, dict)

    async def test_the_flag_does_not_leak_between_requests(self):
        c = _client()
        c._request = _RequestRecorder(SELECT_RESPONSE)
        async with c.new_request_context():
            c.return_raw_response()
            await c.search(index="coll", body={"query": "*:*"})
        async with c.new_request_context():
            second = await c.search(index="coll", body={"query": "*:*"})
        self.assertIsInstance(second, dict)

    async def test_outside_a_request_context_a_dict_is_returned(self):
        # Setup steps and probes run outside a context; nothing there parses with ijson.
        c = _client()
        c._request = _RequestRecorder(SELECT_RESPONSE)
        self.assertIsInstance(await c.search(index="coll", body={"query": "*:*"}), dict)


class BulkTargetRoutingTests(IsolatedAsyncioTestCase):
    async def test_target_is_read_from_the_action_line(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.bulk(body='{"index":{"_index":"from-action","_id":"1"}}\n{"a":1}')
        self.assertEqual(rec.last["path"], "/solr/from-action/update")

    async def test_action_line_target_wins_over_the_kwarg(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.bulk(body='{"index":{"_index":"from-action","_id":"1"}}\n{"a":1}', index="kwarg")
        self.assertEqual(rec.last["path"], "/solr/from-action/update")

    async def test_kwarg_is_the_fallback_when_no_action_metadata(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.bulk(body='{"a":1}', index="kwarg")
        self.assertEqual(rec.last["path"], "/solr/kwarg/update")

    async def test_several_targets_in_one_body_get_one_request_each(self):
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        body = ('{"index":{"_index":"a","_id":"1"}}\n{"x":1}\n'
                '{"index":{"_index":"b","_id":"2"}}\n{"x":2}')
        result = await c.bulk(body=body)
        self.assertEqual({call["path"] for call in rec.calls},
                         {"/solr/a/update", "/solr/b/update"})
        self.assertEqual(len(result["items"]), 2)

    async def test_the_target_key_is_stripped_before_indexing(self):
        # A helper key reaching Solr would be an unknown field, and a strict schema
        # rejects the whole batch.
        from osbenchmark.database.clients.solr.helpers import BULK_TARGET_KEY
        c = _client()
        rec = _RequestRecorder({})
        c._request = rec
        await c.bulk(body='{"index":{"_index":"a","_id":"1"}}\n{"x":1}')
        self.assertNotIn(BULK_TARGET_KEY, rec.last["json_body"][0])

    async def test_no_target_anywhere_names_both_sources_in_the_error(self):
        c = _client()
        c._request = _RequestRecorder({})
        with self.assertRaises(exceptions.DataError) as ctx:
            await c.bulk(body='{"a":1}')
        message = str(ctx.exception)
        self.assertIn("_index", message)
        self.assertIn("index", message)


class ErrorReasonTests(TestCase):
    REAL_400 = json.dumps({
        "responseHeader": {"zkConnected": True, "status": 400, "QTime": 0, "params": {
            "json.facet": '{"avg_price": "avg(price)", "prices": {"type": "terms", "field": "product_id"}}',
            "q": "event_time:[2019-10-01T00:0000Z TO 2019-10-08T00:00:00Z]",
            "fq": "event_type:purchase", "rows": "1", "wt": "json"}},
        "error": {"metadata": {"error-class": "org.apache.solr.common.SolrException",
                               "root-error-class": "org.apache.solr.common.SolrException"},
                  "errorClass": "org.apache.solr.common.SolrException",
                  "msg": "Invalid Date in Date Math String:'2019-10-01T00:0000Z'",
                  "code": 400}})

    def test_the_reason_survives_a_long_parameter_echo(self):
        reason = _error_reason(self.REAL_400)
        self.assertIn("Invalid Date in Date Math String", reason)
        self.assertIn("400", reason)

    def test_the_reason_would_be_lost_by_truncation(self):
        # The control: this is what the old behaviour produced.
        self.assertNotIn("Invalid Date", self.REAL_400[:400])

    def test_the_error_class_is_named(self):
        self.assertIn("SolrException", _error_reason(self.REAL_400))

    def test_non_json_body_falls_back_to_the_raw_text(self):
        html = "<html><body>HTTP ERROR 404 Not Found</body></html>"
        self.assertIn("404", _error_reason(html))

    def test_json_without_an_error_block_falls_back(self):
        self.assertIn("responseHeader", _error_reason('{"responseHeader":{"status":0}}'))

    def test_error_without_a_message_falls_back(self):
        body = '{"error":{"code":500}}'
        self.assertIn("500", _error_reason(body))


class LiveFailureMessageTests(IsolatedAsyncioTestCase):

    async def test_a_failing_request_names_solrs_reason(self):
        c = _client()
        recorder = _RequestRecorder()
        # Drive the real _request path so the message is built by the code under test.
        c._request = types.MethodType(SolrClient._request, c)
        c._ensure_session = mock.AsyncMock(return_value=_session_returning_400())
        with self.assertRaises(exceptions.BenchmarkError) as ctx:
            await c.search(index="c", body={"query": "*:*"})
        self.assertIn("undefined field nosuchfield", str(ctx.exception))
        self.assertNotIn("responseHeader", str(ctx.exception))
        del recorder


def _session_returning_400():
    payload = json.dumps({
        "responseHeader": {"status": 400, "params": {"q": "nosuchfield:x", "wt": "json"}},
        "error": {"metadata": {"error-class": "org.apache.solr.common.SolrException"},
                  "msg": "undefined field nosuchfield", "code": 400}})
    response = mock.AsyncMock()
    response.status = 400
    response.text = mock.AsyncMock(return_value=payload)
    ctx = mock.MagicMock()
    ctx.__aenter__ = mock.AsyncMock(return_value=response)
    ctx.__aexit__ = mock.AsyncMock(return_value=False)
    session = mock.MagicMock()
    session.request = mock.MagicMock(return_value=ctx)
    return session


class CollectionTargetTests(IsolatedAsyncioTestCase):
    """OSB's runners default to ``_all`` when an operation names no index; Solr has no such name."""

    async def test_refresh_search_and_force_merge_reject_all_before_any_request(self):
        c = _client()
        rec = _RequestRecorder(SELECT_RESPONSE)
        c._request = rec
        for call in (lambda i: c.refresh(index=i), lambda i: c.search(index=i, body={"query": "*:*"}),
                     lambda i: c.forcemerge(index=i)):
            for target in ("_all", "*", None):
                with self.assertRaises(exceptions.DataError) as ctx:
                    await call(target)
                self.assertIn("'_all' is not one", str(ctx.exception))
        self.assertEqual(rec.calls, [])


class LongQueryTests(IsolatedAsyncioTestCase):
    """Jetty answers 414 to a request line over 8 KB, so a long query travels in the body."""

    async def test_a_long_query_is_posted_as_a_form(self):
        c = _client()
        rec = _RequestRecorder(SELECT_RESPONSE)
        c._request = rec
        await c.search(index="x", body={"q": "a OR " * 2000})
        call = rec.calls[0]
        self.assertEqual(call["method"], "POST")
        self.assertIn(("wt", "json"), call["data"])
        self.assertIsNone(call["params"])

    async def test_a_short_query_stays_a_get(self):
        c = _client()
        rec = _RequestRecorder(SELECT_RESPONSE)
        c._request = rec
        await c.search(index="x", body={"q": "a"})
        self.assertEqual(rec.calls[0]["method"], "GET")


class RequestTimeoutTests(IsolatedAsyncioTestCase):
    """A geoshape optimize asks for 7200 s; under the 60 s default it failed on every run."""

    async def _sent_by(self, call):
        response = mock.MagicMock(status=200)
        response.text = mock.AsyncMock(return_value="{}")
        session = mock.MagicMock()
        session.request.return_value.__aenter__ = mock.AsyncMock(return_value=response)
        c = _client()
        c._ensure_session = mock.AsyncMock(return_value=session)
        await call(c)
        return session.request.call_args.kwargs.get("timeout")

    async def test_the_operation_timeout_reaches_the_http_request(self):
        calls = {
            "force-merge": lambda c: c.forcemerge(index="c", request_timeout=7200),
            "refresh": lambda c: c.refresh(index="c", request_timeout=7200),
            "bulk": lambda c: c.bulk([{"index": {"_index": "c", "_id": "1"}}, {"a": 1}], request_timeout=7200),
            "search": lambda c: c.search(index="c", body={"query": "*:*"}, request_timeout=7200),
            "raw": lambda c: c.perform_request("GET", "/solr/c/select", request_timeout=7200),
        }
        for name, call in calls.items():
            with self.subTest(name):
                sent = await self._sent_by(call)
                self.assertIsNotNone(sent)
                self.assertEqual(7200, sent.total)

    async def test_without_one_the_session_default_applies(self):
        self.assertIsNone(await self._sent_by(lambda c: c.refresh(index="c")))


class PollingForceMergeTests(IsolatedAsyncioTestCase):
    """vectorsearch force-merges with "mode": "polling", which stopped at KeyError 'task'."""

    async def test_the_stock_polling_runner_completes(self):
        from osbenchmark.worker_coordinator import runner
        from osbenchmark.client import RequestContextHolder
        c = _client()
        rec = _RequestRecorder()
        c._request = rec
        async with RequestContextHolder().new_request_context():
            await runner.ForceMerge()(c, {"index": "c", "mode": "polling", "max-num-segments": 1, "poll-period": 0})
        self.assertEqual(["/solr/c/update"], [call["path"] for call in rec.calls])
        self.assertEqual("true", rec.calls[0]["params"]["optimize"])


class RequestTimeoutInParamsTests(IsolatedAsyncioTestCase):
    """OSB's query runner passes request_timeout among the request params; it reached Solr in the URL."""

    async def test_it_is_the_timeout_and_not_a_solr_parameter(self):
        for body in ({"query": "*:*"}, {"query": "*:*", "limit": 0, "facet": {}}, {"q": "*:*"}):
            with self.subTest(body):
                c = _client()
                c._request = mock.AsyncMock(return_value=SELECT_RESPONSE)
                await c.perform_request("GET", "/c/_search", params={"request_timeout": 7200}, body=body)
                sent = c._request.call_args
                self.assertNotIn("request_timeout", str((sent.args, sent.kwargs.get("params"), sent.kwargs.get("data"), sent.kwargs.get("json_body"))))
                self.assertEqual(7200, sent.kwargs.get("timeout"))

    async def test_a_raw_request_does_not_send_it_either(self):
        c = _client()
        c._request = mock.AsyncMock(return_value={})
        await c.perform_request("GET", "/solr/c/schema", params={"request_timeout": 30})
        self.assertEqual({}, c._request.call_args.kwargs.get("params"))
        self.assertEqual(30, c._request.call_args.kwargs.get("timeout"))


class RequestErrorTests(IsolatedAsyncioTestCase):

    async def test_a_refused_request_is_a_transport_error_the_executor_records(self):
        c = _client()
        c._ensure_session = mock.AsyncMock(return_value=_session_returning_400())
        with self.assertRaises(opensearchpy.TransportError) as ctx:
            await c.search(index="c", body={"query": "*:*"})
        self.assertEqual(400, ctx.exception.status_code)
        self.assertIsInstance(ctx.exception, exceptions.BenchmarkError)

    async def test_the_request_is_timed_within_the_request_context(self):
        c = _client()
        c._ensure_session = mock.AsyncMock(return_value=_session_returning_400())
        async with c.new_request_context() as context:
            c.on_client_request_start()
            with self.assertRaises(SolrError):
                await c.search(index="c", body={"query": "*:*"})
            c.on_client_request_end()
            self.assertIsNotNone(context.request_start)
            self.assertIsNotNone(context.request_end)


class IndexStatsAcrossNodesTests(IsolatedAsyncioTestCase):

    async def test_replicas_of_all_nodes_are_counted_and_primaries_are_the_leaders(self):
        def replica(core, node, leader):
            return {"core": core, "base_url": f"http://{node}:8983/solr", "leader": leader}

        def core(docs):
            return {"cloud": {"collection": "c"}, "index": {"numDocs": docs, "sizeInBytes": docs, "segmentCount": 1}}

        cluster = {"cluster": {"live_nodes": ["a", "b"], "collections": {"c": {"shards": {"shard1": {"replicas": {
            "r1": replica("c_r1", "a", "true"), "r2": replica("c_r2", "b", "false")}}}}}}}
        c = _client()
        rec = _RequestRecorder(responses=[cluster, {"status": {"c_r1": core(5)}}, {"status": {"c_r2": core(5)}}])
        c._request = rec
        stats = (await c.stats(index="c"))["_all"]
        self.assertEqual(5, stats["primaries"]["docs"]["count"])
        self.assertEqual(10, stats["total"]["docs"]["count"])


class ClassicSearchParameterTests(IsolatedAsyncioTestCase):

    async def _sent(self, body, params=None):
        c = _client()
        c._request = mock.AsyncMock(return_value=SELECT_RESPONSE)
        await c.search(index="c", body=body, params=params)
        return c._request.call_args.kwargs["params"]

    async def test_offset_and_other_keys_reach_solr(self):
        sent = await self._sent({"query": "*:*", "offset": 100, "defType": "edismax", "qf": "title"})
        self.assertEqual((100, "edismax", "title"), (sent["start"], sent["defType"], sent["qf"]))

    async def test_q_in_params_is_not_replaced_by_match_all(self):
        self.assertEqual("title:x", (await self._sent({"params": {"q": "title:x"}}))["q"])
        self.assertEqual("title:y", (await self._sent({"limit": 1}, params={"q": "title:y"}))["q"])

    async def test_request_params_go_with_a_json_query(self):
        c = _client()
        c._request = mock.AsyncMock(return_value=SELECT_RESPONSE)
        await c.search(index="c", body={"query": {"bool": {}}, "request-params": {"fq": "a:1"}})
        self.assertEqual({"fq": "a:1"}, c._request.call_args.kwargs["params"])
        self.assertEqual({"query": {"bool": {}}}, c._request.call_args.kwargs["json_body"])


class BulkDocumentIdTests(TestCase):

    def test_the_documents_own_id_is_kept_and_each_line_names_its_collection(self):
        targets = []
        lines = ['{"index": {"_index": "a"}}', '{"id": "geo-1"}', '{"index": {"_index": "b"}}', '{"f": 1}']
        docs = list(documents.translate_ndjson_stream(lines, targets=targets))
        self.assertEqual("geo-1", docs[0]["id"])
        self.assertEqual(["a", "b"], targets)

    def test_a_delete_action_or_a_bad_line_is_an_error(self):
        for lines in (['{"delete": {"_id": "1"}}', '{"index": {}}'], ['{"index": {}}', '{bad']):
            with self.subTest(lines), self.assertRaises(exceptions.DataError):
                list(documents.translate_ndjson_stream(lines))

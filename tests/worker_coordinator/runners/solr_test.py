# Copyright OpenSearch Contributors
# SPDX-License-Identifier: Apache-2.0
"""Tests for the Apache Solr runners."""
# pylint: disable=protected-access,import-outside-toplevel

import urllib.parse
from unittest import TestCase, mock
from unittest.async_case import IsolatedAsyncioTestCase

from osbenchmark import exceptions
from osbenchmark.database.clients.solr.errors import SolrError
from osbenchmark.worker_coordinator.runners import solr as solr_runners


class _RunnerCase(IsolatedAsyncioTestCase):
    """Patches request_context_holder: its ContextVar is opened by the worker
    coordinator around a runner call, and outside one every runner raises LookupError."""

    def setUp(self):
        patcher = mock.patch("osbenchmark.worker_coordinator.runners.solr.request_context_holder")
        self.mock_ctx = patcher.start()
        self.addCleanup(patcher.stop)


def _make_client(**overrides):
    client = mock.AsyncMock()
    client.indices = client
    client.cluster = client
    client.perform_request = mock.AsyncMock(return_value={})
    client.nodes = mock.AsyncMock()
    for key, value in overrides.items():
        setattr(client, key, value)
    return client


def _stream_response(*docs):
    return {"result-set": {"docs": list(docs)}}


def _node_stats(metrics):
    return {"nodes": {"solr": {"name": "localhost", "solr_metrics": metrics}}}


class SolrNoOpTests(_RunnerCase):

    async def test_reports_success(self):
        result = await solr_runners.SolrNoOp("put-pipeline", "config")(_make_client(), {})
        self.assertTrue(result["success"])
        self.assertEqual(result["weight"], 1)
        self.assertEqual(result["unit"], "ops")

    async def test_makes_no_request(self):
        client = _make_client()
        await solr_runners.SolrNoOp("put-pipeline", "config")(client, {})
        client.perform_request.assert_not_awaited()

    async def test_request_context_is_opened_and_closed(self):
        # A runner that does not close the context corrupts the timing of the NEXT one.
        await solr_runners.SolrNoOp("x", "y")(_make_client(), {})
        self.mock_ctx.on_client_request_start.assert_called_once()
        self.mock_ctx.on_client_request_end.assert_called_once()

    def test_repr_names_the_operation(self):
        self.assertEqual(repr(solr_runners.SolrNoOp("put-pipeline", "r")),
                         "solr-noop(put-pipeline)")


class SolrStreamingExpressionTests(_RunnerCase):

    EXPR = 'search(c,q="title:doc",fl="id",sort="id asc",rows=10)'

    async def test_a_read_counts_as_one_operation(self):
        client = _make_client()
        client.perform_request.return_value = _stream_response(
            {"id": "1"}, {"id": "2"}, {"EOF": True, "RESPONSE_TIME": 23})
        result = await solr_runners.SolrStreamingExpression()(
            client, {"collection": "c", "expr": self.EXPR})
        self.assertEqual((result["weight"], result["unit"]), (1, "ops"))
        self.assertTrue(result["success"])

    async def test_reads_the_expression_and_timeout_of_a_solr_orbit_operation(self):
        client = _make_client()
        client.perform_request.return_value = _stream_response(
            {"batchIndexed": 500, "totalIndexed": 500}, {"batchIndexed": 7, "totalIndexed": 507}, {"EOF": True})
        result = await solr_runners.SolrStreamingExpression()(
            client, {"collection": "c", "expression": self.EXPR, "request-timeout": 1800})
        call = client.perform_request.call_args.kwargs
        self.assertEqual(urllib.parse.parse_qs(call["body"])["expr"], [self.EXPR])
        self.assertEqual(call["request_timeout"], 1800)
        self.assertEqual((result["weight"], result["unit"]), (507, "docs"))

    async def test_body_is_form_encoded(self):
        client = _make_client()
        client.perform_request.return_value = _stream_response({"EOF": True})
        await solr_runners.SolrStreamingExpression()(
            client, {"collection": "c", "expr": self.EXPR})
        body = client.perform_request.call_args.kwargs["body"]
        self.assertIsInstance(body, str)
        self.assertEqual(urllib.parse.parse_qs(body)["expr"], [self.EXPR])

    async def test_content_type_is_form_urlencoded(self):
        client = _make_client()
        client.perform_request.return_value = _stream_response({"EOF": True})
        await solr_runners.SolrStreamingExpression()(
            client, {"collection": "c", "expr": self.EXPR})
        headers = client.perform_request.call_args.kwargs["headers"]
        self.assertEqual(headers["Content-Type"], "application/x-www-form-urlencoded")

    async def test_posts_to_the_stream_handler(self):
        client = _make_client()
        client.perform_request.return_value = _stream_response({"EOF": True})
        await solr_runners.SolrStreamingExpression()(
            client, {"collection": "c", "expr": self.EXPR})
        self.assertEqual(client.perform_request.call_args.args, ("POST", "/solr/c/stream"))

    async def test_null_exception_is_a_failure_not_a_zero_row_success(self):
        client = _make_client()
        client.perform_request.return_value = _stream_response({"EXCEPTION": None, "EOF": True})
        with self.assertRaises(exceptions.BenchmarkError) as ctx:
            await solr_runners.SolrStreamingExpression()(
                client, {"collection": "c", "expr": self.EXPR})
        self.assertIn("expr", str(ctx.exception))

    async def test_real_exception_message_is_surfaced(self):
        client = _make_client()
        client.perform_request.return_value = _stream_response(
            {"EXCEPTION": "Field 'nope' not found", "EOF": True})
        with self.assertRaises(exceptions.BenchmarkError) as ctx:
            await solr_runners.SolrStreamingExpression()(
                client, {"collection": "c", "expr": self.EXPR})
        self.assertIn("Field 'nope' not found", str(ctx.exception))

    async def test_empty_result_set_is_not_an_error(self):
        # An expression that legitimately matches nothing is a valid measurement.
        client = _make_client()
        client.perform_request.return_value = _stream_response({"EOF": True, "RESPONSE_TIME": 2})
        result = await solr_runners.SolrStreamingExpression()(
            client, {"collection": "c", "expr": self.EXPR})
        self.assertEqual((result["weight"], result["unit"]), (1, "ops"))
        self.assertTrue(result["success"])

    async def test_expr_may_come_from_the_body(self):
        client = _make_client()
        client.perform_request.return_value = _stream_response({"EOF": True})
        await solr_runners.SolrStreamingExpression()(
            client, {"collection": "c", "body": {"expr": self.EXPR}})
        self.assertIn("expr=", client.perform_request.call_args.kwargs["body"])

    async def test_index_is_accepted_as_the_collection(self):
        client = _make_client()
        client.perform_request.return_value = _stream_response({"EOF": True})
        await solr_runners.SolrStreamingExpression()(client, {"index": "c", "expr": self.EXPR})
        self.assertEqual(client.perform_request.call_args.args[1], "/solr/c/stream")

    async def test_missing_collection_is_a_data_error(self):
        with self.assertRaises(exceptions.DataError):
            await solr_runners.SolrStreamingExpression()(_make_client(), {"expr": self.EXPR})

    async def test_missing_expr_is_a_data_error(self):
        with self.assertRaises(exceptions.DataError):
            await solr_runners.SolrStreamingExpression()(_make_client(), {"collection": "c"})

    async def test_empty_response_body(self):
        client = _make_client()
        client.perform_request.return_value = {}
        result = await solr_runners.SolrStreamingExpression()(
            client, {"collection": "c", "expr": self.EXPR})
        self.assertEqual((result["weight"], result["unit"]), (1, "ops"))

    async def test_context_closed_even_when_the_request_raises(self):
        client = _make_client()
        client.perform_request.side_effect = exceptions.BenchmarkError("500")
        with self.assertRaises(exceptions.BenchmarkError):
            await solr_runners.SolrStreamingExpression()(
                client, {"collection": "c", "expr": self.EXPR})
        self.mock_ctx.on_client_request_end.assert_called_once()

    def test_repr(self):
        self.assertEqual(repr(solr_runners.SolrStreamingExpression()),
                         "solr-streaming-expression")


class SolrCreateAliasTests(_RunnerCase):

    async def test_creates_an_alias_over_a_list_of_collections(self):
        client = _make_client()
        result = await solr_runners.SolrCreateAlias()(
            client, {"alias": "logs", "collections": ["logs-1", "logs-2"]})
        params = client.perform_request.call_args.kwargs["params"]
        self.assertEqual(params["action"], "CREATEALIAS")
        self.assertEqual(params["name"], "logs")
        self.assertEqual(params["collections"], "logs-1,logs-2")
        self.assertTrue(result["success"])

    async def test_a_string_of_collections_is_passed_through(self):
        client = _make_client()
        await solr_runners.SolrCreateAlias()(
            client, {"alias": "logs", "collections": "logs-1,logs-2"})
        self.assertEqual(client.perform_request.call_args.kwargs["params"]["collections"],
                         "logs-1,logs-2")

    async def test_missing_alias_or_collections_is_a_data_error(self):
        for params in ({"collections": ["c"]}, {"alias": "a"}, {}):
            with self.assertRaises(exceptions.DataError):
                await solr_runners.SolrCreateAlias()(_make_client(), params)

    def test_repr(self):
        self.assertEqual(repr(solr_runners.SolrCreateAlias()), "solr-create-alias")


class SolrDeleteAliasTests(_RunnerCase):

    async def test_deletes_the_alias(self):
        client = _make_client()
        result = await solr_runners.SolrDeleteAlias()(client, {"alias": "logs"})
        params = client.perform_request.call_args.kwargs["params"]
        self.assertEqual(params, {"action": "DELETEALIAS", "name": "logs"})
        self.assertTrue(result["success"])

    async def test_missing_alias_is_tolerated_by_default(self):
        # OSB's setup shape is delete-then-create, which needs the delete idempotent.
        client = _make_client()
        client.perform_request.side_effect = exceptions.BenchmarkError("no such alias")
        result = await solr_runners.SolrDeleteAlias()(client, {"alias": "logs"})
        self.assertTrue(result["success"])

    async def test_ignore_missing_false_propagates_the_error(self):
        client = _make_client()
        client.perform_request.side_effect = exceptions.BenchmarkError("no such alias")
        with self.assertRaises(exceptions.BenchmarkError):
            await solr_runners.SolrDeleteAlias()(
                client, {"alias": "logs", "ignore-missing": False})

    async def test_no_alias_named_is_a_data_error(self):
        with self.assertRaises(exceptions.DataError):
            await solr_runners.SolrDeleteAlias()(_make_client(), {})

    def test_repr(self):
        self.assertEqual(repr(solr_runners.SolrDeleteAlias()), "solr-delete-alias")


def _colstatus(*running, unknown=False, segments=("_0",)):
    """A COLSTATUS answer with one shard per entry of ``running`` (the merges it runs)."""
    shards = {f"shard{i}": {"leader": {"segInfos": {"runningMerges": {f"_m{n}": {} for n in range(count)},
                                                    "segments": {name: {} for name in segments}}}}
              for i, count in enumerate(running)}
    if unknown:
        shards["shard-x"] = {"leader": {}}
    return {"responseHeader": {"status": 0}, "c": {"shards": shards}}


def _cluster(*followers, live=("a:8983_solr",)):
    """A CLUSTERSTATUS answer: one shard with a leader and a follower per entry of ``followers`` (type, state)."""
    replicas = {"leader": {"core": "c_leader", "leader": "true", "type": "NRT", "state": "active", "node_name": live[0]}}
    for i, (kind, state) in enumerate(followers):
        node = live[-1]
        replicas[f"r{i}"] = {"core": f"c_copy{i}", "type": kind, "state": state, "node_name": node,
                             "base_url": f"http://{node.rsplit('_', 1)[0]}/solr"}
    return {"cluster": {"live_nodes": list(live), "collections": {"c": {"shards": {"shard1": {"replicas": replicas}}}}}}


class _OutOfAnswers(BaseException):
    """Not an Exception: the runner would take it for a failed poll and ask again until its deadline."""


class SolrWaitForMergesTests(_RunnerCase):
    async def _run(self, *answers, cluster=None, followers=(), **params):
        """``answers`` are those of COLSTATUS, ``followers`` those of the segments of the replicas that do not lead."""
        client = _make_client()
        colstatus, segments = list(answers), list(followers)
        polls, asked = [], []

        async def perform_request(method, path, **kwargs):
            if path.endswith("/admin/segments"):
                asked.append((path, kwargs.get("base_url")))
                return segments.pop(0)
            if kwargs["params"]["action"] == "CLUSTERSTATUS":
                return cluster or _cluster()
            polls.append(mock.call(method, path, **kwargs))
            if not colstatus:
                raise _OutOfAnswers()
            answer = colstatus.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        client.perform_request = perform_request
        result = await solr_runners.SolrWaitForMerges()(client, {"retry-wait-period": 0, "confirm-wait-period": 0, **params})
        request = mock.Mock(await_count=len(polls), await_args=polls[-1] if polls else None, followers=asked)
        return result, request

    def test_counts_merges_of_every_shard(self):
        running, unknown, segments = solr_runners._running_merges(_colstatus(2, 1))
        self.assertEqual((running, unknown, len(segments)), (3, False, 2))

    async def test_asks_colstatus_for_segments(self):
        _, request = await self._run(_colstatus(0), _colstatus(0))
        self.assertEqual(request.await_args.args, ("GET", "/solr/admin/collections"))
        self.assertEqual(request.await_args.kwargs["params"]["action"], "COLSTATUS")
        self.assertEqual(request.await_args.kwargs["params"]["segments"], "true")

    async def test_waits_while_a_merge_runs_and_confirms_the_quiet(self):
        result, request = await self._run(_colstatus(1), _colstatus(0), _colstatus(0))
        self.assertTrue(result["success"])
        self.assertEqual(request.await_count, 3)

    async def test_new_segments_between_the_quiet_polls_are_not_an_answer(self):
        result, request = await self._run(_colstatus(0), _colstatus(0, segments=("_1",)), _colstatus(0, segments=("_1",)))
        self.assertTrue(result["success"])
        self.assertEqual(request.await_count, 3)

    async def test_a_shard_that_cannot_be_asked_is_not_quiet(self):
        result, request = await self._run(_colstatus(0, unknown=True), _colstatus(0), _colstatus(0))
        self.assertTrue(result["success"])
        self.assertEqual(request.await_count, 3)

    async def test_a_failed_poll_is_asked_again(self):
        result, request = await self._run(RuntimeError("restarting"), _colstatus(0), _colstatus(0))
        self.assertTrue(result["success"])
        self.assertEqual(request.await_count, 3)

    async def test_fails_when_the_wait_runs_out_and_says_why(self):
        result, _ = await self._run(_colstatus(1), **{"max-wait-seconds": 0})
        self.assertFalse(result["success"])
        self.assertIn("1 merges running", result["error-description"])

    async def test_a_quiet_poll_at_the_deadline_is_still_confirmed(self):
        result, request = await self._run(_colstatus(0), _colstatus(0), **{"max-wait-seconds": 0})
        self.assertTrue(result["success"])
        self.assertEqual(request.await_count, 2)

    async def test_the_deadline_allows_one_confirmation_only(self):
        result, request = await self._run(_colstatus(0), _colstatus(0, segments=("_1",)), **{"max-wait-seconds": 0})
        self.assertFalse(result["success"])
        self.assertEqual(request.await_count, 2)

    async def test_a_refused_user_is_not_asked_again(self):
        for status in (401, 403):
            with self.assertRaises(SolrError):
                await self._run(SolrError(status, "refused"))

    async def test_waits_for_the_merges_of_a_follower(self):
        busy, idle = {"runningMerges": {"_m": {}}, "segments": {}}, {"segments": {}}
        result, request = await self._run(_colstatus(0), _colstatus(0), _colstatus(0), cluster=_cluster(("NRT", "active")),
                                          followers=(busy, idle, idle))
        self.assertTrue(result["success"])
        self.assertEqual(request.await_count, 3)
        # one node is asked at the address the run uses
        self.assertEqual(request.followers[0], ("/solr/c_copy0/admin/segments", None))

    async def test_a_follower_on_another_node_is_asked_there(self):
        _, request = await self._run(_colstatus(0), _colstatus(0),
                                     cluster=_cluster(("NRT", "active"), live=("a:8983_solr", "b:8983_solr")),
                                     followers=({}, {}))
        self.assertEqual(request.followers[0][1], "http://b:8983")

    async def test_replicas_that_do_not_merge_or_serve_are_not_asked(self):
        result, request = await self._run(_colstatus(0), _colstatus(0),
                                          cluster=_cluster(("TLOG", "active"), ("PULL", "active"), ("NRT", "down")))
        self.assertTrue(result["success"])
        self.assertEqual(request.followers, [])

    async def test_a_recovering_follower_is_waited_for(self):
        result, _ = await self._run(_colstatus(0), cluster=_cluster(("NRT", "recovering")), **{"max-wait-seconds": 0})
        self.assertFalse(result["success"])

    def test_repr(self):
        self.assertEqual(repr(solr_runners.SolrWaitForMerges()), "solr-wait-for-merges")


class SolrEngineTests(TestCase):
    """The engine contract: what Solr registers, what it refuses, and that built-in runners stay in use."""

    def setUp(self):
        from osbenchmark.database import get_engine
        self.engine = get_engine("solr")

    def test_solr_is_registered(self):
        from osbenchmark.database import registered_engines
        self.assertIn("solr", registered_engines())

    def test_registers_the_solr_native_operations(self):
        registered = self.engine.runners()
        for name, expected in (("streaming-expression", "solr-streaming-expression"),
                               ("create-alias", "solr-create-alias"),
                               ("delete-alias", "solr-delete-alias"),
                               ("wait-for-merges", "solr-wait-for-merges")):
            self.assertIn(expected, repr(registered[name]), name)

    def test_the_solr_native_names_are_not_opensearch_operation_types(self):
        # These add capability rather than override behaviour: no built-in runner is shadowed.
        from osbenchmark import workload
        for name in ("streaming-expression", "create-alias", "delete-alias", "wait-for-merges"):
            with self.assertRaises(KeyError, msg=name):
                workload.OperationType.from_hyphenated_string(name)

    def test_pipeline_operations_become_no_ops(self):
        from osbenchmark import workload
        registered = self.engine.runners()
        for op in (workload.OperationType.PutPipeline, workload.OperationType.DeletePipeline,
                   workload.OperationType.CreateSearchPipeline, workload.OperationType.PutSettings):
            self.assertIn("solr-noop", repr(registered[op]), str(op))

    def test_clients_are_solr_clients(self):
        from osbenchmark.database.clients.solr.client import SolrClient
        hosts = [{"host": "h", "port": 8983}]
        self.assertIsInstance(self.engine.create_client(hosts, {}), SolrClient)
        self.assertIsInstance(self.engine.create_async_client(hosts, {}, mock.Mock()), SolrClient)

    def test_wait_for_rest_layer_delegates_to_the_node_probe(self):
        client = mock.Mock()
        client.is_reachable.return_value = True
        self.assertTrue(self.engine.wait_for_rest_layer(client, max_attempts=2))

    def test_cluster_info_comes_from_the_client(self):
        client = mock.Mock()
        client.info.return_value = {"version": {"number": "10.1.0", "distribution": "solr"}}
        self.assertEqual(self.engine.cluster_info(client)["version"]["number"], "10.1.0")


class SolrWorkloadDialectTests(TestCase):
    """A workload written for Solr is read as it is: Solr's names are mapped to the ones OSB knows."""

    def setUp(self):
        from osbenchmark.database import get_engine
        self.engine = get_engine("solr")

    def test_collections_are_read_as_indices(self):
        spec = {"collections": [{"name": "geonames", "configset-path": "configsets/geonames"}]}
        result = self.engine.normalize_workload_specification(spec, "/w")
        self.assertNotIn("collections", result)
        self.assertEqual(result["indices"], [{"name": "geonames"}])

    def test_indices_are_left_alone(self):
        spec = {"indices": [{"name": "a", "body": "a.json"}]}
        self.assertEqual(self.engine.normalize_workload_specification(spec, "/w"), {"indices": [{"name": "a", "body": "a.json"}]})

    def test_operation_types_are_mapped_wherever_they_appear(self):
        spec = {
            "operations": [{"name": "i", "operation-type": "bulk-index"}, {"name": "s", "operation-type": "search"}],
            "test_procedures": [{"schedule": [{"operation": {"operation-type": "commit"}},
                                              {"parallel": {"tasks": [{"operation": {"operation-type": "optimize"}}]}},
                                              {"operation": {"operation-type": "create-collection", "collection": "c"}}]}]}
        result = self.engine.normalize_workload_specification(spec, "/w")
        self.assertEqual([o["operation-type"] for o in result["operations"]], ["bulk", "search"])
        types = [s.get("operation", {}).get("operation-type") for s in result["test_procedures"][0]["schedule"]]
        self.assertEqual(types, ["refresh", None, "create-collection"])
        self.assertEqual(result["test_procedures"][0]["schedule"][1]["parallel"]["tasks"][0]["operation"]["operation-type"],
                         "force-merge")

    def test_every_mapped_type_is_a_built_in_operation_type(self):
        from osbenchmark import workload
        # a type of the engine's own ("solr-...") is registered as a runner, so it is not a built-in one
        own = {t for t in self.engine.OPERATION_TYPE_ALIASES.values() if t.startswith("solr-")}
        for built_in in set(self.engine.OPERATION_TYPE_ALIASES.values()) - own:
            workload.OperationType.from_hyphenated_string(built_in)
        self.assertTrue(own <= set(self.engine.runners()))

    def test_the_default_engine_leaves_a_workload_unchanged(self):
        from osbenchmark.database import get_engine
        spec = {"collections": [{"name": "x"}], "operations": [{"operation-type": "bulk-index"}]}
        self.assertEqual(get_engine("opensearch").normalize_workload_specification(dict(spec), "/w"), spec)

    def test_a_named_collection_is_also_the_index_of_the_operation(self):
        spec = {"operations": [{"operation-type": "commit", "collection": "c"},
                               {"operation-type": "search", "collection": "c"}]}
        result = self.engine.normalize_workload_specification(spec, "/w")
        self.assertEqual(result["operations"][0]["index"], "c")
        self.assertEqual(result["operations"][1]["index"], "c")

    def test_a_configset_path_is_made_absolute_from_the_workload_directory(self):
        spec = {"operations": [{"operation-type": "create-collection", "configset-path": "configsets/g"},
                               {"operation-type": "create-collection", "configset-path": "/abs/c"}]}
        result = self.engine.normalize_workload_specification(spec, "/w/geonames")
        self.assertEqual(result["operations"][0]["configset-path"], "/w/geonames/configsets/g")
        self.assertEqual(result["operations"][1]["configset-path"], "/abs/c")
        self.assertEqual(result["operations"][0]["operation-type"], "create-collection")


class WorkloadCollectionsTests(TestCase):
    """Python code of a Solr workload reads ``workload.collections``; OSB's workload object has ``indices``."""

    def test_collections_are_the_indices_of_the_workload(self):
        from osbenchmark import workload
        from osbenchmark.database import get_engine
        get_engine("solr")
        indices = [workload.Index(name="geonames", body={}, types=[])]
        loaded = workload.Workload(name="w", description="d", indices=indices)
        self.assertEqual([c.name for c in loaded.collections], ["geonames"])

    def test_the_property_is_read_only(self):
        from osbenchmark import workload
        loaded = workload.Workload(name="w", description="d", indices=[])
        with self.assertRaises(AttributeError):
            loaded.collections = []


class ShapedDocumentsKeepTheirShapeTests(IsolatedAsyncioTestCase):
    """The client flattened documents already shaped for Solr, and dropped lists of objects: nested lost all its answers."""

    async def test_child_documents_and_atomic_updates_reach_solr_as_shaped(self):
        from osbenchmark.client import RequestContextHolder
        from osbenchmark.database.clients.solr.client import SolrClient
        from osbenchmark.worker_coordinator.runners.solr import SolrBulkIndex
        c = SolrClient([{"host": "localhost", "port": 1}], {})
        c._request = mock.AsyncMock(return_value={})
        body = '{"index": {"_index": "c", "_id": "1"}}\n{"tag": ["a"], "answers": [{"id": "1_a", "user": "u"}]}\n'
        async with RequestContextHolder().new_request_context():
            await SolrBulkIndex()(c, {"body": body, "action-metadata-present": True, "bulk-size": 1, "unit": "docs"})
        sent = c._request.call_args.kwargs["json_body"]
        self.assertEqual([{"tag": ["a"], "answers": [{"id": "1_a", "user": "u"}], "id": "1"}], sent)

    async def test_the_update_handler_of_the_operation_is_used(self):
        from osbenchmark.client import RequestContextHolder
        from osbenchmark.database.clients.solr.client import SolrClient
        from osbenchmark.worker_coordinator.runners.solr import SolrBulkIndex
        c = SolrClient([{"host": "localhost", "port": 1}], {})
        c._request = mock.AsyncMock(return_value={})
        body = '{"index": {"_index": "c", "_id": "1"}}\n{"a": {"b": 1}}\n'
        async with RequestContextHolder().new_request_context():
            await SolrBulkIndex()(c, {"body": body, "action-metadata-present": True, "bulk-size": 1, "unit": "docs",
                                      "update-handler": "update/json/docs"})
        self.assertEqual("/solr/c/update/json/docs", c._request.call_args.args[1])
        self.assertEqual({"commitWithin": 1000}, c._request.call_args.kwargs["params"])

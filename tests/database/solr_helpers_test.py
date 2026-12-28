# Copyright OpenSearch Contributors
# SPDX-License-Identifier: Apache-2.0
"""Tests for the Apache Solr helpers."""
# pylint: disable=protected-access,import-outside-toplevel

import json
from unittest import TestCase, mock

from osbenchmark.database.clients.solr import helpers


SELECT_RESPONSE = {
    "responseHeader": {"zkConnected": True, "status": 0, "QTime": 4,
                       "params": {"q": "title:doc", "fl": "id,title,score", "rows": "2"}},
    "response": {"numFound": 55, "start": 0, "maxScore": 1.7403748, "numFoundExact": True,
                 "docs": [{"title": ["doc 0"], "id": "d0", "score": 1.7403748},
                          {"title": ["doc 1"], "id": "d1", "score": 1.7403748}]},
}

CLUSTER_STATUS = {
    "responseHeader": {"status": 0, "QTime": 1},
    "cluster": {
        "live_nodes": ["172.17.0.2:8983_solr"],
        "collections": {
            "osbsolr": {
                "configName": "_default", "nrtReplicas": 1, "replicationFactor": 1,
                "router": {"name": "compositeId"},
                "shards": {"shard1": {"range": "80000000-7fffffff",
                                      "replicas": {"core_node2": {
                                          "core": "osbsolr_shard1_replica_n1",
                                          "node_name": "172.17.0.2:8983_solr",
                                          "type": "NRT", "state": "active", "leader": "true"}},
                                      "state": "active", "health": "GREEN"}},
                "health": "GREEN",
            }
        },
        "properties": {}, "roles": {},
    },
}

METRICS_TEXT = """# HELP solr_client_request_async_permits Async permits
# TYPE solr_client_request_async_permits gauge
solr_client_request_async_permits{otel_scope_name="org.apache.solr",state="available"} 1000.0
solr_client_request_async_permits{otel_scope_name="org.apache.solr",state="max"} 1000.0
solr_client_request_duration_milliseconds_bucket{otel_scope_name="org.apache.solr",le="0.0"} 0
solr_jvm_memory_used_bytes 1.234E8
"""


class ParseBulkBodyTests(TestCase):
    """OSB hands runners OpenSearch NDJSON; Solr wants documents."""

    def test_none_and_empty(self):
        self.assertEqual(helpers.parse_bulk_body(None), [])
        self.assertEqual(helpers.parse_bulk_body(""), [])
        self.assertEqual(helpers.parse_bulk_body([]), [])

    def test_action_and_source_pairs_from_one_string(self):
        body = '{"index":{"_id":"1"}}\n{"a":1}\n{"index":{"_id":"2"}}\n{"a":2}\n'
        self.assertEqual(helpers.parse_bulk_body(body),
                         [{"a": 1, "id": "1"}, {"a": 2, "id": "2"}])

    def test_list_of_lines(self):
        body = ['{"index":{"_id":"1"}}', '{"a":1}']
        self.assertEqual(helpers.parse_bulk_body(body), [{"a": 1, "id": "1"}])

    def test_list_of_multiline_elements(self):
        # OSB's bulk param source produces this shape: one element per document pair.
        body = ['{"index":{"_id":"1"}}\n{"a":1}', '{"index":{"_id":"2"}}\n{"a":2}']
        self.assertEqual(len(helpers.parse_bulk_body(body)), 2)

    def test_bytes_body(self):
        self.assertEqual(helpers.parse_bulk_body(b'{"index":{"_id":"1"}}\n{"a":1}'),
                         [{"a": 1, "id": "1"}])

    def test_list_of_dicts(self):
        body = [{"index": {"_id": "1"}}, {"a": 1}]
        self.assertEqual(helpers.parse_bulk_body(body), [{"a": 1, "id": "1"}])

    def test_bare_documents_without_action_lines(self):
        self.assertEqual(helpers.parse_bulk_body('{"a":1}\n{"a":2}'), [{"a": 1}, {"a": 2}])

    def test_delete_action_has_no_source_line(self):
        body = '{"delete":{"_id":"gone"}}\n{"index":{"_id":"2"}}\n{"a":2}'
        self.assertEqual(helpers.parse_bulk_body(body), [{"a": 2, "id": "2"}])

    def test_source_id_wins_over_action_id(self):
        body = '{"index":{"_id":"from-action"}}\n{"id":"from-source","a":1}'
        self.assertEqual(helpers.parse_bulk_body(body)[0]["id"], "from-source")

    def test_create_and_update_actions_recognised(self):
        for action in ("create", "update"):
            docs = helpers.parse_bulk_body('{"%s":{"_id":"1"}}\n{"a":1}' % action)
            self.assertEqual(docs, [{"a": 1, "id": "1"}], action)

    def test_unparseable_line_is_skipped_not_fatal(self):
        body = 'not json\n{"index":{"_id":"1"}}\n{"a":1}'
        self.assertEqual(helpers.parse_bulk_body(body), [{"a": 1, "id": "1"}])

    def test_non_dict_json_line_is_skipped(self):
        self.assertEqual(helpers.parse_bulk_body('[1,2]\n{"a":1}'), [{"a": 1}])

    def test_action_without_id_leaves_id_unset(self):
        docs = helpers.parse_bulk_body('{"index":{}}\n{"a":1}')
        self.assertEqual(docs, [{"a": 1}])

    def test_blank_lines_ignored(self):
        self.assertEqual(helpers.parse_bulk_body('\n\n{"a":1}\n\n'), [{"a": 1}])


class ToSolrDocumentsTests(TestCase):

    def test_underscore_id_is_renamed(self):
        self.assertEqual(helpers.to_solr_documents([{"_id": "1", "a": 1}]),
                         [{"id": "1", "a": 1}])

    def test_existing_id_is_kept_and_underscore_id_not_promoted(self):
        out = helpers.to_solr_documents([{"id": "keep", "_id": "other"}])
        self.assertEqual(out[0]["id"], "keep")

    def test_nested_object_is_flattened(self):
        self.assertEqual(helpers.to_solr_documents([{"process": {"name": "x"}}]),
                         [{"process_name": "x"}])

    def test_custom_id_field(self):
        self.assertEqual(helpers.to_solr_documents([{"_id": "1"}], id_field="key"),
                         [{"key": "1"}])

    def test_empty_list(self):
        self.assertEqual(helpers.to_solr_documents([]), [])


class FlattenDocumentTests(TestCase):

    def test_dotted_key_becomes_underscored(self):
        # A dotted name is not a legal field reference in every Solr query parser.
        self.assertEqual(helpers.flatten_document({"a.b": 1}), {"a_b": 1})

    def test_deeply_nested(self):
        self.assertEqual(helpers.flatten_document({"a": {"b": {"c": 1}}}), {"a_b_c": 1})

    def test_scalar_list_is_kept_for_multivalued_field(self):
        self.assertEqual(helpers.flatten_document({"tags": ["x", "y"]}), {"tags": ["x", "y"]})

    def test_empty_list_is_kept(self):
        self.assertEqual(helpers.flatten_document({"tags": []}), {"tags": []})

    def test_list_of_objects_is_dropped_not_guessed(self):
        self.assertEqual(helpers.flatten_document({"kids": [{"a": 1}], "keep": 2}), {"keep": 2})

    def test_none_value_is_kept(self):
        self.assertEqual(helpers.flatten_document({"a": None}), {"a": None})

    def test_empty_nested_object_contributes_nothing(self):
        self.assertEqual(helpers.flatten_document({"a": {}, "b": 1}), {"b": 1})


class BulkResponseTests(TestCase):

    def test_success_shape_matches_bulk_api(self):
        r = helpers.bulk_response(3, 12)
        self.assertFalse(r["errors"])
        self.assertEqual(r["took"], 12)
        self.assertEqual(len(r["items"]), 3)
        self.assertEqual(r["items"][0]["index"]["status"], 200)

    def test_error_marks_every_item_failed(self):
        r = helpers.bulk_response(2, 5, error="boom")
        self.assertTrue(r["errors"])
        self.assertEqual([i["index"]["status"] for i in r["items"]], [500, 500])
        self.assertEqual(r["items"][0]["index"]["error"]["reason"], "boom")

    def test_zero_documents(self):
        self.assertEqual(helpers.bulk_response(0, 0)["items"], [])


class ToSearchResponseTests(TestCase):

    def test_live_capture_translates_to_search_shape(self):
        r = helpers.to_search_response(SELECT_RESPONSE, took_ms=7)
        self.assertEqual(r["hits"]["total"], {"value": 55, "relation": "eq"})
        self.assertEqual(len(r["hits"]["hits"]), 2)
        self.assertEqual(r["hits"]["hits"][0]["_id"], "d0")
        self.assertEqual(r["took"], 7)
        self.assertFalse(r["timed_out"])

    def test_multivalued_field_is_passed_through_as_a_list(self):
        # Solr really does answer ["doc 0"] here; flattening it would report a value
        # the index does not hold.
        r = helpers.to_search_response(SELECT_RESPONSE)
        self.assertEqual(r["hits"]["hits"][0]["_source"]["title"], ["doc 0"])

    def test_took_defaults_to_qtime(self):
        self.assertEqual(helpers.to_search_response(SELECT_RESPONSE)["took"], 4)

    def test_score_is_carried(self):
        r = helpers.to_search_response(SELECT_RESPONSE)
        self.assertAlmostEqual(r["hits"]["hits"][0]["_score"], 1.7403748)

    def test_version_field_is_stripped_from_source(self):
        body = {"response": {"numFound": 1, "docs": [{"id": "1", "_version_": 17, "a": 2}]}}
        source = helpers.to_search_response(body)["hits"]["hits"][0]["_source"]
        self.assertNotIn("_version_", source)
        self.assertEqual(source["a"], 2)

    def test_partial_results_maps_to_timed_out(self):
        body = {"responseHeader": {"partialResults": True}, "response": {"numFound": 0, "docs": []}}
        self.assertTrue(helpers.to_search_response(body)["timed_out"])

    def test_empty_response(self):
        r = helpers.to_search_response({})
        self.assertEqual(r["hits"]["total"]["value"], 0)
        self.assertEqual(r["hits"]["hits"], [])

    def test_json_facet_payload_is_passed_through(self):
        body = {"responseHeader": {"QTime": 9}, "response": {"numFound": 55, "docs": []},
                "facets": {"count": 55, "n": 1225.0}}
        self.assertEqual(helpers.to_search_response(body)["facets"], {"count": 55, "n": 1225.0})

    def test_cursor_mark_is_passed_through_for_deep_paging(self):
        body = {"response": {"numFound": 1, "docs": []}, "nextCursorMark": "AoEpZDA="}
        self.assertEqual(helpers.to_search_response(body)["nextCursorMark"], "AoEpZDA=")

    def test_grouped_and_stats_passed_through(self):
        body = {"response": {"numFound": 0, "docs": []}, "grouped": {"g": {}}, "stats": {"s": {}}}
        out = helpers.to_search_response(body)
        self.assertIn("grouped", out)
        self.assertIn("stats", out)

    def test_absent_passthrough_keys_are_not_invented(self):
        out = helpers.to_search_response(SELECT_RESPONSE)
        for key in ("facets", "grouped", "nextCursorMark", "stats"):
            self.assertNotIn(key, out)


class ToClusterHealthTests(TestCase):
    def test_all_active_is_green(self):
        h = helpers.to_cluster_health(CLUSTER_STATUS, index="osbsolr")
        self.assertEqual(h["status"], "green")
        self.assertEqual(h["active_shards"], 1)
        self.assertEqual(h["number_of_nodes"], 1)
        self.assertEqual(h["relocating_shards"], 0)
        self.assertEqual(h["unassigned_shards"], 0)

    def test_no_replicas_at_all_is_red(self):
        self.assertEqual(helpers.to_cluster_health({"cluster": {"collections": {}}})["status"], "red")

    def test_one_of_two_active_is_yellow(self):
        status = {"cluster": {"live_nodes": ["n1"], "collections": {"c": {"shards": {"s": {
            "replicas": {"r1": {"state": "active"}, "r2": {"state": "down"}}}}}}}}
        h = helpers.to_cluster_health(status)
        self.assertEqual(h["status"], "yellow")
        self.assertEqual(h["unassigned_shards"], 1)

    def test_recovering_counts_as_initializing(self):
        status = {"cluster": {"collections": {"c": {"shards": {"s": {
            "replicas": {"r": {"state": "recovering"}}}}}}}}
        h = helpers.to_cluster_health(status)
        self.assertEqual(h["status"], "red")
        self.assertEqual(h["initializing_shards"], 1)

    def test_unknown_collection_is_red_rather_than_green(self):
        self.assertEqual(helpers.to_cluster_health(CLUSTER_STATUS, index="missing")["status"], "red")

    def test_all_collections_when_no_index_named(self):
        status = {"cluster": {"live_nodes": ["n"], "collections": {
            "a": {"shards": {"s": {"replicas": {"r": {"state": "active"}}}}},
            "b": {"shards": {"s": {"replicas": {"r": {"state": "active"}}}}}}}}
        self.assertEqual(helpers.to_cluster_health(status)["active_shards"], 2)

    def test_underscore_all_means_every_collection(self):
        self.assertEqual(helpers.to_cluster_health(CLUSTER_STATUS, index="_all")["status"], "green")

    def test_state_comparison_is_case_insensitive(self):
        status = {"cluster": {"collections": {"c": {"shards": {"s": {
            "replicas": {"r": {"state": "ACTIVE"}}}}}}}}
        self.assertEqual(helpers.to_cluster_health(status)["status"], "green")


class ParsePrometheusTextTests(TestCase):
    def test_parses_live_capture(self):
        out = helpers.parse_prometheus_text(METRICS_TEXT)
        self.assertEqual(len(out), 4)
        self.assertEqual(out['solr_jvm_memory_used_bytes'], 1.234e8)

    def test_labels_are_kept_so_two_series_do_not_collide(self):
        out = helpers.parse_prometheus_text(METRICS_TEXT)
        self.assertEqual(
            out['solr_client_request_async_permits{otel_scope_name="org.apache.solr",state="available"}'],
            1000.0)
        self.assertEqual(
            out['solr_client_request_async_permits{otel_scope_name="org.apache.solr",state="max"}'],
            1000.0)

    def test_comments_and_blank_lines_skipped(self):
        self.assertEqual(helpers.parse_prometheus_text("# HELP x\n# TYPE x gauge\n\n"), {})

    def test_non_numeric_value_is_skipped_not_fatal(self):
        self.assertEqual(helpers.parse_prometheus_text("a NaN-ish\nb 1"), {"b": 1.0})

    def test_nan_and_inf_are_parsed_as_floats(self):
        out = helpers.parse_prometheus_text("a NaN\nb +Inf")
        self.assertNotEqual(out["a"], out["a"])  # NaN
        self.assertEqual(out["b"], float("inf"))

    def test_line_with_no_space_is_skipped(self):
        self.assertEqual(helpers.parse_prometheus_text("garbage"), {})

    def test_empty_text(self):
        self.assertEqual(helpers.parse_prometheus_text(""), {})

    def test_no_merge_running_series_in_a_live_solr_11_capture(self):
        out = helpers.parse_prometheus_text(METRICS_TEXT)
        self.assertEqual([k for k in out if "merge" in k.lower() and "running" in k.lower()], [])


class SplitQueryAndParamsTests(TestCase):

    def test_empty_body_matches_all(self):
        self.assertEqual(helpers.split_query_and_params({}), ("*:*", {}))
        self.assertEqual(helpers.split_query_and_params(None), ("*:*", {}))

    def test_json_request_api_query_string(self):
        q, params = helpers.split_query_and_params({"query": "title:x"})
        self.assertEqual(q, "title:x")
        self.assertEqual(params, {})

    def test_classic_params(self):
        q, params = helpers.split_query_and_params({"q": "title:x", "fq": ["a:1"], "rows": 5})
        self.assertEqual(q, "title:x")
        self.assertEqual(params["fq"], ["a:1"])
        self.assertEqual(params["rows"], 5)

    def test_filter_becomes_fq(self):
        _, params = helpers.split_query_and_params({"query": "*:*", "filter": ["a:1", "b:2"]})
        self.assertEqual(params["fq"], ["a:1", "b:2"])

    def test_limit_becomes_rows(self):
        _, params = helpers.split_query_and_params({"query": "*:*", "limit": 3})
        self.assertEqual(params["rows"], 3)

    def test_explicit_rows_wins_over_limit(self):
        _, params = helpers.split_query_and_params({"query": "*:*", "limit": 3, "rows": 9})
        self.assertEqual(params["rows"], 9)

    def test_params_block_is_merged(self):
        _, params = helpers.split_query_and_params({"query": "*:*", "params": {"df": "title"}})
        self.assertEqual(params["df"], "title")

    def test_a_facet_block_goes_to_json_facet_not_facet(self):
        body = {"query": "*:*", "limit": 0,
                "facet": {"kinds": {"type": "terms", "field": "event_type"}}}
        _, params = helpers.split_query_and_params(body)
        self.assertEqual(params["json.facet"],
                         {"kinds": {"type": "terms", "field": "event_type"}})
        self.assertNotIn("facet", params)

    def test_a_boolean_facet_flag_stays_on_facet(self):
        for value in ("true", True):
            _, params = helpers.split_query_and_params({"query": "*:*", "facet": value})
            self.assertEqual(params["facet"], value)
            self.assertNotIn("json.facet", params)

    def test_an_explicit_json_facet_wins_over_a_facet_block(self):
        body = {"query": "*:*", "json.facet": {"a": "sum(x)"},
                "facet": {"b": {"type": "terms", "field": "y"}}}
        _, params = helpers.split_query_and_params(body)
        self.assertEqual(params["json.facet"], {"a": "sum(x)"})

    def test_metric_and_nested_facet_blocks_are_carried_whole(self):
        body = {"query": "*:*", "limit": 1,
                "facet": {"avg_price": "avg(price)",
                          "prices": {"type": "terms", "field": "product_id"}}}
        _, params = helpers.split_query_and_params(body)
        self.assertEqual(params["json.facet"]["avg_price"], "avg(price)")
        self.assertEqual(params["json.facet"]["prices"]["field"], "product_id")

    def test_fields_is_the_json_request_api_spelling_of_fl(self):
        _, params = helpers.split_query_and_params({"query": "*:*", "fields": "id,price"})
        self.assertEqual(params["fl"], "id,price")

    def test_explicit_fl_wins_over_fields(self):
        _, params = helpers.split_query_and_params({"query": "*:*", "fl": "id", "fields": "price"})
        self.assertEqual(params["fl"], "id")

    def test_solr_keys_are_carried(self):
        body = {"query": "*:*", "sort": "id asc", "start": 10, "fl": "id",
                "facet": "true", "json.facet": {"n": "sum(x)"}, "cursorMark": "*"}
        _, params = helpers.split_query_and_params(body)
        for key in ("sort", "start", "fl", "facet", "json.facet", "cursorMark"):
            self.assertIn(key, params)

class WaitForSolrTests(TestCase):

    def test_returns_true_on_first_success(self):
        client = mock.Mock()
        client.is_reachable.return_value = True
        self.assertTrue(helpers.wait_for_solr(client, max_attempts=3))
        self.assertEqual(client.is_reachable.call_count, 1)

    def test_retries_then_succeeds(self):
        client = mock.Mock()
        client.is_reachable.side_effect = [False, False, True]
        with mock.patch("osbenchmark.database.clients.solr.helpers.time.sleep"):
            self.assertTrue(helpers.wait_for_solr(client, max_attempts=5))
        self.assertEqual(client.is_reachable.call_count, 3)

    def test_gives_up_after_max_attempts(self):
        client = mock.Mock()
        client.is_reachable.return_value = False
        with mock.patch("osbenchmark.database.clients.solr.helpers.time.sleep"):
            self.assertFalse(helpers.wait_for_solr(client, max_attempts=2))
        self.assertEqual(client.is_reachable.call_count, 2)

    def test_exception_is_treated_as_not_ready(self):
        client = mock.Mock()
        client.is_reachable.side_effect = [ConnectionError("refused"), True]
        with mock.patch("osbenchmark.database.clients.solr.helpers.time.sleep"):
            self.assertTrue(helpers.wait_for_solr(client, max_attempts=3))

    def test_backoff_is_bounded(self):
        # A run must not stall for minutes on one unreachable node.
        client = mock.Mock()
        client.is_reachable.return_value = False
        with mock.patch("osbenchmark.database.clients.solr.helpers.time.sleep") as sleep:
            helpers.wait_for_solr(client, max_attempts=12)
        self.assertLessEqual(max(call.args[0] for call in sleep.call_args_list), 3.0)


class RoundTripTests(TestCase):
    """A document that goes in must be findable by the name it went in under."""

    def test_bulk_body_to_solr_document_names(self):
        ndjson = json.dumps({"index": {"_id": "1"}}) + "\n" + json.dumps(
            {"process": {"name": "x"}, "tags": ["a"], "kids": [{"n": 1}]})
        docs = helpers.to_solr_documents(helpers.parse_bulk_body(ndjson))
        self.assertEqual(docs, [{"id": "1", "process_name": "x", "tags": ["a"]}])


class SolrBenchQueryShapeTests(TestCase):
    def test_the_three_shapes_that_actually_occur(self):
        shapes = [
            {"query": "event_time:[2019-11-07T02:28:00Z TO 2019-11-14T02:28:00Z]", "limit": 0,
             "facet": {"categories": {"type": "terms", "field": "event_type"}}},
            {"query": "event_time:[2019-10-12T16:45:00Z TO 2019-10-19T16:45:00Z]",
             "filter": "event_type:purchase", "limit": 0,
             "facet": {"prices": {"type": "range", "field": "price",
                                  "start": 0, "end": 3000, "gap": 10}}},
            {"query": "*:*", "filter": "event_type:purchase", "limit": 1},
        ]
        for body in shapes:
            q, params = helpers.split_query_and_params(body)
            self.assertTrue(q)
            if "facet" in body:
                self.assertIn("json.facet", params)
            if "filter" in body:
                self.assertEqual(params["fq"], body["filter"])
            self.assertEqual(params["rows"], body["limit"])

    def test_a_local_params_filter_is_passed_through_untouched(self):
        fq = "{!join from=user_session to=user_session}event_time:[2019-10-01T00:00:00Z TO 2019-10-02T00:00:00Z]"
        _, params = helpers.split_query_and_params({"query": "*:*", "filter": fq, "limit": 1})
        self.assertEqual(params["fq"], fq)

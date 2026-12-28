# Copyright OpenSearch Contributors
# SPDX-License-Identifier: Apache-2.0

"""Solr runners for OpenSearch Benchmark.

The Solr client provides what OSB's built-in runners call, so there are runners here only for operations that Solr does
differently. An operation that Solr cannot carry out raises instead of reporting success.
"""

import copy
import json
import logging

from osbenchmark import exceptions, workload
from osbenchmark.database.clients.solr import documents
from osbenchmark.database.clients.solr.errors import SolrError
from osbenchmark.database.clients.solr.terms import terms_filter
from osbenchmark.worker_coordinator.runner import BulkIndex, Query, Runner, mandatory, request_context_holder

logger = logging.getLogger(__name__)


class SolrNoOp(Runner):
    """For operations on objects that in Solr are configuration, not run-time objects (ingest and search pipelines,
    settings): there is nothing to create, so the operation is skipped.
    """

    multi_cluster = False

    def __init__(self, name, reason):
        super().__init__()
        self._name = name
        self._reason = reason

    async def __call__(self, solr_client, params):
        request_context_holder.on_client_request_start()
        request_context_holder.on_request_start()
        try:
            logger.debug("Skipping [%s] for Solr: %s", self._name, self._reason)
        finally:
            request_context_holder.on_request_end()
            request_context_holder.on_client_request_end()
        return {"weight": 1, "unit": "ops", "success": True}

    def __repr__(self):
        return f"solr-noop({self._name})"


class SolrStreamingExpression(Runner):
    """Runs a streaming expression against ``/stream``.

    Params: ``collection``, ``expression`` (or ``expr``), ``request-timeout``. The expression is form-encoded. The weight
    is the number of documents ``update`` indexed, in ``docs``; an expression that only reads counts as one operation.
    """

    multi_cluster = False

    async def __call__(self, solr_client, params):
        import urllib.parse  # pylint: disable=import-outside-toplevel

        collection = params.get("collection") or params.get("index")
        if not collection:
            raise exceptions.DataError(
                "A streaming expression needs a collection. Set 'collection' on the operation.")
        expr = params.get("expression") or params.get("expr") or (params.get("body") or {}).get("expr")
        if not expr:
            raise exceptions.DataError(
                "A streaming expression needs an 'expression'. See the workload's "
                "streaming-expression operations for the form.")

        request_context_holder.on_client_request_start()
        try:
            response = await solr_client.perform_request(
                "POST", f"/solr/{collection}/stream",
                body=urllib.parse.urlencode({"expr": expr}),
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                request_timeout=params.get("request-timeout"))
        finally:
            request_context_holder.on_client_request_end()

        docs = ((response or {}).get("result-set") or {}).get("docs") or []
        # the last tuple is the EOF marker, not a result
        tuples = [d for d in docs if "EOF" not in d]
        # the presence of EXCEPTION is what counts: its value can be null
        failed = [d for d in docs if "EXCEPTION" in d]
        if failed:
            reason = next((d["EXCEPTION"] for d in failed if d["EXCEPTION"]),
                          "Solr reported an exception with no message, which is what it "
                          "answers when the 'expr' parameter did not arrive")
            raise SolrError(200, f"Solr streaming expression failed: {reason}")
        written = [d["totalIndexed"] for d in tuples if "totalIndexed" in d]
        if written:
            return {"weight": written[-1], "unit": "docs", "success": True}
        return {"weight": 1, "unit": "ops", "success": True}

    def __repr__(self):
        return "solr-streaming-expression"


class SolrCreateAlias(Runner):
    """Points an alias at one or more collections (``alias``, ``collections``). Searches through the alias reach all of
    them, but updates and commits reach only the first, so indexing has to name a collection.
    """

    multi_cluster = False

    async def __call__(self, solr_client, params):
        alias = params.get("alias")
        collections = params.get("collections")
        if not alias or not collections:
            raise exceptions.DataError(
                "create-alias needs 'alias' and 'collections'.")
        if isinstance(collections, (list, tuple)):
            collections = ",".join(collections)
        request_context_holder.on_client_request_start()
        try:
            await solr_client.perform_request(
                "GET", "/solr/admin/collections",
                params={"action": "CREATEALIAS", "name": alias, "collections": collections})
        finally:
            request_context_holder.on_client_request_end()
        return {"weight": 1, "unit": "ops", "success": True}

    def __repr__(self):
        return "solr-create-alias"


class SolrDeleteAlias(Runner):
    """Removes an alias. A missing alias is not an error unless ``ignore-missing`` is false."""

    multi_cluster = False

    async def __call__(self, solr_client, params):
        alias = params.get("alias")
        if not alias:
            raise exceptions.DataError("delete-alias needs 'alias'.")
        request_context_holder.on_client_request_start()
        try:
            await solr_client.perform_request(
                "GET", "/solr/admin/collections",
                params={"action": "DELETEALIAS", "name": alias})
        except exceptions.BenchmarkError as e:
            if not params.get("ignore-missing", True):
                raise
            logger.info("Alias [%s] not removed (%s); ignore-missing is set.", alias, e)
        finally:
            request_context_holder.on_client_request_end()
        return {"weight": 1, "unit": "ops", "success": True}

    def __repr__(self):
        return "solr-delete-alias"


class SolrWaitForMerges(Runner):
    """Polls until no merge is running on any replica that merges.

    Params: ``retry-wait-period`` (default 2 s), ``max-wait-seconds`` (default 3600 s), ``confirm-wait-period`` (default 1 s),
    ``request-timeout``.

    Solr 10 does not export running merges as a metric. ``COLSTATUS`` with ``segments=true`` gives those of every shard
    leader, from whichever node receives the request. NRT replicas that do not lead merge on their own, so once the leaders
    are quiet each of them is asked for its segments; TLOG and PULL replicas copy the leader's index. It waits for every
    collection in the cluster. A replica that cannot be asked, one that is recovering, and a poll that fails keep the wait
    going: the task succeeds only when every one answered that it runs no merge, and fails at ``max-wait-seconds``
    otherwise. A replica that is down serves no search and is not waited for. A finished merge is listed until it ends and
    its segment appears a moment later, so an answer counts only when a second poll also shows no merge and the same
    segments; that second poll is made even when the first one ends at ``max-wait-seconds``.
    """

    multi_cluster = False

    async def __call__(self, solr_client, params):
        import asyncio  # pylint: disable=import-outside-toplevel
        import time  # pylint: disable=import-outside-toplevel

        retry_wait = float(params.get("retry-wait-period", 2.0))
        confirm_wait = float(params.get("confirm-wait-period", 1.0))
        max_wait = float(params.get("max-wait-seconds", 3600))
        timeout = params.get("request-timeout")
        started = time.perf_counter()
        quiet_with = None  # the segments seen by the last poll that showed no merge
        done = overtime = False
        pending = ""

        request_context_holder.on_client_request_start()
        try:
            while True:
                running, unknown, segments = None, True, None
                try:
                    status = await solr_client.perform_request(
                        "GET", "/solr/admin/collections", params={"action": "COLSTATUS", "segments": "true", "wt": "json"},
                        request_timeout=timeout)
                    running, unknown, segments = _running_merges(status)
                    if running == 0 and not unknown:
                        running, unknown, followers = await _follower_merges(solr_client, timeout)
                        segments |= followers
                    pending = f"{running} merges running" + (", not every replica answered" if unknown else "")
                except Exception as e:  # pylint: disable=broad-except
                    # asking again cannot change what the user may do
                    if getattr(e, "status_code", None) in (401, 403):
                        raise
                    # a node that restarts answers a poll with an error; the next poll may answer
                    logger.warning("wait-for-merges: a poll failed (%s), asking again", e)
                    pending = f"the last poll failed: {e}"

                quiet = running == 0 and not unknown
                if quiet and segments == quiet_with:
                    done = True
                    break
                quiet_with = segments if quiet else None
                if time.perf_counter() - started >= max_wait:
                    if overtime or not quiet:
                        break
                    overtime = True
                await asyncio.sleep(confirm_wait if quiet else retry_wait)
        finally:
            request_context_holder.on_client_request_end()
        result = {"weight": 1, "unit": "ops", "success": done}
        if not done:
            result["error-type"] = "wait-for-merges"
            result["error-description"] = f"Gave up after {max_wait:g} s: {pending}."
        return result

    def __repr__(self):
        return "solr-wait-for-merges"


def _running_merges(status):
    """``(merges running on the shard leaders that answered, whether some shard has no answer, the segments seen)``.

    ``COLSTATUS`` leaves ``segInfos`` out when a shard's leader is missing, inactive or could not be asked. Such a shard is
    unknown, which is not the same as having no merge.
    """
    running, unknown, segments = 0, False, set()
    for name, collection in status.items():
        if not isinstance(collection, dict):
            continue
        for shard_name, shard in (collection.get("shards") or {}).items():
            if not isinstance(shard, dict):
                continue
            seg_infos = (shard.get("leader") or {}).get("segInfos")
            if seg_infos is None:
                unknown = True
            else:
                running += len(seg_infos.get("runningMerges") or {})
                segments.update((name, shard_name, segment) for segment in (seg_infos.get("segments") or {}))
    return running, unknown, frozenset(segments)


async def _follower_merges(solr_client, timeout):
    """As ``_running_merges``, for the NRT replicas that do not lead their shard."""
    cluster = (await solr_client.perform_request(
        "GET", "/solr/admin/collections", params={"action": "CLUSTERSTATUS", "wt": "json"},
        request_timeout=timeout)).get("cluster") or {}
    live = cluster.get("live_nodes") or []
    running, unknown, segments = 0, False, set()
    for name, collection in (cluster.get("collections") or {}).items():
        for shard_name, shard in (collection.get("shards") or {}).items():
            for replica in (shard.get("replicas") or {}).values():
                if str(replica.get("leader")).lower() == "true" or replica.get("type", "NRT") != "NRT":
                    continue
                if replica.get("state") == "down" or replica.get("node_name") not in live:
                    continue
                if replica.get("state") != "active":
                    unknown = True
                    continue
                # with one node, ask it at the address the run uses: the one it reports may not be reachable from here
                node = replica["base_url"].rsplit("/solr", 1)[0] if len(live) > 1 else None
                answer = await solr_client.perform_request(
                    "GET", f"/solr/{replica['core']}/admin/segments", params={"wt": "json"},
                    request_timeout=timeout, base_url=node)
                running += len(answer.get("runningMerges") or {})
                segments.update((name, shard_name, replica["core"], segment) for segment in (answer.get("segments") or {}))
    return running, unknown, frozenset(segments)


class SolrCreateCollection(Runner):
    """Creates a collection, uploading its configset first when the operation names a directory.

    Params: ``collection``, ``configset`` (default: the collection name), ``configset-path`` (a directory holding
    ``solrconfig.xml`` and the schema; without it the configset must be on the cluster already), ``num-shards``, ``replication-factor``.
    """

    async def __call__(self, client, params):
        collection = mandatory(params, "collection", self)
        configset = params.get("configset") or collection
        request_context_holder.on_client_request_start()
        try:
            if params.get("configset-path"):
                await client.upload_configset(configset, params["configset-path"])
            await client.indices.create(
                index=collection, params={"configset": configset,
                                          "num-shards": params.get("num-shards", 1),
                                          "replication-factor": params.get("replication-factor", 1)})
        finally:
            request_context_holder.on_client_request_end()
        return {"weight": 1, "unit": "ops", "success": True}

    def __repr__(self, *args, **kwargs):
        return "solr-create-collection"


class SolrDeleteCollection(Runner):
    """Deletes a collection and, unless ``delete-configset`` is false, the configset of the same name (or ``configset``).
    A collection that is not there is not an error (``ignore-missing``, default true)."""

    async def __call__(self, client, params):
        collection = mandatory(params, "collection", self)
        configset = params.get("configset") or collection
        request_context_holder.on_client_request_start()
        try:
            await client.indices.delete(index=collection)
            if params.get("delete-configset", True):
                await client.delete_configset(configset)
        finally:
            request_context_holder.on_client_request_end()
        return {"weight": 1, "unit": "ops", "success": True}

    def __repr__(self, *args, **kwargs):
        return "solr-delete-collection"


class SolrBulkIndex(BulkIndex):
    """The built-in bulk runner, after the documents of the batch have been shaped for Solr.

    The shaping keys are the ones a Solr workload puts on its bulk operation: ``coerce-integer-fields``,
    ``empty-string-fields``, ``geo-point-fields``, ``zoneless-date-fields``, ``epoch-date-fields``.
    """

    async def __call__(self, client, params):
        if params.get("child-chunk"):
            raise exceptions.BenchmarkError("'child-chunk' on a bulk operation is not supported by the Solr engine yet.")
        body = params.get("body")
        if body is not None and params.get("action-metadata-present", True):
            params = dict(params)
            params["body"] = self._shaped(body, params)
        return await super().__call__(client, params)

    @staticmethod
    def _shaped(body, params):
        if isinstance(body, bytes):
            lines = [line.decode("utf-8") for line in body.split(b"\n") if line]
        elif isinstance(body, str):
            lines = [line for line in body.split("\n") if line]
        else:
            lines = list(body)
        zoneless = frozenset(params.get("zoneless-date-fields") or ())
        geo_points = frozenset(params.get("geo-point-fields") or ())
        integers = frozenset(params.get("coerce-integer-fields") or ())
        empty_strings = frozenset(params.get("empty-string-fields") or ())
        targets = []
        out = []
        for position, doc in enumerate(documents.translate_ndjson_stream(lines, params.get("epoch-date-fields"), targets)):
            if zoneless:
                documents.write_zone_into_dates(doc, zoneless)
            if integers:
                documents.coerce_integers(doc, integers)
            if geo_points:
                documents.write_lat_lon_into_geo_points(doc, geo_points)
            documents.drop_empty_strings(doc, empty_strings)
            action = {"_id": doc["id"], "_solr_shaped": True}
            if params.get("update-handler"):
                action["_solr_handler"] = params["update-handler"]
            target = (targets[position] if position < len(targets) else None) or params.get("index")
            if target:
                action["_index"] = target
            out.append(json.dumps({"index": action}))
            out.append(json.dumps(doc))
        return "\n".join(out) + "\n"

    def __repr__(self, *args, **kwargs):
        return "solr-bulk-index"


def _collection_of(params):
    collection = params.get("collection") or params.get("index")
    if not collection or collection == "_all":
        raise exceptions.DataError(
            "The operation needs a collection, and '_all' is not one: Solr cannot search every collection at once.")
    return collection


class SolrPaginatedSearch(Runner):
    """Cursor-paginated search with ``cursorMark``.

    Params: ``collection``, ``q`` (default ``*:*``), ``sort`` (must end in the unique key; default ``id asc``),
    ``pages`` (unbounded when absent), ``results-per-page`` or ``rows`` (default 100), ``fl``, ``fq``,
    ``request-params``. The weight is the number of documents fetched over all pages.
    """

    multi_cluster = False

    async def __call__(self, solr_client, params):
        collection = _collection_of(params)
        max_pages = params.get("pages")
        query = {"q": params.get("q", "*:*"), "wt": "json", "sort": params.get("sort", "id asc"),
                 "rows": params.get("results-per-page", params.get("rows", 100))}
        for key in ("fl", "fq"):
            if key in params:
                query[key] = params[key]
        query.update(params.get("request-params", {}))
        cursor, total, pages = "*", 0, 0
        request_context_holder.on_client_request_start()
        try:
            while True:
                query["cursorMark"] = cursor
                response = await solr_client.perform_request("GET", f"/solr/{collection}/select", params=query)
                total += len(response.get("response", {}).get("docs", []))
                pages += 1
                following = response.get("nextCursorMark")
                if (max_pages is not None and pages >= max_pages) or following is None or following == cursor:
                    break
                cursor = following
        finally:
            request_context_holder.on_client_request_end()
        return {"weight": total, "unit": "docs", "hits": total, "pages": pages, "success": True}

    def __repr__(self, *args, **kwargs):
        return "solr-paginated-search"


class SolrSampledSearch(Runner):
    """Statistics over a sample: take the ``size`` best-scoring documents, then run the facets over those documents only.

    Params: ``collection``, ``unique-key`` (default ``id``), ``sample`` (``query`` and optional ``filter``, or a whole
    ``request``; and ``size``), ``body`` (the JSON request that computes the statistics; its query and filter are replaced
    by the sampled documents, and so is the foreground of a ``relatedness()`` facet, ``params.fore``).
    """

    multi_cluster = False

    @staticmethod
    def _path(collection, body):
        combined = str((body.get("params") or {}).get("combiner", "")).lower() == "true"
        return f"/solr/{collection}/{'combined' if combined else 'query'}"

    async def __call__(self, solr_client, params):
        collection = _collection_of(params)
        sample, body = params["sample"], dict(params["body"])
        key = params.get("unique-key", "id")
        headers = {"Content-Type": "application/json"}
        if sample.get("request"):
            pick = copy.deepcopy(sample["request"])
            pick["limit"], pick["fields"] = sample["size"], key
            if pick.get("params", {}).get("combiner"):
                pick["params"].setdefault("shards.rows", sample["size"])
        else:
            pick = {"query": sample.get("query", "*:*"), "limit": sample["size"], "fields": key, "sort": "score desc"}
            if sample.get("filter"):
                pick["filter"] = sample["filter"]
        request_context_holder.on_client_request_start()
        try:
            first = await solr_client.perform_request("POST", self._path(collection, pick), body=pick, headers=headers)
            ids = [doc[key] for doc in first.get("response", {}).get("docs", [])]
            # a query that matches nothing has an empty sample; the statistics are asked for all the same
            in_sample = terms_filter(key, ids) if ids else "-*:*"
            body["query"] = in_sample
            body.pop("filter", None)
            if "fore" in body.get("params", {}):
                body["params"] = dict(body["params"], fore=in_sample)
            second = await solr_client.perform_request("POST", self._path(collection, body), body=body, headers=headers)
        finally:
            request_context_holder.on_client_request_end()
        hits = second.get("response", {}).get("numFound", 0)
        return {"weight": 1, "unit": "ops", "hits": hits, "hits-total": hits, "success": True}

    def __repr__(self, *args, **kwargs):
        return "solr-sampled-search"


class SolrMetrics(Runner):
    """``collection-metrics`` and ``node-metrics``: read the Metrics API (Prometheus text) and fail on an error status."""

    multi_cluster = False

    def __init__(self, scope):
        super().__init__()
        self.scope = scope

    async def __call__(self, solr_client, params):
        if params.get("condition"):
            raise exceptions.DataError(
                "collection-metrics with a condition has no Solr form; waiting for merges to finish is 'wait-for-merges'")
        query = {}
        target = params.get("collection") or params.get("index")
        if self.scope == "collection" and target and target != "_all":
            query["collection"] = target
        request_context_holder.on_client_request_start()
        try:
            await solr_client.perform_request("GET", "/solr/admin/metrics", params=query)
        finally:
            request_context_holder.on_client_request_end()
        return {"weight": 1, "unit": "ops", "success": True}

    def __repr__(self, *args, **kwargs):
        return f"solr-{self.scope}-metrics"


class SolrQuery(Query):
    """The stock search runner for a workload whose parameter sources name the target ``collection``, as Solr workloads do."""

    async def __call__(self, opensearch, params):
        if "index" not in params and params.get("collection"):
            params = dict(params, index=params["collection"])
        return await super().__call__(opensearch, params)

    def __repr__(self, *args, **kwargs):
        return "solr-query"


def runners():
    """:return: The Solr runners keyed by operation type. Everything else runs on OSB's built-in runners."""
    return {
        # Solr-native operations: OSB has no operation type for them
        "streaming-expression": SolrStreamingExpression(),
        "create-alias": SolrCreateAlias(),
        "delete-alias": SolrDeleteAlias(),
        "wait-for-merges": SolrWaitForMerges(),
        "solr-paginated-search": SolrPaginatedSearch(),
        "sampled-search": SolrSampledSearch(),
        "collection-metrics": SolrMetrics("collection"),
        "node-metrics": SolrMetrics("node"),
        # objects Solr holds as configuration (an update chain in the configset, per-request parameters)
        "create-collection": SolrCreateCollection(),
        "delete-collection": SolrDeleteCollection(),
        workload.OperationType.Bulk: SolrBulkIndex(),
        workload.OperationType.Search: SolrQuery(),
        workload.OperationType.PutPipeline: SolrNoOp(
            "put-pipeline", "an ingest pipeline is an update chain declared in the configset; "
                            "the indexing operation names one with its 'pipeline' parameter"),
        workload.OperationType.DeletePipeline: SolrNoOp("delete-pipeline", "nothing was created at run time"),
        workload.OperationType.CreateSearchPipeline: SolrNoOp(
            "create-search-pipeline", "Solr combines and post-processes per request; there is no persisted pipeline"),
        workload.OperationType.PutSettings: SolrNoOp(
            "put-settings", "the settings a workload sets this way are configset properties, applied when the "
                            "collection is created"),
    }

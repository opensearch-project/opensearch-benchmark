# Copyright OpenSearch Contributors
# SPDX-License-Identifier: Apache-2.0

"""Apache Solr client for OpenSearch Benchmark.

Like the Vespa and ClickHouse clients, one class provides the surface OSB's runners call on an opensearch-py client:
``client.indices`` and ``client.cluster`` are the client itself.

Solr addresses collections and has no wildcard collection names, so a workload that searches an index pattern needs an
alias. A collection is created from a configset, not from a mapping in the request body.
"""

from __future__ import annotations

import asyncio
import io
import itertools
import json as _json
import logging
import random
import ssl
import time
from typing import Any, Dict, List, Optional, Tuple

import opensearchpy

from osbenchmark import exceptions
from osbenchmark.context import RequestContextHolder
from osbenchmark.database.clients.solr.errors import SolrError

try:
    import aiohttp  # type: ignore
    AIOHTTP_AVAILABLE = True
except ImportError:  # pragma: no cover - exercised by the import-guard test
    aiohttp = None  # type: ignore
    AIOHTTP_AVAILABLE = False

try:
    import requests  # type: ignore
    REQUESTS_AVAILABLE = True
except ImportError:  # pragma: no cover
    requests = None  # type: ignore
    REQUESTS_AVAILABLE = False


#: Characters of a query after which it is sent in the body; Jetty refuses a request line over 8 KB.
_MAX_QUERY_STRING = 4000


class _TasksProxy:
    """The task API a polling force-merge reads. Solr requests here are synchronous, so a task is always complete."""

    async def get(self, task_id: str, **_kwargs: Any) -> Dict:
        return {"completed": True, "task": {"id": task_id}}


class _NodesProxy:
    """The ``nodes`` namespace. It is a separate object because the NodeStats telemetry device awaits
    ``client.nodes.stats()``, while ``client.stats()`` is the index stats call.
    """

    def __init__(self, parent: "SolrClient") -> None:
        self._parent = parent

    async def stats(self, *_args: Any, **_kwargs: Any) -> Dict:
        return await self._parent.node_stats()

    async def info(self, *_args: Any, **_kwargs: Any) -> Dict:
        return self._parent.info()


class SolrClient(RequestContextHolder):
    """Async Solr client that duck-types the interface OSB's runners expect."""

    def __init__(self, hosts: List[Dict], client_options: Dict) -> None:
        super().__init__()
        self.logger = logging.getLogger(__name__)
        self._hosts = hosts or [{"host": "localhost", "port": 8983}]
        self.client_options = dict(client_options or {})
        self._session = None  # aiohttp.ClientSession, created lazily
        self._session_lock = asyncio.Lock()

        scheme = "https" if self.client_options.get("use_ssl") else "http"
        addresses = [_host_and_port(host) for host in self._hosts]
        self._host, self._port = addresses[0]
        base_urls = [f"{scheme}://{host}:{port}" for host, port in addresses]
        self.base_url = base_urls[0]
        # shuffled as opensearchpy does: every OSB client has its own rotation, and all would start at the first host
        self._next_base_url = itertools.cycle(random.sample(base_urls, len(base_urls)))

        # --client-options values are strings; a malformed one falls back to the default
        self.request_timeout = self._as_timeout(self.client_options.get("timeout"), default=60)
        self._verify = self.client_options.get("verify_certs", True)
        self._basic_auth = None
        if self.client_options.get("basic_auth_user"):
            self._basic_auth = (self.client_options.get("basic_auth_user"),
                                self.client_options.get("basic_auth_password", ""))

        # Runners call client.indices.create() and the like; these names all lead back here.
        self.indices = self
        self.cluster = self
        self.transport = self
        self.nodes = _NodesProxy(self)
        self.tasks = _TasksProxy()

    @staticmethod
    def _as_timeout(value: Any, default: int = 60) -> int:
        if value is None:
            return default
        try:
            return int(float(value))
        except (TypeError, ValueError):
            logging.getLogger(__name__).warning(
                "Ignoring non-numeric client option 'timeout': %r. Using %ss.", value, default)
            return default

    # -----------------------------------------------------------------
    # Session lifecycle
    # -----------------------------------------------------------------

    async def _ensure_session(self):
        if self._session is not None:
            return self._session
        async with self._session_lock:
            if self._session is not None:
                return self._session
            if not AIOHTTP_AVAILABLE:
                raise exceptions.SystemSetupError(
                    "The Solr engine needs aiohttp. Install it with `pip install aiohttp`.")
            timeout = aiohttp.ClientTimeout(total=self.request_timeout)
            auth = aiohttp.BasicAuth(*self._basic_auth) if self._basic_auth else None
            options: Dict[str, Any] = {"ssl": None if self._verify else False}
            if self._verify and self.client_options.get("ca_certs"):
                options["ssl"] = ssl.create_default_context(cafile=self.client_options["ca_certs"])
            max_connections = self.client_options.get("max_connections")
            if max_connections:
                options["limit"] = options["limit_per_host"] = int(max_connections)
            connector = aiohttp.TCPConnector(**options)
            self._session = aiohttp.ClientSession(timeout=timeout, auth=auth, connector=connector)
            return self._session

    async def _request(self, method: str, path: str, *, params: Optional[Dict] = None,
                       json_body: Any = None, data: Any = None,
                       headers: Optional[Dict] = None, timeout: Any = None,
                       base_url: Optional[str] = None) -> Dict:
        session = await self._ensure_session()
        url = f"{base_url or next(self._next_base_url)}{path}"
        flat = _flatten_params(params)
        # an operation's "request-timeout" replaces the client default for this call
        override = {"timeout": aiohttp.ClientTimeout(total=float(timeout))} if timeout is not None else {}
        self._mark(self.on_request_start)
        try:
            async with session.request(method, url, params=flat, json=json_body,
                                       data=data, headers=headers, **override) as resp:
                text = await resp.text()
                status = resp.status
        except asyncio.TimeoutError as e:
            raise opensearchpy.ConnectionTimeout("TIMEOUT", f"{method} {path} timed out", e) from e
        except aiohttp.ClientConnectionError as e:
            raise opensearchpy.ConnectionError("N/A", str(e), e) from e
        finally:
            self._mark(self.on_request_end)
        if status >= 400:
            raise SolrError(status, f"Solr responded {status} for {method} {path}: {_error_reason(text)}")
        if not text:
            return {}
        try:
            payload = _json.loads(text)
        except ValueError:
            return {"raw": text}
        # the Collections API can answer 200 and report that it failed on some node
        if path.endswith("/admin/collections") and isinstance(payload, dict) and payload.get("failure"):
            raise SolrError(status, f"Solr reported a failure for {method} {path}: {payload['failure']}")
        return payload

    @staticmethod
    def _mark(timer) -> None:
        """Record the start or end of a request on the wire. Outside a request context there is nothing to record."""
        try:
            timer()
        except LookupError:
            pass

    async def upload_configset(self, name: str, configset_dir: str) -> None:
        """Zip a configset directory (the one holding ``solrconfig.xml`` and the schema) and register it on the cluster under ``name``."""
        import zipfile  # pylint: disable=import-outside-toplevel
        from pathlib import Path  # pylint: disable=import-outside-toplevel
        root = Path(configset_dir)
        if not root.is_dir():
            raise exceptions.DataError(f"The configset directory [{configset_dir}] does not exist.")
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
            for path in sorted(root.rglob("*")):
                if path.is_file():
                    archive.write(path, path.relative_to(root))
        await self._request("POST", "/solr/admin/configs", params={"action": "UPLOAD", "name": name, "overwrite": "true", "cleanup": "true"},
                            data=buffer.getvalue(), headers={"Content-Type": "application/zip"})

    async def delete_configset(self, name: str) -> None:
        """Remove a configset from the cluster. One that is not there is not an error."""
        try:
            await self._request("POST", "/solr/admin/configs", params={"action": "DELETE", "name": name})
        except exceptions.BenchmarkError as e:
            if "Can not delete ConfigSet as it does not exist" not in str(e) and "not exist" not in str(e):
                raise

    # -----------------------------------------------------------------
    # Data plane
    # -----------------------------------------------------------------

    async def bulk(self, body: Any, index: Optional[str] = None, doc_type: Any = None,
                   params: Optional[Dict] = None, **kwargs: Any) -> Dict:
        """Index a batch of documents, answering in ``_bulk``'s response shape."""
        from osbenchmark.database.clients.solr.helpers import (  # pylint: disable=import-outside-toplevel
            BULK_HANDLER_KEY, BULK_TARGET_KEY, parse_bulk_body, to_solr_documents, bulk_response,
        )
        docs = to_solr_documents(parse_bulk_body(body))
        if not docs:
            return self._maybe_raw(bulk_response(0, 0))

        # Solr requires a unique key. Generated ids must not collide between worker processes.
        missing = [d for d in docs if "id" not in d]
        if missing:
            stamp = f"{id(docs):x}{time.monotonic_ns():x}"
            for offset, doc in enumerate(missing):
                doc["id"] = f"gen-{stamp}-{offset}"

        # OSB's bulk runner drops the `index` argument when the body has action lines, so the collection of each
        # document is taken from its action line first.
        fallback = index or kwargs.get("collection") or (params or {}).get("index")
        grouped: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
        for doc in docs:
            target = doc.pop(BULK_TARGET_KEY, None) or fallback
            if not target:
                raise exceptions.DataError(
                    "The Solr engine needs a collection. Neither the bulk action line's "
                    "'_index' nor an 'index' parameter named one. Set 'index' on the bulk "
                    "operation (Solr calls it a collection) or declare a corpus "
                    "target-index.")
            grouped.setdefault((target, doc.pop(BULK_HANDLER_KEY, None) or "update"), []).append(doc)

        update_params: Dict[str, Any] = {"commitWithin": 1000}   # as Solr Orbit sends it
        chain = (params or {}).get("pipeline") or kwargs.get("pipeline")
        if chain:
            # an ingest pipeline corresponds to a Solr update chain declared in the configset
            update_params["update.chain"] = chain

        # one request per collection and update handler
        started = time.perf_counter()
        try:
            for (target, handler), batch in grouped.items():
                await self._request("POST", f"/solr/{target}/{handler.lstrip('/')}",
                                    params=update_params, json_body=batch,
                                    timeout=kwargs.get("request_timeout"))
        except Exception as e:  # pylint: disable=broad-except
            took = int((time.perf_counter() - started) * 1000)
            return self._maybe_raw(bulk_response(len(docs), took, error=str(e)))
        took = int((time.perf_counter() - started) * 1000)
        return self._maybe_raw(bulk_response(len(docs), took))

    async def index(self, index: str, body: Dict, id: Any = None,  # pylint: disable=redefined-builtin
                    **_kwargs: Any) -> Dict:
        from osbenchmark.database.clients.solr.helpers import (  # pylint: disable=import-outside-toplevel
            to_solr_documents,
        )
        doc = to_solr_documents([dict(body)])[0]
        if id is not None:
            doc["id"] = id
        await self._request("POST", f"/solr/{index}/update", json_body=[doc])
        return {"result": "created", "_id": doc.get("id")}

    async def search(self, index: Optional[str] = None, body: Optional[Dict] = None,
                     doc_type: Any = None, params: Optional[Dict] = None,
                     **kwargs: Any) -> Dict:
        """Run a Solr query, answering in the OpenSearch search shape."""
        from osbenchmark.database.clients.solr.helpers import (  # pylint: disable=import-outside-toplevel
            split_query_and_params, to_search_response,
        )
        collection = _require_collection(index or kwargs.get("collection"), "search")
        # OSB's query runner passes the operation's timeout among the request params: it is ours, not Solr's
        params = dict(params or {})
        timeout = params.pop("request_timeout", kwargs.get("request_timeout"))
        request = body or {}
        request_params = dict(request.get("request-params") or {})
        request_params.update(params)
        if isinstance(request.get("query"), dict) or "queries" in request:
            # a JSON Request API body that builds its query (bool, edismax, a combiner): Solr reads it as it stands
            combined = str((request.get("params") or {}).get("combiner", "")).lower() == "true"
            started = time.perf_counter()
            handler = request.get("request-handler") or ("combined" if combined else "query")
            raw = await self._request("POST", f"/solr/{collection}/{handler.lstrip('/')}", params=request_params,
                                      json_body={k: v for k, v in request.items()
                                                 if k not in ("request-handler", "request-params")},
                                      headers={"Content-Type": "application/json"},
                                      timeout=timeout)
            return self._maybe_raw(to_search_response(raw, took_ms=int((time.perf_counter() - started) * 1000)))
        q, query_params = split_query_and_params(request)

        # Solr selects the request handler by URL path
        handler = (body or {}).get("request-handler") or "select"
        merged = dict(query_params)
        merged.update(request_params)
        merged["q"] = q if "query" in request or "q" in request else merged.get("q", q)
        merged.setdefault("wt", "json")

        started = time.perf_counter()
        path = f"/solr/{collection}/{handler.lstrip('/')}"
        flat = _flatten_params(merged) or []
        if sum(len(k) + len(v) for k, v in flat) > _MAX_QUERY_STRING:
            # a query too long for a URL (Jetty answers 414) goes in the body, which Solr reads the same way
            raw = await self._request("POST", path, data=flat,
                                      headers={"Content-Type": "application/x-www-form-urlencoded"},
                                      timeout=timeout)
        else:
            raw = await self._request("GET", path, params=merged, timeout=timeout)
        took = int((time.perf_counter() - started) * 1000)
        return self._maybe_raw(to_search_response(raw, took_ms=took))

    # -----------------------------------------------------------------
    # Indices namespace (self.indices = self)
    # -----------------------------------------------------------------

    async def create(self, index: Optional[str] = None, body: Optional[Dict] = None,
                     params: Optional[Dict] = None, **kwargs: Any) -> Dict:
        """Create a collection from a configset that is already on the cluster.

        OSB's ``create-index`` runner passes only a few keyword arguments to the client, so the configset name is read from
        ``request-params: {configset: <name>}`` or from the body ``{"configset": <name>}``. Without one the configset is
        assumed to have the collection's name, and a warning is logged.

        A body with OpenSearch mappings or settings is refused, and so is ``configset-path``: to upload a configset
        directory, use the ``create-collection`` operation.
        """
        collection = index or kwargs.get("collection")
        if not collection:
            raise exceptions.DataError("The Solr engine needs a collection name to create.")
        opts = dict(params or {})
        opts.update({k: v for k, v in kwargs.items() if k != "collection"})

        if opts.get("configset-path"):
            raise exceptions.BenchmarkError(
                f"The Solr engine cannot upload a configset directory for [{collection}]: "
                f"'configset-path' ({opts['configset-path']}) is not implemented. Upload the "
                "configset to the cluster first and name it with 'configset'.")

        configset = opts.get("configset") or (body or {}).get("configset")
        if not configset and body and ("mappings" in body or "settings" in body):
            raise exceptions.BenchmarkError(
                f"Cannot create Solr collection [{collection}] from an OpenSearch mapping. "
                "Solr creates a collection from a configset: set 'configset' (a configset "
                "already on the cluster) on the create-index operation. A Solr-native "
                "workload declares this in its collection definition.")
        if not configset:
            configset = collection
            self.logger.warning(
                "No configset named for collection [%s]; defaulting to a configset called "
                "[%s]. If that is not the configset the workload means, the run will "
                "measure the wrong schema and still report success. Set it with "
                "request-params: {configset: <name>} on the create-index operation.",
                collection, collection)

        create_params = {
            "action": "CREATE",
            "name": collection,
            "numShards": opts.get("num-shards", opts.get("number_of_shards", 1)),
            "replicationFactor": opts.get("replication-factor", opts.get("number_of_replicas", 1)),
            "collection.configName": configset,
        }
        result = await self._request("GET", "/solr/admin/collections", params=create_params)
        return {"acknowledged": True, "index": collection, "solr": result}

    async def delete(self, index: Optional[str] = None, params: Optional[Dict] = None,
                     **kwargs: Any) -> Dict:
        """Delete a collection. A missing collection is not an error, matching
        OSB's expectation that a setup step is idempotent."""
        collection = index or kwargs.get("collection")
        if not collection or collection in ("_all", "*"):
            raise exceptions.DataError(
                "The Solr engine will not delete '_all': Solr has no wildcard collection "
                "name, and deleting every collection is never what a workload means. "
                "Name the collection.")
        try:
            await self._request("GET", "/solr/admin/collections",
                                params={"action": "DELETE", "name": collection})
        except exceptions.BenchmarkError as e:
            if "Could not find collection" in str(e) or "does not exist" in str(e):
                self.logger.info("Collection [%s] not found, nothing to delete.", collection)
                return {"acknowledged": True}
            raise
        return {"acknowledged": True}

    async def exists(self, index: Optional[str] = None, **kwargs: Any) -> bool:
        collection = index or kwargs.get("collection")
        listing = await self._request("GET", "/solr/admin/collections", params={"action": "LIST"})
        return collection in (listing.get("collections") or [])

    async def refresh(self, index: Optional[str] = None, **kwargs: Any) -> Dict:
        """A commit, which opens a new searcher. It has to go to the collections: through an alias over several collections
        only the first one is committed.
        """
        collection = _require_collection(index or kwargs.get("collection"), "commit")
        await self._request("GET", f"/solr/{collection}/update",
                            params={"commit": "true", "waitSearcher": "true"}, timeout=kwargs.get("request_timeout"))
        return {"_shards": {"total": 1, "successful": 1, "failed": 0}}

    async def forcemerge(self, index: Optional[Any] = None, params: Optional[Dict] = None,
                         **kwargs: Any) -> Dict:
        """Optimize, Solr's force-merge. The segment count is read under OpenSearch's name (``max_num_segments``) or Solr's
        (``maxSegments``); the default is 1.
        """
        collection = _require_collection(index or kwargs.get("collection"), "force-merge")
        opts = dict(params or {})
        opts.update(kwargs)
        max_segments = (opts.get("max_num_segments") or opts.get("max-num-segments")
                        or opts.get("maxSegments") or 1)
        await self._request("GET", f"/solr/{collection}/update",
                           params={"optimize": "true", "maxSegments": max_segments,
                                   "waitSearcher": "true"},
                           timeout=opts.get("request_timeout"))
        if str(opts.get("wait_for_completion", "")).lower() == "false":
            # "mode": "polling" asks for a task to poll. Solr's optimize has no such task: it has finished by now.
            return {"task": "solr-optimize"}
        return {"_shards": {"total": 1, "successful": 1, "failed": 0}}

    async def stats(self, index: Optional[str] = None, metric: Optional[str] = None,
                    **kwargs: Any) -> Dict:
        """Index stats from the core status. Cores are matched to the collection by ``cloud.collection``: a prefix of the core
        name would also match other collections whose names start the same way.
        """
        collection = index or kwargs.get("collection")
        cores, leaders = await self._cores()
        sums = {"primaries": [0, 0, 0], "total": [0, 0, 0]}
        for name, status in cores:
            if collection and collection not in ("_all", "*"):
                # a standalone core has no cloud block, and there the core name is the collection name
                owner = (status.get("cloud") or {}).get("collection") or name
                if owner != collection:
                    continue
            idx = status.get("index") or {}
            values = [int(idx.get(key) or 0) for key in ("numDocs", "sizeInBytes", "segmentCount")]
            for group in ("total", "primaries") if leaders is None or name in leaders else ("total",):
                sums[group] = [a + b for a, b in zip(sums[group], values)]
        return {"_all": {group: {"docs": {"count": docs}, "store": {"size_in_bytes": size}, "segments": {"count": segments}}
                         for group, (docs, size, segments) in sums.items()}}

    async def _cores(self) -> Tuple[List, Optional[set]]:
        """The core statuses of all nodes, and the names of the leader cores (None if the cluster does not say)."""
        cluster = (await self._request("GET", "/solr/admin/collections",
                                       params={"action": "CLUSTERSTATUS", "wt": "json"})).get("cluster") or {}
        replicas = [replica for coll in (cluster.get("collections") or {}).values()
                    for shard in (coll.get("shards") or {}).values()
                    for replica in (shard.get("replicas") or {}).values()]
        leaders = {r.get("core") for r in replicas if str(r.get("leader")).lower() == "true"} if replicas else None
        # with one node, ask it at the address the run uses: the address the node reports may not be reachable from here
        nodes = [None]
        if len(cluster.get("live_nodes") or []) > 1:
            nodes = sorted({r["base_url"].rsplit("/solr", 1)[0] for r in replicas if r.get("base_url")})
        cores = []
        for node in nodes:
            raw = await self._request("GET", "/solr/admin/cores", params={"action": "STATUS", "wt": "json"},
                                      base_url=node)
            cores.extend((raw.get("status") or {}).items())
        return cores, leaders

    # -----------------------------------------------------------------
    # Cluster namespace (self.cluster = self)
    # -----------------------------------------------------------------

    async def health(self, index: Optional[str] = None, params: Optional[Dict] = None,
                     **kwargs: Any) -> Dict:
        """Cluster health, derived from CLUSTERSTATUS (see ``to_cluster_health``)."""
        from osbenchmark.database.clients.solr.helpers import (  # pylint: disable=import-outside-toplevel
            to_cluster_health,
        )
        collection = index or kwargs.get("collection")
        status_params: Dict[str, Any] = {"action": "CLUSTERSTATUS", "wt": "json"}
        if collection and collection not in ("_all", "*"):
            status_params["collection"] = collection
        raw = await self._request("GET", "/solr/admin/collections", params=status_params)
        return to_cluster_health(raw, index=collection)

    async def put_settings(self, body: Optional[Dict] = None, **_kwargs: Any) -> Dict:
        """Ignored: what a workload sets this way is configset configuration in Solr."""
        self.logger.info(
            "Ignoring put-settings for Solr: the equivalent settings are configset "
            "properties, applied when the collection is created.")
        return {"acknowledged": True, "persistent": {}, "transient": {}}

    async def node_stats(self) -> Dict:
        """Node metrics for the NodeStats telemetry device. ``/admin/metrics`` returns Prometheus text in Solr 10 and later,
        so the text is parsed here.
        """
        session = await self._ensure_session()
        url = f"{self.base_url}/solr/admin/metrics"
        async with session.get(url) as resp:
            text = await resp.text()
            if resp.status >= 400:
                raise exceptions.BenchmarkError(
                    f"Solr responded {resp.status} for GET /solr/admin/metrics: {text[:400]}")
        from osbenchmark.database.clients.solr.helpers import (  # pylint: disable=import-outside-toplevel
            parse_prometheus_text,
        )
        return {"nodes": {"solr": {"name": self._host,
                                   "solr_metrics": parse_prometheus_text(text)}}}

    # -----------------------------------------------------------------
    # Transport namespace and misc
    # -----------------------------------------------------------------

    async def perform_request(self, method: str, url: str, params: Any = None,
                              body: Any = None, headers: Optional[Dict] = None,
                              **_kwargs: Any) -> Any:
        """The transport that OSB's runners and raw requests use, for any Solr endpoint.

        ``/<collection>/_search`` is routed to ``search()``: OSB's ``Query`` runner builds that path itself instead of
        calling ``client.search()``.
        """
        path = url if url.startswith("/") else f"/{url}"
        if isinstance(params, dict) and "request_timeout" in params:
            params = dict(params)
            _kwargs.setdefault("request_timeout", params.pop("request_timeout"))

        # a scroll continuation is not a search; Solr pages with cursorMark
        parts = [p for p in path.split("/") if p]
        if len(parts) == 2 and parts[1] == "_search" and parts[0] != "_search":
            return await self.search(index=parts[0], body=body, params=params, **_kwargs)
        data = None
        json_body = None
        if isinstance(body, (str, bytes)):
            data = body
        elif body is not None:
            json_body = body
        return await self._request(method.upper(), path, params=params,
                                   json_body=json_body, data=data, headers=headers,
                                   timeout=_kwargs.get("request_timeout"), base_url=_kwargs.get("base_url"))

    def info(self, **_kwargs: Any) -> Dict:
        """Version information. Synchronous, because OSB calls it before an event loop exists."""
        if not REQUESTS_AVAILABLE:
            raise exceptions.SystemSetupError(
                "The Solr engine needs requests for its synchronous probes.")
        resp = requests.get(f"{self.base_url}/api/node/system", timeout=self.request_timeout,
                            **self._probe_options())
        resp.raise_for_status()
        data = resp.json()
        version = (data.get("lucene") or {}).get("solr-spec-version", "unknown")
        return {
            "name": self._host,
            "cluster_name": "solr",
            "version": {"number": version, "distribution": "solr"},
        }

    def is_reachable(self) -> bool:
        """Whether Solr answers. Probes a node-level endpoint, as no collection may exist yet."""
        if not REQUESTS_AVAILABLE:
            return False
        try:
            resp = requests.get(f"{self.base_url}/api/node/system", timeout=min(self.request_timeout, 10),
                                **self._probe_options())
            if resp.status_code in (401, 403):
                # trying again cannot help, and "not available" would send the reader looking at the network
                raise exceptions.SystemSetupError(
                    f"Solr answered {resp.status_code} to {self.base_url}: check the client options basic_auth_user and "
                    "basic_auth_password.")
            return resp.status_code == 200
        except exceptions.SystemSetupError:
            raise
        except Exception:  # pylint: disable=broad-except
            return False

    def admin_get(self, path: str, params: Optional[Dict] = None, base_url: Optional[str] = None):
        """A synchronous GET, for the telemetry devices, which run outside the event loop."""
        resp = requests.get(f"{base_url or self.base_url}{path}", params=params, timeout=self.request_timeout,
                            **self._probe_options())
        resp.raise_for_status()
        return resp

    def node_urls(self) -> List[str]:
        """The address of every live node. With one node it is the address the run uses: the one the node reports may not be
        reachable from here.
        """
        cluster = self.admin_get("/solr/admin/collections", params={"action": "CLUSTERSTATUS", "wt": "json"}).json()["cluster"]
        live = cluster.get("live_nodes") or []
        if len(live) < 2:
            return [self.base_url]
        scheme = self.base_url.split("://", 1)[0]
        # a live node is named host:port_context
        return sorted(f"{scheme}://{node.rsplit('_', 1)[0]}" for node in live)

    def _probe_options(self) -> Dict:
        """Authentication and certificate options of the synchronous probes."""
        verify = (self.client_options.get("ca_certs") or True) if self._verify else False
        return {"auth": self._basic_auth, "verify": verify}

    def _wants_raw_response(self) -> bool:
        """Whether the current request asked for an unparsed response.

        OSB's runners then expect a byte stream that they parse selectively. The flag belongs to the request context, not to
        the client, so it does not leak between requests.
        """
        try:
            return "raw_response" in self.request_context.get()
        except LookupError:
            # outside a request context (setup, probes) nothing parses a byte stream
            return False

    def _maybe_raw(self, payload: Dict) -> Any:
        """Return ``payload``, encoded as a byte stream when the current request asked for one."""
        if self._wants_raw_response():
            return io.BytesIO(_json.dumps(payload).encode("utf-8"))
        return payload

    async def __aenter__(self) -> "SolrClient":
        await self._ensure_session()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None


class SolrClientFactory:
    """Creates Solr clients, matching the factory shape the engine registry expects."""

    def __init__(self, hosts: List[Dict], client_options: Dict) -> None:
        self.hosts = hosts
        self.client_options = client_options

    def create(self) -> SolrClient:
        return SolrClient(self.hosts, self.client_options)

    def create_async(self) -> SolrClient:
        return SolrClient(self.hosts, self.client_options)

    def wait_for_rest_layer(self, max_attempts: int = 40) -> bool:
        from osbenchmark.database.clients.solr.helpers import (  # pylint: disable=import-outside-toplevel
            wait_for_solr,
        )
        return wait_for_solr(self.create(), max_attempts=max_attempts)



def _host_and_port(host) -> Tuple[str, int]:
    if isinstance(host, dict):
        return host.get("host", "localhost"), int(host.get("port", 8983))
    parts = str(host).rsplit(":", 1)
    return parts[0], int(parts[1]) if len(parts) == 2 and parts[1].isdigit() else 8983


def _require_collection(collection, action: str):
    """The collection an operation targets. ``_all`` is what OSB uses when an operation names none, and Solr has no such
    name.
    """
    if not collection or collection in ("_all", "*"):
        raise exceptions.DataError(
            f"The Solr engine needs a collection to {action}, and '_all' is not one: Solr has no name for every "
            "collection. Set 'index' on the operation to the collection, or to a comma-separated list of collections "
            "where the action reads from several.")
    return collection


def _error_reason(text: str) -> str:
    """Solr's ``error.msg`` from a failure response. Solr echoes the request parameters ahead of the error, so truncating
    the raw body can lose the reason.
    """
    try:
        parsed = _json.loads(text)
    except ValueError:
        return text[:400]
    error = parsed.get("error") if isinstance(parsed, dict) else None
    if isinstance(error, dict):
        message = error.get("msg")
        if message:
            code = error.get("code")
            metadata = error.get("metadata") or {}
            error_class = metadata.get("error-class") or error.get("errorClass")
            suffix = f" [{error_class}]" if error_class else ""
            return f"{message}{suffix}" + (f" (code {code})" if code else "")
    return text[:400]


def _flatten_params(params: Optional[Dict]) -> Optional[List]:
    """Parameters as a list of pairs: a list value becomes a repeated key, as Solr expects for ``fq``."""
    if not params:
        return None
    flat: List = []
    for key, value in params.items():
        if value is None:
            continue
        if isinstance(value, (list, tuple)):
            for item in value:
                flat.append((key, str(item)))
        elif isinstance(value, bool):
            flat.append((key, "true" if value else "false"))
        elif isinstance(value, dict):
            flat.append((key, _json.dumps(value)))
        else:
            flat.append((key, str(value)))
    return flat

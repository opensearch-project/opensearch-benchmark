# Copyright OpenSearch Contributors
# SPDX-License-Identifier: Apache-2.0

"""Helpers for the Apache Solr engine: bulk body parsing, response shapes and query parameters."""

from __future__ import annotations

import json as _json
import logging
import time
from typing import Any, Dict, Iterable, List, Optional, Tuple

from osbenchmark import exceptions

logger = logging.getLogger(__name__)

# Solr's responses are translated here, so OSB's metrics can read hits.total.value and hits.hits.


# OSB's bulk runner drops the `index` argument when the body has action lines, so the target collection is
# carried on each document under this key and removed before indexing.
BULK_TARGET_KEY = "_bulk_target"
# on an action line: the document after it is already in the form Solr takes
BULK_SHAPED_KEY = "_solr_shaped"
# on an action line: the update handler the document is posted to, the operation's "update-handler"
BULK_HANDLER_KEY = "_solr_handler"


def parse_bulk_body(body: Any) -> List[Dict[str, Any]]:
    """Parse an OSB bulk body into a list of documents.

    OSB hands runners the NDJSON that OpenSearch's ``_bulk`` takes: alternating
    action and source lines. Solr wants documents, so the action lines are read for
    the id and the target index, then dropped.

    Accepts the three shapes OSB actually produces — a list of strings (the common
    case, one line per element), a single newline-joined string, and bytes.
    """
    if body is None:
        return []
    if isinstance(body, bytes):
        body = body.decode("utf-8")
    if isinstance(body, str):
        lines: Iterable[str] = body.split("\n")
    else:
        # A list whose elements may themselves be multi-line.
        lines = []
        for element in body:
            if isinstance(element, bytes):
                element = element.decode("utf-8")
            if isinstance(element, str):
                lines.extend(element.split("\n"))
            elif isinstance(element, dict):
                # Already-parsed line; keep it as one "line".
                lines.append(_json.dumps(element))

    docs: List[Dict[str, Any]] = []
    pending_id: Optional[str] = None
    pending_target: Optional[str] = None
    pending_shaped = False
    pending_handler: Optional[str] = None
    expecting_source = False

    for raw in lines:
        line = raw.strip()
        if not line:
            continue
        try:
            parsed = _json.loads(line)
        except ValueError:
            logger.debug("Skipping unparseable bulk line.")
            continue
        if not isinstance(parsed, dict):
            continue

        if expecting_source:
            doc = dict(parsed)
            if pending_id is not None and "id" not in doc:
                doc["id"] = pending_id
            if pending_target is not None:
                doc[BULK_TARGET_KEY] = pending_target
            if pending_shaped:
                doc[BULK_SHAPED_KEY] = True
            if pending_handler:
                doc[BULK_HANDLER_KEY] = pending_handler
            docs.append(doc)
            pending_id = None
            pending_target = None
            expecting_source = False
            continue

        # An action line is a single-key object: {"index": {"_index": "x", "_id": "1"}}.
        action = None
        for key in ("index", "create", "update", "delete"):
            if key in parsed:
                action = key
                break
        if action is not None:
            meta = parsed.get(action) or {}
            pending_id = meta.get("_id")
            pending_target = meta.get("_index")
            pending_shaped = bool(meta.get(BULK_SHAPED_KEY))
            pending_handler = meta.get(BULK_HANDLER_KEY)
            # A delete carries no source line.
            expecting_source = action != "delete"
            continue

        # No action line at all: the corpus supplies bare documents.
        docs.append(dict(parsed))

    return docs


def to_solr_documents(docs: List[Dict[str, Any]], id_field: str = "id") -> List[Dict[str, Any]]:
    """Flatten documents for Solr and rename ``_id`` to the unique key field. Documents that the Solr bulk runner has
    already shaped are passed through as they are.
    """
    out: List[Dict[str, Any]] = []
    for doc in docs:
        # a document the Solr bulk runner has shaped goes as it is: its child documents and atomic updates are objects too
        flat = dict(doc) if doc.pop(BULK_SHAPED_KEY, False) else flatten_document(doc)
        flat.pop(BULK_SHAPED_KEY, None)
        if id_field not in flat and "_id" in flat:
            flat[id_field] = flat.pop("_id")
        out.append(flat)
    return out


def flatten_document(doc: Dict[str, Any], prefix: str = "") -> Dict[str, Any]:
    """Flatten nested objects into underscore-joined field names: ``{"process": {"name": "x"}}`` becomes
    ``{"process_name": "x"}``. Lists stay as multivalued fields; lists of objects are dropped.
    """
    flat: Dict[str, Any] = {}
    for key, value in doc.items():
        name = f"{prefix}{key}".replace(".", "_")
        if isinstance(value, dict):
            flat.update(flatten_document(value, prefix=f"{name}_"))
        elif isinstance(value, list) and value and isinstance(value[0], dict):
            logger.debug("Dropping list-of-objects field [%s]; Solr needs child documents.", name)
        else:
            flat[name] = value
    return flat


def bulk_response(doc_count: int, took_ms: int, error: Optional[str] = None) -> Dict[str, Any]:
    """A ``_bulk``-shaped response for OSB's bulk runner. Solr reports a failed batch as a whole, so on an error every
    document in it counts as failed.
    """
    if error is None:
        items = [{"index": {"status": 200}} for _ in range(doc_count)]
        return {"took": took_ms, "errors": False, "items": items}
    items = [{"index": {"status": 500, "error": {"reason": error}}} for _ in range(doc_count)]
    return {"took": took_ms, "errors": True, "items": items}


def to_search_response(solr_body: Dict[str, Any], took_ms: Optional[int] = None) -> Dict[str, Any]:
    """Translate a Solr query response into the OpenSearch search shape.

    OSB reads ``hits.total.value`` for the count, ``hits.hits`` for the documents and
    ``timed_out``; a workload's own ``detailed-results`` also reads ``_source``.
    """
    response = solr_body.get("response") or {}
    header = solr_body.get("responseHeader") or {}
    num_found = response.get("numFound", 0)
    docs = response.get("docs") or []

    hits = []
    for doc in docs:
        doc_id = doc.get("id")
        source = {k: v for k, v in doc.items() if k not in ("_version_",)}
        hits.append({"_id": doc_id, "_source": source, "_score": doc.get("score")})

    if took_ms is None:
        took_ms = header.get("QTime", 0)

    out: Dict[str, Any] = {
        "took": took_ms,
        "timed_out": bool(header.get("partialResults", False)),
        "hits": {
            "total": {"value": num_found, "relation": "eq"},
            "hits": hits,
        },
    }

    # A grouped or faceted reply carries its payload outside "response"; OSB does not
    # read it, but a workload's own assertions may, so it is passed through verbatim.
    for passthrough in ("facets", "facet_counts", "grouped", "nextCursorMark", "stats"):
        if passthrough in solr_body:
            out[passthrough] = solr_body[passthrough]
    return out


def to_cluster_health(cluster_status: Dict[str, Any], index: Optional[str] = None) -> Dict[str, Any]:
    """CLUSTERSTATUS in the shape of a cluster health response. Solr has no cluster color, so it is derived from replica
    states: green when all replicas are active, yellow when some are, red when none are.
    """
    cluster = cluster_status.get("cluster") or {}
    collections = cluster.get("collections") or {}
    if index and index not in ("_all", "*"):
        wanted = {name: c for name, c in collections.items() if name == index}
    else:
        wanted = collections

    total = 0
    active = 0
    recovering = 0
    for coll in wanted.values():
        for shard in (coll.get("shards") or {}).values():
            for replica in (shard.get("replicas") or {}).values():
                total += 1
                state = (replica.get("state") or "").lower()
                if state == "active":
                    active += 1
                elif state == "recovering":
                    recovering += 1

    if total == 0:
        status = "red"
    elif active == total:
        status = "green"
    elif active > 0:
        status = "yellow"
    else:
        status = "red"

    return {
        "cluster_name": "solr",
        "status": status,
        "timed_out": False,
        "number_of_nodes": len(cluster.get("live_nodes") or []),
        "number_of_data_nodes": len(cluster.get("live_nodes") or []),
        "active_primary_shards": active,
        "active_shards": active,
        "relocating_shards": 0,
        "initializing_shards": recovering,
        "unassigned_shards": total - active - recovering,
    }


def wait_for_solr(client, max_attempts: int = 40) -> bool:
    """Poll Solr until it answers, at most ``max_attempts`` times."""
    for attempt in range(max_attempts):
        try:
            if client.is_reachable():
                logger.info("Solr is reachable after %d attempt(s).", attempt + 1)
                return True
        except exceptions.SystemSetupError:
            raise
        except Exception as e:  # pylint: disable=broad-except
            logger.debug("Solr not ready yet (attempt %d): %s", attempt + 1, e)
        time.sleep(min(2 ** min(attempt, 5), 30) * 0.1)
    logger.warning("Solr did not become reachable within %d attempts.", max_attempts)
    return False


def split_query_and_params(body: Dict[str, Any]) -> Tuple[str, Dict[str, Any]]:
    """The query string and request parameters of an operation body whose query is a string.

    The JSON Request API keys are renamed to the classic parameters (``filter`` to ``fq``, ``limit`` to ``rows``,
    ``offset`` to ``start``, ``fields`` to ``fl``); every other key is passed to Solr as a parameter. A body whose
    query is an object does not come here: it is posted to Solr as it is.
    """
    if not body:
        return "*:*", {}

    renamed = {"filter": "fq", "limit": "rows", "offset": "start", "fields": "fl"}
    params: Dict[str, Any] = dict(body.get("params") or {})
    for key, value in body.items():
        if key in ("query", "q", "params", "request-handler", "request-params", "facet"):
            continue
        name = renamed.get(key, key)
        if name != key and name in body:
            continue
        params[name] = value

    # `facet` is a boolean flag among the classic parameters and a block of definitions in the JSON Request API;
    # a block goes to `json.facet`.
    if "facet" in body:
        facet = body["facet"]
        if isinstance(facet, dict):
            params.setdefault("json.facet", facet)
        else:
            params["facet"] = facet

    query = body.get("query", body.get("q"))
    own = params.pop("q", "*:*")
    return query if isinstance(query, str) else own, params


def parse_prometheus_text(text: str) -> Dict[str, float]:
    """Parse the Prometheus text of ``/admin/metrics`` into ``name{labels}`` -> value."""
    out: Dict[str, float] = {}
    for line in text.split("\n"):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        # `name{labels} value` or `name value`
        idx = line.rfind(" ")
        if idx <= 0:
            continue
        key, raw_value = line[:idx].strip(), line[idx + 1:].strip()
        try:
            out[key] = float(raw_value)
        except ValueError:
            continue
    return out

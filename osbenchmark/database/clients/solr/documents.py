# SPDX-License-Identifier: Apache-2.0
#
# Modifications by Apache Solr contributors; see git log for details.
# Licensed under the Apache License, Version 2.0.
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.
# Licensed to Elasticsearch B.V. under one or more contributor
# license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright
# ownership. Elasticsearch B.V. licenses this file to you under
# the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#	http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""How the lines of a bulk corpus become the documents sent to Solr."""

import datetime
import json
import logging
import re
import uuid

from osbenchmark import exceptions


def _generated_id():
    """The id of a document that carries none. Solr compares only the unique key, so an id made from the document's
    content would make a second indexing of the same document replace the first; a new id adds it, as indexing a
    document without an id does elsewhere."""
    return str(uuid.uuid4())


_ZONELESS_INSTANT = re.compile(r"\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?)?")


def _zoneless_to_instant(value):
    """The ISO-8601 instant, in UTC, of a date that has no zone: ``2013-07-15`` is midnight and ``2013-07-15 04:20:55`` has a ``T``."""
    return value + "T00:00:00Z" if len(value) == 10 else value.replace(" ", "T") + "Z"


_DECIMAL_STRING = re.compile(r"-?\d+\.\d*")


def _drop_fraction(value):
    """The integer OpenSearch stores for a number with a fraction, ``800.94`` or ``"800.94"`` as ``800``; any other value is returned as it came."""
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str) and _DECIMAL_STRING.fullmatch(value):
        return int(value.split(".")[0])
    return value


_UNCHANGED = object()


def _rewrite_fields(value, fields, rewrite):
    """Apply ``rewrite`` to the value of every field named in ``fields``, at any depth of a document, also where an atomic
    update carries it as ``{"set": value}``. ``rewrite`` returns ``_UNCHANGED`` for a value that is not for it, which is then
    searched for the named fields in turn."""
    if isinstance(value, dict):
        for key, item in value.items():
            if key in fields:
                atomic = isinstance(item, dict) and set(item) == {"set"}
                new = rewrite(item["set"] if atomic else item)
                if new is not _UNCHANGED:
                    value[key] = {"set": new} if atomic else new
                    continue
            _rewrite_fields(item, fields, rewrite)
    elif isinstance(value, list):
        for item in value:
            _rewrite_fields(item, fields, rewrite)
    return value


def coerce_integers(value, fields):
    """Drop the fraction of the values of the named integer fields: a Solr integer field refuses ``"800.94"``."""
    return _rewrite_fields(value, fields, lambda item: _UNCHANGED if isinstance(item, (dict, list)) else _drop_fraction(item))


def write_lat_lon_into_geo_points(value, fields):
    """Write a geo point the way ``location_rpt`` reads it. Solr reads the array ``[lon, lat]`` as two values of a single-valued
    field and refuses the document, and it reads the string ``"lat,lon"``. A value that is not a pair or an object of two numbers
    (a string, an array of points) is left."""
    def rewrite(item):
        if _is_lon_lat_pair(item):
            return "%s,%s" % (item[1], item[0])
        if _is_lat_lon_object(item):
            return "%s,%s" % (item["lat"], item["lon"])
        return _UNCHANGED
    return _rewrite_fields(value, fields, rewrite)


def _is_lat_lon_object(item):
    return isinstance(item, dict) and set(item) == {"lat", "lon"} and all(
        isinstance(n, (int, float)) and not isinstance(n, bool) for n in item.values())


def _is_lon_lat_pair(item):
    return isinstance(item, list) and len(item) == 2 and all(
        isinstance(n, (int, float)) and not isinstance(n, bool) for n in item)


def write_zone_into_dates(value, fields):
    """Write the zone, UTC, into the dates of the named fields that have none: a Solr date field refuses
    ``2009-06-16T09:55:57.320``, ``2009-06-16 09:55:57`` and ``2009-06-16``. A value that carries a zone, or is not a date, is left."""
    def rewrite(item):
        return _zoneless_to_instant(item) if isinstance(item, str) and _ZONELESS_INSTANT.fullmatch(item) else _UNCHANGED
    return _rewrite_fields(value, fields, rewrite)


def _write_instants_into_epochs(doc, epoch_fields):
    """Write the epoch numbers of the fields of ``epoch_fields`` as ISO-8601 instants."""
    for key, unit in (epoch_fields or {}).items():
        if key in doc:
            value = doc[key]
            doc[key] = [_epoch_to_iso(v, unit) for v in value] if isinstance(value, list) else _epoch_to_iso(value, unit)


def translate_ndjson_stream(lines, epoch_fields=None, targets=None):
    """
    Stream-translate NDJSON to Solr documents (generator version).

    Yields documents one at a time instead of loading all into memory.
    Supports both OpenSearch bulk format and simple NDJSON. ``targets``, a list, receives for each document of the bulk
    format the ``_index`` of its action line, or None.
    """
    _logger = logging.getLogger(__name__)
    it = iter(lines)

    first_line = None
    for line in it:
        line = line.strip()
        if line:
            first_line = line
            break

    if not first_line:
        return

    try:
        first_obj = json.loads(first_line)
    except json.JSONDecodeError:
        _logger.warning("Skipping malformed first line: %s", first_line)
        return

    has_action_keys = isinstance(first_obj, dict) and any(
        k in first_obj for k in ("index", "create", "update", "delete")
    )

    if has_action_keys:
        yield from _stream_bulk_pairs(first_line, it, epoch_fields, targets)
    else:
        if isinstance(first_obj, dict):
            if "id" not in first_obj:
                first_obj["id"] = _generated_id()
            _write_instants_into_epochs(first_obj, epoch_fields)
            yield first_obj
        for line in it:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                if isinstance(obj, dict):
                    if "id" not in obj:
                        obj["id"] = _generated_id()
                    _write_instants_into_epochs(obj, epoch_fields)
                    yield obj
            except json.JSONDecodeError as exc:
                _logger.warning("Skipping malformed NDJSON line: %s", exc)


def _epoch_to_iso(value, unit):
    """An epoch number as the ISO-8601 instant a ``pdate`` field takes; anything else is returned as it came."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return value
    instant = datetime.datetime.fromtimestamp(value / 1000 if unit == "epoch_millis" else value, datetime.timezone.utc)
    if unit == "epoch_millis" and instant.microsecond:
        return instant.strftime("%Y-%m-%dT%H:%M:%S.") + f"{instant.microsecond // 1000:03d}Z"
    return instant.strftime("%Y-%m-%dT%H:%M:%SZ")


def _stream_bulk_pairs(first_action_line, lines_iter, epoch_fields=None, targets=None):
    """Stream-parse OpenSearch bulk format (generator version)."""
    action_line = first_action_line

    while action_line:
        doc_line = next(lines_iter, None)
        if doc_line is None:
            break
        doc_line = doc_line.strip()
        if not doc_line:
            action_line = next(lines_iter, "").strip()
            continue

        try:
            action = json.loads(action_line)
            doc = json.loads(doc_line)
        except json.JSONDecodeError as exc:
            raise exceptions.DataError(f"A line of the bulk body is not valid JSON: {exc}") from exc

        if not isinstance(action, dict) or not isinstance(doc, dict):
            raise exceptions.DataError("A line of the bulk body is not a JSON object.")
        if "delete" in action:
            raise exceptions.DataError("Delete actions in a bulk body are not supported by the Solr engine.")

        # An update action carries the fields to change as {"doc": {...}}; Solr would read that object as a
        # child document, so the fields are sent as an atomic update of the existing document instead.
        fields = doc.get("doc") if "update" in action and isinstance(doc.get("doc"), dict) else None

        meta = next((action[key] for key in ("index", "create", "update") if key in action), None)
        if not isinstance(meta, dict):
            meta = {}
        if "_id" in meta:
            doc["id"] = meta["_id"]
        elif "id" not in doc:
            doc["id"] = _generated_id()
        if targets is not None:
            targets.append(meta.get("_index"))

        _write_instants_into_epochs(doc if fields is None else fields, epoch_fields)

        if fields is not None:
            doc = {"id": doc["id"], **{key: {"set": value} for key, value in fields.items() if key != "id"}}

        yield doc
        action_line = next(lines_iter, "").strip()


def drop_empty_strings(doc, keep):
    """Remove the top-level empty strings of the fields that are not in ``keep``."""
    for name in [name for name, value in doc.items() if value == "" and name not in keep]:
        del doc[name]


def add_child_chunks(docs, chunk):
    """Give each document of *docs* its child of ``child-chunk`` and return the atomic updates of those children."""
    source, field, text_field = chunk["source"], chunk["field"], chunk["input"]
    updates = []
    for doc in docs:
        for key in [k for k, v in doc.items() if v == {}]:
            del doc[key]
        text = doc.get(source)
        if not text:
            continue
        child_id = "%s-%s-0" % (doc["id"], field)
        doc[field] = [{"id": child_id, text_field: text}]
        # the `set` of another field is what makes the request an atomic update; the text stays a plain value, which the
        # vectorising processor reads as it is
        updates.append({"id": child_id, "_root_": doc["id"], text_field: text, "chunk_ordinal": {"set": 0}})
    return updates

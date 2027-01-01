# SPDX-License-Identifier: Apache-2.0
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

"""
CloudWatchMetricsStore — concrete MetricsStore that ships every sample to
CloudWatch Logs as an EMF event.

Buffers samples in memory and flushes to CloudWatch Logs via PutLogEvents
when the batch reaches CloudWatch's per-call limits (10,000 events or 1 MiB
of payload, accounting for the per-event overhead) or when an explicit
flush is requested. Read methods (get_one, get_stats, get_percentiles,
get_error_rate, get_unit) execute CloudWatch Logs Insights queries
against the configured metrics log group.
"""
import collections
import datetime as _datetime
import json
import os
import re
import time as _time

from osbenchmark import time
from osbenchmark.metrics import MetricsStore
from osbenchmark.metrics_stores.cloudwatch import emf, insights
from osbenchmark.metrics_stores.cloudwatch.emf import _sanitize_metric_name
from osbenchmark.metrics_stores.cloudwatch.client import CloudWatchClientFactory
from osbenchmark.metrics_stores.cloudwatch.config import (
    CloudWatchConfig,
    load as load_cw_config,
)
from osbenchmark.metrics_stores.cloudwatch.log_streams import (
    LogStreamWriter,
    ensure_log_group,
    ensure_log_stream,
    _MAX_BATCH_BYTES,
    _MAX_EVENTS_PER_BATCH,
)
from osbenchmark.utils import console


# Source-of-truth for flush thresholds lives in log_streams.py; re-import
# rather than duplicating the numeric values here.
_MAX_BUFFERED_EVENTS = _MAX_EVENTS_PER_BATCH
_MAX_BUFFERED_BYTES = _MAX_BATCH_BYTES

# CloudWatch Logs stream names are restricted to this character set; we
# substitute anything outside it with `_` so user-supplied workload names
# (which can contain spaces or other characters) don't fail at provisioning.
_VALID_STREAM_CHARS = re.compile(r"[^\w\-\./#]+")

# End-of-run ingest-visibility wait (see flush(refresh=True)). CloudWatch
# Logs has a documented multi-second delay between PutLogEvents returning
# and the events becoming queryable via Logs Insights. calculate_results()
# reads the just-written samples back milliseconds after the final flush,
# so on refresh=True we poll Insights until the current test-execution's
# events are visible before returning. Bounded so a slow/failed ingest
# still lets the run finish (with blank results, logged as a warning)
# rather than hanging.
_REFRESH_MAX_WAIT_SECONDS = 300.0
_REFRESH_BASE_BACKOFF_SECONDS = 1.0
_REFRESH_MAX_BACKOFF_SECONDS = 10.0

# CloudWatch Logs error codes that will never clear on retry — the caller
# lacks the permission (or the log group is missing), so waiting out the
# ingest budget is pointless. Matched as a substring of the InsightsQueryError
# message (which wraps the botocore ClientError string).
_PERMANENT_QUERY_ERROR_CODES = (
    "AccessDenied",
    "UnrecognizedClient",
    "InvalidSignature",
    "ResourceNotFound",
)


def _is_permanent_query_error(err):
    """Return True when an ``InsightsQueryError`` reflects a non-retryable
    read failure (permission denied / missing log group) rather than a
    transient one (throttle, timeout, ingest lag)."""
    message = str(err)
    return any(code in message for code in _PERMANENT_QUERY_ERROR_CODES)


class CloudWatchMetricsStore(MetricsStore):
    """
    A metrics store backed by Amazon CloudWatch Logs (via EMF).

    Accumulates EMF-formatted log events in memory and ships them to a
    configurable CloudWatch Logs group on ``flush()`` or whenever the
    in-memory buffer reaches one of CloudWatch's per-call limits.

    Read methods (``get_one``, ``get_stats``, ``get_percentiles``,
    ``get_error_rate``, ``get_unit``) execute CloudWatch Logs Insights
    queries against the configured metrics log group; return shapes
    match :class:`osbenchmark.metrics.OsMetricsStore` so callers
    (publisher, aggregator, ``GlobalStatsCalculator``) don't need to
    care which backend they're talking to.
    """

    def __init__(self, cfg,
                 client_factory_class=CloudWatchClientFactory,
                 config_loader=load_cw_config,
                 clock=time.Clock, meta_info=None):
        """
        :param cfg: OSB Config object. Mandatory.
        :param client_factory_class: Optional override for tests — a
            factory whose ``logs_client()`` returns an object compatible
            with the boto3 CloudWatch Logs client interface used by
            ``LogStreamWriter``.
        :param config_loader: Optional override for tests — a callable
            mapping ``cfg`` to a :class:`CloudWatchConfig`.
        :param clock: Optional clock override (for tests).
        :param meta_info: Optional previously-serialized meta-info dict.
        """
        MetricsStore.__init__(self, cfg=cfg, clock=clock, meta_info=meta_info)
        self._cw_config: CloudWatchConfig = config_loader(cfg)
        self._client_factory = client_factory_class(self._cw_config)
        # Defer client / log-group provisioning until open(create=True) so
        # read-only opens (list / compare) don't trigger AWS calls.
        self._logs_client = None
        self._writer = None
        # In-memory buffer of pre-formatted ``{"timestamp", "message"}`` dicts.
        self._buffered_events = []
        self._buffered_bytes = 0
        # number of events shipped per log stream, including those of other processes (see bulk_add)
        self._shipped_events = collections.defaultdict(int)
        # statistics of each metric per task, see _grouped_stats
        self._stats_cache = {}

    def open(self, test_execution_id=None, test_execution_timestamp=None,
             workload_name=None, test_procedure_name=None,
             cluster_config_name=None, ctx=None, create=False):
        MetricsStore.open(
            self, test_execution_id, test_execution_timestamp,
            workload_name, test_procedure_name,
            cluster_config_name, ctx, create)

        # Only do AWS work when we are actually opening for writes. A
        # read-only open (e.g. `osbenchmark list test-executions`) shouldn't
        # require any CloudWatch permissions or pay for the STS probe.
        if not create:
            return

        # Probe identity once per writable open so the user sees which AWS
        # account and IAM principal is being written under before any data
        # ships. Raises ConfigError (from client.py) on cred / region /
        # endpoint problems.
        self._client_factory.probe_caller_identity()
        self._logs_client = self._client_factory.logs_client()

        stream_name = self._log_stream_name()
        ensure_log_group(
            self._logs_client,
            self._cw_config.metrics_log_group,
            retention_days=self._cw_config.log_retention_days)
        ensure_log_stream(
            self._logs_client,
            self._cw_config.metrics_log_group,
            stream_name)

        self._writer = LogStreamWriter(
            self._logs_client,
            self._cw_config.metrics_log_group,
            stream_name)

    def _log_stream_name(self) -> str:
        """
        Build a per-worker CloudWatch Logs stream name. CloudWatch only
        accepts [.\\-_/#A-Za-z0-9] in stream names, so user-supplied
        workload names are sanitized rather than passed through verbatim.
        """
        workload = self._workload or "unknown"
        safe_workload = _VALID_STREAM_CHARS.sub("_", workload)
        return f"{safe_workload}/{self._test_execution_id}/{os.getpid()}"

    # ------------------------------------------------------------------ writes

    def _add(self, doc):
        """
        Transform an OSB metric document into one or more EMF events and buffer them.

        Routes between the single-metric ``put_value_*_level`` shape (doc
        has both ``name`` and ``value``, produces one event) and the
        multi-metric telemetry ``put_doc`` shape (many numeric fields;
        may produce multiple events because CloudWatch caps the total
        metrics-per-log-event at ~100).

        Flushes synchronously when the in-memory batch reaches CloudWatch's
        per-call limits so the writer never has to subdivide a single
        flush.
        """
        if "value" in doc:
            event = emf.build_event(doc, namespace=self._cw_config.namespace)
            if event is None:
                # Non-numeric single-metric value — already logged at WARNING.
                return
            events = [event]
        else:
            events = emf.build_telemetry_event(
                doc, namespace=self._cw_config.namespace)

        for e in events:
            message = json.dumps(e, separators=(",", ":"))
            encoded_size = len(message.encode("utf-8"))
            timestamp = e["_aws"]["Timestamp"]

            # If appending this event would push us over a CloudWatch limit,
            # flush first so the buffer always fits in a single PutLogEvents.
            if self._buffered_events and (
                len(self._buffered_events) >= _MAX_BUFFERED_EVENTS
                or self._buffered_bytes + encoded_size > _MAX_BUFFERED_BYTES
            ):
                self.flush(refresh=False)

            self._buffered_events.append({"timestamp": timestamp, "message": message})
            self._buffered_bytes += encoded_size

    def flush(self, refresh=True):
        """
        Ship the in-memory buffer to CloudWatch Logs.

        :param refresh: When ``True`` (the end-of-run flush issued by
            ``on_benchmark_complete`` before ``calculate_results`` reads the
            samples back), block until the just-shipped events are queryable
            via Logs Insights so the derived run summary/results aren't
            computed against not-yet-ingested data. CloudWatch Logs has a
            documented multi-second ingest delay, so without this wait the
            read races the ingest and the summary comes back blank.
            Intermediate flushes (``refresh=False``) skip the wait so
            buffer-full flushes stay fast.

        On a transient write failure the buffer is restored so a follow-up
        flush can retry the same events rather than losing them.
        """
        if not self._buffered_events:
            if refresh:
                # Even with an empty buffer, a prior refresh=False flush may
                # have shipped events that aren't queryable yet; wait for them.
                self._wait_for_ingest()
            return
        if self._writer is None:
            raise RuntimeError(
                "CloudWatchMetricsStore.flush called before open(create=True)")
        sw = time.StopWatch()
        sw.start()
        events_to_send = self._buffered_events
        prior_bytes = self._buffered_bytes
        self._buffered_events = []
        self._buffered_bytes = 0
        try:
            sent = self._writer.write_batch(events_to_send)
        except Exception:
            # Re-buffer so the events aren't lost on a transient failure;
            # a follow-up flush can retry the same batch.
            self._buffered_events = events_to_send + self._buffered_events
            self._buffered_bytes = prior_bytes + self._buffered_bytes
            raise
        self._shipped_events[self._log_stream_name()] += sent
        self._stats_cache.clear()
        sw.stop()
        self.logger.info(
            "CloudWatch datastore: shipped %d EMF events to %s in %.3fs",
            sent, self._cw_config.metrics_log_group, sw.total_time())
        if refresh:
            self._wait_for_ingest()

    def _wait_for_ingest(self):
        """
        Poll Logs Insights until all events of this run are queryable, so that
        ``calculate_results`` reads complete data. Gives up with a warning after
        ``_REFRESH_MAX_WAIT_SECONDS`` rather than hanging. Sleeps via
        ``insights.safe_sleep`` so the wait shares the read path's test-time
        monkeypatch.
        """
        if not self._shipped_events:
            return
        expected = sum(self._shipped_events.values())
        streams = ", ".join(f'"{stream}"' for stream in self._shipped_events)
        query = f"filter @logStream in [{streams}]\n| stats count(*) as count"
        console.info("Waiting until CloudWatch has indexed all samples. This can take a few minutes.", logger=self.logger)
        attempt = 0
        waited = 0.0
        while True:
            try:
                rows = self._probe_insights(query, limit=1)
            except insights.InsightsQueryError as e:
                if _is_permanent_query_error(e):
                    # A permanent read failure (e.g. logs:StartQuery denied)
                    # can never become queryable, so sleeping out the full
                    # backoff budget is wasted time — the summary will be blank
                    # regardless. Bail immediately; the raw samples are still
                    # preserved in CloudWatch Logs.
                    console.warn(f"The results will be blank because the samples cannot be read back from CloudWatch ({e}). They are "
                                 "preserved in CloudWatch Logs.", logger=self.logger)
                    return
                # Transient failure — treat like a not-yet-ingested probe and
                # keep backing off within the budget.
                rows = []
            count = 0
            if rows:
                count = int(insights.to_float(rows[0].get("count")) or 0)
            if count >= expected:
                self.logger.info(
                    "CloudWatch datastore: ingest visible after %d probe(s); "
                    "results are queryable.", attempt + 1)
                return
            if waited >= _REFRESH_MAX_WAIT_SECONDS:
                console.warn(f"The results may be incomplete because only {count} of {expected} samples were readable from CloudWatch "
                             f"after {_REFRESH_MAX_WAIT_SECONDS:.0f}s. All samples are preserved in CloudWatch Logs.", logger=self.logger)
                return
            wait = min(
                _REFRESH_MAX_BACKOFF_SECONDS,
                _REFRESH_BASE_BACKOFF_SECONDS * (2 ** attempt),
            )
            insights.safe_sleep(wait)
            waited += wait
            attempt += 1

    def to_externalizable(self, clear=False):
        # The events are already in CloudWatch, the process that reads them only needs to know how many to wait for.
        self.flush(refresh=False)
        return self._shipped_events

    def bulk_add(self, memento):
        if memento:
            self._shipped_events.update(memento)

    def close(self):
        """
        Close the store. We override the base ``close()`` (which calls
        ``self.flush()`` with the default ``refresh=True``) to flush with
        ``refresh=False``. By the time ``close()`` runs, ``on_benchmark_complete``
        has already issued the end-of-run ``flush(refresh=True)`` and paid the
        ingest-wait once; letting the base method wait a second time would add
        another full ``_REFRESH_MAX_WAIT_SECONDS`` on shutdown for no benefit
        (the buffer is empty and nothing new was shipped).
        """
        self.logger.info("Closing metrics store.")
        self.flush(refresh=False)
        self._clear_meta_info()
        self.opened = False

    # ------------------------------------------------------------------ reads
    # Backed by CloudWatch Logs Insights against the configured metrics
    # log group. Every query is scoped to the current TestExecutionId so reads
    # never bleed across runs.

    def _read_logs_client(self):
        """
        Lazily build a CloudWatch Logs client for read-only operations.
        Reuses the writer's client if open() already established one;
        otherwise builds a fresh client (skipping STS probe — reads only
        need logs:* permissions, no need to surface caller identity).
        """
        if self._logs_client is not None:
            return self._logs_client
        self._logs_client = self._client_factory.logs_client()
        return self._logs_client

    def _insights_window(self):
        """
        Time window used for every Insights query on this store. Spans
        the test-execution timestamp (epoch seconds) up to "now"; broad enough
        that a slow benchmark plus clock skew still falls inside.

        ``time.from_iso8601`` returns a naive datetime — we explicitly
        attach UTC because OSB's ``to_iso8601`` (osbenchmark/time.py:38)
        always serializes UTC, and ``.timestamp()`` on a naive datetime
        would otherwise apply the local timezone and skew the window by
        hours on non-UTC hosts.
        """
        ts = time.from_iso8601(self._test_execution_timestamp)
        ts_utc = ts.replace(tzinfo=_datetime.timezone.utc)
        start = int(ts_utc.timestamp()) - 60  # 60s grace for clock skew
        end = int(_time.time()) + 60
        return start, end

    @staticmethod
    def _escape_query_value(value):
        """
        Defensive escaping for values interpolated into Insights query
        strings. Backticks and double-quotes would break out of the
        quoted literal; replace them with underscores. OSB inputs
        (workload-defined task / operation names) shouldn't contain
        these in practice, but the workload track files are user-
        authored — defending against accidental query corruption is
        cheap.
        """
        return str(value).replace("`", "_").replace('"', "_")

    @staticmethod
    def _field_name(name):
        """
        Canonical transform for a metric *name* when it is used as a queried
        field. The write path stores the metric under the key produced by
        ``emf._sanitize_metric_name`` (e.g. ``recall@k`` -> ``recall_k``),
        so reads MUST apply the same transform or they query a field that
        was never written. This differs from ``_escape_query_value`` (which
        only strips backticks/quotes for injection safety and leaves ``@``
        intact) and is used for field *names*, not field *values*.
        """
        return _sanitize_metric_name(str(name))

    def _filter_clause(self, name, task, operation_type, sample_type, node_name):
        """Build the ``filter`` clause shared by every read-side query."""
        safe_name = self._field_name(name)
        parts = [f'TestExecutionId = "{self._test_execution_id}"']
        parts.append(f'ispresent(`{safe_name}`)')
        if task is not None:
            parts.append(f'Task = "{self._escape_query_value(task)}"')
        if operation_type is not None:
            parts.append(f'OperationType = "{self._escape_query_value(operation_type)}"')
        if sample_type is not None:
            parts.append(f'SampleType = "{sample_type.name.lower()}"')
        if node_name is not None:
            parts.append(f'`meta.node_name` = "{self._escape_query_value(node_name)}"')
        return " and ".join(parts)

    def _run_insights(self, query: str, limit: int = 10_000):
        """Wrap insights.run_query with this store's log group / window.

        Returns ``[]`` if the query fails for any reason (Insights
        timeout, permission denied, log group missing, throttle
        exhaustion). The result-summary path
        (``test_execution_orchestrator.calculate_results``) tolerates empty
        results by returning ``None`` / ``0.0`` from the calling
        read methods, so a read-permission gap doesn't crash the
        benchmark. Reads of the test-execution / results stores are
        already fail-soft via FileBackedCompositeTestExecutionStore."""
        start, end = self._insights_window()
        try:
            return insights.run_query(
                self._read_logs_client(),
                self._cw_config.metrics_log_group,
                query, start, end, limit=limit,
            )
        except insights.InsightsQueryError as e:
            self.logger.warning(
                "CloudWatch Logs Insights query failed (%s); falling back "
                "to empty result. Reports for this test run will be blank.",
                e,
            )
            return []

    def _probe_insights(self, query: str, limit: int = 1):
        """Like ``_run_insights`` but lets ``InsightsQueryError`` propagate
        instead of fail-softing to ``[]``. Used by ``_wait_for_ingest`` so it
        can distinguish a permanent read failure (bail out early) from a
        not-yet-ingested probe (keep polling)."""
        start, end = self._insights_window()
        return insights.run_query(
            self._read_logs_client(),
            self._cw_config.metrics_log_group,
            query, start, end, limit=limit,
        )

    # Fields that the parent's standard accessors read; we always coerce
    # these to float when materializing docs so callers like
    # ``GlobalStatsCalculator.duration`` (which reads ``relative-time-ms``)
    # don't accidentally get Insights's string-typed values.
    _NUMERIC_DOC_FIELDS = frozenset({"value", "relative-time-ms"})

    def _row_to_doc(self, row, name):
        """
        Materialize an Insights row into the OSB doc shape callers
        expect: ``{value, task, operation, operation-type, sample-type,
        unit, relative-time-ms, meta: {node_name, success}, ...}``.
        ``value`` is taken from the metric-named column (the EMF pivot
        from emf.build_event). The column is keyed by the *sanitized* metric
        name (the query's ``| fields`` clause selects ``_field_name(name)``,
        and the EMF write path stores under the same sanitized key), so we
        must look it up under the sanitized name too — reading the raw name
        returns ``None`` for any metric containing sanitized characters
        (e.g. ``recall@k`` -> ``recall_k``).
        """
        doc = {"value": insights.to_float(row.get(self._field_name(name)))}
        if row.get("Task") is not None:
            doc["task"] = row["Task"]
        if row.get("OperationType") is not None:
            doc["operation-type"] = row["OperationType"]
        if row.get("Operation") is not None:
            doc["operation"] = row["Operation"]
        if row.get("SampleType") is not None:
            doc["sample-type"] = row["SampleType"]
        if row.get("Unit") is not None:
            doc["unit"] = row["Unit"]
        if row.get("RelativeTimeMs") is not None:
            doc["relative-time-ms"] = insights.to_float(row["RelativeTimeMs"])
        # Telemetry / aggregate fields consumed by GlobalStatsCalculator's
        # ml_processing_time_stats (job/min/mean/median/max) — reconstructed
        # when present so those summaries aren't silently empty. Numerics are
        # coerced; ``job`` stays a string.
        if row.get("job") is not None:
            doc["job"] = row["job"]
        for agg_field in ("min", "mean", "median", "max"):
            if row.get(agg_field) is not None:
                doc[agg_field] = insights.to_float(row[agg_field])
        meta = {}
        if row.get("meta.node_name") is not None:
            meta["node_name"] = row["meta.node_name"]
        if row.get("meta.success") is not None:
            meta["success"] = row["meta.success"]
        # total_transform_metric keys off meta.transform_id.
        if row.get("meta.transform_id") is not None:
            meta["transform_id"] = row["meta.transform_id"]
        if meta:
            doc["meta"] = meta
        return doc

    # Common set of fields fetched alongside the metric value so the
    # caller's mapper can read any of OSB's standard doc fields without
    # the read path having to guess at intent. Includes the telemetry
    # aggregate fields (job/min/mean/median/max) and meta.transform_id so
    # ml_processing_time_stats / total_transform_metric can reconstruct
    # their docs. ``per-shard`` is intentionally absent: the EMF write path
    # (build_event) does not persist it, so it cannot be reconstructed —
    # get_raw guards against the resulting missing key (see get_raw).
    _DEFAULT_FIELDS_QUERY = (
        "Task, OperationType, Operation, SampleType, Unit, "
        "RelativeTimeMs, `min`, mean, median, `max`, job, "
        "`meta.node_name`, `meta.success`, `meta.transform_id`"
    )

    # OSB callers pass canonical (dashed) doc field names as sort keys (e.g.
    # ``duration()`` sorts on ``relative-time-ms``), but the EMF write path
    # stores those under PascalCase top-level keys. Translate so the sort
    # actually orders on a populated field instead of a null one.
    _CANONICAL_TO_EMF_FIELD = {
        "relative-time-ms": "RelativeTimeMs",
        "operation-type": "OperationType",
        "sample-type": "SampleType",
        "task": "Task",
        "operation": "Operation",
        "unit": "Unit",
    }

    def _get(self, name, task, operation_type, sample_type, node_name, mapper):
        filter_ = self._filter_clause(name, task, operation_type, sample_type, node_name)
        safe_name = self._field_name(name)
        query = (
            f"filter {filter_}\n"
            f"| fields `{safe_name}`, {self._DEFAULT_FIELDS_QUERY}\n"
            f"| limit 10000"
        )
        rows = self._run_insights(query)
        return [mapper(self._row_to_doc(row, name)) for row in rows]

    def get_raw(self, name, task=None, operation_type=None, sample_type=None,
                node_name=None, mapper=lambda doc: doc):
        """
        Guarded ``get_raw``: some callers map onto nested fields the EMF
        write path does not persist (notably ``shard_stats`` reads
        ``doc['per-shard']``, which ``emf.build_event`` never stores). The
        parent would let the mapper raise ``KeyError`` and abort result
        calculation for the whole run. Here we materialize each row, then
        skip rows whose mapper raises ``KeyError`` (missing reconstructed
        field) so a metric that can't be fully reconstructed yields an empty
        result — matching the fail-soft contract of the other read methods —
        rather than crashing the summary.
        """
        filter_ = self._filter_clause(name, task, operation_type, sample_type, node_name)
        safe_name = self._field_name(name)
        query = (
            f"filter {filter_}\n"
            f"| fields `{safe_name}`, {self._DEFAULT_FIELDS_QUERY}\n"
            f"| limit 10000"
        )
        rows = self._run_insights(query)
        results = []
        skipped = 0
        for row in rows:
            doc = self._row_to_doc(row, name)
            try:
                results.append(mapper(doc))
            except KeyError as e:
                skipped += 1
                self.logger.debug(
                    "get_raw(%s): skipping row missing field %s "
                    "(not reconstructable from EMF)", name, e)
        if skipped:
            self.logger.warning(
                "CloudWatch datastore: get_raw(%s) skipped %d of %d row(s) "
                "lacking a field the caller requires (e.g. per-shard stats "
                "are not persisted by the EMF write path); that aggregate "
                "will be empty in the summary.", name, skipped, len(rows))
        return results

    def get_one(self, name, sample_type=None, node_name=None, task=None,
                mapper=lambda doc: doc["value"],
                sort_key=None, sort_reverse=False):
        filter_ = self._filter_clause(name, task, None, sample_type, node_name)
        order = "desc" if sort_reverse else "asc"
        # Translate canonical OSB field names (e.g. ``relative-time-ms``) to
        # the EMF stored name (``RelativeTimeMs``) so the sort orders on a
        # field that actually carries a value.
        if sort_key:
            sort_field = self._CANONICAL_TO_EMF_FIELD.get(sort_key, sort_key)
        else:
            sort_field = "@timestamp"
        safe_name = self._field_name(name)
        # Always fetch the full default field set so mappers like
        # ``doc["relative-time-ms"]`` or ``doc["unit"]`` resolve to
        # properly-typed values regardless of which sort key the caller
        # supplied. _row_to_doc coerces numerics.
        query = (
            f"filter {filter_}\n"
            f"| fields `{safe_name}`, {self._DEFAULT_FIELDS_QUERY}, `{sort_field}`\n"
            f"| sort `{sort_field}` {order}\n"
            f"| limit 1"
        )
        rows = self._run_insights(query, limit=1)
        if not rows:
            return None
        return mapper(self._row_to_doc(rows[0], name))

    # The percentiles that results contain by default. Others need a query of their own.
    _GROUPED_PERCENTILES = (50, 90, 99, 99.9, 99.99, 100)

    def _grouped_stats(self, name):
        """
        Queries the statistics of a metric for all tasks at once and caches them. Calculating the results of a test
        execution reads many statistics for every task, which would be too slow and expensive with a query for each.
        """
        if name not in self._stats_cache:
            field = f"`{self._field_name(name)}`"
            functions = ", ".join([f"min({field}) as min", f"max({field}) as max", f"sum({field}) as sum", "count(*) as count",
                                   "latest(Unit) as unit", *(_percentile(field, p) for p in self._GROUPED_PERCENTILES)])
            self._stats_cache[name] = self._run_insights(
                f"filter {self._filter_clause(name, None, None, None, None)}\n"
                f"| stats {functions} by Task, OperationType, SampleType")
        return self._stats_cache[name]

    @staticmethod
    def _matching(rows, task, operation_type, sample_type):
        expected = {"Task": task, "OperationType": operation_type, "SampleType": sample_type.name.lower() if sample_type else None}
        return [row for row in rows if all(value is None or row.get(field) == value for field, value in expected.items())]

    def get_unit(self, name, task=None, operation_type=None, node_name=None):
        if node_name:
            return super().get_unit(name, task, operation_type, node_name)
        return next((row["unit"] for row in self._matching(self._grouped_stats(name), task, operation_type, None) if row.get("unit")), None)

    def get_error_rate(self, task, operation_type=None, sample_type=None):
        key = "error rate"
        if key not in self._stats_cache:
            self._stats_cache[key] = self._run_insights(
                f"filter {self._filter_clause('service_time', None, None, None, None)}\n"
                "| stats count(*) as samples by Task, OperationType, SampleType, `meta.success`")
        samples = collections.Counter()
        for row in self._matching(self._stats_cache[key], task, operation_type, sample_type):
            # Insights returns booleans as "0"/"1" or "true"/"false"
            samples[row.get("meta.success") in ("true", "1")] += int(insights.to_float(row["samples"]))
        return samples[False] / samples.total() if samples else 0.0

    def get_stats(self, name, task=None, operation_type=None, sample_type=None):
        """:return: ``{count, min, max, avg, sum}`` like the OpenSearch ``stats`` aggregation, or None if there are no samples."""
        rows = self._matching(self._grouped_stats(name), task, operation_type, sample_type)
        if not rows:
            return None
        values = {field: [insights.to_float(row[field]) for row in rows] for field in ("count", "min", "max", "sum")}
        count, total = int(sum(values["count"])), sum(values["sum"])
        return {"count": count, "min": min(values["min"]), "max": max(values["max"]), "avg": total / count, "sum": total}

    def get_task_end_time(self, task):
        stats = self.get_stats("task_end_time", task)
        return stats["max"] if stats else None

    def get_percentiles(self, name, task=None, operation_type=None, sample_type=None, percentiles=None):
        """:return: An OrderedDict ``{<percentile>: <value>}``, or None if there are no samples."""
        percentiles = sorted(percentiles or [99, 99.9, 100], key=float)
        rows = self._matching(self._grouped_stats(name), task, operation_type, sample_type)
        if not rows:
            return None
        # percentiles of several groups can't be combined
        if len(rows) > 1 or not {float(p) for p in percentiles} <= set(self._GROUPED_PERCENTILES):
            field = f"`{self._field_name(name)}`"
            rows = self._run_insights(
                f"filter {self._filter_clause(name, task, operation_type, sample_type, None)}\n"
                f"| stats {', '.join(_percentile(field, p) for p in percentiles)}")
            if not rows:
                return None
        return collections.OrderedDict((str(p), insights.to_float(rows[0].get(_alias(p)))) for p in percentiles)

    def __str__(self):
        return "CloudWatch metrics store"


def _alias(percentile) -> str:
    """:return: The name of a percentile in query results, which can't contain dots."""
    return f"p_{float(percentile):g}".replace(".", "_")


def _percentile(field, percentile) -> str:
    # pct() doesn't accept 100
    function = f"max({field})" if float(percentile) >= 100 else f"pct({field}, {percentile})"
    return f"{function} as {_alias(percentile)}"

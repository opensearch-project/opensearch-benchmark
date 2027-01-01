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

import collections
import glob
import json
import logging
import math
import os
import pickle
import random
import statistics
import sys
import time
import zlib
import webbrowser
from enum import Enum, IntEnum
from http.client import responses
import psutil
import opensearchpy.helpers
import tabulate

from osbenchmark import client, time, exceptions, config, version, paths
from osbenchmark.utils import convert, console, io, versions
from osbenchmark.visualizations.benchmark_report_renderer import render_results_html
from osbenchmark.cloud_provider import CloudProviderFactory


class OsClient:
    """
    Provides a stripped-down client interface that is easier to exchange for testing
    """

    def __init__(self, client, cluster_version=None):
        self._client = client
        self.logger = logging.getLogger(__name__)
        self._cluster_version = cluster_version
        self._cluster_distribution = None

    def probe_version(self):
        info = self.guarded(self._client.info)
        try:
            self._cluster_version = versions.components(info["version"]["number"])
        except BaseException:
            msg = "Could not determine version of metrics cluster"
            self.logger.exception(msg)
            raise exceptions.BenchmarkError(msg)

        try:
            self._cluster_distribution = info["version"]["distribution"]
        except BaseException:
            msg = "Could not determine distribution of metrics cluster, assuming elasticsearch"
            self.logger.exception(msg)
            self._cluster_distribution = "elasticsearch"

    def put_template(self, name, template):
        return self.guarded(self._client.indices.put_template, name=name, body=template)

    def template_exists(self, name):
        return self.guarded(self._client.indices.exists_template, name)

    def delete_template(self,  name):
        self.guarded(self._client.indices.delete_template, name)

    def get_index(self, name):
        return self.guarded(self._client.indices.get,  name)

    def create_index(self, index):
        # ignore 400 cause by IndexAlreadyExistsException when creating an index
        return self.guarded(self._client.indices.create, index=index, ignore=400)

    def exists(self, index):
        return self.guarded(self._client.indices.exists, index=index)

    def refresh(self, index):
        return self.guarded(self._client.indices.refresh, index=index)

    def bulk_index(self, index, doc_type, items):
        self.guarded(opensearchpy.helpers.bulk, self._client, items, index=index, chunk_size=5000)

    def index(self, index, doc_type, item, id=None):
        doc = {
            "_source": item
        }
        if id:
            doc["_id"] = id
        self.bulk_index(index, doc_type, [doc])

    def search(self, index, body):
        return self.guarded(self._client.search, index=index, body=body)

    def guarded(self, target, *args, **kwargs):
        # pylint: disable=import-outside-toplevel
        import opensearchpy
        max_execution_count = 11
        execution_count = 0

        while execution_count < max_execution_count:
            time_to_sleep = 2 ** execution_count + random.random()
            execution_count += 1

            try:
                return target(*args, **kwargs)
            except opensearchpy.exceptions.AuthenticationException:
                # we know that it is just one host (see OsClientFactory)
                node = self._client.transport.hosts[0]
                msg = "The configured user could not authenticate against your OpenSearch metrics store running on host [%s] at " \
                      "port [%s] (wrong password?). Please fix the configuration in [%s]." % \
                      (node["host"], node["port"], config.ConfigFile().location)
                self.logger.exception(msg)
                raise exceptions.SystemSetupError(msg)
            except opensearchpy.exceptions.AuthorizationException:
                node = self._client.transport.hosts[0]
                msg = "The configured user does not have enough privileges to run the operation [%s] against your OpenSearch metrics " \
                      "store running on host [%s] at port [%s]. Please specify a user with enough " \
                      "privileges in the configuration in [%s]." % \
                      (target.__name__, node["host"], node["port"], config.ConfigFile().location)
                self.logger.exception(msg)
                raise exceptions.SystemSetupError(msg)
            except opensearchpy.exceptions.ConnectionTimeout:
                if execution_count < max_execution_count:
                    self.logger.debug("Connection timeout in attempt [%d/%d].", execution_count, max_execution_count)
                    time.sleep(time_to_sleep)
                else:
                    operation = target.__name__
                    self.logger.exception("Connection timeout while running [%s] (retried %d times).", operation, max_execution_count)
                    node = self._client.transport.hosts[0]
                    msg = "A connection timeout occurred while running the operation [%s] against your OpenSearch metrics store on " \
                          "host [%s] at port [%s]." % (operation, node["host"], node["port"])
                    raise exceptions.BenchmarkError(msg)
            except opensearchpy.exceptions.ConnectionError:
                node = self._client.transport.hosts[0]
                msg = "Could not connect to your OpenSearch metrics store. Please check that it is running on host [%s] at port [%s]" \
                      " or fix the configuration in [%s]." % (node["host"], node["port"], config.ConfigFile().location)
                self.logger.exception(msg)
                raise exceptions.SystemSetupError(msg)
            except opensearchpy.TransportError as e:
                if e.status_code in (502, 503, 504, 429) and execution_count < max_execution_count:
                    self.logger.debug("%s (code: %d) in attempt [%d/%d]. Sleeping for [%f] seconds.",
                                      responses[e.status_code], e.status_code, execution_count, max_execution_count, time_to_sleep)
                    time.sleep(time_to_sleep)
                else:
                    node = self._client.transport.hosts[0]
                    msg = "A transport error occurred while running the operation [%s] against your OpenSearch metrics store on " \
                          "host [%s] at port [%s]." % (target.__name__, node["host"], node["port"])
                    self.logger.exception(msg)
                    raise exceptions.BenchmarkError(msg)

            except opensearchpy.exceptions.OpenSearchException:
                node = self._client.transport.hosts[0]
                msg = "An unknown error occurred while running the operation [%s] against your OpenSearch metrics store on host [%s] " \
                      "at port [%s]." % (target.__name__, node["host"], node["port"])
                self.logger.exception(msg)
                # this does not necessarily mean it's a system setup problem...
                raise exceptions.BenchmarkError(msg)


class OsClientFactory:
    """
    Abstracts how the OpenSearch client is created. Intended for testing.
    """

    def __init__(self, cfg):
        self._config = cfg
        host = self._config.opts("reporting", "datastore.host")
        port = self._config.opts("reporting", "datastore.port")
        secure = convert.to_bool(self._config.opts("reporting", "datastore.secure"))
        user = self._config.opts("reporting", "datastore.user", default_value=None, mandatory=False)
        provider = CloudProviderFactory.get_provider_from_config(self._config)

        if user is None and provider is None:
            raise exceptions.ConfigError("To use an OpenSearch datastore, specify datastore.user or provider like datastore.amazon_aws_log_in")
        if provider:
            provider.parse_log_in_params(config=self._config, for_metrics_datastore=True)
        if user:
            try:
                password = os.environ["OSB_DATASTORE_PASSWORD"]
            except KeyError:
                try:
                    password = self._config.opts("reporting", "datastore.password")
                except exceptions.ConfigError:
                    raise exceptions.ConfigError(
                        "No password configured through [reporting] configuration or OSB_DATASTORE_PASSWORD environment variable."
                    ) from None
        verify = self._config.opts("reporting", "datastore.ssl.verification_mode", default_value="full", mandatory=False) != "none"
        ca_path = self._config.opts("reporting", "datastore.ssl.certificate_authorities", default_value=None, mandatory=False)
        self.probe_version = self._config.opts("reporting", "datastore.probe.cluster_version", default_value=True, mandatory=False)

        # Instead of duplicating code, we're just adapting the metrics store specific properties to match the regular client options.
        client_options = {
            "use_ssl": secure,
            "verify_certs": verify,
            "timeout": 120
        }
        if ca_path:
            client_options["ca_certs"] = ca_path
        if user and password:
            client_options["basic_auth_user"] = user
            client_options["basic_auth_password"] = password

        if provider:
            client_options = provider.update_client_options_for_metrics(client_options)

        factory = client.OsClientFactory(hosts=[{"host": host, "port": port}], client_options=client_options)
        self._client = factory.create()

    def create(self):
        c = OsClient(self._client)
        if self.probe_version:
            c.probe_version()
        return c


class IndexTemplateProvider:
    """
    Abstracts how the OSB index template is retrieved. Intended for testing.
    """

    def __init__(self, cfg):
        self._config = cfg
        self.script_dir = self._config.opts("node", "benchmark.root")
        self._number_of_shards = self._config.opts("reporting", "datastore.number_of_shards", default_value=None, mandatory=False)
        self._number_of_replicas = self._config.opts("reporting", "datastore.number_of_replicas",
                                                     default_value=None, mandatory=False)

    def metrics_template(self):
        return self._read("metrics-template")

    def test_executions_template(self):
        return self._read("test-executions-template")

    def results_template(self):
        return self._read("results-template")

    def _read(self, template_name):
        with open("%s/resources/%s.json" % (self.script_dir, template_name), encoding="utf-8") as f:
            template = json.load(f)
            if self._number_of_shards is not None:
                if int(self._number_of_shards) < 1:
                    raise exceptions.SystemSetupError(
                        f"The setting: datastore.number_of_shards must be >= 1. Please "
                        f"check the configuration in {self._config.config_file.location}"
                    )
                template["settings"]["index"]["number_of_shards"] = int(self._number_of_shards)
            if self._number_of_replicas is not None:
                template["settings"]["index"]["number_of_replicas"] = int(self._number_of_replicas)
            return json.dumps(template)


class MetaInfoScope(Enum):
    """
    Defines the scope of a meta-information. Meta-information provides more context for a metric, for example the concrete version
    of OpenSearch that has been benchmarked or environment information like CPU model or OS.
    """
    cluster = 1
    """
    Cluster level meta-information is valid for all nodes in the cluster (e.g. the benchmarked OpenSearch version)
    """
    node = 3
    """
    Node level meta-information is valid for a single node (e.g. GC times)
    """


def calculate_results(store, test_execution):
    calc = GlobalStatsCalculator(
        store,
        test_execution.workload,
        test_execution.test_procedure,
        latency_percentiles=test_execution.latency_percentiles,
        throughput_percentiles=test_execution.throughput_percentiles
        )
    return calc()


def calculate_system_results(store, node_name):
    calc = SystemStatsCalculator(store, node_name)
    return calc()


def metrics_store(cfg, read_only=True, workload=None, test_procedure=None, cluster_config=None, meta_info=None):
    """
    Creates a proper metrics store based on the current configuration.

    :param cfg: Config object.
    :param read_only: Whether to open the metrics store only for reading (Default: True).
    :return: A metrics store implementation.
    """
    cls = metrics_store_class(cfg)
    store = cls(cfg=cfg, meta_info=meta_info)
    logging.getLogger(__name__).info("Creating %s", str(store))

    # Phase B: prefer the reverted internal cfg key, fall back to the pre-revert
    # key so the tree stays runnable until the CLI producer flips.
    test_execution_id = cfg.opts("system", "test_execution.id", mandatory=False) \
        or cfg.opts("system", "test_run.id")
    test_execution_timestamp = cfg.opts("system", "time.start")
    selected_cluster_config = cfg.opts("builder", "cluster_config.names") \
        if cluster_config is None else cluster_config

    store.open(
        test_execution_id, test_execution_timestamp,
        workload, test_procedure, selected_cluster_config,
        create=not read_only)
    return store


def metrics_store_class(cfg):
    entry = _datastore_factories(cfg)["metrics_store_class"]
    # Allow registry entries to defer class resolution to first use by
    # registering a 0-arg callable instead of the class itself. This avoids
    # forcing import-time circular dependencies for backends (e.g.
    # CloudWatch) that import from osbenchmark.metrics at module top.
    return entry() if callable(entry) and not isinstance(entry, type) else entry


# Datastore registry. Each entry maps a `datastore.type` value to a factory
# bundle used by `metrics_store_class`, `test_execution_store`, and `results_store`.
# Entries are added via `register_datastore` so future backends (e.g.
# CloudWatch) can plug in without editing this module directly.
_DATASTORE_REGISTRY = {}


def register_datastore(datastore_type, metrics_store_class,  # noqa: A002 — shadows the module function intentionally
                       test_execution_store, results_store,
                       test_execution_store_log_message, results_store_log_message):
    """
    Register a metrics datastore backend.

    :param datastore_type: The string value matched against
        ``cfg.opts("reporting", "datastore.type")``.
    :param metrics_store_class: A ``MetricsStore`` subclass (a class object,
        not an instance) returned from ``metrics_store_class(cfg)``.
    :param test_execution_store: Callable ``cfg -> TestExecutionStore`` invoked by
        ``test_execution_store(cfg)``.
    :param results_store: Callable ``cfg -> ResultsStore`` invoked by
        ``results_store(cfg)``.
    :param test_execution_store_log_message: Log line emitted when the test-execution
        store is created. Preserved verbatim for log-scrape compatibility.
    :param results_store_log_message: Log line emitted when the results
        store is created. Preserved verbatim for log-scrape compatibility.
    """
    _DATASTORE_REGISTRY[datastore_type] = {
        "metrics_store_class": metrics_store_class,
        "test_execution_store": test_execution_store,
        "results_store": results_store,
        "test_execution_store_log_message": test_execution_store_log_message,
        "results_store_log_message": results_store_log_message,
    }


def _datastore_factories(cfg):
    """
    Look up the factory bundle for the configured datastore type.

    When no entry matches ``datastore.type``, the default bundle is returned
    so behavior matches the pre-registry implementation: any non-registered
    value falls through to the in-memory / file / no-op stores.
    """
    return _DATASTORE_REGISTRY.get(cfg.opts("reporting", "datastore.type"), _DATASTORE_DEFAULT)


_DATASTORE_DEFAULT = {
    "metrics_store_class": None,  # populated below once classes are imported
    "test_execution_store": lambda cfg: FileTestExecutionStore(cfg),  # pylint: disable=unnecessary-lambda
    "results_store": lambda cfg: NoopResultsStore(),
    "test_execution_store_log_message": "Creating file test execution store",
    "results_store_log_message": "Creating no-op results store",
}


def extract_user_tags_from_config(cfg):
    """
    Extracts user tags into a structured dict

    :param cfg: The current configuration object.
    :return: A dict containing user tags. If no user tags are given, an empty dict is returned.
    """
    # Phase B: prefer the reverted config section, fall back to the pre-revert
    # section so the tree stays runnable until the CLI producer flips.
    user_tags = cfg.opts("test_execution", "user.tag", mandatory=False) \
        or cfg.opts("test_run", "user.tag", mandatory=False)
    return extract_user_tags_from_string(user_tags)


def extract_user_tags_from_string(user_tags):
    """
    Extracts user tags into a structured dict

    :param user_tags: A string containing user tags (tags separated by comma, key and value separated by colon).
    :return: A dict containing user tags. If no user tags are given, an empty dict is returned.
    """
    user_tags_dict = {}
    if user_tags and user_tags.strip() != "":
        try:
            for user_tag in user_tags.split(","):
                user_tag_key, user_tag_value = user_tag.split(":")
                user_tags_dict[user_tag_key] = user_tag_value
        except ValueError:
            msg = "User tag keys and values have to separated by a ':'. Invalid value [%s]" % user_tags
            logging.getLogger(__name__).exception(msg)
            raise exceptions.SystemSetupError(msg)
    return user_tags_dict


class SampleType(IntEnum):
    Warmup = 0
    Normal = 1


class MetricsStore:  # pylint: disable=too-many-public-methods
    """
    Abstract metrics store
    """

    def __init__(self, cfg, clock=time.Clock, meta_info=None):
        """
        Creates a new metrics store.

        :param cfg: The config object. Mandatory.
        :param clock: This parameter is optional and needed for testing.
        :param meta_info: This parameter is optional and intended for creating a metrics store with a previously serialized meta-info.
        """
        self._config = cfg
        self._test_execution_id = None
        self._test_execution_timestamp = None
        self._workload = None
        self._workload_params = cfg.opts("workload", "params", default_value={}, mandatory=False)
        self._test_procedure = None
        self._cluster_config = None
        self._cluster_config_name = None
        self._environment_name = cfg.opts("system", "env.name")
        self.opened = False
        if meta_info is None:
            self._meta_info = {}
        else:
            self._meta_info = meta_info
        # ensure mandatory keys are always present
        if MetaInfoScope.cluster not in self._meta_info:
            self._meta_info[MetaInfoScope.cluster] = {}
        if MetaInfoScope.node not in self._meta_info:
            self._meta_info[MetaInfoScope.node] = {}
        self._clock = clock
        self._stop_watch = self._clock.stop_watch()
        self.logger = logging.getLogger(__name__)

    def open(self, test_execution_id=None, test_execution_timestamp=None, workload_name=None,\
         test_procedure_name=None, cluster_config_name=None, ctx=None,\
         create=False):
        """
        Opens a metrics store for a specific test_execution, workload, test_procedure and cluster_config.

        :param test_execution_id: The test execution id. This attribute is sufficient to uniquely identify a test_execution.
        :param test_execution_timestamp: The test execution timestamp as a datetime.
        :param workload_name: Workload name.
        :param test_procedure_name: TestProcedure name.
        :param cluster_config_name: ClusterConfigInstance name.
        :param ctx: An metrics store open context retrieved from another metrics store with ``#open_context``.
        :param create: True if an index should be created (if necessary). This is typically True, when attempting to write metrics and
        False when it is just opened for reading (as we can assume all necessary indices exist at this point).
        """
        if ctx:
            # back-compat: accept both 3.x test-execution-id and pre-3.x test-run-id.
            self._test_execution_id = ctx["test-execution-id"] if "test-execution-id" in ctx else ctx["test-run-id"]
            self._test_execution_timestamp = ctx["test-execution-timestamp"] if "test-execution-timestamp" in ctx \
                else ctx["test-run-timestamp"]
            self._workload = ctx["workload"]
            self._test_procedure = ctx["test_procedure"]
            self._cluster_config = ctx["cluster-config-instance"]
        else:
            self._test_execution_id = test_execution_id
            self._test_execution_timestamp = time.to_iso8601(test_execution_timestamp)
            self._workload = workload_name
            self._test_procedure = test_procedure_name
            self._cluster_config = cluster_config_name
        assert self._test_execution_id is not None, "Attempting to open metrics store without a test run id"
        assert self._test_execution_timestamp is not None, "Attempting to open metrics store without a test run timestamp"

        self._cluster_config_name = "+".join(self._cluster_config) \
            if isinstance(self._cluster_config, list) \
                else self._cluster_config

        self.logger.info("Opening metrics store for test run timestamp=[%s], workload=[%s],"
        "test_procedure=[%s], cluster_config=[%s]",
                         self._test_execution_timestamp, self._workload, self._test_procedure, self._cluster_config)

        user_tags = extract_user_tags_from_config(self._config)
        for k, v in user_tags.items():
            # prefix user tag with "tag_" in order to avoid clashes with our internal meta data
            self.add_meta_info(MetaInfoScope.cluster, None, "tag_%s" % k, v)
        # Don't store it for each metrics record as it's probably sufficient on test run level
        # self.add_meta_info(MetaInfoScope.cluster, None, "benchmark_version", version.version())
        self._stop_watch.start()
        self.opened = True

    def reset_relative_time(self):
        """
        Resets the internal relative-time counter to zero.
        """
        self._stop_watch.start()

    def flush(self, refresh=True):
        """
        Explicitly flushes buffered metrics to the metric store. It is not required to flush before closing the metrics store.
        """
        raise NotImplementedError("abstract method")

    def close(self):
        """
        Closes the metric store. Note that it is mandatory to close the metrics store when it is no longer needed as it only persists
        metrics on close (in order to avoid additional latency during the benchmark).
        """
        self.logger.info("Closing metrics store.")
        self.flush()
        self._clear_meta_info()
        self.opened = False

    def add_meta_info(self, scope, scope_key, key, value):
        """
        Adds new meta information to the metrics store. All metrics entries that are created after calling this method are guaranteed to
        contain the added meta info (provided is on the same level or a level below, e.g. a cluster level metric will not contain node
        level meta information but all cluster level meta information will be contained in a node level metrics record).

        :param scope: The scope of the meta information. See MetaInfoScope.
        :param scope_key: The key within the scope. For cluster level metrics None is expected, for node level metrics the node name.
        :param key: The key of the meta information.
        :param value: The value of the meta information.
        """
        if scope == MetaInfoScope.cluster:
            self._meta_info[MetaInfoScope.cluster][key] = value
        elif scope == MetaInfoScope.node:
            if scope_key not in self._meta_info[MetaInfoScope.node]:
                self._meta_info[MetaInfoScope.node][scope_key] = {}
            self._meta_info[MetaInfoScope.node][scope_key][key] = value
        else:
            raise exceptions.SystemSetupError("Unknown meta info scope [%s]" % scope)

    def _clear_meta_info(self):
        """
        Clears all internally stored meta-info. This is considered OSB internal API and not intended for normal client consumption.
        """
        self._meta_info = {
            MetaInfoScope.cluster: {},
            MetaInfoScope.node: {}
        }

    @property
    def open_context(self):
        return {
            "test-execution-id": self._test_execution_id,
            "test-execution-timestamp": self._test_execution_timestamp,
            "workload": self._workload,
            "test_procedure": self._test_procedure,
            "cluster-config-instance": self._cluster_config
        }

    def put_value_cluster_level(self, name, value, unit=None, task=None, operation=None, operation_type=None, sample_type=SampleType.Normal,
                                absolute_time=None, relative_time=None, meta_data=None):
        """
        Adds a new cluster level value metric.

        :param name: The name of the metric.
        :param value: The metric value. It is expected to be numeric.
        :param unit: The unit of this metric value (e.g. ms, docs/s). Optional. Defaults to None.
        :param task: The task name to which this value applies. Optional. Defaults to None.
        :param operation: The operation name to which this value applies. Optional. Defaults to None.
        :param operation_type: The operation type to which this value applies. Optional. Defaults to None.
        :param sample_type: Whether this is a warmup or a normal measurement sample. Defaults to SampleType.Normal.
        :param absolute_time: The absolute timestamp in seconds since epoch when this metric record is stored. Defaults to None. The metrics
               store will derive the timestamp automatically.
        :param relative_time: The relative timestamp in seconds since the start of the benchmark when this metric record is stored.
               Defaults to None. The metrics store will derive the timestamp automatically.
        :param meta_data: A dict, containing additional key-value pairs. Defaults to None.
        """
        self._put_metric(MetaInfoScope.cluster, None, name, value, unit, task, operation, operation_type, sample_type, absolute_time,
                         relative_time, meta_data)

    def put_value_node_level(self, node_name, name, value, unit=None, task=None, operation=None, operation_type=None,
                             sample_type=SampleType.Normal, absolute_time=None, relative_time=None, meta_data=None):
        """
        Adds a new node level value metric.

        :param name: The name of the metric.
        :param node_name: The name of the cluster node for which this metric has been determined.
        :param value: The metric value. It is expected to be numeric.
        :param unit: The unit of this metric value (e.g. ms, docs/s). Optional. Defaults to None.
        :param task: The task name to which this value applies. Optional. Defaults to None.
        :param operation: The operation name to which this value applies. Optional. Defaults to None.
        :param operation_type: The operation type to which this value applies. Optional. Defaults to None.
        :param sample_type: Whether this is a warmup or a normal measurement sample. Defaults to SampleType.Normal.
        :param absolute_time: The absolute timestamp in seconds since epoch when this metric record is stored. Defaults to None. The metrics
               store will derive the timestamp automatically.
        :param relative_time: The relative timestamp in seconds since the start of the benchmark when this metric record is stored.
               Defaults to None. The metrics store will derive the timestamp automatically.
        :param meta_data: A dict, containing additional key-value pairs. Defaults to None.
        """
        self._put_metric(MetaInfoScope.node, node_name, name, value, unit, task, operation, operation_type, sample_type, absolute_time,
                         relative_time, meta_data)

    def _put_metric(self, level, level_key, name, value, unit, task, operation, operation_type, sample_type, absolute_time=None,
                    relative_time=None, meta_data=None):
        if level == MetaInfoScope.cluster:
            meta = self._meta_info[MetaInfoScope.cluster].copy()
        elif level == MetaInfoScope.node:
            meta = self._meta_info[MetaInfoScope.cluster].copy()
            if level_key in self._meta_info[MetaInfoScope.node]:
                meta.update(self._meta_info[MetaInfoScope.node][level_key])
        else:
            raise exceptions.SystemSetupError("Unknown meta info level [%s] for metric [%s]" % (level, name))
        if meta_data:
            meta.update(meta_data)

        if absolute_time is None:
            absolute_time = self._clock.now()
        if relative_time is None:
            relative_time = self._stop_watch.split_time()

        doc = {
            "@timestamp": time.to_epoch_millis(absolute_time),
            "relative-time-ms": convert.seconds_to_ms(relative_time),
            "test-execution-id": self._test_execution_id,
            "test-execution-timestamp": self._test_execution_timestamp,
            "environment": self._environment_name,
            "workload": self._workload,
            "test_procedure": self._test_procedure,
            "cluster-config-instance": self._cluster_config_name,
            "name": name,
            "value": value,
            "unit": unit,
            "sample-type": sample_type.name.lower(),
            "meta": meta
        }
        if task:
            doc["task"] = task
        if operation:
            doc["operation"] = operation
        if operation_type:
            doc["operation-type"] = operation_type
        if self._workload_params:
            doc["workload-params"] = self._workload_params
        self._add(doc)

    def put_doc(self, doc, level=None, node_name=None, meta_data=None, absolute_time=None, relative_time=None):
        """
        Adds a new document to the metrics store. It will merge additional properties into the doc such as timestamps or workload info.

        :param doc: The raw document as a ``dict``. Ownership is transferred to the metrics store (i.e. don't reuse that object).
        :param level: Whether these are cluster or node-level metrics. May be ``None`` if not applicable.
        :param node_name: The name of the node in case metrics are on node level.
        :param meta_data: A dict, containing additional key-value pairs. Defaults to None.
        :param absolute_time: The absolute timestamp in seconds since epoch when this metric record is stored. Defaults to None. The metrics
               store will derive the timestamp automatically.
        :param relative_time: The relative timestamp in seconds since the start of the benchmark when this metric record is stored.
               Defaults to None. The metrics store will derive the timestamp automatically.
        """
        if level == MetaInfoScope.cluster:
            meta = self._meta_info[MetaInfoScope.cluster].copy()
        elif level == MetaInfoScope.node:
            meta = self._meta_info[MetaInfoScope.cluster].copy()
            if node_name in self._meta_info[MetaInfoScope.node]:
                meta.update(self._meta_info[MetaInfoScope.node][node_name])
        elif level is None:
            meta = None
        else:
            raise exceptions.SystemSetupError("Unknown meta info level [{}]".format(level))

        if meta and meta_data:
            meta.update(meta_data)

        if absolute_time is None:
            absolute_time = self._clock.now()
        if relative_time is None:
            relative_time = self._stop_watch.split_time()

        doc.update({
            "@timestamp": time.to_epoch_millis(absolute_time),
            "relative-time-ms": convert.seconds_to_ms(relative_time),
            "test-execution-id": self._test_execution_id,
            "test-execution-timestamp": self._test_execution_timestamp,
            "environment": self._environment_name,
            "workload": self._workload,
            "test_procedure": self._test_procedure,
            "cluster-config-instance": self._cluster_config_name,

        })
        if meta:
            doc["meta"] = meta
        if self._workload_params:
            doc["workload-params"] = self._workload_params

        self._add(doc)

    def bulk_add(self, memento):
        """
        Adds raw metrics store documents previously created with #to_externalizable()

        :param memento: The external representation as returned by #to_externalizable().
        """
        if memento:
            self.logger.debug("Restoring in-memory representation of metrics store.")
            for doc in pickle.loads(zlib.decompress(memento)):
                self._add(doc)

    def to_externalizable(self, clear=False):
        raise NotImplementedError("abstract method")

    def _add(self, doc):
        """
        Adds a new document to the metrics store

        :param doc: The new document.
        """
        raise NotImplementedError("abstract method")

    def get_one(self, name, sample_type=None, node_name=None, task=None, mapper=lambda doc: doc["value"],
                sort_key=None, sort_reverse=False):
        """
        Gets one value for the given metric name (even if there should be more than one).

        :param name: The metric name to query.
        :param sample_type The sample type to query. Optional. By default, all samples are considered.
        :param node_name The name of the node where this metric was gathered. Optional.
        :param task The task name to query. Optional.
        :param sort_key The key to sort the docs before returning the first value. Optional.
        :param sort_reverse  The flag to reverse the sort. Optional.
        :return: The corresponding value for the given metric name or None if there is no value.
        """
        raise NotImplementedError("abstract method")

    @staticmethod
    def _first_or_none(values):
        return values[0] if values else None

    def get(self, name, task=None, operation_type=None, sample_type=None, node_name=None):
        """
        Gets all raw values for the given metric name.

        :param name: The metric name to query.
        :param task The task name to query. Optional.
        :param operation_type The operation type to query. Optional.
        :param sample_type The sample type to query. Optional. By default, all samples are considered.
        :param node_name The name of the node where this metric was gathered. Optional.
        :return: A list of all values for the given metric.
        """
        return self._get(name, task, operation_type, sample_type, node_name, lambda doc: doc["value"])

    def get_raw(self, name, task=None, operation_type=None, sample_type=None, node_name=None, mapper=lambda doc: doc):
        """
        Gets all raw records for the given metric name.

        :param name: The metric name to query.
        :param task The task name to query. Optional.
        :param operation_type The operation type to query. Optional.
        :param sample_type The sample type to query. Optional. By default, all samples are considered.
        :param node_name The name of the node where this metric was gathered. Optional.
        :param mapper A record mapper. By default, the complete record is returned.
        :return: A list of all raw records for the given metric.
        """
        return self._get(name, task, operation_type, sample_type, node_name, mapper)

    def get_unit(self, name, task=None, operation_type=None, node_name=None):
        """
        Gets the unit for the given metric name.

        :param name: The metric name to query.
        :param task The task name to query. Optional.
        :param operation_type The operation type to query. Optional.
        :param node_name The name of the node where this metric was gathered. Optional.
        :return: The corresponding unit for the given metric name or None if no metric record is available.
        """
        # does not make too much sense to ask for a sample type here
        return self._first_or_none(self._get(name, task, operation_type, None, node_name, lambda doc: doc["unit"]))

    def _get(self, name, task, operation_type, sample_type, node_name, mapper):
        raise NotImplementedError("abstract method")

    def get_error_rate(self, task, operation_type=None, sample_type=None):
        """
        Gets the error rate for a specific task.

        :param task The task name to query.
        :param operation_type The operation type to query. Optional.
        :param sample_type The sample type to query. Optional. By default, all samples are considered.
        :return: A float between 0.0 and 1.0 (inclusive) representing the error rate.
        """
        raise NotImplementedError("abstract method")

    def get_task_end_time(self, task):
        """
        Gets the point in time at which the last request of a task has finished. This is read from the ``task_end_time``
        metric, which is recorded for all requests and is therefore not affected by request metrics downsampling. It is the
        basis of the ``duration`` of a task.

        :param task The task name to query.
        :return: The time in milliseconds, relative to the start of the task, at which the last request of any client
                 has completed (request start + service time) or None if there is no ``task_end_time`` for this task.
        """
        raise NotImplementedError("abstract method")

    def get_stats(self, name, task=None, operation_type=None, sample_type=None):
        """
        Gets standard statistics for the given metric.

        :param name: The metric name to query.
        :param task The task name to query. Optional.
        :param operation_type The operation type to query. Optional.
        :param sample_type The sample type to query. Optional. By default, all samples are considered.
        :return: A metric_stats structure.
        """
        raise NotImplementedError("abstract method")

    def get_percentiles(self, name, task=None, operation_type=None, sample_type=None, percentiles=None):
        """
        Retrieves percentile metrics for the given metric.

        :param name: The metric name to query.
        :param task The task name to query. Optional.
        :param operation_type The operation type to query. Optional.
        :param sample_type The sample type to query. Optional. By default, all samples are considered.
        :param percentiles: An optional list of percentiles to show. If None is provided, by default the 99th, 99.9th and 100th percentile
        are determined. Ensure that there are enough data points in the metrics store (e.g. it makes no sense to retrieve a 99.9999
        percentile when there are only 10 values).
        :return: An ordered dictionary of the determined percentile values in ascending order. Key is the percentile, value is the
        determined value at this percentile. If no percentiles could be determined None is returned.
        """
        raise NotImplementedError("abstract method")

    def get_median(self, name, task=None, operation_type=None, sample_type=None):
        """
        Retrieves median value of the given metric.

        :param name: The metric name to query.
        :param task The task name to query. Optional.
        :param operation_type The operation type to query. Optional.
        :param sample_type The sample type to query. Optional. By default, all samples are considered.
        :return: The median value.
        """
        median = "50.0"
        percentiles = self.get_percentiles(name, task, operation_type, sample_type, percentiles=[median])
        return percentiles[median] if percentiles else None

    def get_mean(self, name, task=None, operation_type=None, sample_type=None):
        """
        Retrieves mean of the given metric.

        :param name: The metric name to query.
        :param task The task name to query. Optional.
        :param operation_type The operation type to query. Optional.
        :param sample_type The sample type to query. Optional. By default, all samples are considered.
        :return: The mean.
        """
        stats = self.get_stats(name, task, operation_type, sample_type)
        return stats["avg"] if stats else None


class OsMetricsStore(MetricsStore):
    """
    A metrics store backed by OpenSearch.
    """
    METRICS_DOC_TYPE = "_doc"

    def __init__(self,
                 cfg,
                 client_factory_class=OsClientFactory,
                 index_template_provider_class=IndexTemplateProvider,
                 clock=time.Clock, meta_info=None):
        """
        Creates a new metrics store.

        :param cfg: The config object. Mandatory.
        :param client_factory_class: This parameter is optional and needed for testing.
        :param index_template_provider_class: This parameter is optional and needed for testing.
        :param clock: This parameter is optional and needed for testing.
        :param meta_info: This parameter is optional and intended for creating a metrics store with a previously serialized meta-info.
        """
        MetricsStore.__init__(self, cfg=cfg, clock=clock, meta_info=meta_info)
        self._index = None
        self._client = client_factory_class(cfg).create()
        self._index_template_provider = index_template_provider_class(cfg)
        self._docs = None

    def open(self, test_execution_id=None, test_execution_timestamp=None, workload_name=None, \
        test_procedure_name=None, cluster_config_name=None, ctx=None, \
        create=False):
        self._docs = []
        MetricsStore.open(
            self, test_execution_id, test_execution_timestamp,
            workload_name, test_procedure_name,
            cluster_config_name, ctx, create)
        self._index = self.index_name()
        # reduce a bit of noise in the metrics cluster log
        if create:
            # always update the mapping to the latest version
            self._client.put_template("benchmark-metrics", self._get_template())
            if not self._client.exists(index=self._index):
                self._client.create_index(index=self._index)
            else:
                self.logger.info("[%s] already exists.", self._index)
        else:
            # we still need to check for the correct index name - prefer the one with the suffix
            new_name = self._migrated_index_name(self._index)
            if self._client.exists(index=new_name):
                self._index = new_name

        # ensure we can search immediately after opening
        self._client.refresh(index=self._index)

    def index_name(self):
        ts = time.from_iso8601(self._test_execution_timestamp)
        return "benchmark-metrics-%04d-%02d" % (ts.year, ts.month)

    def _migrated_index_name(self, original_name):
        return "{}.new".format(original_name)

    def _get_template(self):
        return self._index_template_provider.metrics_template()

    def flush(self, refresh=True):
        if self._docs:
            sw = time.StopWatch()
            sw.start()
            self._client.bulk_index(index=self._index, doc_type=OsMetricsStore.METRICS_DOC_TYPE, items=self._docs)
            sw.stop()
            self.logger.info("Successfully added %d metrics documents for test run timestamp=[%s], workload=[%s], "
                             "test_procedure=[%s], cluster_config=[%s] in [%f] seconds.",
                             len(self._docs), self._test_execution_timestamp,
                             self._workload, self._test_procedure, self._cluster_config, sw.total_time())
        self._docs = []
        # ensure we can search immediately after flushing
        if refresh:
            self._client.refresh(index=self._index)

    def _add(self, doc):
        self._docs.append(doc)

    def _get(self, name, task, operation_type, sample_type, node_name, mapper):
        query = {
            "query": self._query_by_name(name, task, operation_type, sample_type, node_name)
        }
        self.logger.debug("Issuing get against index=[%s], query=[%s].", self._index, query)
        result = self._client.search(index=self._index, body=query)
        self.logger.debug("Metrics query produced [%s] results.", result["hits"]["total"])
        return [mapper(v["_source"]) for v in result["hits"]["hits"]]

    def get_one(self, name, sample_type=None, node_name=None, task=None, mapper=lambda doc: doc["value"],
                sort_key=None, sort_reverse=False):
        order = "desc" if sort_reverse else "asc"
        query = {
            "query": self._query_by_name(name, task, None, sample_type, node_name),
            "size": 1
        }
        if sort_key:
            query["sort"] = [{sort_key: {"order": order}}]
        self.logger.debug("Issuing get against index=[%s], query=[%s].", self._index, query)
        result = self._client.search(index=self._index, body=query)
        hits = result["hits"]["total"]
        # OpenSearch 1.0+
        if isinstance(hits, dict):
            hits = hits["value"]
        self.logger.debug("Metrics query produced [%s] results.", hits)
        if hits > 0:
            return mapper(result["hits"]["hits"][0]["_source"])
        else:
            return None

    def get_error_rate(self, task, operation_type=None, sample_type=None):
        query = {
            "query": self._query_by_name("service_time", task, operation_type, sample_type, None),
            "size": 0,
            "aggs": {
                "error_rate": {
                    "terms": {
                        "field": "meta.success"
                    }
                }
            }
        }
        self.logger.debug("Issuing get_error_rate against index=[%s], query=[%s]", self._index, query)
        result = self._client.search(index=self._index, body=query)
        buckets = result["aggregations"]["error_rate"]["buckets"]
        self.logger.debug("Query returned [%d] buckets.", len(buckets))
        count_success = 0
        count_errors = 0
        for bucket in buckets:
            k = bucket["key_as_string"]
            doc_count = int(bucket["doc_count"])
            self.logger.debug("Processing key [%s] with [%d] docs.", k, doc_count)
            if k == "true":
                count_success = doc_count
            elif k == "false":
                count_errors = doc_count
            else:
                self.logger.warning("Unrecognized bucket key [%s] with [%d] docs.", k, doc_count)

        if count_errors == 0:
            return 0.0
        elif count_success == 0:
            return 1.0
        else:
            return count_errors / (count_errors + count_success)

    def get_task_end_time(self, task):
        query = {
            "query": self._query_by_name("task_end_time", task, None, None, None),
            "size": 0,
            "aggs": {
                "task_end_time": {
                    "max": {
                        "field": "value"
                    }
                }
            }
        }
        self.logger.debug("Issuing get_task_end_time against index=[%s], query=[%s]", self._index, query)
        result = self._client.search(index=self._index, body=query)
        return result["aggregations"]["task_end_time"]["value"]

    def get_stats(self, name, task=None, operation_type=None, sample_type=None):
        """
        Gets standard statistics for the given metric name.

        :return: A metric_stats structure.
        """
        query = {
            "query": self._query_by_name(name, task, operation_type, sample_type, None),
            "size": 0,
            "aggs": {
                "metric_stats": {
                    "stats": {
                        "field": "value"
                    }
                }
            }
        }
        self.logger.debug("Issuing get_stats against index=[%s], query=[%s]", self._index, query)
        result = self._client.search(index=self._index, body=query)
        return result["aggregations"]["metric_stats"]

    def get_percentiles(self, name, task=None, operation_type=None, sample_type=None, percentiles=None):
        if percentiles is None:
            percentiles = [99, 99.9, 100]
        query = {
            "query": self._query_by_name(name, task, operation_type, sample_type, None),
            "size": 0,
            "aggs": {
                "percentile_stats": {
                    "percentiles": {
                        "field": "value",
                        "percents": percentiles
                    }
                }
            }
        }
        self.logger.debug("Issuing get_percentiles against index=[%s], query=[%s]", self._index, query)
        result = self._client.search(index=self._index, body=query)
        hits = result["hits"]["total"]
        # OpenSearch 1.0+
        if isinstance(hits, dict):
            hits = hits["value"]
        self.logger.debug("get_percentiles produced %d hits", hits)
        if hits > 0:
            raw = result["aggregations"]["percentile_stats"]["values"]
            return collections.OrderedDict(sorted(raw.items(), key=lambda t: float(t[0])))
        else:
            return None

    def _query_by_name(self, name, task, operation_type, sample_type, node_name):
        q = {
            "bool": {
                "filter": [
                    {
                        # back-compat: match docs written with either 3.x test-execution-id
                        # or pre-3.x test-run-id (fields cannot be aliased without reindex).
                        "bool": {
                            "should": [
                                {"term": {"test-execution-id": self._test_execution_id}},
                                {"term": {"test-run-id": self._test_execution_id}}
                            ],
                            "minimum_should_match": 1
                        }
                    },
                    {
                        "term": {
                            "name": name
                        }
                    }
                ]
            }
        }
        if task:
            q["bool"]["filter"].append({
                "term": {
                    "task": task
                }
            })
        if operation_type:
            q["bool"]["filter"].append({
                "term": {
                    "operation-type": operation_type
                }
            })
        if sample_type:
            q["bool"]["filter"].append({
                "term": {
                    "sample-type": sample_type.name.lower()
                }
            })
        if node_name:
            q["bool"]["filter"].append({
                "term": {
                    "meta.node_name": node_name
                }
            })
        return q

    def to_externalizable(self, clear=False):
        # no need for an externalizable representation - stores everything directly
        return None

    @property
    def index(self) -> str:
        return self._index

    @property
    def test_execution_id(self) -> str:
        return self._test_execution_id

    def __str__(self):
        return "OpenSearch metrics store"


class InMemoryMetricsStore(MetricsStore):
    # Note that this implementation can run out of memory; generally, this can occur when ingesting very large corpora.

    # Approx size of a metrics doc (after tracking memory consumption during ingestion.
    DOC_SIZE_IN_BYTES = 1500

    # Warn when memory consumption crosses this threshold (percentage usage).
    MEMORY_WARNING_THRESHOLD = 85

    # Check memory usage every-so-many docs.
    MEMORY_CHECK_FREQUENCY = 10000

    def __init__(self, cfg, clock=time.Clock, meta_info=None):
        """

        Creates a new metrics store.

        :param cfg: The config object. Mandatory.
        :param clock: This parameter is optional and needed for testing.
        :param meta_info: This parameter is optional and intended for creating a metrics store with a previously serialized meta-info.
        """
        super().__init__(cfg=cfg, clock=clock, meta_info=meta_info)
        self.docs = []
        self.doc_count = 0
        self.logger = logging.getLogger(__name__)
        self.out_of_memory = False
        self.memory_available_threshold = psutil.virtual_memory().total * (100 - self.MEMORY_WARNING_THRESHOLD) / 100

    def __del__(self):
        """
        Deletes the metrics store instance.
        """
        del self.docs

    def _add(self, doc):
        if self.out_of_memory:
            return
        if self.doc_count % self.MEMORY_CHECK_FREQUENCY == 0 and psutil.virtual_memory().available < self.memory_available_threshold:
            console.warn("Memory threshold exceeded by in-memory metrics store, not adding additional entries", logger=self.logger)
            self.out_of_memory = True
            return
        self.docs.append(doc)
        self.doc_count += 1


    def flush(self, refresh=True):
        pass

    def to_externalizable(self, clear=False):
        docs = self.docs
        if clear:
            self.docs = []
            self.doc_count = 0
            self.out_of_memory = False
        if len(docs) * self.DOC_SIZE_IN_BYTES > psutil.virtual_memory().available - self.memory_available_threshold:
            console.warn("Memory threshold exceeded by in-memory metrics store, skipping summary generation for current operation",
                         logger=self.logger)
            return None
        compressed = zlib.compress(pickle.dumps(docs))
        self.logger.debug("Compression changed size of metric store from [%d] bytes to [%d] bytes",
                         sys.getsizeof(docs, -1), sys.getsizeof(compressed, -1))
        return compressed

    def get_percentiles(self, name, task=None, operation_type=None, sample_type=None, percentiles=None):
        if percentiles is None:
            percentiles = [99, 99.9, 100]
        result = collections.OrderedDict()
        values = self.get(name, task, operation_type, sample_type)
        if len(values) > 0:
            sorted_values = sorted(values)
            for percentile in percentiles:
                result[percentile] = self.percentile_value(sorted_values, percentile)
        return result

    @staticmethod
    def percentile_value(sorted_values, percentile):
        """
        Calculates a percentile value for a given list of values and a percentile.

        The implementation is based on http://onlinestatbook.com/2/introduction/percentiles.html

        :param sorted_values: A sorted list of raw values for which a percentile should be calculated.
        :param percentile: A percentile between [0, 100]
        :return: the corresponding percentile value.
        """
        rank = float(percentile) / 100.0 * (len(sorted_values) - 1)
        if rank == int(rank):
            return sorted_values[int(rank)]
        else:
            lr = math.floor(rank)
            lr_next = math.ceil(rank)
            fr = rank - lr
            lower_score = sorted_values[lr]
            higher_score = sorted_values[lr_next]
            return lower_score + (higher_score - lower_score) * fr

    def get_error_rate(self, task, operation_type=None, sample_type=None):
        error = 0
        total_count = 0
        for doc in self.docs:
            # we can use any request metrics record (i.e. service time or latency)
            if doc["name"] == "service_time" and doc["task"] == task and \
                    (operation_type is None or doc["operation-type"] == operation_type) and \
                    (sample_type is None or doc["sample-type"] == sample_type.name.lower()):
                total_count += 1
                if doc["meta"]["success"] is False:
                    error += 1
        if total_count > 0:
            return error / total_count
        else:
            return 0.0

    def get_task_end_time(self, task):
        end_times = [doc["value"]
                     for doc in self.docs
                     if doc["name"] == "task_end_time" and doc["task"] == task]
        return max(end_times) if end_times else None

    def get_stats(self, name, task=None, operation_type=None, sample_type=SampleType.Normal):
        values = self.get(name, task, operation_type, sample_type)
        sorted_values = sorted(values)
        if len(sorted_values) > 0:
            return {
                "count": len(sorted_values),
                "min": sorted_values[0],
                "max": sorted_values[-1],
                "avg": statistics.mean(sorted_values),
                "sum": sum(sorted_values)
            }
        else:
            return None

    def _get(self, name, task, operation_type, sample_type, node_name, mapper):
        return [mapper(doc)
                for doc in self.docs
                if doc["name"] == name and
                (task is None or doc["task"] == task) and
                (operation_type is None or doc["operation-type"] == operation_type) and
                (sample_type is None or doc["sample-type"] == sample_type.name.lower()) and
                (node_name is None or doc.get("meta", {}).get("node_name") == node_name)
                ]

    def get_one(self, name, sample_type=None, node_name=None, task=None, mapper=lambda doc: doc["value"],
                sort_key=None, sort_reverse=False):
        if sort_key:
            docs = sorted(self.docs, key=lambda k: k[sort_key], reverse=sort_reverse)
        else:
            docs = self.docs
        for doc in docs:
            if (doc["name"] == name and (task is None or doc["task"] == task) and
                    (sample_type is None or doc["sample-type"] == sample_type.name.lower()) and
                    (node_name is None or doc.get("meta", {}).get("node_name") == node_name)):
                return mapper(doc)
        return None

    def __str__(self):
        return "in-memory metrics store"


def test_execution_store(cfg):
    """
    Creates a proper test_execution store based on the current configuration.
    :param cfg: Config object. Mandatory.
    :return: A test_execution store implementation.
    """
    factories = _datastore_factories(cfg)
    logging.getLogger(__name__).info(factories["test_execution_store_log_message"])
    return factories["test_execution_store"](cfg)


def results_store(cfg):
    """
    Creates a proper test_execution store based on the current configuration.
    :param cfg: Config object. Mandatory.
    :return: A test_execution store implementation.
    """
    factories = _datastore_factories(cfg)
    logging.getLogger(__name__).info(factories["results_store_log_message"])
    return factories["results_store"](cfg)


def list_test_helper(store_item, title):
    def format_dict(d):
        if d:
            items = sorted(d.items())
            return ", ".join(["%s=%s" % (k, v) for k, v in items])
        else:
            return None

    test_executions = []
    for test_execution in store_item:
        test_executions.append([
            test_execution.test_execution_id,
            time.to_iso8601(test_execution.test_execution_timestamp),
            test_execution.workload,
            format_dict(test_execution.workload_params),
            test_execution.test_procedure_name,
            test_execution.cluster_config_name,
            format_dict(test_execution.user_tags),
            test_execution.workload_revision,
            test_execution.cluster_config_revision])

    if len(test_executions) > 0:
        console.println(f"\nRecent {title}:\n")
        console.println(tabulate.tabulate(
            test_executions,
            headers=[
                "TestExecution ID",
                "TestExecution Timestamp",
                "Workload",
                "Workload Parameters",
                "TestProcedure",
                "ClusterConfigInstance",
                "User Tags",
                "workload Revision",
                "Cluster Config Revision"
                ]))
    else:
        console.println("")
        console.println(f"No recent {title} found.")

def list_test_executions(cfg):
    list_test_helper(test_execution_store(cfg).list(), "test-executions")

def list_aggregated_results(cfg):
    list_test_helper(test_execution_store(cfg).list_aggregations(), "aggregated-results")

def create_test_execution(cfg, workload, test_procedure, workload_revision=None):
    cluster_config = cfg.opts("builder", "cluster_config.names")
    environment = cfg.opts("system", "env.name")
    # Phase B: prefer the reverted internal cfg keys, fall back to the pre-revert
    # keys so the tree stays runnable until the CLI producer flips.
    test_execution_id = cfg.opts("system", "test_execution.id", mandatory=False) \
        or cfg.opts("system", "test_run.id")
    test_execution_timestamp = cfg.opts("system", "time.start")
    user_tags = extract_user_tags_from_config(cfg)
    pipeline = cfg.opts("test_execution", "pipeline", mandatory=False) \
        or cfg.opts("test_run", "pipeline")
    workload_params = cfg.opts("workload", "params")
    cluster_config_params = cfg.opts("builder", "cluster_config.params")
    plugin_params = cfg.opts("builder", "plugin.params")
    benchmark_version = version.version()
    benchmark_revision = version.revision()
    latency_percentiles = cfg.opts("workload", "latency.percentiles", mandatory=False,
                                   default_value=GlobalStatsCalculator.DEFAULT_LATENCY_PERCENTILES)
    throughput_percentiles = cfg.opts("workload", "throughput.percentiles", mandatory=False,
                                      default_value=GlobalStatsCalculator.DEFAULT_THROUGHPUT_PERCENTILES)
    # In tests, we don't get the default command-line arg value for percentiles,
    # so supply them as defaults here as well

    return TestExecution(benchmark_version, benchmark_revision,
    environment, test_execution_id, test_execution_timestamp,
    pipeline, user_tags, workload,
    workload_params, test_procedure, cluster_config, cluster_config_params,
    plugin_params, workload_revision, latency_percentiles=latency_percentiles,
    throughput_percentiles=throughput_percentiles)


class TestExecution:
    def __init__(self, benchmark_version, benchmark_revision, environment_name,
                 test_execution_id, test_execution_timestamp, pipeline, user_tags,
                 workload, workload_params, test_procedure, cluster_config,
                 cluster_config_params, plugin_params,
                 workload_revision=None, cluster_config_revision=None,
                 distribution_version=None, distribution_flavor=None,
                 revision=None, results=None, meta_data=None, latency_percentiles=None, throughput_percentiles=None):
        if results is None:
            results = {}
        # this happens when the test run is created initially
        if meta_data is None:
            meta_data = {}
            if workload:
                meta_data.update(workload.meta_data)
            if test_procedure:
                meta_data.update(test_procedure.meta_data)
        if latency_percentiles:
            # split comma-separated string into list of floats
            latency_percentiles = [float(value) for value in latency_percentiles.split(",")]
        if throughput_percentiles:
            throughput_percentiles = [float(value) for value in throughput_percentiles.split(",")]
        self.benchmark_version = benchmark_version
        self.benchmark_revision = benchmark_revision
        self.environment_name = environment_name
        self.test_execution_id = test_execution_id
        self.test_execution_timestamp = test_execution_timestamp
        self.pipeline = pipeline
        self.user_tags = user_tags
        self.workload = workload
        self.workload_params = workload_params
        self.test_procedure = test_procedure
        self.cluster_config = cluster_config
        self.cluster_config_params = cluster_config_params
        self.plugin_params = plugin_params
        self.workload_revision = workload_revision
        self.cluster_config_revision = cluster_config_revision
        self.distribution_version = distribution_version
        self.distribution_flavor = distribution_flavor
        self.revision = revision
        self.results = results
        self.meta_data = meta_data
        self.latency_percentiles = latency_percentiles
        self.throughput_percentiles = throughput_percentiles


    @property
    def workload_name(self):
        return str(self.workload)

    @property
    def test_procedure_name(self):
        return str(self.test_procedure) if self.test_procedure else None

    @property
    def cluster_config_name(self):
        return "+".join(self.cluster_config) \
            if isinstance(self.cluster_config, list) \
                else self.cluster_config

    def add_results(self, results):
        self.results = results

    def as_dict(self):
        """
        :return: A dict representation suitable for persisting this test run instance as JSON.
        """
        d = {
            "benchmark-version": self.benchmark_version,
            "benchmark-revision": self.benchmark_revision,
            "environment": self.environment_name,
            "test-execution-id": self.test_execution_id,
            "test-execution-timestamp": time.to_iso8601(self.test_execution_timestamp),
            "pipeline": self.pipeline,
            "user-tags": self.user_tags,
            "workload": self.workload_name,
            "cluster-config-instance": self.cluster_config,
            "cluster": {
                "revision": self.revision,
                "distribution-version": self.distribution_version,
                "distribution-flavor": self.distribution_flavor,
                "cluster-config-revision": self.cluster_config_revision,
            }
        }
        if self.results:
            # if results was loaded from JSON it’s already a dict
            if isinstance(self.results, dict):
                d["results"] = self.results
            elif hasattr(self.results, "as_dict"):
                d["results"] = self.results.as_dict()
            else:
                # Fallback: just stick whatever it is in there
                d["results"] = self.results
        if self.workload_revision:
            d["workload-revision"] = self.workload_revision
        d["test_procedure"] = self.test_procedure_name
        if self.workload_params:
            d["workload-params"] = self.workload_params
        if self.cluster_config_params:
            d["cluster-config-instance-params"] = self.cluster_config_params
        if self.plugin_params:
            d["plugin-params"] = self.plugin_params
        return d
    def to_result_dicts(self):
        """
        :return: a list of dicts, suitable for persisting the results of this test run in a format that is Kibana-friendly.
        """
        result_template = {
            "benchmark-version": self.benchmark_version,
            "benchmark-revision": self.benchmark_revision,
            "environment": self.environment_name,
            "test-execution-id": self.test_execution_id,
            "test-execution-timestamp": time.to_iso8601(self.test_execution_timestamp),
            "distribution-version": self.distribution_version,
            "distribution-flavor": self.distribution_flavor,
            "user-tags": self.user_tags,
            "workload": self.workload_name,
            "test_procedure": self.test_procedure_name,
            "cluster-config-instance": self.cluster_config_name,
            # allow to logically delete records, e.g. for UI purposes when we only want to show the latest result
            "active": True
        }
        if self.distribution_version:
            result_template["distribution-major-version"] = versions.major_version(self.distribution_version)
        if self.cluster_config_revision:
            result_template["cluster-config-revision"] = self.cluster_config_revision
        if self.workload_revision:
            result_template["workload-revision"] = self.workload_revision
        if self.workload_params:
            result_template["workload-params"] = self.workload_params
        if self.cluster_config_params:
            result_template["cluster-config-instance-params"] = self.cluster_config_params
        if self.plugin_params:
            result_template["plugin-params"] = self.plugin_params
        if self.meta_data:
            result_template["meta"] = self.meta_data

        all_results = []

        for item in self.results.as_flat_list():
            result = result_template.copy()
            result.update(item)
            all_results.append(result)

        return all_results

    @classmethod
    def from_dict(cls, d):
        user_tags = d.get("user-tags", {})
        # TODO: cluster is optional for BWC. This can be removed after some grace period.
        cluster = d.get("cluster", {})
        # back-compat: accept both 3.x test-execution-id and pre-3.x test-run-id.
        # Explicit "in" checks (not .get) so a doc missing BOTH keys still raises KeyError.
        test_execution_id = d["test-execution-id"] if "test-execution-id" in d else d["test-run-id"]
        test_execution_timestamp = d["test-execution-timestamp"] if "test-execution-timestamp" in d \
            else d["test-run-timestamp"]
        # back-compat: accept the pre-2.x provision-config-* field names (1.x vocab) as
        # fallbacks for the reverted cluster-config-* names. Explicit "in" on the required
        # config-instance field so a doc missing BOTH still raises KeyError (matches id/timestamp).
        cluster_config = d["cluster-config-instance"] if "cluster-config-instance" in d \
            else d["provision-config-instance"]
        cluster_config_params = d.get("cluster-config-instance-params", d.get("provision-config-instance-params"))
        return TestExecution(d["benchmark-version"], d.get("benchmark-revision"), d["environment"], test_execution_id,
                    time.from_iso8601(test_execution_timestamp),
                    d["pipeline"], user_tags, d["workload"], d.get("workload-params"),
                    d.get("test_procedure"), cluster_config,
                    cluster_config_params, d.get("plugin-params"),
                    workload_revision=d.get("workload-revision"),
                    cluster_config_revision=cluster.get("cluster-config-revision", cluster.get("provision-config-revision")),
                    distribution_version=cluster.get("distribution-version"),
                    distribution_flavor=cluster.get("distribution-flavor"),
                    revision=cluster.get("revision"), results=d.get("results"), meta_data=d.get("meta", {}))


class TestExecutionStore:
    def __init__(self, cfg):
        self.cfg = cfg
        self.environment_name = cfg.opts("system", "env.name")

    def find_by_test_execution_id(self, test_execution_id):
        raise NotImplementedError("abstract method")

    def list(self):
        raise NotImplementedError("abstract method")

    def store_test_execution(self, test_execution):
        raise NotImplementedError("abstract method")

    def _max_results(self):
        # Phase B: prefer the reverted internal cfg key, fall back to the
        # pre-revert key so the tree stays runnable until the CLI producer flips.
        return int(self.cfg.opts("system", "list.test_executions.max_results", mandatory=False)
                   or self.cfg.opts("system", "list.test_runs.max_results"))


# Does not inherit from TestExecutionStore as it is only a delegator with the same API.
class CompositeTestExecutionStore:
    """
    Internal helper class to store test executions as file and to OpenSearch in case users
    want OpenSearch as a test executions store.

    It provides the same API as TestExecutionStore. It delegates writes to all stores
    and all read operations only the OpenSearch test execution store.
    """
    def __init__(self, os_store, file_store):
        self.os_store = os_store
        self.file_store = file_store

    def find_by_test_execution_id(self, test_execution_id):
        return self.os_store.find_by_test_execution_id(test_execution_id)

    def store_test_execution(self, test_execution):
        self.file_store.store_test_execution(test_execution)
        self.os_store.store_test_execution(test_execution)

    def store_html_results(self, test_execution):
        self.file_store.store_html_results(test_execution)

    def list(self):
        return self.os_store.list()


class FileTestExecutionStore(TestExecutionStore):
    _browser_opened = {}

    def store_test_execution(self, test_execution):
        open_browser = False
        doc = test_execution.as_dict()
        test_execution_path = paths.test_execution_root(self.cfg, test_execution_id=test_execution.test_execution_id)
        io.ensure_dir(test_execution_path)
        with open(self._test_execution_file(), mode="wt", encoding="utf-8") as f:
            f.write(json.dumps(doc, indent=True, ensure_ascii=False))

        # Check if visualization is enabled
        if self.cfg.opts("workload", "visualize", mandatory=False, default_value=False):
            # Reset the browser opened flag when we're storing the final results
            if hasattr(test_execution, "results") and test_execution.results:
                FileTestExecutionStore._browser_opened[test_execution.test_execution_id] = False
                open_browser = True
            self.store_html_results(test_execution, open_browser)

    def store_aggregated_test_execution(self, test_execution):
        doc = test_execution.as_dict()
        aggregated_execution_path = paths.aggregated_results_root(self.cfg, test_execution_id=test_execution.test_execution_id)
        io.ensure_dir(aggregated_execution_path)
        aggregated_file = os.path.join(aggregated_execution_path, "aggregated_test_execution.json")
        with open(aggregated_file, mode="wt", encoding="utf-8") as f:
            f.write(json.dumps(doc, indent=True, ensure_ascii=False))

    def store_html_results(self, test_execution, open_browser=True):
        # Check if custom output path is specified
        custom_output_path = self.cfg.opts("workload", "visualize.output.path", mandatory=False, default_value=None)

        html_content = render_results_html(test_execution, self.cfg)

        if custom_output_path:
            dest = os.path.expanduser(custom_output_path)
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            print("[DEBUG]: ", dest)
            with open(dest, 'w', encoding='utf-8') as f:
                f.write(html_content)
            console.info(f"HTML report saved to: {dest}")
            if open_browser:
                webbrowser.open(f"file://{dest}")
            return dest
        else:
            # Use default behavior
            report_file = os.path.join(
                paths.test_execution_root(self.cfg, test_execution_id=test_execution.test_execution_id),
                "test_execution_report.html")
            print("[DEBUG]: ", report_file)
            with open(report_file, mode="w", encoding="utf-8") as f:
                f.write(html_content)
            if open_browser:
                webbrowser.open(f"file://{report_file}")
            console.info(f"HTML report saved to: {report_file}")
            return report_file

    def _test_execution_file(self, test_execution_id=None, is_aggregated=False):
        # Canonical (3.X-reverted) on-disk layout: test-executions/ dir +
        # test_execution.json / aggregated_test_execution.json. Used for both
        # WRITE and new-layout read.
        if is_aggregated:
            return os.path.join(paths.aggregated_results_root(cfg=self.cfg, test_execution_id=test_execution_id),
                                "aggregated_test_execution.json")
        else:
            return os.path.join(paths.test_execution_root(cfg=self.cfg, test_execution_id=test_execution_id),
                                "test_execution.json")

    def _legacy_test_run_file(self, test_execution_id=None, is_aggregated=False):
        # back-compat read-only helper for the pre-revert on-disk layout
        # (test-runs/ dir + test_run.json / aggregated_test_run.json). This only
        # widens read globs so historical runs stay listable; nothing writes here.
        root_dir = self.cfg.opts("node", "root.dir")
        glob_id = test_execution_id if test_execution_id else "*"
        if is_aggregated:
            return os.path.join(root_dir, "aggregated_results", glob_id, "aggregated_test_run.json")
        else:
            return os.path.join(root_dir, "test-runs", glob_id, "test_run.json")

    def _legacy_1x_test_execution_file(self, test_execution_id=None, is_aggregated=False):
        # back-compat read-only helper for the 1.x on-disk layout
        # (test_executions/ UNDERSCORE dir + test_execution.json). Only the
        # individual-run directory name differs from the reverted layout; 1.x
        # aggregated results already match the canonical aggregated_test_execution.json
        # path, so no aggregated branch is added here. Nothing writes to this path.
        root_dir = self.cfg.opts("node", "root.dir")
        glob_id = test_execution_id if test_execution_id else "*"
        return os.path.join(root_dir, "test_executions", glob_id, "test_execution.json")

    def list(self):
        # back-compat: glob the reverted (test-executions/*/test_execution.json), the
        # pre-revert 2.x (test-runs/*/test_run.json), and the 1.x underscore
        # (test_executions/*/test_execution.json) layouts so historical runs stay listable.
        results = glob.glob(self._test_execution_file(test_execution_id="*")) + \
            glob.glob(self._legacy_test_run_file(test_execution_id="*")) + \
            glob.glob(self._legacy_1x_test_execution_file(test_execution_id="*"))
        all_test_executions = self._to_test_executions(results)
        return all_test_executions[:self._max_results()]

    def list_aggregations(self):
        # back-compat: glob both reverted aggregated_test_execution.json and pre-revert aggregated_test_run.json.
        aggregated_results = glob.glob(self._test_execution_file(test_execution_id="*", is_aggregated=True)) + \
            glob.glob(self._legacy_test_run_file(test_execution_id="*", is_aggregated=True))
        return self._to_test_executions(aggregated_results)

    def find_by_test_execution_id(self, test_execution_id):
        is_aggregated = test_execution_id.startswith('aggregate')
        # back-compat: look up the reverted layout first, then fall back to the
        # pre-revert on-disk file so historical runs remain retrievable.
        for candidate in (self._test_execution_file(test_execution_id=test_execution_id, is_aggregated=is_aggregated),
                          self._legacy_test_run_file(test_execution_id=test_execution_id, is_aggregated=is_aggregated),
                          self._legacy_1x_test_execution_file(test_execution_id=test_execution_id, is_aggregated=is_aggregated)):
            if io.exists(candidate):
                test_executions = self._to_test_executions([candidate])
                if test_executions:
                    return test_executions[0]
        raise exceptions.NotFound("No test execution with test execution id [{}]".format(test_execution_id))

    def _to_test_executions(self, results):
        test_executions = []
        for result in results:
            # noinspection PyBroadException
            try:
                with open(result, mode="rt", encoding="utf-8") as f:
                    test_executions.append(TestExecution.from_dict(json.loads(f.read())))
            except BaseException:
                logging.getLogger(__name__).exception(
                    "Could not load test_execution file [%s] (incompatible format?) Skipping...", result)
        return sorted(test_executions, key=lambda r: r.test_execution_timestamp, reverse=True)


class OsTestExecutionStore(TestExecutionStore):
    INDEX_PREFIX = "benchmark-test-executions-"
    # back-compat: pre-revert wrote indices under this prefix. Reads must span it too.
    LEGACY_INDEX_PREFIX = "benchmark-test-runs-"
    TEST_EXECUTION_DOC_TYPE = "_doc"

    @staticmethod
    def _read_index_pattern():
        # back-compat: comma-joined pattern so reads span BOTH the reverted
        # benchmark-test-executions-* and the pre-revert benchmark-test-runs-* indices.
        return "%s*,%s*" % (OsTestExecutionStore.INDEX_PREFIX, OsTestExecutionStore.LEGACY_INDEX_PREFIX)

    def __init__(self, cfg, client_factory_class=OsClientFactory, index_template_provider_class=IndexTemplateProvider):
        """
        Creates a new metrics store.

        :param cfg: The config object. Mandatory.
        :param client_factory_class: This parameter is optional and needed for testing.
        :param index_template_provider_class: This parameter is optional
        and needed for testing.
        """
        super().__init__(cfg)
        self.client = client_factory_class(cfg).create()
        self.index_template_provider = index_template_provider_class(cfg)

    def store_test_execution(self, test_execution):
        doc = test_execution.as_dict()
        # always update the mapping to the latest version
        self.client.put_template("benchmark-test-executions", self.index_template_provider.test_executions_template())
        self.client.index(
            index=self.index_name(test_execution),
            doc_type=OsTestExecutionStore.TEST_EXECUTION_DOC_TYPE,
            item=doc,
            id=test_execution.test_execution_id)

    def index_name(self, test_execution):
        test_execution_timestamp = test_execution.test_execution_timestamp
        return f"{OsTestExecutionStore.INDEX_PREFIX}{test_execution_timestamp:%Y-%m}"

    def list(self):
        filters = [{
            "term": {
                "environment": self.environment_name
            }
        }]

        query = {
            "query": {
                "bool": {
                    "filter": filters
                }
            },
            "size": self._max_results(),
            # back-compat: docs may carry only the pre-3.x test-run-timestamp OR only the
            # 3.x test-execution-timestamp. Sort over both; unmapped_type keeps the query from
            # failing when one field is entirely absent from the matched indices.
            "sort": [
                {
                    "test-execution-timestamp": {
                        "order": "desc",
                        "unmapped_type": "date"
                    }
                },
                {
                    "test-run-timestamp": {
                        "order": "desc",
                        "unmapped_type": "date"
                    }
                }
            ]
        }
        result = self.client.search(index=OsTestExecutionStore._read_index_pattern(), body=query)
        hits = result["hits"]["total"]
        # OpenSearch 1.0+
        if isinstance(hits, dict):
            hits = hits["value"]
        if hits > 0:
            return [TestExecution.from_dict(v["_source"]) for v in result["hits"]["hits"]]
        else:
            return []

    def find_by_test_execution_id(self, test_execution_id):
        query = {
            "query": {
                "bool": {
                    "filter": [
                        {
                            # back-compat: match docs written with either 3.x test-execution-id
                            # or pre-3.x test-run-id.
                            "bool": {
                                "should": [
                                    {"term": {"test-execution-id": test_execution_id}},
                                    {"term": {"test-run-id": test_execution_id}}
                                ],
                                "minimum_should_match": 1
                            }
                        }
                    ]
                }
            }
        }
        result = self.client.search(index=OsTestExecutionStore._read_index_pattern(), body=query)
        hits = result["hits"]["total"]
        # OpenSearch 1.0+
        if isinstance(hits, dict):
            hits = hits["value"]
        if hits == 1:
            return TestExecution.from_dict(result["hits"]["hits"][0]["_source"])
        elif hits > 1:
            raise exceptions.BenchmarkAssertionError(
                "Expected one test execution to match test ex id [{}] but there were [{}] matches.".format(
                    test_execution_id, hits))
        else:
            raise exceptions.NotFound("No test execution with test execution id [{}]".format(test_execution_id))


class OsResultsStore:
    """
    Stores the results of a test_execution in a format that is
    better suited for reporting with OpenSearch Dashboards.
    """
    INDEX_PREFIX = "benchmark-results-"
    RESULTS_DOC_TYPE = "_doc"

    def __init__(self, cfg, client_factory_class=OsClientFactory, index_template_provider_class=IndexTemplateProvider):
        """
        Creates a new results store.

        :param cfg: The config object. Mandatory.
        :param client_factory_class: This parameter is optional and needed for testing.
        :param index_template_provider_class: This parameter is optional and needed for testing.
        """
        self.cfg = cfg
        self.client = client_factory_class(cfg).create()
        self.index_template_provider = index_template_provider_class(cfg)

    def store_results(self, test_execution):
        # always update the mapping to the latest version
        self.client.put_template("benchmark-results", self.index_template_provider.results_template())
        self.client.bulk_index(index=self.index_name(test_execution),
                               doc_type=OsResultsStore.RESULTS_DOC_TYPE,
                               items=test_execution.to_result_dicts())

    def index_name(self, test_execution):
        test_execution_timestamp = test_execution.test_execution_timestamp
        return f"{OsResultsStore.INDEX_PREFIX}{test_execution_timestamp:%Y-%m}"


class NoopResultsStore:
    """
    Does not store any results separately as these are stored as part of the test_execution on the file system.
    """
    def store_results(self, test_execution):
        pass


# Built-in datastore registrations. Custom backends register themselves at
# import time via `register_datastore(...)`; see the cloudwatch backend.
_DATASTORE_DEFAULT["metrics_store_class"] = InMemoryMetricsStore

register_datastore(
    datastore_type="opensearch",
    metrics_store_class=OsMetricsStore,
    test_execution_store=lambda cfg: CompositeTestExecutionStore(OsTestExecutionStore(cfg), FileTestExecutionStore(cfg)),
    results_store=OsResultsStore,
    test_execution_store_log_message="Creating OS test execution store",
    results_store_log_message="Creating OS results store",
)

# CloudWatch backend registration. Imports are deferred to first-use
# callables so that importing osbenchmark.metrics (or any of the cloudwatch
# submodules) in arbitrary order doesn't trigger a circular import. The
# cloudwatch.* modules `from osbenchmark.metrics import MetricsStore` at
# module top, and they would re-enter this file mid-load if we imported
# them eagerly here.
def _cloudwatch_metrics_store_class():
    # pylint: disable=import-outside-toplevel
    from osbenchmark.metrics_stores.cloudwatch.metrics_store import CloudWatchMetricsStore
    return CloudWatchMetricsStore


def _cloudwatch_test_execution_store(cfg):
    # pylint: disable=import-outside-toplevel
    from osbenchmark.metrics_stores.cloudwatch.test_execution_store import (
        CloudWatchTestExecutionStore, FileBackedCompositeTestExecutionStore,
    )
    return FileBackedCompositeTestExecutionStore(
        CloudWatchTestExecutionStore(cfg), FileTestExecutionStore(cfg))


def _cloudwatch_results_store(cfg):
    # pylint: disable=import-outside-toplevel
    from osbenchmark.metrics_stores.cloudwatch.results_store import CloudWatchResultsStore
    return CloudWatchResultsStore(cfg)


register_datastore(
    datastore_type="cloudwatch",
    metrics_store_class=_cloudwatch_metrics_store_class,
    test_execution_store=_cloudwatch_test_execution_store,
    results_store=_cloudwatch_results_store,
    test_execution_store_log_message="Creating CloudWatch + file test execution store",
    results_store_log_message="Creating CloudWatch results store",
)


# helper function for encoding and decoding float keys so that the OpenSearch metrics store can save them.
def encode_float_key(k):
    # ensure that the key is indeed a float to unify the representation (e.g. 50 should be represented as "50_0")
    return str(float(k)).replace(".", "_")


def filter_percentiles_by_sample_size(sample_size, percentiles):
    # Don't show percentiles if there aren't enough samples for the value to be distinct.
    # For example, we should only show p99.9, p45.6, or p0.01 if there are at least 1000 values.
    # If nothing is suitable, default to just returning [100] rather than an empty list.
    if sample_size < 1:
        raise AssertionError("Percentiles require at least one sample")

    filtered_percentiles = []
    # Treat the cases below 10 separately, to return p25, 50, 75, 100 if present
    if sample_size == 1:
        filtered_percentiles = [100]
    elif sample_size < 4:
        for p in [50, 100]:
            if p in percentiles:
                filtered_percentiles.append(p)
    elif sample_size < 10:
        for p in [25, 50, 75, 100]:
            if p in percentiles:
                filtered_percentiles.append(p)
    else:
        effective_sample_size = 10 ** (int(math.log10(sample_size))) # round down to nearest power of ten
        delta = 0.000001 # If (p / 100) * effective_sample_size is within this value of a whole number,
        # assume the discrepancy is due to floating point and allow it
        for p in percentiles:
            fraction = p / 100
            # check if fraction * effective_sample_size is close enough to a whole number
            if abs((effective_sample_size * fraction) - round(effective_sample_size*fraction)) < delta or p in [25, 75]:
                filtered_percentiles.append(p)
    # if no percentiles are suitable, just return 100
    if len(filtered_percentiles) == 0:
        return [100]
    return filtered_percentiles

def percentiles_for_sample_size(sample_size, percentiles_list=None):
    # If latency_percentiles is present, as a list, display those values instead (assuming there are enough samples)
    percentiles = []
    if percentiles_list:
        percentiles = percentiles_list # Defaults get overridden if a value is provided
        percentiles.sort()
    return filter_percentiles_by_sample_size(sample_size, percentiles)

class GlobalStatsCalculator:
    DEFAULT_LATENCY_PERCENTILES = "50,90,99,99.9,99.99,100"
    DEFAULT_LATENCY_PERCENTILES_LIST = [float(value) for value in DEFAULT_LATENCY_PERCENTILES.split(",")]

    DEFAULT_THROUGHPUT_PERCENTILES = ""
    DEFAULT_THROUGHPUT_PERCENTILES_LIST = []

    OTHER_PERCENTILES = [50,90,99,99.9,99.99,100]
    # Use these percentiles when the single_latency fn is called for something other than latency

    # Operation types that index documents in bulk (see workload.OperationType). The summary reports their task duration.
    BULK_OPERATION_TYPES = frozenset(["bulk", "bulk-vector-data-set", "proto-bulk", "proto-bulk-vector-data-set"])

    def __init__(self, store, workload, test_procedure, latency_percentiles=None, throughput_percentiles=None):
        self.store = store
        self.logger = logging.getLogger(__name__)
        self.workload = workload
        self.test_procedure = test_procedure
        self.latency_percentiles = latency_percentiles
        self.throughput_percentiles = throughput_percentiles

    def __call__(self):
        result = GlobalStats()

        for tasks in self.test_procedure.schedule:
            for task in tasks:
                task_name = task.name
                op_type = task.operation.type
                error_rate = self.error_rate(task_name, op_type)
                duration = self.duration(task_name)

                if task.operation.include_in_reporting or error_rate > 0:
                    self.logger.debug("Gathering request metrics for [%s].", task_name)
                    result.add_op_metrics(
                        task_name,
                        task.operation.name,
                        self.summary_stats("throughput", task_name, op_type, percentiles_list=self.throughput_percentiles),
                        self.single_latency(task_name, op_type),
                        self.single_latency(task_name, op_type, metric_name="service_time"),
                        self.single_latency(task_name, op_type, metric_name="client_processing_time"),
                        self.single_latency(task_name, op_type, metric_name="processing_time"),
                        error_rate,
                        duration,
                        self.merge(
                            self.workload.meta_data,
                            self.test_procedure.meta_data,
                            task.operation.meta_data,
                            task.meta_data,
                        ),
                        op_type,
                    )

                    result.add_correctness_metrics(
                        task_name,
                        task.operation.name,
                        self.single_latency(task_name, op_type, metric_name="recall@k"),
                        self.single_latency(task_name, op_type, metric_name="recall@1"),
                        error_rate,
                        duration
                    )

                    result.add_radial_correctness_metrics(
                        task_name,
                        task.operation.name,
                        self.single_latency(task_name, op_type, metric_name="recall@max_distance"),
                        self.single_latency(task_name, op_type, metric_name="recall@max_distance_1"),
                        self.single_latency(task_name, op_type, metric_name="recall@min_score"),
                        self.single_latency(task_name, op_type, metric_name="recall@min_score_1"),
                    )

                    profile_metrics = task.operation.params.get("profile-metrics", None)
                    if profile_metrics:
                        profile_metrics.append("query_time")
                        result.add_profile_metrics(
                            task_name,
                            task.operation.name,
                            {name: self.single_latency(task_name, op_type, metric_name=name) for name in profile_metrics}
                        )

        self.logger.debug("Gathering indexing metrics.")
        result.total_time = self.sum("indexing_total_time")
        result.total_time_per_shard = self.shard_stats("indexing_total_time")
        result.indexing_throttle_time = self.sum("indexing_throttle_time")
        result.indexing_throttle_time_per_shard = self.shard_stats("indexing_throttle_time")
        result.merge_time = self.sum("merges_total_time")
        result.merge_time_per_shard = self.shard_stats("merges_total_time")
        result.merge_count = self.sum("merges_total_count")
        result.refresh_time = self.sum("refresh_total_time")
        result.refresh_time_per_shard = self.shard_stats("refresh_total_time")
        result.refresh_count = self.sum("refresh_total_count")
        result.flush_time = self.sum("flush_total_time")
        result.flush_time_per_shard = self.shard_stats("flush_total_time")
        result.flush_count = self.sum("flush_total_count")
        result.merge_throttle_time = self.sum("merges_total_throttled_time")
        result.merge_throttle_time_per_shard = self.shard_stats("merges_total_throttled_time")

        self.logger.debug("Gathering ML max processing times.")
        result.ml_processing_time = self.ml_processing_time_stats()

        self.logger.debug("Gathering garbage collection metrics.")
        result.young_gc_time = self.sum("node_total_young_gen_gc_time")
        result.young_gc_count = self.sum("node_total_young_gen_gc_count")
        result.old_gc_time = self.sum("node_total_old_gen_gc_time")
        result.old_gc_count = self.sum("node_total_old_gen_gc_count")

        self.logger.debug("Gathering segment memory metrics.")
        result.memory_segments = self.median("segments_memory_in_bytes")
        result.memory_doc_values = self.median("segments_doc_values_memory_in_bytes")
        result.memory_terms = self.median("segments_terms_memory_in_bytes")
        result.memory_norms = self.median("segments_norms_memory_in_bytes")
        result.memory_points = self.median("segments_points_memory_in_bytes")
        result.memory_stored_fields = self.median("segments_stored_fields_memory_in_bytes")
        result.docs_count = self.sum("docs_count")
        result.store_size = self.sum("store_size_in_bytes")
        result.translog_size = self.sum("translog_size_in_bytes")

        # convert to int, fraction counts are senseless
        median_segment_count = self.median("segments_count")
        result.segment_count = int(median_segment_count) if median_segment_count is not None else median_segment_count

        self.logger.debug("Gathering transform processing times.")
        result.total_transform_processing_times = self.total_transform_metric("total_transform_processing_time")
        result.total_transform_index_times = self.total_transform_metric("total_transform_index_time")
        result.total_transform_search_times = self.total_transform_metric("total_transform_search_time")
        result.total_transform_throughput = self.total_transform_metric("total_transform_throughput")

        return result

    def merge(self, *args):
        # This is similar to dict(collections.ChainMap(args)) except that we skip `None` in our implementation.
        result = {}
        for arg in args:
            if arg is not None:
                result.update(arg)
        return result

    def sum(self, metric_name):
        values = self.store.get(metric_name)
        if values:
            return sum(values)
        else:
            return None

    def one(self, metric_name):
        return self.store.get_one(metric_name)

    def summary_stats(self, metric_name, task_name, operation_type, percentiles_list=None):
        mean = self.store.get_mean(metric_name, task=task_name, operation_type=operation_type, sample_type=SampleType.Normal)
        median = self.store.get_median(metric_name, task=task_name, operation_type=operation_type, sample_type=SampleType.Normal)
        unit = self.store.get_unit(metric_name, task=task_name, operation_type=operation_type)
        stats = self.store.get_stats(metric_name, task=task_name, operation_type=operation_type, sample_type=SampleType.Normal)

        result = {}
        if mean and median and stats:
            result = {
                "min": stats["min"],
                "mean": mean,
                "median": median,
                "max": stats["max"],
                "unit": unit
            }
        else:
            result = {
                "min": None,
                "mean": None,
                "median": None,
                "max": None,
                "unit": unit
            }

        if percentiles_list and stats: # modified from single_latency()
            # Guard on `stats`: get_stats() returns None when the metric has no
            # Normal samples (e.g. a task where every request errored). Without
            # this guard `stats["count"]` raises TypeError and aborts the whole
            # results calculation of an otherwise-completed run.
            sample_size = stats["count"]
            percentiles = self.store.get_percentiles(metric_name,
                                                     task=task_name,
                                                     operation_type=operation_type,
                                                     sample_type=SampleType.Normal,
                                                     percentiles=percentiles_for_sample_size(
                                                         sample_size,
                                                         percentiles_list=percentiles_list))
            for k, v in percentiles.items():
                # safely encode so we don't have any dots in field names
                result[encode_float_key(k)] = v
        return result

    def shard_stats(self, metric_name):
        values = self.store.get_raw(metric_name, mapper=lambda doc: doc["per-shard"])
        unit = self.store.get_unit(metric_name)
        if values:
            flat_values = [w for v in values for w in v]
            return {
                "min": min(flat_values),
                "median": statistics.median(flat_values),
                "max": max(flat_values),
                "unit": unit
            }
        else:
            return {}

    def ml_processing_time_stats(self):
        values = self.store.get_raw("ml_processing_time")
        result = []
        if values:
            for v in values:
                result.append({
                    "job": v["job"],
                    "min": v["min"],
                    "mean": v["mean"],
                    "median": v["median"],
                    "max": v["max"],
                    "unit": v["unit"]
                })
        return result

    def total_transform_metric(self, metric_name):
        values = self.store.get_raw(metric_name)
        result = []
        if values:
            for v in values:
                transform_id = v.get("meta", {}).get("transform_id")
                if transform_id is not None:
                    result.append({
                        "id": transform_id,
                        "mean": v["value"],
                        "unit": v["unit"]
                    })
        return result

    def error_rate(self, task_name, operation_type):
        return self.store.get_error_rate(task=task_name, operation_type=operation_type, sample_type=SampleType.Normal)

    def duration(self, task_name):
        # the end of the latest request of the task, recorded for all requests and therefore not affected by downsampling
        task_end_time = self.store.get_task_end_time(task_name)
        if task_end_time is not None:
            return task_end_time
        # metrics without a recorded task end time: fall back to the start of the latest stored request
        return self.store.get_one("service_time", task=task_name, mapper=lambda doc: doc["relative-time-ms"],
                                  sort_key="relative-time-ms", sort_reverse=True)

    def median(self, metric_name, task_name=None, operation_type=None, sample_type=None):
        return self.store.get_median(metric_name, task=task_name, operation_type=operation_type, sample_type=sample_type)

    def single_latency(self, task, operation_type, metric_name="latency"):
        sample_type = SampleType.Normal
        stats = self.store.get_stats(metric_name, task=task, operation_type=operation_type, sample_type=sample_type)
        sample_size = stats["count"] if stats else 0
        percentiles_list = self.OTHER_PERCENTILES
        if metric_name == "latency":
            percentiles_list = self.latency_percentiles
        if sample_size > 0:
            # The custom latency percentiles have to be supplied here as the workload runs,
            # or else they aren't present when results are published
            percentiles = self.store.get_percentiles(metric_name,
                                                     task=task,
                                                     operation_type=operation_type,
                                                     sample_type=sample_type,
                                                     percentiles=percentiles_for_sample_size(
                                                         sample_size,
                                                         percentiles_list=percentiles_list
                                                         ))
            mean = self.store.get_mean(metric_name,
                                       task=task,
                                       operation_type=operation_type,
                                       sample_type=sample_type)
            unit = self.store.get_unit(metric_name, task=task, operation_type=operation_type)
            stats = collections.OrderedDict()
            for k, v in percentiles.items():
                # safely encode so we don't have any dots in field names
                stats[encode_float_key(k)] = v
            stats["mean"] = mean
            stats["unit"] = unit
            return stats
        else:
            return {}


class GlobalStats:
    def __init__(self, d=None):
        self.op_metrics = self.v(d, "op_metrics", default=[])
        self.correctness_metrics = self.v(d, "correctness_metrics", default=[])
        self.profile_metrics = self.v(d, "profile_metrics", default=[])
        self.total_time = self.v(d, "total_time")
        self.total_time_per_shard = self.v(d, "total_time_per_shard", default={})
        self.indexing_throttle_time = self.v(d, "indexing_throttle_time")
        self.indexing_throttle_time_per_shard = self.v(d, "indexing_throttle_time_per_shard", default={})
        self.merge_time = self.v(d, "merge_time")
        self.merge_time_per_shard = self.v(d, "merge_time_per_shard", default={})
        self.merge_count = self.v(d, "merge_count")
        self.refresh_time = self.v(d, "refresh_time")
        self.refresh_time_per_shard = self.v(d, "refresh_time_per_shard", default={})
        self.refresh_count = self.v(d, "refresh_count")
        self.flush_time = self.v(d, "flush_time")
        self.flush_time_per_shard = self.v(d, "flush_time_per_shard", default={})
        self.flush_count = self.v(d, "flush_count")
        self.merge_throttle_time = self.v(d, "merge_throttle_time")
        self.merge_throttle_time_per_shard = self.v(d, "merge_throttle_time_per_shard", default={})
        self.ml_processing_time = self.v(d, "ml_processing_time", default=[])

        self.young_gc_time = self.v(d, "young_gc_time")
        self.young_gc_count = self.v(d, "young_gc_count")
        self.old_gc_time = self.v(d, "old_gc_time")
        self.old_gc_count = self.v(d, "old_gc_count")

        self.memory_segments = self.v(d, "memory_segments")
        self.memory_doc_values = self.v(d, "memory_doc_values")
        self.memory_terms = self.v(d, "memory_terms")
        self.memory_norms = self.v(d, "memory_norms")
        self.memory_points = self.v(d, "memory_points")
        self.memory_stored_fields = self.v(d, "memory_stored_fields")
        self.docs_count = self.v(d, "docs_count")
        self.store_size = self.v(d, "store_size")
        self.translog_size = self.v(d, "translog_size")
        self.segment_count = self.v(d, "segment_count")

        self.total_transform_search_times = self.v(d, "total_transform_search_times")
        self.total_transform_index_times = self.v(d, "total_transform_index_times")
        self.total_transform_processing_times = self.v(d, "total_transform_processing_times")
        self.total_transform_throughput = self.v(d, "total_transform_throughput")

    def as_dict(self):
        return self.__dict__

    def as_flat_list(self):
        def op_metrics(op_item, key, single_value=False):
            doc = {
                "task": op_item["task"],
                "operation": op_item["operation"],
                "name": key
            }
            if single_value:
                doc["value"] = {"single":  op_item[key]}
            else:
                doc["value"] = op_item[key]
            if "meta" in op_item:
                doc["meta"] = op_item["meta"]
            return doc

        all_results = []
        for metric, value in self.as_dict().items():
            if metric == "op_metrics":
                for item in value:
                    if "throughput" in item:
                        all_results.append(op_metrics(item, "throughput"))
                    if "latency" in item:
                        all_results.append(op_metrics(item, "latency"))
                    if "service_time" in item:
                        all_results.append(op_metrics(item, "service_time"))
                    if "client_processing_time" in item:
                        all_results.append(op_metrics(item, "client_processing_time"))
                    if "processing_time" in item:
                        all_results.append(op_metrics(item, "processing_time"))
                    if "error_rate" in item:
                        all_results.append(op_metrics(item, "error_rate", single_value=True))
                    if "duration" in item:
                        all_results.append(op_metrics(item, "duration", single_value=True))
            elif metric == "ml_processing_time":
                for item in value:
                    all_results.append({
                        "job": item["job"],
                        "name": "ml_processing_time",
                        "value": {
                            "min": item["min"],
                            "mean": item["mean"],
                            "median": item["median"],
                            "max": item["max"]
                        }
                    })
            elif metric == "correctness_metrics":
                for item in value:
                    for knn_metric in ["recall@k", "recall@1",
                                       "recall@max_distance", "recall@max_distance_1",
                                       "recall@min_score", "recall@min_score_1"]:
                        if knn_metric in item:
                            all_results.append({
                                "task": item["task"],
                                "operation": item["operation"],
                                "name": knn_metric,
                                "value": item[knn_metric]
                            })
            elif metric == "profile_metrics":
                for item in value:
                    for metric_name in item.keys():
                        if metric_name not in ["task", "operation", "error_rate", "duration"]:
                            all_results.append({
                                "task": item["task"],
                                "operation": item["operation"],
                                "name": metric_name,
                                "value": item[metric_name]
                            })
            elif metric.startswith("total_transform_") and value is not None:
                for item in value:
                    all_results.append({
                        "id": item["id"],
                        "name": metric,
                        "value": {
                            "single": item["mean"]
                        }
                    })
            elif metric.endswith("_time_per_shard"):
                if value:
                    all_results.append({"name": metric, "value": value})
            elif value is not None:
                result = {
                    "name": metric,
                    "value": {
                        "single": value
                    }
                }
                all_results.append(result)
        # sorting is just necessary to have a stable order for tests. As we just have a small number of metrics, the overhead is neglible.
        return sorted(all_results, key=lambda m: m["name"])

    def v(self, d, k, default=None):
        return d.get(k, default) if d else default

    def add_op_metrics(self, task, operation, throughput, latency, service_time, client_processing_time,
                       processing_time, error_rate, duration, meta, operation_type=None):
        doc = {
            "task": task,
            "operation": operation,
            "throughput": throughput,
            "latency": latency,
            "service_time": service_time,
            "client_processing_time": client_processing_time,
            "processing_time": processing_time,
            "error_rate": error_rate,
            "duration": duration
        }
        if operation_type is not None:
            doc["operation-type"] = operation_type
        if meta:
            doc["meta"] = meta
        self.op_metrics.append(doc)

    def add_correctness_metrics(self, task, operation, recall_at_k_stats, recall_at_1_stats, error_rate, duration):
        self.correctness_metrics.append({
            "task": task,
            "operation": operation,
            "recall@k": recall_at_k_stats,
            "recall@1":recall_at_1_stats,
            "error_rate": error_rate,
            "duration": duration,
            })

    def add_radial_correctness_metrics(self, task, operation, recall_max_dist_stats, recall_max_dist_1_stats,
                                       recall_min_score_stats, recall_min_score_1_stats):
        entry = {"task": task, "operation": operation}
        if recall_max_dist_stats:
            entry["recall@max_distance"] = recall_max_dist_stats
        if recall_max_dist_1_stats:
            entry["recall@max_distance_1"] = recall_max_dist_1_stats
        if recall_min_score_stats:
            entry["recall@min_score"] = recall_min_score_stats
        if recall_min_score_1_stats:
            entry["recall@min_score_1"] = recall_min_score_1_stats
        if len(entry) > 2:
            self.correctness_metrics.append(entry)

    def add_profile_metrics(self, task, operation, profile_metrics):
        self.profile_metrics.append({
            "task": task,
            "operation": operation,
            "metrics": profile_metrics
            })

    def tasks(self):
        # ensure we can read test_run.json files before OSB 0.8.0
        return [v.get("task", v["operation"]) for v in self.op_metrics]

    def metrics(self, task):
        # ensure we can read test_run.json files before OSB 0.8.0
        for r in self.op_metrics:
            if r.get("task", r["operation"]) == task:
                return r
        return None


class SystemStatsCalculator:
    def __init__(self, store, node_name):
        self.store = store
        self.logger = logging.getLogger(__name__)
        self.node_name = node_name

    def __call__(self):
        result = SystemStats()
        self.logger.debug("Calculating system metrics for [%s]", self.node_name)
        self.logger.debug("Gathering disk metrics.")
        self.add(result, "final_index_size_bytes", "index_size")
        self.add(result, "disk_io_write_bytes", "bytes_written")
        self.logger.debug("Gathering node startup time metrics.")
        self.add(result, "node_startup_time", "startup_time")
        return result

    def add(self, result, raw_metric_key, summary_metric_key):
        metric_value = self.store.get_one(raw_metric_key, node_name=self.node_name)
        metric_unit = self.store.get_unit(raw_metric_key, node_name=self.node_name)
        if metric_value:
            self.logger.debug("Adding record for [%s] with value [%s].", raw_metric_key, str(metric_value))
            result.add_node_metrics(self.node_name, summary_metric_key, metric_value, metric_unit)
        else:
            self.logger.debug("Skipping incomplete [%s] record.", raw_metric_key)


class SystemStats:
    def __init__(self, d=None):
        self.node_metrics = self.v(d, "node_metrics", default=[])

    def v(self, d, k, default=None):
        return d.get(k, default) if d else default

    def add_node_metrics(self, node, name, value, unit):
        metric = {
            "node": node,
            "name": name,
            "value": value
        }
        if unit:
            metric["unit"] = unit
        self.node_metrics.append(metric)

    def as_flat_list(self):
        all_results = []
        for v in self.node_metrics:
            all_results.append({"node": v["node"], "name": v["name"], "value": {"single": v["value"]}})
        # Sort for a stable order in tests.
        return sorted(all_results, key=lambda m: m["name"])

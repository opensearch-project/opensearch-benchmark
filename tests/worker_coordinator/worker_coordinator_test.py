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

import asyncio
import collections
import io
import queue
import threading
import time
import unittest.mock as mock
from datetime import datetime, timedelta
from unittest import TestCase

import opensearchpy
import pytest

from osbenchmark import metrics, workload, exceptions, config, actor
from osbenchmark.utils import convert
from osbenchmark.worker_coordinator import worker_coordinator, runner, scheduler
from osbenchmark.workload import params
from tests import run_async, as_future


class WorkerCoordinatorTestParamSource:
    def __init__(self, workload=None, params=None, **kwargs):
        if params is None:
            params = {}
        self._indices = workload.indices
        self._params = params
        self._current = 1
        self._total = params.get("size")
        self.infinite = self._total is None

    def partition(self, partition_index, total_partitions):
        return self

    @property
    def task_progress(self):
        if self.infinite:
            return None
        return (self._current / self._total, '%')

    def params(self):
        if not self.infinite and self._current > self._total:
            raise StopIteration()
        self._current += 1
        return self._params


class WorkerCoordinatorTests(TestCase):
    class Holder:
        def __init__(self, all_hosts=None, all_client_options=None):
            self.all_hosts = all_hosts
            self.all_client_options = all_client_options
            self.uses_static_responses = False
            self.default = all_client_options.get('default', {}) if all_client_options else {}

    def __init__(self, methodName='runTest'):
        super().__init__(methodName)
        self.cfg = None
        self.workload = None

    class StaticClientFactory:
        PATCHER = None

        def __init__(self, *args, **kwargs):
            WorkerCoordinatorTests.StaticClientFactory.PATCHER = mock.patch("opensearchpy.OpenSearch")
            self.opensearch = WorkerCoordinatorTests.StaticClientFactory.PATCHER.start()
            self.opensearch.indices.stats.return_value = {"mocked": True}

        def create(self):
            return self.opensearch

        @classmethod
        def close(cls):
            WorkerCoordinatorTests.StaticClientFactory.PATCHER.stop()

    def setUp(self):
        self.cfg = config.Config()
        self.cfg.add(config.Scope.application, "system", "env.name", "unittest")
        self.cfg.add(config.Scope.application, "system", "time.start", datetime(year=2017, month=8, day=20, hour=1, minute=0, second=0))
        self.cfg.add(config.Scope.application, "system", "test_execution.id", "6ebc6e53-ee20-4b0c-99b4-09697987e9f4")
        self.cfg.add(config.Scope.application, "system", "available.cores", 8)
        self.cfg.add(config.Scope.application, "node", "root.dir", "/tmp")
        self.cfg.add(config.Scope.application, "workload", "test_procedure.name", "default")
        self.cfg.add(config.Scope.application, "workload", "params", {})
        self.cfg.add(config.Scope.application, "workload", "test.mode.enabled", True)
        self.cfg.add(config.Scope.applicationOverride, "workload", "test_procedure.name", "default")
        self.cfg.add(config.Scope.application, "telemetry", "devices", [])
        self.cfg.add(config.Scope.application, "telemetry", "params", {"ccr-stats-indices": {"default": ["leader_index"]}})
        self.cfg.add(config.Scope.application, "builder", "cluster_config.names", ["default"])
        self.cfg.add(config.Scope.application, "builder", "skip.rest.api.check", True)
        self.cfg.add(config.Scope.application, "client", "hosts",
                     WorkerCoordinatorTests.Holder(all_hosts={"default": ["localhost:9200"]}))
        self.cfg.add(config.Scope.application, "client", "options", WorkerCoordinatorTests.Holder(all_client_options={"default": {}}))
        self.cfg.add(config.Scope.application, "worker_coordinator", "worker_ips", ["localhost"])
        self.cfg.add(config.Scope.application, "reporting", "datastore.type", "in-memory")
        self.cfg.add(config.Scope.applicationOverride, "workload", "redline.max_cpu_usage", None)

        default_test_procedure = workload.TestProcedure("default", default=True, schedule=[
            workload.Task(name="index", operation=workload.Operation("index", operation_type=workload.OperationType.Bulk), clients=4)
        ])
        another_test_procedure = workload.TestProcedure("other", default=False)
        self.workload = workload.Workload(
            name="unittest",
            description="unittest workload",
            test_procedures=[another_test_procedure, default_test_procedure])

    def tearDown(self):
        WorkerCoordinatorTests.StaticClientFactory.close()

    def create_test_worker_coordinator_target(self):
        client = "client_marker"
        attrs = {
            "create_client.return_value": client
        }
        return mock.Mock(**attrs)

    @mock.patch("osbenchmark.utils.net.resolve")
    def test_start_benchmark_and_prepare_workload(self, resolve):
        # override load worker_coordinator host
        self.cfg.add(config.Scope.applicationOverride, "worker_coordinator", "worker_ips", ["10.5.5.1", "10.5.5.2"])
        resolve.side_effect = ["10.5.5.1", "10.5.5.2"]

        target = self.create_test_worker_coordinator_target()
        d = worker_coordinator.WorkerCoordinator(target, self.cfg, client_factory_class=WorkerCoordinatorTests.StaticClientFactory)
        d.prepare_benchmark(t=self.workload)

        target.prepare_workload.assert_called_once_with(["10.5.5.1", "10.5.5.2"], self.cfg, self.workload)
        d.start_benchmark()

        target.create_client.assert_has_calls(calls=[
            mock.call("10.5.5.1"),
            mock.call("10.5.5.1"),
            mock.call("10.5.5.2"),
            mock.call("10.5.5.2"),
        ])

        # Did we start all load generators? There is no specific mock assert for this...
        self.assertEqual(4, target.start_worker.call_count)

    def test_assign_worker_coordinators_round_robin(self):
        target = self.create_test_worker_coordinator_target()
        d = worker_coordinator.WorkerCoordinator(target, self.cfg, client_factory_class=WorkerCoordinatorTests.StaticClientFactory)

        d.prepare_benchmark(t=self.workload)

        target.prepare_workload.assert_called_once_with(["localhost"], self.cfg, self.workload)

        d.start_benchmark()

        target.create_client.assert_has_calls(calls=[
            mock.call("localhost"),
            mock.call("localhost"),
            mock.call("localhost"),
            mock.call("localhost"),
        ])

        # Did we start all load generators? There is no specific mock assert for this...
        self.assertEqual(4, target.start_worker.call_count)

    def test_client_reaches_join_point_others_still_executing(self):
        target = self.create_test_worker_coordinator_target()
        d = worker_coordinator.WorkerCoordinator(target, self.cfg, client_factory_class=WorkerCoordinatorTests.StaticClientFactory)

        d.prepare_benchmark(t=self.workload)
        d.start_benchmark()

        self.assertEqual(0, len(d.workers_completed_current_step))

        d.joinpoint_reached(worker_id=0,
                            worker_local_timestamp=10,
                            task_allocations=[worker_coordinator.ClientAllocation(client_id=0, task=worker_coordinator.JoinPoint(id=0))])

        self.assertEqual(1, len(d.workers_completed_current_step))

        self.assertEqual(0, target.on_task_finished.call_count)
        self.assertEqual(0, target.drive_at.call_count)

    def test_client_reaches_join_point_which_completes_parent(self):
        target = self.create_test_worker_coordinator_target()
        d = worker_coordinator.WorkerCoordinator(target, self.cfg, client_factory_class=WorkerCoordinatorTests.StaticClientFactory)

        d.prepare_benchmark(t=self.workload)
        d.start_benchmark()

        self.assertEqual(0, len(d.workers_completed_current_step))

        d.joinpoint_reached(worker_id=0,
                            worker_local_timestamp=10,
                            task_allocations=[
                                worker_coordinator.ClientAllocation(client_id=0,
                                                        task=worker_coordinator.JoinPoint(id=0,
                                                                              clients_executing_completing_task=[0]))])

        self.assertEqual(-1, d.current_step)
        self.assertEqual(1, len(d.workers_completed_current_step))
        # notified all worker_coordinators that they should complete the current task ASAP
        self.assertEqual(4, target.complete_current_task.call_count)

        # awaiting responses of other clients
        d.joinpoint_reached(worker_id=1,
                            worker_local_timestamp=11,
                            task_allocations=[
                                worker_coordinator.ClientAllocation(client_id=1,
                                                        task=worker_coordinator.JoinPoint(id=0,
                                                                              clients_executing_completing_task=[0]))])

        self.assertEqual(-1, d.current_step)
        self.assertEqual(2, len(d.workers_completed_current_step))

        d.joinpoint_reached(worker_id=2,
                            worker_local_timestamp=12,
                            task_allocations=[
                                worker_coordinator.ClientAllocation(client_id=2,
                                                        task=worker_coordinator.JoinPoint(id=0,
                                                                              clients_executing_completing_task=[0]))])
        self.assertEqual(-1, d.current_step)
        self.assertEqual(3, len(d.workers_completed_current_step))

        d.joinpoint_reached(worker_id=3,
                            worker_local_timestamp=13,
                            task_allocations=[
                                worker_coordinator.ClientAllocation(client_id=3,
                                                        task=worker_coordinator.JoinPoint(id=0,
                                                                              clients_executing_completing_task=[0]))])

        # by now the previous step should be considered completed and we are at the next one
        self.assertEqual(0, d.current_step)
        self.assertEqual(0, len(d.workers_completed_current_step))

        sent_messages = [call.args[1] for call in target.send.call_args_list]
        task_boundary_flushes = [
            msg for msg in sent_messages
            if isinstance(msg, worker_coordinator.FlushForTaskBoundary)
        ]
        self.assertEqual(1, len(task_boundary_flushes))
        self.assertEqual(0, target.drive_at.call_count)

    def test_final_joinpoint_requests_final_metrics_without_separate_close(self):
        target = self.create_test_worker_coordinator_target()
        target.sample_post_processor_actor = mock.Mock(name="sample_post_processor_actor")
        d = worker_coordinator.WorkerCoordinator(target, self.cfg, client_factory_class=WorkerCoordinatorTests.StaticClientFactory)

        d.prepare_benchmark(t=self.workload)
        d.start_benchmark()
        task_allocations = [
            worker_coordinator.ClientAllocation(client_id=0, task=worker_coordinator.JoinPoint(id=0))
        ]
        for worker_id in range(len(d.workers)):
            d.joinpoint_reached(worker_id=worker_id, worker_local_timestamp=10 + worker_id, task_allocations=task_allocations)

        self.assertEqual(0, d.current_step)
        target.send.reset_mock()

        for worker_id in range(len(d.workers)):
            d.joinpoint_reached(worker_id=worker_id, worker_local_timestamp=20 + worker_id, task_allocations=task_allocations)

        sent_messages = [call.args[1] for call in target.send.call_args_list]
        final_metric_requests = [
            msg for msg in sent_messages
            if isinstance(msg, worker_coordinator.FlushAndClose)
        ]
        self.assertEqual(1, len(final_metric_requests))
        self.assertTrue(final_metric_requests[0].clear)
        self.assertFalse(any(isinstance(msg, worker_coordinator.CloseMetricsStore) for msg in sent_messages))

    @run_async
    async def test_load_test_clients_override(self):
        self.cfg.add(config.Scope.applicationOverride, "workload", "load.test.clients", 100)

        task = self.workload.find_test_procedure_or_default("default").schedule[0]
        original_clients = task.clients

        d = worker_coordinator.WorkerCoordinator(self.create_test_worker_coordinator_target(), self.cfg,
                                            client_factory_class=WorkerCoordinatorTests.StaticClientFactory)

        d.prepare_benchmark(t=self.workload)
        d.start_benchmark()

        # verify the task is modified with the load test client count
        self.assertEqual(original_clients, 4)
        self.assertEqual(task.clients, 100)
        self.assertEqual(task.params["target-throughput"], 100)


def op(name, operation_type):
    return workload.Operation(name, operation_type, param_source="worker-coordinator-test-param-source")


class SamplePostprocessorTests(TestCase):
    def throughput(self, absolute_time, relative_time, value):
        return mock.call(name="throughput",
                         value=value,
                         unit="docs/s",
                         task="index",
                         operation="index-op",
                         operation_type="bulk",
                         sample_type=metrics.SampleType.Normal,
                         absolute_time=absolute_time,
                         relative_time=relative_time,
                         meta_data={})

    def service_time(self, absolute_time, relative_time, value):
        return self.request_metric(absolute_time, relative_time, "service_time", value)

    def client_processing_time(self, absolute_time, relative_time, value):
        return self.request_metric(absolute_time, relative_time, "client_processing_time", value)

    def processing_time(self, absolute_time, relative_time, value):
        return self.request_metric(absolute_time, relative_time, "processing_time", value)

    def latency(self, absolute_time, relative_time, value):
        return self.request_metric(absolute_time, relative_time, "latency", value)

    def request_metric(self, absolute_time, relative_time, name, value):
        return mock.call(name=name,
                         value=value,
                         unit="ms",
                         task="index",
                         operation="index-op",
                         operation_type="bulk",
                         sample_type=metrics.SampleType.Normal,
                         absolute_time=absolute_time,
                         relative_time=relative_time,
                         meta_data={})

    @mock.patch("osbenchmark.metrics.MetricsStore")
    def test_all_samples(self, metrics_store):
        post_process = worker_coordinator.DefaultSamplePostprocessor(metrics_store,
                                                  downsample_factor=1,
                                                  workload_meta_data={},
                                                  test_procedure_meta_data={})

        task = workload.Task("index", workload.Operation("index-op", "bulk", param_source="worker-coordinator-test-param-source"))
        samples = [
            worker_coordinator.DefaultSample(
                0, 38598, 24, 0, task, metrics.SampleType.Normal,
                None, 0.01, 0.007, 0.0007, 0.009, None, 5000, "docs", 1, 1 / 2),
            worker_coordinator.DefaultSample(
                0, 38599, 25, 0, task, metrics.SampleType.Normal,
                None, 0.01, 0.007, 0.0007, 0.009, None, 5000, "docs", 2, 2 / 2),
        ]

        post_process(samples)

        calls = [
            self.latency(38598, 24, 10.0), self.service_time(38598, 24, 7.0),
            self.client_processing_time(38598, 24, 0.7), self.processing_time(38598, 24, 9.0),
            self.latency(38599, 25, 10.0), self.service_time(38599, 25, 7.0),
            self.client_processing_time(38599, 25, 0.7), self.processing_time(38599, 25, 9.0),
            self.throughput(38598, 24, 5000),
            self.throughput(38599, 25, 5000),
        ]
        metrics_store.put_value_cluster_level.assert_has_calls(calls)

    @mock.patch("osbenchmark.metrics.MetricsStore")
    def test_downsamples(self, metrics_store):
        post_process = worker_coordinator.DefaultSamplePostprocessor(metrics_store,
                                                  downsample_factor=2,
                                                  workload_meta_data={},
                                                  test_procedure_meta_data={})

        task = workload.Task("index", workload.Operation("index-op", "bulk", param_source="worker-coordinator-test-param-source"))

        samples = [
            worker_coordinator.DefaultSample(
                0, 38598, 24, 0, task, metrics.SampleType.Normal,
                None, 0.01, 0.007, 0.0007, 0.009, None, 5000, "docs", 1, 1 / 2),
            worker_coordinator.DefaultSample(
                0, 38599, 25, 0, task, metrics.SampleType.Normal,
                None, 0.01, 0.007, 0.0007, 0.009, None, 5000, "docs", 2, 2 / 2),
        ]

        post_process(samples)

        calls = [
            # only the first out of two request samples is included, throughput metrics are still complete
            self.latency(38598, 24, 10.0), self.service_time(38598, 24, 7.0),
            self.client_processing_time(38598, 24, 0.7), self.processing_time(38598, 24, 9.0),
            self.throughput(38598, 24, 5000),
            self.throughput(38599, 25, 5000),
        ]
        metrics_store.put_value_cluster_level.assert_has_calls(calls)

    @mock.patch("osbenchmark.metrics.MetricsStore")
    def test_dependent_samples(self, metrics_store):
        post_process = worker_coordinator.DefaultSamplePostprocessor(metrics_store,
                                                  downsample_factor=1,
                                                  workload_meta_data={},
                                                  test_procedure_meta_data={})

        task = workload.Task("index", workload.Operation("index-op", "bulk", param_source="worker-coordinator-test-param-source"))
        samples = [
            worker_coordinator.DefaultSample(
                0, 38598, 24, 0, task, metrics.SampleType.Normal,
                None, 0.01, 0.007, 0.0007, 0.009, None, 5000, "docs", 1, 1 / 2,
                          dependent_timing=[
                              {
                                  "absolute_time": 38601,
                                  "request_start": 25,
                                  "service_time": 0.05,
                                  "operation": "index-op",
                                  "operation-type": "bulk"
                              },
                              {
                                  "absolute_time": 38602,
                                  "request_start": 26,
                                  "service_time": 0.08,
                                  "operation": "index-op",
                                  "operation-type": "bulk"
                              }
                          ]),
        ]

        post_process(samples)

        calls = [
            self.latency(38598, 24, 10.0), self.service_time(38598, 24, 7.0),
            self.client_processing_time(38598, 24, 0.7), self.processing_time(38598, 24, 9.0),
            # dependent timings
            self.service_time(38601, 25, 50.0),
            self.service_time(38602, 26, 80.0),
            self.throughput(38598, 24, 5000),
        ]
        metrics_store.put_value_cluster_level.assert_has_calls(calls)

    def task_end_time(self, absolute_time, relative_time, value, task="index", operation="index-op", operation_type="bulk"):
        return mock.call(name="task_end_time",
                         value=value,
                         unit="ms",
                         task=task,
                         operation=operation,
                         operation_type=operation_type,
                         sample_type=metrics.SampleType.Normal,
                         absolute_time=absolute_time,
                         relative_time=relative_time,
                         meta_data={})

    @mock.patch("osbenchmark.metrics.MetricsStore")
    def test_task_end_time_is_exact_when_downsampling(self, metrics_store):
        post_process = worker_coordinator.DefaultSamplePostprocessor(metrics_store,
                                                  downsample_factor=2,
                                                  workload_meta_data={},
                                                  test_procedure_meta_data={})

        task = workload.Task("index", workload.Operation("index-op", "bulk", param_source="worker-coordinator-test-param-source"))
        samples = [
            # stored: completes at 24.007s
            worker_coordinator.DefaultSample(
                0, 38598, 24, 0, task, metrics.SampleType.Normal,
                None, 0.01, 0.007, 0.0007, 0.009, None, 5000, "docs", 1, 1 / 3),
            # dropped by downsampling, completes at 31.5s and is the real last request
            worker_coordinator.DefaultSample(
                1, 38604, 30, 0, task, metrics.SampleType.Normal,
                None, 0.01, 1.5, 0.0007, 0.009, None, 5000, "docs", 2, 2 / 3),
            # stored: starts later (31s) but completes earlier (31.1s)
            worker_coordinator.DefaultSample(
                0, 38605, 31, 0, task, metrics.SampleType.Normal,
                None, 0.01, 0.1, 0.0007, 0.009, None, 5000, "docs", 3, 3 / 3),
        ]

        post_process(samples)

        stored = [c for c in metrics_store.put_value_cluster_level.call_args_list if c.kwargs["name"] == "task_end_time"]
        self.assertEqual([self.task_end_time(38604, 30, convert.seconds_to_ms(30 + 1.5))], stored)

    @mock.patch("osbenchmark.metrics.MetricsStore")
    def test_task_end_time_uses_latest_completion_not_latest_start(self, metrics_store):
        post_process = worker_coordinator.DefaultSamplePostprocessor(metrics_store,
                                                  downsample_factor=1,
                                                  workload_meta_data={},
                                                  test_procedure_meta_data={})

        task = workload.Task("index", workload.Operation("index-op", "bulk", param_source="worker-coordinator-test-param-source"))
        samples = [
            # starts at 1s and takes 0.8s -> completes at 1.8s
            worker_coordinator.DefaultSample(
                0, 38598, 1, 0, task, metrics.SampleType.Normal,
                None, 0.01, 0.8, 0.0007, 0.009, None, 5000, "docs", 1, 1 / 2),
            # starts later (1.5s) but completes earlier (1.6s)
            worker_coordinator.DefaultSample(
                1, 38599, 1.5, 0, task, metrics.SampleType.Normal,
                None, 0.01, 0.1, 0.0007, 0.009, None, 5000, "docs", 2, 2 / 2),
        ]

        post_process(samples)

        stored = [c for c in metrics_store.put_value_cluster_level.call_args_list if c.kwargs["name"] == "task_end_time"]
        self.assertEqual([self.task_end_time(38598, 1, convert.seconds_to_ms(1 + 0.8))], stored)

    @mock.patch("osbenchmark.metrics.MetricsStore")
    def test_task_end_time_is_recorded_for_all_operation_types(self, metrics_store):
        post_process = worker_coordinator.DefaultSamplePostprocessor(metrics_store,
                                                  downsample_factor=1,
                                                  workload_meta_data={},
                                                  test_procedure_meta_data={})

        task = workload.Task("query", workload.Operation("query-op", "search", param_source="worker-coordinator-test-param-source"))
        samples = [
            worker_coordinator.DefaultSample(
                0, 38598, 24, 0, task, metrics.SampleType.Normal,
                None, 0.01, 0.007, 0.0007, 0.009, None, 1, "ops", 1, 1 / 1),
        ]

        post_process(samples)

        stored = [c for c in metrics_store.put_value_cluster_level.call_args_list if c.kwargs["name"] == "task_end_time"]
        self.assertEqual([self.task_end_time(38598, 24, convert.seconds_to_ms(24 + 0.007),
                                             task="query", operation="query-op", operation_type="search")], stored)


class WorkerAssignmentTests(TestCase):
    def test_single_host_assignment_clients_matches_cores(self):
        host_configs = [{
            "host": "localhost",
            "cores": 4
        }]

        assignments = worker_coordinator.calculate_worker_assignments(host_configs, client_count=4)

        self.assertEqual([
            {
                "host": "localhost",
                "workers": [
                    [0],
                    [1],
                    [2],
                    [3]
                ]
            }
        ], assignments)

    def test_single_host_assignment_more_clients_than_cores(self):
        host_configs = [{
            "host": "localhost",
            "cores": 4
        }]

        assignments = worker_coordinator.calculate_worker_assignments(host_configs, client_count=6)

        self.assertEqual([
            {
                "host": "localhost",
                "workers": [
                    [0, 1],
                    [2, 3],
                    [4],
                    [5]
                ]
            }
        ], assignments)

    def test_single_host_assignment_less_clients_than_cores(self):
        host_configs = [{
            "host": "localhost",
            "cores": 4
        }]

        assignments = worker_coordinator.calculate_worker_assignments(host_configs, client_count=2)

        self.assertEqual([
            {
                "host": "localhost",
                "workers": [
                    [0],
                    [1],
                    [],
                    []
                ]
            }
        ], assignments)

    def test_multiple_host_assignment_more_clients_than_cores(self):
        host_configs = [
            {
                "host": "host-a",
                "cores": 4
            },
            {
                "host": "host-b",
                "cores": 4
            }
        ]

        assignments = worker_coordinator.calculate_worker_assignments(host_configs, client_count=16)

        self.assertEqual([
            {
                "host": "host-a",
                "workers": [
                    [0, 1],
                    [2, 3],
                    [4, 5],
                    [6, 7]
                ]
            },
            {
                "host": "host-b",
                "workers": [
                    [8, 9],
                    [10, 11],
                    [12, 13],
                    [14, 15]
                ]
            }
        ], assignments)

    def test_multiple_host_assignment_less_clients_than_cores(self):
        host_configs = [
            {
                "host": "host-a",
                "cores": 4
            },
            {
                "host": "host-b",
                "cores": 4
            }
        ]

        assignments = worker_coordinator.calculate_worker_assignments(host_configs, client_count=4)

        self.assertEqual([
            {
                "host": "host-a",
                "workers": [
                    [0],
                    [1],
                    [],
                    []
                ]
            },
            {
                "host": "host-b",
                "workers": [
                    [2],
                    [3],
                    [],
                    []
                ]
            }
        ], assignments)

    def test_uneven_assignment_across_hosts(self):
        host_configs = [
            {
                "host": "host-a",
                "cores": 4
            },
            {
                "host": "host-b",
                "cores": 4
            },
            {
                "host": "host-c",
                "cores": 4
            }
        ]

        assignments = worker_coordinator.calculate_worker_assignments(host_configs, client_count=17)

        self.assertEqual([
            {
                "host": "host-a",
                "workers": [
                    [0, 1],
                    [2, 3],
                    [4],
                    [5]
                ]
            },
            {
                "host": "host-b",
                "workers": [
                    [6, 7],
                    [8, 9],
                    [10],
                    [11]
                ]
            },
            {
                "host": "host-c",
                "workers": [
                    [12, 13],
                    [14],
                    [15],
                    [16]
                ]
            }
        ], assignments)


class AllocatorTests(TestCase):
    def setUp(self):
        params.register_param_source_for_name("worker-coordinator-test-param-source", WorkerCoordinatorTestParamSource)

    def ta(self, task, client_index_in_task, global_client_index=None, total_clients=None):
        return worker_coordinator.TaskAllocation(task, client_index_in_task,
                                                 client_index_in_task if global_client_index is None else global_client_index,
                                                 task.clients if total_clients is None else total_clients)

    def test_allocates_one_task(self):
        task = workload.Task("index", op("index", workload.OperationType.Bulk))

        allocator = worker_coordinator.Allocator([task])

        self.assertEqual(1, allocator.clients)
        self.assertEqual(3, len(allocator.allocations[0]))
        self.assertEqual(2, len(allocator.join_points))
        self.assertEqual([{task}], allocator.tasks_per_joinpoint)

    def test_allocates_two_serial_tasks(self):
        task = workload.Task("index", op("index", workload.OperationType.Bulk))

        allocator = worker_coordinator.Allocator([task, task])

        self.assertEqual(1, allocator.clients)
        # we have two operations and three join points
        self.assertEqual(5, len(allocator.allocations[0]))
        self.assertEqual(3, len(allocator.join_points))
        self.assertEqual([{task}, {task}], allocator.tasks_per_joinpoint)

    def test_allocates_two_parallel_tasks(self):
        task = workload.Task("index", op("index", workload.OperationType.Bulk))

        allocator = worker_coordinator.Allocator([workload.Parallel([task, task])])

        self.assertEqual(2, allocator.clients)
        self.assertEqual(3, len(allocator.allocations[0]))
        self.assertEqual(3, len(allocator.allocations[1]))
        self.assertEqual(2, len(allocator.join_points))
        self.assertEqual([{task}], allocator.tasks_per_joinpoint)
        for join_point in allocator.join_points:
            self.assertFalse(join_point.preceding_task_completes_parent)
            self.assertEqual(0, join_point.num_clients_executing_completing_task)

    def test_a_task_completes_the_parallel_structure(self):
        taskA = workload.Task("index-completing", op("index", workload.OperationType.Bulk), completes_parent=True)
        taskB = workload.Task("index-non-completing", op("index", workload.OperationType.Bulk))

        allocator = worker_coordinator.Allocator([workload.Parallel([taskA, taskB])])

        self.assertEqual(2, allocator.clients)
        self.assertEqual(3, len(allocator.allocations[0]))
        self.assertEqual(3, len(allocator.allocations[1]))
        self.assertEqual(2, len(allocator.join_points))
        self.assertEqual([{taskA, taskB}], allocator.tasks_per_joinpoint)
        final_join_point = allocator.join_points[1]
        self.assertTrue(final_join_point.preceding_task_completes_parent)
        self.assertEqual(1, final_join_point.num_clients_executing_completing_task)
        self.assertEqual([0], final_join_point.clients_executing_completing_task)

    def test_allocates_mixed_tasks(self):
        index = workload.Task("index", op("index", workload.OperationType.Bulk))
        stats = workload.Task("stats", op("stats", workload.OperationType.IndexStats))
        search = workload.Task("search", op("search", workload.OperationType.Search))

        allocator = worker_coordinator.Allocator([index,
                                      workload.Parallel([index, stats, stats]),
                                      index,
                                      index,
                                      workload.Parallel([search, search, search])])

        self.assertEqual(3, allocator.clients)

        # 1 join point, 1 op, 1 jp, 1 (parallel) op, 1 jp, 1 op, 1 jp, 1 op, 1 jp, 1 (parallel) op, 1 jp
        self.assertEqual(11, len(allocator.allocations[0]))
        self.assertEqual(11, len(allocator.allocations[1]))
        self.assertEqual(11, len(allocator.allocations[2]))
        self.assertEqual(6, len(allocator.join_points))
        self.assertEqual([{index}, {index, stats}, {index}, {index}, {search}], allocator.tasks_per_joinpoint)
        for join_point in allocator.join_points:
            self.assertFalse(join_point.preceding_task_completes_parent)
            self.assertEqual(0, join_point.num_clients_executing_completing_task)

    def test_allocates_more_tasks_than_clients(self):
        index_a = workload.Task("index-a", op("index-a", workload.OperationType.Bulk))
        index_b = workload.Task("index-b", op("index-b", workload.OperationType.Bulk), completes_parent=True)
        index_c = workload.Task("index-c", op("index-c", workload.OperationType.Bulk))
        index_d = workload.Task("index-d", op("index-d", workload.OperationType.Bulk))
        index_e = workload.Task("index-e", op("index-e", workload.OperationType.Bulk))

        allocator = worker_coordinator.Allocator([workload.Parallel(tasks=[index_a, index_b, index_c, index_d, index_e], clients=2)])

        self.assertEqual(2, allocator.clients)

        allocations = allocator.allocations

        # 2 clients
        self.assertEqual(2, len(allocations))
        # join_point, index_a, index_c, index_e, join_point
        self.assertEqual(5, len(allocations[0]))
        # we really have no chance to extract the join point so we just take what is there...
        self.assertEqual([allocations[0][0],
                          self.ta(index_a, client_index_in_task=0,
                                  global_client_index=0, total_clients=2),
                          self.ta(index_c, client_index_in_task=0,
                                  global_client_index=2, total_clients=2),
                          self.ta(index_e, client_index_in_task=0,
                                  global_client_index=4, total_clients=2),
                          allocations[0][4]],
                         allocations[0])
        # join_point, index_a, index_c, None, join_point
        self.assertEqual(5, len(allocator.allocations[1]))
        self.assertEqual([allocations[1][0],
                          self.ta(index_b, client_index_in_task=0,
                                  global_client_index=1, total_clients=2),
                          self.ta(index_d, client_index_in_task=0,
                                  global_client_index=3, total_clients=2),
                          None, allocations[1][4]],
                         allocations[1])

        self.assertEqual([{index_a, index_b, index_c, index_d, index_e}], allocator.tasks_per_joinpoint)
        self.assertEqual(2, len(allocator.join_points))
        final_join_point = allocator.join_points[1]
        self.assertTrue(final_join_point.preceding_task_completes_parent)
        self.assertEqual(1, final_join_point.num_clients_executing_completing_task)
        self.assertEqual([1], final_join_point.clients_executing_completing_task)

    def test_considers_number_of_clients_per_subtask(self):
        index_a = workload.Task("index-a", op("index-a", workload.OperationType.Bulk))
        index_b = workload.Task("index-b", op("index-b", workload.OperationType.Bulk))
        index_c = workload.Task("index-c", op("index-c", workload.OperationType.Bulk), clients=2, completes_parent=True)

        allocator = worker_coordinator.Allocator([workload.Parallel(tasks=[index_a, index_b, index_c], clients=3)])

        self.assertEqual(3, allocator.clients)

        allocations = allocator.allocations

        # 3 clients
        self.assertEqual(3, len(allocations))

        # tasks that client 0 will execute:
        # join_point, index_a, index_c, join_point
        self.assertEqual(4, len(allocations[0]))
        # we really have no chance to extract the join point so we just take what is there...
        self.assertEqual([allocations[0][0],
                          self.ta(index_a, client_index_in_task=0,
                                  global_client_index=0, total_clients=3),
                          self.ta(index_c, client_index_in_task=1,
                                  global_client_index=3, total_clients=3),
                          allocations[0][3]],
                         allocations[0])

        # task that client 1 will execute:
        # join_point, index_b, None, join_point
        self.assertEqual(4, len(allocator.allocations[1]))
        self.assertEqual([allocations[1][0],
                          self.ta(index_b, client_index_in_task=0,
                                  global_client_index=1, total_clients=3),
                          None,
                          allocations[1][3]],
                         allocations[1])

        # tasks that client 2 will execute:
        self.assertEqual(4, len(allocator.allocations[2]))
        self.assertEqual([allocations[2][0],
                          self.ta(index_c, client_index_in_task=0,
                                  global_client_index=2, total_clients=3),
                          None,
                          allocations[2][3]],
                         allocations[2])

        self.assertEqual([{index_a, index_b, index_c}], allocator.tasks_per_joinpoint)

        self.assertEqual(2, len(allocator.join_points))
        final_join_point = allocator.join_points[1]
        self.assertTrue(final_join_point.preceding_task_completes_parent)
        # task index_c has two clients, hence we have to wait for two clients to finish
        self.assertEqual(2, final_join_point.num_clients_executing_completing_task)
        self.assertEqual([2, 0], final_join_point.clients_executing_completing_task)


class MetricsAggregationTests(TestCase):
    def setUp(self):
        params.register_param_source_for_name("worker-coordinator-test-param-source", WorkerCoordinatorTestParamSource)

    def test_different_sample_types(self):
        op = workload.Operation("index", workload.OperationType.Bulk, param_source="worker-coordinator-test-param-source")

        samples = [
            worker_coordinator.DefaultSample(0, 1470838595, 21, 0, op, metrics.SampleType.Warmup,
                                      None, -1, -1, -1, -1, None, 3000, "docs", 1, 1),
            worker_coordinator.DefaultSample(0, 1470838595.5, 21.5, 0, op, metrics.SampleType.Normal,
                                      None, -1, -1, -1, -1, None, 2500, "docs", 1, 1),
        ]

        aggregated = self.calculate_global_throughput(samples)

        self.assertIn(op, aggregated)
        self.assertEqual(1, len(aggregated))

        throughput = aggregated[op]
        self.assertEqual(2, len(throughput))
        self.assertEqual((1470838595, 21, metrics.SampleType.Warmup, 3000, "docs/s"), throughput[0])
        self.assertEqual((1470838595.5, 21.5, metrics.SampleType.Normal, 3666.6666666666665, "docs/s"), throughput[1])

    def test_single_metrics_aggregation(self):
        op = workload.Operation("index", workload.OperationType.Bulk, param_source="worker-coordinator-test-param-source")

        samples = [
            worker_coordinator.DefaultSample(0, 38595, 21, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, -1, None, 5000, "docs", 1, 1 / 9),
            worker_coordinator.DefaultSample(0, 38596, 22, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, -1, None, 5000, "docs", 2, 2 / 9),
            worker_coordinator.DefaultSample(0, 38597, 23, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, -1, None, 5000, "docs", 3, 3 / 9),
            worker_coordinator.DefaultSample(0, 38598, 24, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, -1, None, 5000, "docs", 4, 4 / 9),
            worker_coordinator.DefaultSample(0, 38599, 25, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, -1, None, 5000, "docs", 5, 5 / 9),
            worker_coordinator.DefaultSample(0, 38600, 26, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, -1, None, 5000, "docs", 6, 6 / 9),
            worker_coordinator.DefaultSample(1, 38598.5, 24.5, 0, op, metrics.SampleType.Normal,
                                      None, -1, -1, -1, -1, None, 5000, "docs", 4.5, 7 / 9),
            worker_coordinator.DefaultSample(1, 38599.5, 25.5, 0, op, metrics.SampleType.Normal,
                                      None, -1, -1, -1, -1, None, 5000, "docs", 5.5, 8 / 9),
            worker_coordinator.DefaultSample(1, 38600.5, 26.5, 0, op, metrics.SampleType.Normal,
                                      None, -1, -1, -1, -1, None, 5000, "docs", 6.5, 9 / 9)
        ]

        aggregated = self.calculate_global_throughput(samples)

        self.assertIn(op, aggregated)
        self.assertEqual(1, len(aggregated))

        throughput = aggregated[op]
        self.assertEqual(6, len(throughput))
        self.assertEqual((38595, 21, metrics.SampleType.Normal, 5000, "docs/s"), throughput[0])
        self.assertEqual((38596, 22, metrics.SampleType.Normal, 5000, "docs/s"), throughput[1])
        self.assertEqual((38597, 23, metrics.SampleType.Normal, 5000, "docs/s"), throughput[2])
        self.assertEqual((38598, 24, metrics.SampleType.Normal, 5000, "docs/s"), throughput[3])
        self.assertEqual((38599, 25, metrics.SampleType.Normal, 6000, "docs/s"), throughput[4])
        self.assertEqual((38600, 26, metrics.SampleType.Normal, 6666.666666666667, "docs/s"), throughput[5])
        # self.assertEqual((1470838600.5, 26.5, metrics.SampleType.Normal, 10000), throughput[6])

    def test_use_provided_throughput(self):
        op = workload.Operation("index-recovery", workload.OperationType.WaitForRecovery,
                             param_source="worker-coordinator-test-param-source")

        samples = [
            worker_coordinator.DefaultSample(0, 38595, 21, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, -1, 8000, 5000, "byte", 1, 1 / 3),
            worker_coordinator.DefaultSample(0, 38596, 22, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, -1, 8000, 5000, "byte", 2, 2 / 3),
            worker_coordinator.DefaultSample(0, 38597, 23, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, -1, 8000, 5000, "byte", 3, 3 / 3),
        ]

        aggregated = self.calculate_global_throughput(samples)

        self.assertIn(op, aggregated)
        self.assertEqual(1, len(aggregated))

        throughput = aggregated[op]
        self.assertEqual(3, len(throughput))
        self.assertEqual((38595, 21, metrics.SampleType.Normal, 8000, "byte/s"), throughput[0])
        self.assertEqual((38596, 22, metrics.SampleType.Normal, 8000, "byte/s"), throughput[1])
        self.assertEqual((38597, 23, metrics.SampleType.Normal, 8000, "byte/s"), throughput[2])

    def calculate_global_throughput(self, samples):
        return worker_coordinator.ThroughputCalculator().calculate(samples)


class SchedulerTests(TestCase):
    class RunnerWithProgress:
        def __init__(self, complete_after=3):
            self.completed = False
            self.task_progress = (0.0, '%')
            self.calls = 0
            self.complete_after = complete_after

        async def __call__(self, *args, **kwargs):
            self.calls += 1
            if not self.completed:
                self.task_progress = (self.calls / self.complete_after, '%')
                self.completed = self.calls == self.complete_after
            else:
                self.task_progress = (1.0, '%')

    class CustomComplexScheduler:
        def __init__(self, task):
            self.task = task
            # will be injected by OSB
            self.parameter_source = None

        def before_request(self, now):
            pass

        def after_request(self, now, weight, unit, meta_data):
            pass

        def next(self, current):
            return current

    async def assert_schedule(self, expected_schedule, schedule_handle, infinite_schedule=False):
        idx = 0
        schedule_handle.start()
        async for invocation_time, sample_type, progress_percent, runner, params in schedule_handle():
            progress_percent = progress_percent[0] if progress_percent else None
            schedule_handle.before_request(now=idx)
            exp_invocation_time, exp_sample_type, exp_progress_percent, exp_params = expected_schedule[idx]
            self.assertAlmostEqual(exp_invocation_time, invocation_time, msg="Invocation time for sample at index %d does not match" % idx)
            self.assertEqual(exp_sample_type, sample_type, "Sample type for sample at index %d does not match" % idx)
            self.assertEqual(exp_progress_percent, progress_percent, "Current progress for sample at index %d does not match" % idx)
            self.assertIsNotNone(runner, "runner must be defined")
            self.assertEqual(exp_params, params, "Parameters do not match")
            idx += 1
            # for infinite schedules we only check the first few elements
            if infinite_schedule and idx == len(expected_schedule):
                break
            # simulate that the request is done - we only support throttling based on request count (ops).
            schedule_handle.after_request(now=idx, weight=1, unit="ops", request_meta_data=None)
        if not infinite_schedule:
            self.assertEqual(len(expected_schedule), idx, msg="Number of elements in the schedules do not match")

    def setUp(self):
        self.test_workload = workload.Workload(name="unittest")
        self.runner_with_progress = SchedulerTests.RunnerWithProgress()
        params.register_param_source_for_name("worker-coordinator-test-param-source", WorkerCoordinatorTestParamSource)
        runner.register_default_runners()
        runner.register_runner("worker-coordinator-test-runner-with-completion", self.runner_with_progress, async_runner=True)
        scheduler.register_scheduler("custom-complex-scheduler", SchedulerTests.CustomComplexScheduler)

    def tearDown(self):
        runner.remove_runner("worker-coordinator-test-runner-with-completion")
        scheduler.remove_scheduler("custom-complex-scheduler")

    def test_injects_parameter_source_into_scheduler(self):
        task = workload.Task(name="search",
                          schedule="custom-complex-scheduler",
                          operation=workload.Operation(
                              name="search",
                              operation_type=workload.OperationType.Search.to_hyphenated_string(),
                              param_source="worker-coordinator-test-param-source"
                          ),
                          clients=4,
                          params={
                              "target-throughput": "5000 ops/s"
                          })

        param_source = workload.operation_parameters(self.test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(
            task=task,
            client_index_in_task=0,
            global_client_index=0,
            total_clients=task.clients
        )
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        self.assertIsNotNone(schedule.sched.parameter_source, "Parameter source has not been injected into scheduler")
        self.assertEqual(param_source, schedule.sched.parameter_source)

    @run_async
    async def test_search_task_one_client(self):
        task = workload.Task("search", workload.Operation("search", workload.OperationType.Search.to_hyphenated_string(),
                                                    param_source="worker-coordinator-test-param-source"),
                          warmup_iterations=3, iterations=5, clients=1, params={"target-throughput": 10, "clients": 1})
        param_source = workload.operation_parameters(self.test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(
            task=task,
            client_index_in_task=0,
            global_client_index=0,
            total_clients=task.clients
        )
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        expected_schedule = [
            (0, metrics.SampleType.Warmup, 1 / 8, {}),
            (0.1, metrics.SampleType.Warmup, 2 / 8, {}),
            (0.2, metrics.SampleType.Warmup, 3 / 8, {}),
            (0.3, metrics.SampleType.Normal, 4 / 8, {}),
            (0.4, metrics.SampleType.Normal, 5 / 8, {}),
            (0.5, metrics.SampleType.Normal, 6 / 8, {}),
            (0.6, metrics.SampleType.Normal, 7 / 8, {}),
            (0.7, metrics.SampleType.Normal, 8 / 8, {}),
        ]
        await self.assert_schedule(expected_schedule, schedule)

    @run_async
    async def test_search_task_two_clients(self):
        task = workload.Task("search", workload.Operation("search", workload.OperationType.Search.to_hyphenated_string(),
                                                    param_source="worker-coordinator-test-param-source"),
                          warmup_iterations=1, iterations=5, clients=2, params={"target-throughput": 10, "clients": 2})
        param_source = workload.operation_parameters(self.test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(
            task=task,
            client_index_in_task=0,
            global_client_index=0,
            total_clients=task.clients
        )
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        expected_schedule = [
            (0, metrics.SampleType.Warmup, 1 / 6, {}),
            (0.2, metrics.SampleType.Normal, 2 / 6, {}),
            (0.4, metrics.SampleType.Normal, 3 / 6, {}),
            (0.6, metrics.SampleType.Normal, 4 / 6, {}),
            (0.8, metrics.SampleType.Normal, 5 / 6, {}),
            (1.0, metrics.SampleType.Normal, 6 / 6, {}),
        ]
        await self.assert_schedule(expected_schedule, schedule)

    @run_async
    async def test_schedule_param_source_determines_iterations_no_warmup(self):
        # we neither define any time-period nor any iteration count on the task.
        task = workload.Task("bulk-index", workload.Operation("bulk-index", workload.OperationType.Bulk.to_hyphenated_string(),
                                                        params={"body": ["a"], "size": 3},
                                                        param_source="worker-coordinator-test-param-source"),
                          clients=4, params={"target-throughput": 4})

        param_source = workload.operation_parameters(self.test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(
            task=task,
            client_index_in_task=0,
            global_client_index=0,
            total_clients=task.clients
        )
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        await self.assert_schedule([
            (0.0, metrics.SampleType.Normal, 1 / 3, {"body": ["a"], "size": 3}),
            (1.0, metrics.SampleType.Normal, 2 / 3, {"body": ["a"], "size": 3}),
            (2.0, metrics.SampleType.Normal, 3 / 3, {"body": ["a"], "size": 3}),
        ], schedule)

    @run_async
    async def test_schedule_param_source_determines_iterations_including_warmup(self):
        task = workload.Task("bulk-index", workload.Operation("bulk-index", workload.OperationType.Bulk.to_hyphenated_string(),
                                                        params={"body": ["a"], "size": 5},
                                                        param_source="worker-coordinator-test-param-source"),
                          warmup_iterations=2, clients=4, params={"target-throughput": 4})

        param_source = workload.operation_parameters(self.test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(
            task=task,
            client_index_in_task=0,
            global_client_index=0,
            total_clients=task.clients
        )
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        await self.assert_schedule([
            (0.0, metrics.SampleType.Warmup, 1 / 5, {"body": ["a"], "size": 5}),
            (1.0, metrics.SampleType.Warmup, 2 / 5, {"body": ["a"], "size": 5}),
            (2.0, metrics.SampleType.Normal, 3 / 5, {"body": ["a"], "size": 5}),
            (3.0, metrics.SampleType.Normal, 4 / 5, {"body": ["a"], "size": 5}),
            (4.0, metrics.SampleType.Normal, 5 / 5, {"body": ["a"], "size": 5}),
        ], schedule)

    @run_async
    async def test_schedule_defaults_to_iteration_based(self):
        # no time-period and no iterations specified on the task. Also, the parameter source does not define a size.
        task = workload.Task("bulk-index", workload.Operation("bulk-index", workload.OperationType.Bulk.to_hyphenated_string(),
                                                        params={"body": ["a"]},
                                                        param_source="worker-coordinator-test-param-source"),
                          clients=1, params={"target-throughput": 4, "clients": 4})

        param_source = workload.operation_parameters(self.test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(
            task=task,
            client_index_in_task=0,
            global_client_index=0,
            total_clients=task.clients
        )
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        await self.assert_schedule([
            (0.0, metrics.SampleType.Normal, 1 / 1, {"body": ["a"]}),
        ], schedule)

    @run_async
    async def test_schedule_for_warmup_time_based(self):
        task = workload.Task("time-based", workload.Operation("time-based", workload.OperationType.Bulk.to_hyphenated_string(),
                                                        params={"body": ["a"], "size": 11},
                                                        param_source="worker-coordinator-test-param-source"),
                          warmup_time_period=0, clients=4, params={"target-throughput": 4, "clients": 4})

        param_source = workload.operation_parameters(self.test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(
            task=task,
            client_index_in_task=0,
            global_client_index=0,
            total_clients=task.clients
        )
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        await self.assert_schedule([
            (0.0, metrics.SampleType.Normal, 1 / 11, {"body": ["a"], "size": 11}),
            (1.0, metrics.SampleType.Normal, 2 / 11, {"body": ["a"], "size": 11}),
            (2.0, metrics.SampleType.Normal, 3 / 11, {"body": ["a"], "size": 11}),
            (3.0, metrics.SampleType.Normal, 4 / 11, {"body": ["a"], "size": 11}),
            (4.0, metrics.SampleType.Normal, 5 / 11, {"body": ["a"], "size": 11}),
            (5.0, metrics.SampleType.Normal, 6 / 11, {"body": ["a"], "size": 11}),
            (6.0, metrics.SampleType.Normal, 7 / 11, {"body": ["a"], "size": 11}),
            (7.0, metrics.SampleType.Normal, 8 / 11, {"body": ["a"], "size": 11}),
            (8.0, metrics.SampleType.Normal, 9 / 11, {"body": ["a"], "size": 11}),
            (9.0, metrics.SampleType.Normal, 10 / 11, {"body": ["a"], "size": 11}),
            (10.0, metrics.SampleType.Normal, 11 / 11, {"body": ["a"], "size": 11}),
        ], schedule)

    @run_async
    async def test_infinite_schedule_without_progress_indication(self):
        task = workload.Task("time-based", workload.Operation("time-based", workload.OperationType.Bulk.to_hyphenated_string(),
                                                        params={"body": ["a"]},
                                                        param_source="worker-coordinator-test-param-source"),
                          warmup_time_period=0, clients=4, params={"target-throughput": 4, "clients": 4})

        param_source = workload.operation_parameters(self.test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(
            task=task,
            client_index_in_task=0,
            global_client_index=0,
            total_clients=task.clients
        )
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        await self.assert_schedule([
            (0.0, metrics.SampleType.Normal, None, {"body": ["a"]}),
            (1.0, metrics.SampleType.Normal, None, {"body": ["a"]}),
            (2.0, metrics.SampleType.Normal, None, {"body": ["a"]}),
            (3.0, metrics.SampleType.Normal, None, {"body": ["a"]}),
            (4.0, metrics.SampleType.Normal, None, {"body": ["a"]}),
        ], schedule, infinite_schedule=True)

    @run_async
    async def test_finite_schedule_with_progress_indication(self):
        task = workload.Task("time-based", workload.Operation("time-based", workload.OperationType.Bulk.to_hyphenated_string(),
                                                              params={
                                                                  "body": ["a"], "size": 5},
                                                              param_source="worker-coordinator-test-param-source"),
                             warmup_time_period=0, clients=4, params={"target-throughput": 4, "clients": 4})

        param_source = workload.operation_parameters(self.test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(
            task=task,
            client_index_in_task=0,
            global_client_index=0,
            total_clients=task.clients
        )
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        await self.assert_schedule([
            (0.0, metrics.SampleType.Normal,
             1 / 5, {"body": ["a"], "size": 5}),
            (1.0, metrics.SampleType.Normal,
             2 / 5, {"body": ["a"], "size": 5}),
            (2.0, metrics.SampleType.Normal,
             3 / 5, {"body": ["a"], "size": 5}),
            (3.0, metrics.SampleType.Normal,
             4 / 5, {"body": ["a"], "size": 5}),
            (4.0, metrics.SampleType.Normal,
             5 / 5, {"body": ["a"], "size": 5}),
        ], schedule, infinite_schedule=False)

    @run_async
    async def test_schedule_with_progress_determined_by_runner(self):
        task = workload.Task("time-based", workload.Operation("time-based", "worker-coordinator-test-runner-with-completion",
                                                        params={"body": ["a"]},
                                                        param_source="worker-coordinator-test-param-source"),
                          clients=1,
                          params={"target-throughput": 1, "clients": 1})

        param_source = workload.operation_parameters(self.test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(
            task=task,
            client_index_in_task=0,
            global_client_index=0,
            total_clients=task.clients
        )
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        await self.assert_schedule([
            (0.0, metrics.SampleType.Normal, None, {"body": ["a"]}),
            (1.0, metrics.SampleType.Normal, None, {"body": ["a"]}),
            (2.0, metrics.SampleType.Normal, None, {"body": ["a"]}),
            (3.0, metrics.SampleType.Normal, None, {"body": ["a"]}),
            (4.0, metrics.SampleType.Normal, None, {"body": ["a"]}),
        ], schedule, infinite_schedule=True)

    @run_async
    async def test_schedule_for_time_based(self):
        task = workload.Task("time-based", workload.Operation("time-based", workload.OperationType.Bulk.to_hyphenated_string(),
                                                        params={"body": ["a"], "size": 11},
                                                        param_source="worker-coordinator-test-param-source"),
                          warmup_time_period=0.1,
                          time_period=0.1,
                          clients=1)

        param_source = workload.operation_parameters(self.test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(
            task=task,
            client_index_in_task=0,
            global_client_index=0,
            total_clients=task.clients
        )
        schedule_handle = worker_coordinator.schedule_for(
            task_allocation, param_source)
        schedule_handle.start()
        self.assertEqual(0.0, schedule_handle.ramp_up_wait_time)
        schedule = schedule_handle()

        last_progress = -1

        async for invocation_time, sample_type, progress_percent, runner, params in schedule:
            progress_percent = progress_percent[0] if progress_percent else None
            # we're not throughput throttled
            self.assertEqual(0, invocation_time)
            if progress_percent <= 0.5:
                self.assertEqual(metrics.SampleType.Warmup, sample_type)
            else:
                self.assertEqual(metrics.SampleType.Normal, sample_type)
            self.assertTrue(last_progress < progress_percent)
            last_progress = progress_percent
            self.assertTrue(round(progress_percent, 2) >= 0.0, "progress should be >= 0.0 but was [%f]" % progress_percent)
            self.assertTrue(round(progress_percent, 2) <= 1.0, "progress should be <= 1.0 but was [%f]" % progress_percent)
            self.assertIsNotNone(runner, "runner must be defined")
            self.assertEqual({"body": ["a"], "size": 11}, params)


class AsyncExecutorTests(TestCase):
    class NoopContextManager:
        def __init__(self, mock):
            self.mock = mock

        async def __aenter__(self):
            return self

        async def __call__(self, *args):
            return await self.mock(*args)

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            return False

        def __str__(self):
            return str(self.mock)

    class StaticRequestTiming:
        def __init__(self, task_start):
            self.task_start = task_start
            self.current_request_start = self.task_start

        async def __aenter__(self):
            # pretend time advances on each request
            self.current_request_start += 5
            return self

        @property
        def request_start(self):
            return self.current_request_start

        @property
        def client_request_start(self):
            return self.current_request_start - 0.0025

        @property
        def client_request_end(self):
            return self.current_request_start + 0.0525

        @property
        def request_end(self):
            return self.current_request_start + 0.05

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            return False

    class RunnerWithProgress:
        def __init__(self, iterations=5):
            self.iterations_left = iterations
            self.iterations = iterations

        @property
        def completed(self):
            return self.iterations_left <= 0

        @property
        def task_progress(self):
            return ((self.iterations - self.iterations_left) / self.iterations, '%')

        async def __call__(self, opensearch, params):
            self.iterations_left -= 1

    class RunnerOverridingThroughput:
        async def __call__(self, opensearch, params):
            return {
                "weight": 1,
                "unit": "ops",
                "throughput": 1.23
            }

    def __init__(self, methodName):
        super().__init__(methodName)
        self.runner_with_progress = None

    @staticmethod
    def context_managed(mock):
        return AsyncExecutorTests.NoopContextManager(mock)

    def setUp(self):
        runner.register_default_runners()
        self.runner_with_progress = AsyncExecutorTests.RunnerWithProgress()
        self.runner_overriding_throughput = AsyncExecutorTests.RunnerOverridingThroughput()
        runner.register_runner("unit-test-recovery", self.runner_with_progress, async_runner=True)
        runner.register_runner("override-throughput", self.runner_overriding_throughput, async_runner=True)

    @mock.patch('osbenchmark.client.RequestContextHolder.on_client_request_end')
    @mock.patch('osbenchmark.client.RequestContextHolder.on_client_request_start')
    @mock.patch("opensearchpy.OpenSearch")
    @run_async
    async def test_run_schedule_in_throughput_mode(self, opensearch, on_client_request_start, on_client_request_end):
        task_start = time.perf_counter()
        opensearch.new_request_context.return_value = AsyncExecutorTests.StaticRequestTiming(task_start=task_start)

        opensearch.bulk.return_value = as_future(io.StringIO('{"errors": false, "took": 8}'))

        params.register_param_source_for_name("worker-coordinator-test-param-source", WorkerCoordinatorTestParamSource)
        test_workload = workload.Workload(name="unittest", description="unittest workload",
                                 indices=None,
                                 test_procedures=None)

        task = workload.Task("time-based", workload.Operation("time-based", workload.OperationType.Bulk.to_hyphenated_string(),
                                                        params={
                                                            "body": ["action_metadata_line", "index_line"],
                                                            "action-metadata-present": True,
                                                            "bulk-size": 1,
                                                            "unit": "docs",
                                                            # we need this because WorkerCoordinatorTestParamSource does not know
                                                            # that we only have one bulk and hence size() returns
                                                            # incorrect results
                                                            "size": 1
                                                        },
                                                        param_source="worker-coordinator-test-param-source"),
                          warmup_time_period=0, clients=4)
        param_source = workload.operation_parameters(test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(task=task,
                                                            client_index_in_task=0,
                                                            global_client_index=0,
                                                            total_clients=task.clients)
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)
        sampler = worker_coordinator.DefaultSampler(start_timestamp=task_start)
        profile_sampler = worker_coordinator.ProfileMetricsSampler(start_timestamp=task_start)
        cancel = threading.Event()
        complete = threading.Event()

        execute_schedule = worker_coordinator.AsyncExecutor(client_id=2,
                                                task=task,
                                                schedule=schedule,
                                                opensearch={
                                                    "default": opensearch
                                                },
                                                sampler=sampler,
                                                profile_sampler=profile_sampler,
                                                cancel=cancel,
                                                complete=complete,
                                                on_error="continue")
        await execute_schedule()

        samples = sampler.samples

        self.assertTrue(len(samples) > 0)
        self.assertFalse(complete.is_set(), "Executor should not auto-complete a normal task")
        previous_absolute_time = -1.0
        previous_relative_time = -1.0
        for sample in samples:
            self.assertEqual(2, sample.client_id)
            self.assertEqual(task, sample.task)
            self.assertLess(previous_absolute_time, sample.absolute_time)
            previous_absolute_time = sample.absolute_time
            self.assertLess(previous_relative_time, sample.relative_time)
            previous_relative_time = sample.relative_time
            # we don't have any warmup time period
            self.assertEqual(metrics.SampleType.Normal, sample.sample_type)
            # latency equals service time in throughput mode
            self.assertEqual(sample.latency, sample.service_time)
            self.assertEqual(1, sample.total_ops)
            self.assertEqual("docs", sample.total_ops_unit)

    @mock.patch("opensearchpy.OpenSearch")
    @run_async
    async def test_run_schedule_with_progress_determined_by_runner(self, opensearch):
        task_start = time.perf_counter()
        opensearch.new_request_context.return_value = AsyncExecutorTests.StaticRequestTiming(task_start=task_start)

        params.register_param_source_for_name("worker-coordinator-test-param-source", WorkerCoordinatorTestParamSource)
        test_workload = workload.Workload(name="unittest", description="unittest workload",
                                 indices=None,
                                 test_procedures=None)

        task = workload.Task("time-based", workload.Operation("time-based", operation_type="unit-test-recovery", params={
            "indices-to-restore": "*",
            # The runner will determine progress
            "size": None
        }, param_source="worker-coordinator-test-param-source"), warmup_time_period=0, clients=4)
        param_source = workload.operation_parameters(test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(task=task,
                                                            client_index_in_task=0,
                                                            global_client_index=0,
                                                            total_clients=task.clients)
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        sampler = worker_coordinator.DefaultSampler(start_timestamp=task_start)
        profile_sampler = worker_coordinator.ProfileMetricsSampler(start_timestamp=task_start)
        cancel = threading.Event()
        complete = threading.Event()

        execute_schedule = worker_coordinator.AsyncExecutor(client_id=2,
                                                task=task,
                                                schedule=schedule,
                                                opensearch={
                                                    "default": opensearch
                                                },
                                                sampler=sampler,
                                                profile_sampler=profile_sampler,
                                                cancel=cancel,
                                                complete=complete,
                                                on_error="continue")
        await execute_schedule()

        samples = sampler.samples

        self.assertEqual(5, len(samples))
        self.assertTrue(self.runner_with_progress.completed)
        self.assertEqual((1.0, '%'), self.runner_with_progress.task_progress)
        self.assertFalse(complete.is_set(), "Executor should not auto-complete a normal task")
        previous_absolute_time = -1.0
        previous_relative_time = -1.0
        for sample in samples:
            self.assertEqual(2, sample.client_id)
            self.assertEqual(task, sample.task)
            self.assertLess(previous_absolute_time, sample.absolute_time)
            previous_absolute_time = sample.absolute_time
            self.assertLess(previous_relative_time, sample.relative_time)
            previous_relative_time = sample.relative_time
            # we don't have any warmup time period
            self.assertEqual(metrics.SampleType.Normal, sample.sample_type)
            # throughput is not overridden and will be calculated later
            self.assertIsNone(sample.throughput)
            # latency equals service time in throughput mode
            self.assertEqual(sample.latency, sample.service_time)
            self.assertEqual(1, sample.total_ops)
            self.assertEqual("ops", sample.total_ops_unit)

    @mock.patch("opensearchpy.OpenSearch")
    @run_async
    async def test_run_schedule_runner_overrides_times(self, opensearch):
        task_start = time.perf_counter()
        opensearch.new_request_context.return_value = AsyncExecutorTests.StaticRequestTiming(task_start=task_start)

        params.register_param_source_for_name("worker-coordinator-test-param-source", WorkerCoordinatorTestParamSource)
        test_workload = workload.Workload(name="unittest", description="unittest workload",
                                 indices=None,
                                 test_procedures=None)

        task = workload.Task("override-throughput", workload.Operation("override-throughput",
                                                                 operation_type="override-throughput", params={
                # we need this because WorkerCoordinatorTestParamSource does not know that we only have one iteration and hence
                # size() returns incorrect results
                "size": 1
            },
                                                                 param_source="worker-coordinator-test-param-source"),
                          warmup_iterations=0, iterations=1, clients=1)
        param_source = workload.operation_parameters(test_workload, task)
        task_allocation = worker_coordinator.TaskAllocation(task=task,
                                                            client_index_in_task=0,
                                                            global_client_index=0,
                                                            total_clients=task.clients)
        schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)

        sampler = worker_coordinator.DefaultSampler(start_timestamp=task_start)
        profile_sampler = worker_coordinator.ProfileMetricsSampler(start_timestamp=task_start)
        cancel = threading.Event()
        complete = threading.Event()

        execute_schedule = worker_coordinator.AsyncExecutor(client_id=0,
                                                task=task,
                                                schedule=schedule,
                                                opensearch={
                                                    "default": opensearch
                                                },
                                                sampler=sampler,
                                                profile_sampler=profile_sampler,
                                                cancel=cancel,
                                                complete=complete,
                                                on_error="continue")
        await execute_schedule()

        samples = sampler.samples

        self.assertFalse(complete.is_set(), "Executor should not auto-complete a normal task")
        self.assertEqual(1, len(samples))
        sample = samples[0]
        self.assertEqual(0, sample.client_id)
        self.assertEqual(task, sample.task)
        # we don't have any warmup samples
        self.assertEqual(metrics.SampleType.Normal, sample.sample_type)
        self.assertEqual(sample.latency, sample.service_time)
        self.assertEqual(1, sample.total_ops)
        self.assertEqual("ops", sample.total_ops_unit)
        self.assertEqual(1.23, sample.throughput)
        self.assertIsNotNone(sample.service_time)
        self.assertIsNotNone(sample.time_period)

    @mock.patch('osbenchmark.client.RequestContextHolder.on_client_request_end')
    @mock.patch('osbenchmark.client.RequestContextHolder.on_client_request_start')
    @mock.patch("opensearchpy.OpenSearch")
    @run_async
    async def test_run_schedule_throughput_throttled(self, opensearch, on_client_request_start, on_client_request_end):
        def perform_request(*args, **kwargs):
            return as_future()

        opensearch.init_request_context.return_value = {
            "client_request_start": 0,
            "request_start": 1,
            "request_end": 11,
            "client_request_end": 12
        }
        # as this method is called several times we need to return a fresh instance every time as the previous
        # one has been "consumed".
        opensearch.transport.perform_request.side_effect = perform_request

        params.register_param_source_for_name("worker-coordinator-test-param-source", WorkerCoordinatorTestParamSource)
        test_workload = workload.Workload(name="unittest", description="unittest workload",
                                 indices=None,
                                 test_procedures=None)

        # in one second (0.5 warmup + 0.5 measurement) we should get 1000 [ops/s] / 4 [clients] = 250 samples
        for target_throughput, bounds in {10: [2, 4], 100: [24, 26], 1000: [235, 255]}.items():
            task = workload.Task("time-based", workload.Operation("time-based",
                                                            workload.OperationType.Search.to_hyphenated_string(),
                                                            params={
                                                                "index": "_all",
                                                                "type": None,
                                                                "body": {"query": {"match_all": {}}},
                                                                "request-params": {},
                                                                "cache": False,
                                                                "response-compression-enabled": True
                                                            },
                                                            param_source="worker-coordinator-test-param-source"),
                              warmup_time_period=0.5, time_period=0.5, clients=4,
                              params={"target-throughput": target_throughput, "clients": 4},
                              completes_parent=True)
            sampler = worker_coordinator.DefaultSampler(start_timestamp=0)
            profile_sampler = worker_coordinator.ProfileMetricsSampler(start_timestamp=0)
            cancel = threading.Event()
            complete = threading.Event()

            param_source = workload.operation_parameters(test_workload, task)
            task_allocation = worker_coordinator.TaskAllocation(task=task,
                                                            client_index_in_task=0,
                                                            global_client_index=0,
                                                            total_clients=task.clients)
            schedule = worker_coordinator.schedule_for(
            task_allocation, param_source)
            execute_schedule = worker_coordinator.AsyncExecutor(client_id=0,
                                                    task=task,
                                                    schedule=schedule,
                                                    opensearch={
                                                        "default": opensearch
                                                    },
                                                    sampler=sampler,
                                                    profile_sampler=profile_sampler,
                                                    cancel=cancel,
                                                    complete=complete,
                                                    on_error="continue")
            await execute_schedule()

            samples = sampler.samples

            sample_size = len(samples)
            lower_bound = bounds[0]
            upper_bound = bounds[1]
            self.assertTrue(lower_bound <= sample_size <= upper_bound,
                            msg="Expected sample size to be between %d and %d but was %d" % (lower_bound, upper_bound, sample_size))
            self.assertTrue(complete.is_set(), "Executor should auto-complete a task that terminates its parent")

    @mock.patch("opensearchpy.OpenSearch")
    @run_async
    async def test_cancel_execute_schedule(self, opensearch):
        opensearch.init_request_context.return_value = {
            "client_request_start": 0,
            "request_start": 1,
            "request_end": 11,
            "client_request_end": 12
        }
        opensearch.bulk.return_value = as_future(io.StringIO('{"errors": false, "took": 8}'))

        params.register_param_source_for_name("worker-coordinator-test-param-source", WorkerCoordinatorTestParamSource)
        test_workload = workload.Workload(name="unittest", description="unittest workload",
                                 indices=None,
                                 test_procedures=None)

        # in one second (0.5 warmup + 0.5 measurement) we should get 1000 [ops/s] / 4 [clients] = 250 samples
        for target_throughput in [10, 100, 1000]:
            task = workload.Task("time-based", workload.Operation("time-based",
                                                            workload.OperationType.Bulk.to_hyphenated_string(),
                                                            params={
                                                                "body": ["action_metadata_line", "index_line"],
                                                                "action-metadata-present": True,
                                                                "bulk-size": 1
                                                            },
                                                            param_source="worker-coordinator-test-param-source"),
                              warmup_time_period=0.5, time_period=0.5, clients=4,
                              params={"target-throughput": target_throughput, "clients": 4})

            param_source = workload.operation_parameters(test_workload, task)
            task_allocation = worker_coordinator.TaskAllocation(task=task,
                                                                client_index_in_task=0,
                                                                global_client_index=0,
                                                                total_clients=task.clients)
            schedule = worker_coordinator.schedule_for(
                task_allocation, param_source)
            sampler = worker_coordinator.DefaultSampler(start_timestamp=0)
            profile_sampler = worker_coordinator.ProfileMetricsSampler(start_timestamp=0)
            cancel = threading.Event()
            complete = threading.Event()
            execute_schedule = worker_coordinator.AsyncExecutor(client_id=0,
                                                    task=task,
                                                    schedule=schedule,
                                                    opensearch={
                                                        "default": opensearch
                                                    },
                                                    sampler=sampler,
                                                    profile_sampler=profile_sampler,
                                                    cancel=cancel,
                                                    complete=complete,
                                                    on_error="continue")

            cancel.set()
            await execute_schedule()

            samples = sampler.samples

            sample_size = len(samples)
            self.assertEqual(0, sample_size)

    @mock.patch("opensearchpy.OpenSearch")
    @run_async
    async def test_run_schedule_aborts_on_error(self, opensearch):
        class ExpectedUnitTestException(Exception):

            def __str__(self):
                return "expected unit test exception"

        def run(*args, **kwargs):
            raise ExpectedUnitTestException()

        class ScheduleHandle:

            def __init__(self):
                self.ramp_up_wait_time = 0

            def before_request(self, now):
                pass

            def after_request(self, now, weight, unit, meta_data):
                pass

            def start(self):
                pass

            async def __call__(self):
                invocations = [(0, metrics.SampleType.Warmup, 0, AsyncExecutorTests.context_managed(run), None)]
                for invocation in invocations:
                    yield invocation

        task = workload.Task("no-op", workload.Operation("no-op", workload.OperationType.Bulk.to_hyphenated_string(),
                                                   params={},
                                                   param_source="worker-coordinator-test-param-source"),
                          warmup_time_period=0.5, time_period=0.5, clients=4,
                          params={"clients": 4})

        sampler = worker_coordinator.DefaultSampler(start_timestamp=0)
        profile_sampler = worker_coordinator.ProfileMetricsSampler(start_timestamp=0)
        cancel = threading.Event()
        complete = threading.Event()
        execute_schedule = worker_coordinator.AsyncExecutor(client_id=2,
                                                task=task,
                                                schedule=ScheduleHandle(),
                                                opensearch={
                                                    "default": opensearch
                                                },
                                                sampler=sampler,
                                                profile_sampler=profile_sampler,
                                                cancel=cancel,
                                                complete=complete,
                                                on_error="continue")

        with self.assertRaisesRegex(exceptions.BenchmarkError, r"Cannot run task \[no-op\]: expected unit test exception"):
            await execute_schedule()

        self.assertEqual(0, opensearch.call_count)

    @run_async
    async def test_run_single_no_return_value(self):
        opensearch = None
        params = None
        runner = mock.Mock()
        runner.return_value = as_future()

        ops, unit, request_meta_data = await worker_coordinator.execute_single(
            self.context_managed(runner),
            opensearch,
            params,
            on_error="continue")

        self.assertEqual(1, ops)
        self.assertEqual("ops", unit)
        self.assertEqual({"success": True}, request_meta_data)

    @run_async
    async def test_run_single_tuple(self):
        opensearch = None
        params = None
        runner = mock.Mock()
        runner.return_value = as_future(result=(500, "MB"))

        ops, unit, request_meta_data = await worker_coordinator.execute_single(
            self.context_managed(runner),
            opensearch,
            params,
            on_error="continue")

        self.assertEqual(500, ops)
        self.assertEqual("MB", unit)
        self.assertEqual({"success": True}, request_meta_data)

    @run_async
    async def test_run_single_dict(self):
        opensearch = None
        params = None
        runner = mock.Mock()
        runner.return_value = as_future({
            "weight": 50,
            "unit": "docs",
            "some-custom-meta-data": "valid",
            "http-status": 200
        })

        ops, unit, request_meta_data = await worker_coordinator.execute_single(
            self.context_managed(runner),
            opensearch,
            params,
            on_error="continue")

        self.assertEqual(50, ops)
        self.assertEqual("docs", unit)
        self.assertEqual({
            "some-custom-meta-data": "valid",
            "http-status": 200,
            "success": True
        }, request_meta_data)

    @mock.patch('osbenchmark.client.RequestContextHolder.on_client_request_end')
    @run_async
    async def test_run_single_with_connection_error_always_aborts(self, on_client_request_end):
        for on_error in ["abort", "continue"]:
            with self.subTest():
                opensearch = None
                params = None
                # ES client uses pseudo-status "N/A" in this case...
                runner = mock.Mock(side_effect=as_future(exception=opensearchpy.ConnectionError("N/A", "no route to host", None)))

                with self.assertRaises(exceptions.BenchmarkAssertionError) as ctx:
                    await worker_coordinator.execute_single(self.context_managed(runner), opensearch, params, on_error=on_error)
                self.assertEqual(
                    "Request returned an error. Error type: transport, Description: no route to host",
                    ctx.exception.args[0])

    @mock.patch('osbenchmark.client.RequestContextHolder.on_client_request_end')
    @run_async
    async def test_run_single_with_http_400_aborts_when_specified(self, on_client_request_end):
        opensearch = None
        params = None
        runner = mock.Mock(side_effect=
                           as_future(exception=opensearchpy.NotFoundError(404, "not found", "the requested document could not be found")))

        with self.assertRaises(exceptions.BenchmarkAssertionError) as ctx:
            await worker_coordinator.execute_single(self.context_managed(runner), opensearch, params, on_error="abort")
        self.assertEqual(
            "Request returned an error. Error type: transport, Description: not found (the requested document could not be found)",
            ctx.exception.args[0])

    @mock.patch('osbenchmark.client.RequestContextHolder.on_client_request_end')
    @run_async
    async def test_run_single_with_http_400(self, on_client_request_end):
        opensearch = None
        params = None
        runner = mock.Mock(side_effect=
                           as_future(exception=opensearchpy.NotFoundError(404, "not found", "the requested document could not be found")))

        ops, unit, request_meta_data = await worker_coordinator.execute_single(
            self.context_managed(runner), opensearch, params, on_error="continue")

        self.assertEqual(0, ops)
        self.assertEqual("ops", unit)
        self.assertEqual({
            "http-status": 404,
            "error-type": "transport",
            "error-description": "not found (the requested document could not be found)",
            "success": False
        }, request_meta_data)

    @mock.patch('osbenchmark.client.RequestContextHolder.on_client_request_end')
    @run_async
    async def test_run_single_with_http_413(self, on_client_request_end):
        opensearch = None
        params = None
        runner = mock.Mock(side_effect=
                           as_future(exception=opensearchpy.NotFoundError(413, b"", b"")))

        ops, unit, request_meta_data = await worker_coordinator.execute_single(
            self.context_managed(runner), opensearch, params, on_error="continue")

        self.assertEqual(0, ops)
        self.assertEqual("ops", unit)
        self.assertEqual({
            "http-status": 413,
            "error-type": "transport",
            "error-description": "",
            "success": False
        }, request_meta_data)

    @mock.patch('osbenchmark.client.RequestContextHolder.on_client_request_end')
    @run_async
    async def test_run_single_with_key_error(self, on_client_request_end):
        class FailingRunner:
            async def __call__(self, *args):
                raise KeyError("bulk-size missing")

            def __str__(self):
                return "failing_mock_runner"

        opensearch = None
        params = collections.OrderedDict()
        # simulating an error; this should be "bulk-size"
        params["bulk"] = 5000
        params["mode"] = "append"
        runner = FailingRunner()

        with self.assertRaises(exceptions.SystemSetupError) as ctx:
            await worker_coordinator.execute_single(self.context_managed(runner), opensearch, params, on_error="continue")
        self.assertEqual(
            "Cannot execute [failing_mock_runner]. Provided parameters are: ['bulk', 'mode']. Error: ['bulk-size missing'].",
            ctx.exception.args[0])


class AsyncExecutorHelperMethodsTests(TestCase):
    # pylint: disable=protected-access
    """
    This class contains unit tests for the new helper methods of AsyncExecutor.
    Each test focuses on a single method in isolation.
    """

    def setUp(self):
        """Set up a basic AsyncExecutor instance with mocks."""
        params.register_param_source_for_name("worker-coordinator-test-param-source", WorkerCoordinatorTestParamSource)

        self.cfg = config.Config()
        self.cfg.add(config.Scope.application, "system", "env.name", "unittest")
        self.cfg.add(config.Scope.application, "system", "available.cores", 8)
        self.cfg.add(config.Scope.application, "workload", "test.mode.enabled", True)

        all_client_options = {"default": {"base_timeout": 10}}
        self.cfg.add(config.Scope.application, "client", "options",
                     WorkerCoordinatorTests.Holder(all_client_options=all_client_options))

        self.task = workload.Task("test-task",
                                  workload.Operation("test-op", workload.OperationType.Bulk),
                                  clients=2)
        self.sampler = mock.Mock()
        self.profile_sampler = mock.Mock()
        self.cancel = threading.Event()
        self.complete = threading.Event()
        self.schedule_handle = mock.Mock()

        opensearch_mock = mock.Mock()
        opensearch_mock.new_request_context.return_value = mock.Mock()
        self.opensearch = {"default": opensearch_mock}

        self.shared_states = {0: True}
        self.error_queue = queue.Queue()
        self.queue_lock = threading.Lock()

        self.executor = worker_coordinator.AsyncExecutor(
            client_id=0,
            task=self.task,
            schedule=self.schedule_handle,
            opensearch=self.opensearch,
            sampler=self.sampler,
            profile_sampler=self.profile_sampler,
            cancel=self.cancel,
            complete=self.complete,
            on_error="abort",
            config=self.cfg,
            shared_states=self.shared_states,
            error_queue=self.error_queue,
            queue_lock=self.queue_lock
        )

    def test_get_client_options_with_valid_config(self):
        """Test that _get_client_options returns correct options from config."""
        options = self.executor._get_client_options()
        self.assertIsInstance(options, dict)
        self.assertEqual(options.get("timeout"), None)

    def test_get_client_options_with_no_config(self):
        """Test that _get_client_options returns empty dict when config is None."""
        self.executor.cfg = None
        options = self.executor._get_client_options()
        self.assertEqual(options, {})

    def test_get_client_options_with_config_error(self):
        """Test that _get_client_options handles ConfigError gracefully."""
        self.executor.cfg.opts = mock.Mock(side_effect=exceptions.ConfigError("test error"))
        options = self.executor._get_client_options()
        self.assertEqual(options, {})

    @run_async
    async def test_wait_for_rampup_with_time(self):
        """Test that _wait_for_rampup waits for the specified time."""
        start_time = time.perf_counter()
        await self.executor._wait_for_rampup(0.1)
        end_time = time.perf_counter()
        self.assertGreaterEqual(end_time - start_time, 0.09)

    @run_async
    async def test_wait_for_rampup_with_zero_time(self):
        """Test that _wait_for_rampup doesn't wait when time is 0."""
        start_time = time.perf_counter()
        await self.executor._wait_for_rampup(0)
        end_time = time.perf_counter()
        self.assertLess(end_time - start_time, 0.01)

    @run_async
    async def test_prepare_context_manager_for_default_operation(self):
        """Test _prepare_context_manager for a default operation."""
        context_mock = mock.Mock()
        self.opensearch["default"].new_request_context.return_value = context_mock
        result = await self.executor._prepare_context_manager({})
        self.assertEqual(result, context_mock)
        self.opensearch["default"].new_request_context.assert_called_once()

    @run_async
    async def test_prepare_context_manager_for_vector_search(self):
        """Test _prepare_context_manager adds correct params for vector-search."""
        params = {"operation-type": "vector-search"}
        await self.executor._prepare_context_manager(params)
        self.assertEqual(params["num_clients"], self.task.clients)
        self.assertEqual(params["num_cores"], 8)

    @run_async
    async def test_prepare_context_manager_for_stream_message(self):
        """Test _prepare_context_manager creates a message producer for streaming."""
        params = {"operation-type": "produce-stream-message"}
        message_producer_mock = mock.Mock()
        context_mock = mock.Mock()
        message_producer_mock.new_request_context.return_value = context_mock

        with mock.patch('osbenchmark.client.MessageProducerFactory.create',
                        new=mock.AsyncMock(return_value=message_producer_mock)) as factory_mock:
            result = await self.executor._prepare_context_manager(params)
            factory_mock.assert_called_once_with(params)
            self.assertEqual(result, context_mock)
            self.assertEqual(self.executor.message_producer, message_producer_mock)

    def test_report_error_with_queue(self):
        """Test report_error when an error queue is present."""
        error_q = queue.Queue()
        self.executor.error_queue = error_q
        error_info = {
            "client_id": self.executor.client_id,
            "task": str(self.executor.task),
            "error_details": {"success": False, "error-type": "test-error"}
        }
        self.executor.report_error(error_info)
        queued_error = error_q.get_nowait()
        self.assertEqual(queued_error, error_info)

    def test_report_error_without_queue(self):
        """Test report_error runs without error when the error queue is None."""
        self.executor.error_queue = None
        error_info = {
            "client_id": self.executor.client_id,
            "task": str(self.executor.task),
            "error_details": {"success": False, "error-type": "test-error"}
        }
        self.executor.report_error(error_info)

    def test_process_results_with_active_client(self):
        """Test _process_results adds a sample for an active client."""
        result_data = {
            "absolute_processing_start": time.time(),
            "request_start": 10.0, "request_end": 11.0,
            "client_request_start": 9.9, "client_request_end": 11.1,
            "processing_start": 9.8, "processing_end": 11.2,
            "total_ops": 100, "total_ops_unit": "docs",
            "request_meta_data": {"success": True}, "throughput_throttled": True
        }
        self.executor.runner = mock.Mock(completed=False, task_progress=(0.5, '%'))
        self.executor.task_completes_parent = False
        self.executor.sample_type = metrics.SampleType.Normal
        self.executor.expected_scheduled_time = 0

        completed = self.executor._process_results(
            result_data, total_start=5.0, client_state=True, task_progress=(0.8, '%')
        )
        self.assertFalse(completed)
        self.schedule_handle.after_request.assert_called_once()
        self.sampler.add.assert_called_once()
        self.profile_sampler.add.assert_not_called()

    def test_process_results_reports_progress_as_a_pair_when_the_runner_completes(self):
        """The progress of the sample that completes a task is a (value, unit) pair, which the progress message reads."""
        result_data = {
            "absolute_processing_start": time.time(),
            "request_start": 10.0, "request_end": 11.0,
            "client_request_start": 9.9, "client_request_end": 11.1,
            "processing_start": 9.8, "processing_end": 11.2,
            "total_ops": 100, "total_ops_unit": "docs",
            "request_meta_data": {"success": True}, "throughput_throttled": True
        }
        self.executor.runner = mock.Mock(completed=True, task_progress=(0.5, '%'))
        self.executor.task_completes_parent = False
        self.executor.sample_type = metrics.SampleType.Normal
        self.executor.expected_scheduled_time = 0

        completed = self.executor._process_results(
            result_data, total_start=5.0, client_state=True, task_progress=(0.8, '%')
        )

        self.assertTrue(completed)
        self.assertEqual((1.0, '%'), self.sampler.add.call_args.args[14])

    def test_process_results_with_inactive_client(self):
        """Test _process_results does not add a sample for an inactive client."""
        result_data = {
            "absolute_processing_start": time.time(),
            "request_start": 10.0, "request_end": 11.0,
            "client_request_start": 9.9, "client_request_end": 11.1,
            "processing_start": 9.8, "processing_end": 11.2,
            "total_ops": 100, "total_ops_unit": "docs",
            "request_meta_data": {"success": True}, "throughput_throttled": True
        }
        self.executor.runner = mock.Mock(completed=False, task_progress=(0.5, '%'))
        self.executor.task_completes_parent = False
        self.executor.sample_type = metrics.SampleType.Normal
        self.executor.expected_scheduled_time = 0

        completed = self.executor._process_results(
            result_data, total_start=5.0, client_state=False, task_progress=(0.8, '%')
        )
        self.assertFalse(completed)
        self.schedule_handle.after_request.assert_called_once()
        self.sampler.add.assert_not_called()
        self.profile_sampler.add.assert_not_called()

    @run_async
    async def test_cleanup_with_message_producer(self):
        """Test _cleanup stops the message producer if it exists."""
        message_producer_mock = mock.AsyncMock()
        self.executor.message_producer = message_producer_mock
        await self.executor._cleanup()
        message_producer_mock.stop.assert_called_once()
        self.assertIsNone(self.executor.message_producer)

    @run_async
    async def test_execute_request_success(self):
        """Test _execute_request with successful execution."""
        params = {"test": "param"}
        expected_scheduled_time = 0.5
        total_start = 10.0
        client_state = True

        context_manager = mock.AsyncMock()
        context_obj = mock.Mock()
        context_obj.request_start = 11.0
        context_obj.request_end = 12.0
        context_obj.client_request_start = 10.9
        context_obj.client_request_end = 12.1
        context_manager.__aenter__.return_value = context_obj

        self.executor._prepare_context_manager = mock.AsyncMock(return_value=context_manager)
        self.executor.runner = mock.Mock()

        with mock.patch('osbenchmark.worker_coordinator.worker_coordinator.execute_single'):
            with mock.patch('asyncio.wait_for') as wait_for_mock:
                wait_for_mock.return_value = (100, "docs", {"success": True})

                result = await self.executor._execute_request(
                    params, expected_scheduled_time, total_start, client_state
                )

        self.assertEqual(result["total_ops"], 100)
        self.assertEqual(result["total_ops_unit"], "docs")
        self.assertTrue(result["request_meta_data"]["success"])
        self.assertTrue(result["throughput_throttled"])

    @run_async
    async def test_execute_request_with_throttling(self):
        """Test _execute_request correctly sleeps when throttling is needed."""
        params = {"test": "param"}
        expected_scheduled_time = 1.0
        total_start = 10.0
        client_state = True

        context_manager = mock.AsyncMock()
        context_obj = mock.Mock()
        context_obj.request_start = 11.5
        context_obj.request_end = 12.5
        context_obj.client_request_start = 11.4
        context_obj.client_request_end = 12.6
        context_manager.__aenter__.return_value = context_obj

        self.executor._prepare_context_manager = mock.AsyncMock(return_value=context_manager)
        self.executor.runner = mock.Mock()

        with mock.patch('time.perf_counter', side_effect=[10.0, 10.5, 13.0]):
            with mock.patch('asyncio.sleep') as sleep_mock:
                with mock.patch('asyncio.wait_for') as wait_for_mock:
                    wait_for_mock.return_value = (50, "docs", {"success": True})

                    result = await self.executor._execute_request(
                        params, expected_scheduled_time, total_start, client_state
                    )

        sleep_mock.assert_called_once_with(1.0)
        self.assertTrue(result["throughput_throttled"])


class AsyncProfilerTests(TestCase):
    @pytest.mark.skip(reason="latency is system-dependent")
    @run_async
    async def test_profiler_is_a_transparent_wrapper(self):
        async def f(x):
            await asyncio.sleep(x)
            return x * 2

        profiler = worker_coordinator.AsyncProfiler(f)
        start = time.perf_counter()
        # this should take roughly 1 second and should return something
        return_value = await profiler(1)
        end = time.perf_counter()
        self.assertEqual(2, return_value)
        duration = end - start
        self.assertTrue(0.9 <= duration <= 1.2, "Should sleep for roughly 1 second but took [%.2f] seconds." % duration)

class FeedbackActorTests(TestCase):
    @pytest.fixture(autouse=True)
    def setup_actor(self):
        self.monkeypatch = pytest.MonkeyPatch()
        self.monkeypatch.setattr("osbenchmark.log.post_configure_actor_logging", lambda: None)
        self.actor = worker_coordinator.FeedbackActor()
        self.actor.error_queue = queue.Queue()
        self.actor.queue_lock = mock.MagicMock()

    def test_receive_shared_client_state_sets_total_client_count(self):
        self.actor.wakeupAfter = mock.MagicMock()
        shared_states = {
            0: {0: False, 1: False},
            1: {2: False, 3: False, 4: False}
        }
        message = worker_coordinator.StartFeedbackActor(
            shared_states=shared_states,
            error_queue=queue.Queue(),
            queue_lock=mock.MagicMock()
        )
        self.actor.receiveMsg_StartFeedbackActor(message, sender=None)

        assert self.actor.total_client_count == 5
        assert self.actor.total_active_client_count == 0
        self.actor.wakeupAfter.assert_called_once()

    def test_receive_start_feedback_actor_sets_queue_refs(self):
        self.actor.wakeupAfter = mock.MagicMock()
        dummy_error_queue = mock.MagicMock()
        dummy_queue_lock = mock.MagicMock()
        dummy_states = {0: {0: False}}

        message = worker_coordinator.StartFeedbackActor(
            shared_states=dummy_states,
            error_queue=dummy_error_queue,
            queue_lock=dummy_queue_lock
        )
        self.actor.receiveMsg_StartFeedbackActor(message, sender=None)

        assert self.actor.error_queue == dummy_error_queue
        assert self.actor.queue_lock == dummy_queue_lock
        assert self.actor.shared_client_states == dummy_states
        self.actor.wakeupAfter.assert_called_once()

    def test_scale_up_only_activates_n_clients(self):
        self.actor.shared_client_states = {
            0: {0: False, 1: False},
            1: {2: False, 3: False}
        }
        self.actor.total_active_client_count = 0

        self.actor.num_clients_to_scale_up = 2
        self.actor.scale_up()
        assert self.actor.total_active_client_count == 2

    def test_scale_down_pauses_percentage(self):
        self.actor.shared_client_states = {
            0: {0: True, 1: True},
            1: {2: True, 3: True, 4: False}
        }
        self.actor.total_active_client_count = 4  # 4 active clients

        self.actor.percentage_clients_to_scale_down = 0.5
        self.actor.scale_down()

        assert self.actor.total_active_client_count == 2

    def test_handle_state_scales_up_only_when_conditions_met(self):
        self.actor.state = worker_coordinator.FeedbackState.NEUTRAL
        self.actor.total_active_client_count = 0
        self.actor.last_error_time = time.perf_counter() - 31
        self.actor.last_scaleup_time = time.perf_counter() - 2
        self.actor.shared_client_states = {
            0: {0: False, 1: False},
            1: {2: False, 3: False}
        }

        self.monkeypatch.setattr(self.actor, "check_for_errors", lambda: [])

        self.actor.handle_state() # once to set to SCALING_UP
        self.actor.handle_state() # once to scale up

        assert self.actor.state == worker_coordinator.FeedbackState.NEUTRAL
        assert self.actor.total_active_client_count > 0

        self.monkeypatch.undo()


    def test_handle_state_enters_sleep_on_error(self):
        self.actor.state = worker_coordinator.FeedbackState.NEUTRAL
        self.actor.total_active_client_count = 2
        self.actor.shared_client_states = {
            0: {0: True, 1: True},
            1: {2: True, 3: True, 4: False}
        }

        self.actor.error_queue.put({"error": "foo"})
        self.actor.handle_state()

        assert self.actor.state == worker_coordinator.FeedbackState.SLEEP
        assert self.actor.total_active_client_count < 4

    def test_check_cpu_usage_adds_error_when_threshold_exceeded(self):
        self.actor.max_cpu_threshold = 80
        self.actor.test_execution_id = "abc123"
        self.actor.cpu_window_seconds = 60
        self.actor.metrics_index = "metrics-index"
        self.actor.error_queue = queue.Queue()

        mock_os_client = mock.Mock()
        mock_os_client.search.return_value = {
            "aggregations": {
                "nodes": {
                    "buckets": [
                        {
                            "key": "node-1",
                            "avg_cpu": {"value": 85.0}
                        }
                    ]
                }
            }
        }
        self.actor.os_client = mock_os_client

        self.actor._check_cpu_usage() # pylint: disable=protected-access

        assert not self.actor.error_queue.empty()
        error = self.actor.error_queue.get_nowait()
        assert error["type"] == "cpu_threshold_exceeded"
        assert error["node_name"] == "node-1"
        assert error["value"] == 85.0

    def test_check_cpu_usage_no_errors_when_under_threshold(self):
        self.actor.max_cpu_threshold = 80
        self.actor.test_execution_id = "abc123"
        self.actor.cpu_window_seconds = 60
        self.actor.metrics_index = "metrics-index"
        self.actor.error_queue = queue.Queue()

        mock_os_client = mock.Mock()
        mock_os_client.search.return_value = {
            "aggregations": {
                "nodes": {
                    "buckets": []
                }
            }
        }
        self.actor.os_client = mock_os_client

        self.actor._check_cpu_usage() # pylint: disable=protected-access

        assert self.actor.error_queue.empty()

    def test_check_cpu_usage_drops_error_when_queue_full(self):
        self.actor.max_cpu_threshold = 80
        self.actor.test_execution_id = "abc123"
        self.actor.cpu_window_seconds = 60
        self.actor.metrics_index = "metrics-index"

        full_queue = queue.Queue(maxsize=1)
        full_queue.put("already full")
        self.actor.error_queue = full_queue

        mock_os_client = mock.Mock()
        mock_os_client.search.return_value = {
            "aggregations": {
                "nodes": {
                    "buckets": [
                        {
                            "key": "node-1",
                            "avg_cpu": {"value": 90.0}
                        }
                    ]
                }
            }
        }
        self.actor.os_client = mock_os_client

        # Should not raise
        self.actor._check_cpu_usage() # pylint: disable=protected-access
        assert full_queue.qsize() == 1  # Still full; error dropped

class TimePeriodBasedTests(TestCase):
    # pylint: disable=protected-access
    def test_time_period_based_without_ramp_down(self):
        # Test basic time-period based schedule without ramp-down
        loop_control = worker_coordinator.TimePeriodBased(
            warmup_time_period=10,
            time_period=100,
            ramp_down_time_period=None,
            client_index=0,
            total_clients=4
        )

        # Verify duration calculation
        self.assertEqual(110, loop_control._duration)
        self.assertEqual(110, loop_control._base_duration)
        self.assertEqual(10, loop_control._warmup_time_period)
        self.assertEqual(100, loop_control._time_period)
        self.assertFalse(loop_control.infinite)

    def test_time_period_based_with_ramp_down_client_0(self):
        # Test ramp-down for client 0 (first client, stops earliest)
        loop_control = worker_coordinator.TimePeriodBased(
            warmup_time_period=10,
            time_period=100,
            ramp_down_time_period=20,
            client_index=0,
            total_clients=4
        )

        # Client 0: reverse_index = 3, early_stop = 20 * (3/4) = 15
        # duration = 110 - 15 = 95
        self.assertEqual(130, loop_control._base_duration)
        self.assertEqual(115, loop_control._duration)
        self.assertEqual(20, loop_control._ramp_down_time_period)

    def test_time_period_based_with_ramp_down_client_3(self):
        # Test ramp-down for client 3 (last client, runs full duration)
        loop_control = worker_coordinator.TimePeriodBased(
            warmup_time_period=10,
            time_period=100,
            ramp_down_time_period=20,
            client_index=3,
            total_clients=4
        )

        # Client 3: reverse_index = 0, early_stop = 20 * (0/4) = 0
        # duration = 110 - 0 = 110
        self.assertEqual(130, loop_control._base_duration)
        self.assertEqual(130, loop_control._duration)

    def test_time_period_based_with_ramp_down_all_clients(self):
        # Test that clients stop in reverse order with correct spacing
        warmup = 10
        time_period = 100
        ramp_down = 20
        total_clients = 4

        durations = []
        for client_index in range(total_clients):
            loop_control = worker_coordinator.TimePeriodBased(
                warmup_time_period=warmup,
                time_period=time_period,
                ramp_down_time_period=ramp_down,
                client_index=client_index,
                total_clients=total_clients
            )
            durations.append(loop_control._duration)

        # Expected: [95, 100, 105, 110] - clients stop 5s apart
        self.assertEqual([115, 120, 125, 130], durations)

        # Verify spacing is correct
        for i in range(1, len(durations)):
            spacing = durations[i] - durations[i-1]
            expected_spacing = ramp_down / total_clients
            self.assertAlmostEqual(expected_spacing, spacing, places=2)

class TaskRampDownTests(TestCase):
    def test_task_with_ramp_down_time_period(self):
        # Test that Task accepts ramp_down_time_period parameter
        op = workload.Operation("test-op", workload.OperationType.Bulk.to_hyphenated_string(), {})
        task = workload.Task(
            name="test-task",
            operation=op,
            warmup_time_period=10,
            time_period=100,
            ramp_up_time_period=20,
            ramp_down_time_period=30,
            clients=4
        )

        self.assertEqual(10, task.warmup_time_period)
        self.assertEqual(100, task.time_period)
        self.assertEqual(20, task.ramp_up_time_period)
        self.assertEqual(30, task.ramp_down_time_period)
        self.assertEqual(4, task.clients)

    def test_task_without_ramp_down_defaults_to_none(self):
        # Test that ramp_down_time_period defaults to None
        op = workload.Operation("test-op", workload.OperationType.Bulk.to_hyphenated_string(), {})
        task = workload.Task(
            name="test-task",
            operation=op,
            time_period=100,
            clients=4
        )

        self.assertIsNone(task.ramp_down_time_period)

    def test_task_equality_with_ramp_down(self):
        # Test that tasks with different ramp_down_time_period are not equal
        op = workload.Operation("test-op", workload.OperationType.Bulk.to_hyphenated_string(), {})

        task1 = workload.Task(
            name="test-task",
            operation=op,
            time_period=100,
            ramp_down_time_period=20,
            clients=4
        )

        task2 = workload.Task(
            name="test-task",
            operation=op,
            time_period=100,
            ramp_down_time_period=30,
            clients=4
        )

        task3 = workload.Task(
            name="test-task",
            operation=op,
            time_period=100,
            ramp_down_time_period=20,
            clients=4
        )

        self.assertNotEqual(task1, task2)
        self.assertEqual(task1, task3)

    def test_task_hash_includes_ramp_down(self):
        # Test that hash includes ramp_down_time_period
        op = workload.Operation("test-op", workload.OperationType.Bulk.to_hyphenated_string(), {})

        task1 = workload.Task(
            name="test-task",
            operation=op,
            time_period=100,
            ramp_down_time_period=20,
            clients=4
        )

        task2 = workload.Task(
            name="test-task",
            operation=op,
            time_period=100,
            ramp_down_time_period=30,
            clients=4
        )

        # Different ramp_down should produce different hashes
        self.assertNotEqual(hash(task1), hash(task2))

class SamplePostProcessorActorTestCase(TestCase):
    @pytest.fixture(autouse=True)
    def _setup_actor(self):
        self.monkeypatch = pytest.MonkeyPatch()
        self.monkeypatch.setattr("osbenchmark.log.post_configure_actor_logging", lambda: None)
        self.actor = worker_coordinator.SamplePostProcessorActor()
        self.cfg = config.Config()
        self.cfg.add(config.Scope.application, "system", "env.name", "unittest")
        self.cfg.add(config.Scope.application, "system", "time.start", datetime(year=2017, month=8, day=20, hour=1, minute=0, second=0))
        self.cfg.add(config.Scope.application, "system", "test_execution.id", "6ebc6e53-ee20-4b0c-99b4-09697987e9f4")
        self.cfg.add(config.Scope.application, "system", "available.cores", 8)
        self.cfg.add(config.Scope.application, "node", "root.dir", "/tmp")
        self.cfg.add(config.Scope.application, "workload", "test_procedure.name", "default")
        self.cfg.add(config.Scope.application, "workload", "params", {})
        self.cfg.add(config.Scope.application, "workload", "test.mode.enabled", True)
        self.cfg.add(config.Scope.applicationOverride, "workload", "test_procedure.name", "default")
        self.cfg.add(config.Scope.application, "telemetry", "devices", [])
        self.cfg.add(config.Scope.application, "telemetry", "params", {"ccr-stats-indices": {"default": ["leader_index"]}})
        self.cfg.add(config.Scope.application, "builder", "cluster_config.names", ["default"])
        self.cfg.add(config.Scope.application, "builder", "skip.rest.api.check", True)
        self.cfg.add(config.Scope.application, "client", "hosts",
                     WorkerCoordinatorTests.Holder(all_hosts={"default": ["localhost:9200"]}))
        self.cfg.add(config.Scope.application, "client", "options", WorkerCoordinatorTests.Holder(all_client_options={"default": {}}))
        self.cfg.add(config.Scope.application, "worker_coordinator", "worker_ips", ["localhost"])
        self.cfg.add(config.Scope.application, "reporting", "datastore.type", "in-memory")

    def tearDown(self):
        self.monkeypatch.undo()

    def _set_sample_processors(self, calls=None):
        if calls is None:
            self.actor.sample_post_processor = mock.MagicMock()
            self.actor.profile_metrics_post_processor = mock.MagicMock()
        else:
            self.actor.sample_post_processor = mock.MagicMock(side_effect=lambda samples: calls.append("samples"))
            self.actor.profile_metrics_post_processor = mock.MagicMock(side_effect=lambda samples: calls.append("profile_samples"))

    def _set_buffered_samples(self, samples=None, profile_samples=None):
        self.actor.raw_samples = [1] if samples is None else samples
        self.actor.raw_profile_samples = [2] if profile_samples is None else profile_samples


class SamplePostProcessorActorBufferingTests(SamplePostProcessorActorTestCase):
    def test_receive_start_sample_post_processor(self):
        self.actor.wakeupAfter = mock.MagicMock()
        msg = worker_coordinator.StartSamplePostProcessorActor(
            config=self.cfg,
            workload=mock.MagicMock(name="workload"),
            test_procedure=mock.MagicMock(name="test_procedure"),
            downsample_factor=1
        )
        self.actor.receiveMsg_StartSamplePostProcessorActor(msg, None)

        assert not self.actor.worker_coordinator_actor
        assert self.actor.metrics_store is not None
        assert self.actor.sample_post_processor is not None
        assert self.actor.profile_metrics_post_processor is not None
        assert self.actor.telemetry is not None

    def test_receive_process_samples_buffers_until_post_processing(self):
        self._set_sample_processors()

        msg = worker_coordinator.ProcessSamples(
            samples=[1, 2],
            profile_samples=[3]
        )

        self.actor.receiveMsg_ProcessSamples(msg, sender=None)

        self.assertEqual([1, 2], self.actor.raw_samples)
        self.assertEqual([3], self.actor.raw_profile_samples)
        self.actor.sample_post_processor.assert_not_called()
        self.actor.profile_metrics_post_processor.assert_not_called()

        self.actor.post_process_samples()

        self.actor.sample_post_processor.assert_called_once_with([1, 2])
        self.actor.profile_metrics_post_processor.assert_called_once_with([3])
        self.assertEqual([], self.actor.raw_samples)
        self.assertEqual([], self.actor.raw_profile_samples)

    def test_receive_process_samples_ignores_late_samples_after_close(self):
        self.actor.closed = True
        self.actor.sample_post_processor = mock.MagicMock()
        self.actor.profile_metrics_post_processor = mock.MagicMock()
        self.actor.send = mock.MagicMock()

        msg = worker_coordinator.ProcessSamples(
            samples=[1, 2],
            profile_samples=[3]
        )

        self.actor.receiveMsg_ProcessSamples(msg, sender=None)

        self.actor.sample_post_processor.assert_not_called()
        self.actor.profile_metrics_post_processor.assert_not_called()
        self.actor.send.assert_not_called()

    def test_receive_process_samples_skips_when_none(self):
        self._set_sample_processors()

        msg = worker_coordinator.ProcessSamples(
            samples=None,
            profile_samples=None
        )

        self.actor.receiveMsg_ProcessSamples(msg, sender=None)

        self.assertEqual([], self.actor.raw_samples)
        self.assertEqual([], self.actor.raw_profile_samples)
        self.actor.sample_post_processor.assert_not_called()
        self.actor.profile_metrics_post_processor.assert_not_called()

    def test_flush_and_forward_joinpoint_forwards_without_processing_samples(self):
        joinpoint_reached = mock.MagicMock()
        self.actor.worker_coordinator_actor = mock.MagicMock()
        self._set_sample_processors()
        self._set_buffered_samples(samples=[1, 2], profile_samples=[3])
        self.actor.send = mock.MagicMock()

        msg = worker_coordinator.FlushAndForwardJoinPoint(joinpoint_reached)

        self.actor.receiveMsg_FlushAndForwardJoinPoint(msg, sender=None)

        self.actor.send.assert_called_once_with(self.actor.worker_coordinator_actor, joinpoint_reached)
        self.actor.sample_post_processor.assert_not_called()
        self.actor.profile_metrics_post_processor.assert_not_called()
        self.assertEqual([1, 2], self.actor.raw_samples)
        self.assertEqual([3], self.actor.raw_profile_samples)

    def test_task_boundary_post_processes_samples_of_all_workers_together(self):
        self.actor.metrics_store = mock.MagicMock()
        self.actor.worker_coordinator_actor = mock.MagicMock()
        self.actor.send = mock.MagicMock()
        self._set_sample_processors()
        self._set_buffered_samples(samples=[], profile_samples=[])

        # each worker sends its last samples followed by its join point
        for worker_samples in (["w0-a", "w0-b"], ["w1-a", "w1-b"]):
            self.actor.receiveMsg_ProcessSamples(worker_coordinator.ProcessSamples(worker_samples, []), sender=None)
            self.actor.receiveMsg_FlushAndForwardJoinPoint(worker_coordinator.FlushAndForwardJoinPoint(mock.MagicMock()), sender=None)
        self.actor.receiveMsg_FlushForTaskBoundary(
            worker_coordinator.FlushForTaskBoundary(workers_curr_step={}, waiting_period=1, clear=True), sender=None)

        self.actor.sample_post_processor.assert_called_once_with(["w0-a", "w0-b", "w1-a", "w1-b"])

    def test_wakeup_message_processes_buffered_samples_and_reschedules(self):
        self._set_sample_processors()
        self.actor.wakeupAfter = mock.MagicMock()
        self._set_buffered_samples(samples=[1, 2], profile_samples=[3])

        self.actor.receiveMsg_WakeupMessage(mock.MagicMock(), sender=None)

        self.actor.sample_post_processor.assert_called_once_with([1, 2])
        self.actor.profile_metrics_post_processor.assert_called_once_with([3])
        self.actor.wakeupAfter.assert_called_once_with(
            timedelta(seconds=worker_coordinator.WorkerCoordinatorActor.POST_PROCESS_INTERVAL_SECONDS)
        )

    def test_wakeup_message_does_not_process_after_close(self):
        self.actor.closed = True
        self._set_sample_processors()
        self.actor.wakeupAfter = mock.MagicMock()
        self._set_buffered_samples(samples=[1, 2], profile_samples=[3])

        self.actor.receiveMsg_WakeupMessage(mock.MagicMock(), sender=None)

        self.actor.sample_post_processor.assert_not_called()
        self.actor.profile_metrics_post_processor.assert_not_called()
        self.actor.wakeupAfter.assert_not_called()

    def test_wakeup_message_reports_processing_failure_and_reschedules(self):
        self.actor.worker_coordinator_actor = mock.MagicMock()
        self.actor.sample_post_processor = mock.MagicMock(side_effect=RuntimeError("boom"))
        self.actor.profile_metrics_post_processor = mock.MagicMock()
        self.actor.wakeupAfter = mock.MagicMock()
        self.actor.send = mock.MagicMock()
        self._set_buffered_samples(samples=[1], profile_samples=[])

        self.actor.receiveMsg_WakeupMessage(mock.MagicMock(), sender=None)

        target, sent_msg = self.actor.send.call_args.args
        self.assertEqual(self.actor.worker_coordinator_actor, target)
        self.assertIsInstance(sent_msg, actor.BenchmarkFailure)
        self.actor.wakeupAfter.assert_called_once_with(
            timedelta(seconds=worker_coordinator.WorkerCoordinatorActor.POST_PROCESS_INTERVAL_SECONDS)
        )


class SamplePostProcessorActorLifecycleTests(SamplePostProcessorActorTestCase):
    def test_receive_start_telemetry(self):
        self.actor.telemetry = mock.MagicMock()

        msg = worker_coordinator.StartTelemetry()

        self.actor.receiveMsg_StartTelemetry(msg, sender=None)

        self.actor.telemetry.on_benchmark_start.assert_called_once()
        self.assertTrue(self.actor.telemetry_started)

    def test_receive_stop_telemetry(self):
        self.actor.telemetry = mock.MagicMock()
        self.actor.telemetry_started = True

        msg = worker_coordinator.StopTelemetry()

        self.actor.receiveMsg_StopTelemetry(msg, sender=None)

        self.actor.telemetry.on_benchmark_stop.assert_called_once()
        self.assertFalse(self.actor.telemetry_started)

    def test_close_metrics_store_via_message(self):
        metrics_store = mock.MagicMock()
        metrics_store.opened = True
        self.actor.metrics_store = metrics_store

        msg = worker_coordinator.CloseMetricsStore()

        self.actor.receiveMsg_CloseMetricsStore(msg, sender=None)

        metrics_store.close.assert_called_once()

    def test_actor_exit_request_closes_metrics_store(self):
        metrics_store = mock.MagicMock()
        metrics_store.opened = True
        self.actor.metrics_store = metrics_store

        self.actor.receiveMsg_ActorExitRequest(mock.MagicMock(), sender=None)

        metrics_store.close.assert_called_once()

    def test_close_is_idempotent(self):
        metrics_store = mock.MagicMock()
        metrics_store.opened = True
        self.actor.metrics_store = metrics_store

        self.actor.close()
        self.actor.close()

        metrics_store.close.assert_called_once()

    def test_close_stops_running_telemetry_before_closing_metrics_store(self):
        calls = []
        self.actor.telemetry = mock.MagicMock()
        self.actor.telemetry.on_benchmark_stop.side_effect = lambda: calls.append("telemetry")
        self.actor.telemetry_started = True
        self.actor.metrics_store = mock.MagicMock()
        self.actor.metrics_store.opened = True
        self.actor.metrics_store.close.side_effect = lambda: calls.append("metrics_store")

        self.actor.close()

        self.assertEqual(["telemetry", "metrics_store"], calls)

    def test_close_processes_buffered_samples_before_closing_metrics_store(self):
        calls = []
        self._set_sample_processors(calls)
        self._set_buffered_samples()
        self.actor.metrics_store = mock.MagicMock()
        self.actor.metrics_store.opened = True
        self.actor.metrics_store.close.side_effect = lambda: calls.append("metrics_store")

        self.actor.close()

        self.assertEqual(["samples", "profile_samples", "metrics_store"], calls)
        self.assertEqual([], self.actor.raw_samples)
        self.assertEqual([], self.actor.raw_profile_samples)

    def test_close_continues_when_stopping_telemetry_fails(self):
        self.actor.telemetry = mock.MagicMock()
        self.actor.telemetry.on_benchmark_stop.side_effect = RuntimeError("telemetry failed")
        self.actor.telemetry_started = True
        metrics_store = mock.MagicMock()
        metrics_store.opened = True
        self.actor.metrics_store = metrics_store

        self.actor.close()

        self.actor.telemetry.on_benchmark_stop.assert_called_once()
        metrics_store.close.assert_called_once()
        self.assertFalse(self.actor.telemetry_started)


class SamplePostProcessorActorBoundaryTests(SamplePostProcessorActorTestCase):
    def test_flush_for_task_boundary_flushes_buffered_samples_and_replies(self):
        self.actor.metrics_store = mock.MagicMock()
        self.actor.metrics_store.to_externalizable.return_value = {"data": 123}
        self._set_sample_processors()
        self._set_buffered_samples()
        workers_curr_step = {0: (10, 20)}

        self.actor.worker_coordinator_actor = mock.MagicMock()
        self.actor.send = mock.MagicMock()

        msg = worker_coordinator.FlushForTaskBoundary(workers_curr_step=workers_curr_step, waiting_period=5, clear=True)

        self.actor.receiveMsg_FlushForTaskBoundary(msg, sender=None)

        self.actor.sample_post_processor.assert_called_once_with([1])
        self.actor.profile_metrics_post_processor.assert_called_once_with([2])
        self.actor.metrics_store.to_externalizable.assert_called_once_with(clear=True)
        self.actor.send.assert_called_once()
        target, sent_msg = self.actor.send.call_args.args
        self.assertEqual(self.actor.worker_coordinator_actor, target)
        self.assertIsInstance(sent_msg, worker_coordinator.TaskBoundaryFlushed)
        self.assertEqual({"data": 123}, sent_msg.metrics)
        self.assertEqual(5, sent_msg.next_task_scheduled_in)
        self.assertEqual(workers_curr_step, sent_msg.workers_curr_step)

    def test_flush_for_task_boundary_reports_failure_without_boundary_ack(self):
        self.actor.metrics_store = mock.MagicMock()
        self.actor.sample_post_processor = mock.MagicMock(side_effect=RuntimeError("boom"))
        self.actor.profile_metrics_post_processor = mock.MagicMock()
        self._set_buffered_samples(samples=[1], profile_samples=[])
        self.actor.worker_coordinator_actor = mock.MagicMock()
        self.actor.send = mock.MagicMock()
        workers_curr_step = {0: (10, 20)}

        msg = worker_coordinator.FlushForTaskBoundary(workers_curr_step=workers_curr_step, waiting_period=5, clear=True)

        self.actor.receiveMsg_FlushForTaskBoundary(msg, sender=None)

        sent_messages = [call.args[1] for call in self.actor.send.call_args_list]
        self.assertTrue(any(isinstance(sent_msg, actor.BenchmarkFailure) for sent_msg in sent_messages))
        self.assertFalse(any(isinstance(sent_msg, worker_coordinator.TaskBoundaryFlushed) for sent_msg in sent_messages))

    def test_flush_for_task_boundary_ignores_message_after_close(self):
        self.actor.closed = True
        self.actor.worker_coordinator_actor = mock.MagicMock()
        self.actor.send = mock.MagicMock()

        msg = worker_coordinator.FlushForTaskBoundary(workers_curr_step={0: (10, 20)}, waiting_period=5, clear=True)

        self.actor.receiveMsg_FlushForTaskBoundary(msg, sender=None)

        self.actor.send.assert_not_called()

    def test_flush_and_close_stops_telemetry_flushes_and_closes_before_sending_complete(self):
        calls = []
        self.actor.telemetry = mock.MagicMock()
        self.actor.telemetry.on_benchmark_stop.side_effect = lambda: calls.append("telemetry")
        self.actor.telemetry_started = True
        self.actor.metrics_store = mock.MagicMock()
        self.actor.metrics_store.opened = True
        self._set_sample_processors(calls)
        self._set_buffered_samples()
        self.actor.metrics_store.to_externalizable.side_effect = lambda clear: calls.append("externalize") or {"data": 123}
        self.actor.metrics_store.close.side_effect = lambda: calls.append("close")
        self.actor.worker_coordinator_actor = mock.MagicMock()
        self.actor.send = mock.MagicMock(side_effect=lambda target, msg: calls.append("send"))

        msg = worker_coordinator.FlushAndClose(clear=True)

        self.actor.receiveMsg_FlushAndClose(msg, sender=None)

        self.assertEqual(["telemetry", "samples", "profile_samples", "externalize", "close", "send"], calls)
        target, sent_msg = self.actor.send.call_args.args
        self.assertEqual(self.actor.worker_coordinator_actor, target)
        self.assertIsInstance(sent_msg, worker_coordinator.BenchmarkComplete)
        self.assertEqual({"data": 123}, sent_msg.metrics)

    def test_flush_and_close_reports_failure_without_benchmark_complete(self):
        self.actor.metrics_store = mock.MagicMock()
        self.actor.metrics_store.opened = True
        self.actor.sample_post_processor = mock.MagicMock(side_effect=RuntimeError("boom"))
        self.actor.profile_metrics_post_processor = mock.MagicMock()
        self._set_buffered_samples(samples=[1], profile_samples=[])
        self.actor.worker_coordinator_actor = mock.MagicMock()
        self.actor.send = mock.MagicMock()

        msg = worker_coordinator.FlushAndClose(clear=True)

        self.actor.receiveMsg_FlushAndClose(msg, sender=None)

        sent_messages = [call.args[1] for call in self.actor.send.call_args_list]
        self.assertTrue(any(isinstance(sent_msg, actor.BenchmarkFailure) for sent_msg in sent_messages))
        self.assertFalse(any(isinstance(sent_msg, worker_coordinator.BenchmarkComplete) for sent_msg in sent_messages))

    def test_reset_relative_time(self):
        self.actor.metrics_store = mock.MagicMock()

        msg = worker_coordinator.ResetRelativeTimeRequest()

        self.actor.receiveMsg_ResetRelativeTimeRequest(msg, sender=None)

        self.actor.metrics_store.reset_relative_time.assert_called_once()

    def test_reset_relative_time_ignores_late_message_after_close(self):
        self.actor.closed = True
        self.actor.metrics_store = mock.MagicMock()

        msg = worker_coordinator.ResetRelativeTimeRequest()

        self.actor.receiveMsg_ResetRelativeTimeRequest(msg, sender=None)

        self.actor.metrics_store.reset_relative_time.assert_not_called()

class SampleRoutingAndProgressUpdateTests(TestCase):
    def test_worker_coordinator_actor_forwards_progress_updates(self):
        actor = worker_coordinator.WorkerCoordinatorActor()
        actor.coordinator = mock.MagicMock()
        latest_progress_per_client = {
            0: (0.5, "%")
        }

        actor.receiveMsg_UpdateProgressSamples(worker_coordinator.UpdateProgressSamples(latest_progress_per_client), sender=None)

        actor.coordinator.update_samples.assert_called_once_with(latest_progress_per_client)

    def test_worker_coordinator_actor_drives_workers_after_task_boundary_flushed_reply(self):
        calls = []
        actor = worker_coordinator.WorkerCoordinatorActor()
        actor.coordinator = mock.MagicMock()
        actor.coordinator.drive_workers_for_next_task.side_effect = lambda workers_curr_step, waiting_period: calls.append("drive")
        actor.start_sender = mock.MagicMock()
        actor.send = mock.MagicMock(side_effect=lambda target, msg: calls.append("send_task_finished"))
        actor.wakeupAfter = mock.MagicMock()
        workers_curr_step = {0: (10, 20)}

        actor.receiveMsg_TaskBoundaryFlushed(worker_coordinator.TaskBoundaryFlushed({"data": 123}, 5, workers_curr_step), sender=None)

        self.assertEqual(["send_task_finished", "drive"], calls)
        actor.coordinator.drive_workers_for_next_task.assert_called_once_with(workers_curr_step, 5)
        actor.send.assert_called_once()
        target, sent_msg = actor.send.call_args.args
        self.assertEqual(actor.start_sender, target)
        self.assertIsInstance(sent_msg, worker_coordinator.TaskFinished)
        self.assertEqual({"data": 123}, sent_msg.metrics)
        self.assertEqual(5, sent_msg.next_task_scheduled_in)

    def test_worker_coordinator_actor_ignores_task_boundary_flushed_while_exiting(self):
        actor = worker_coordinator.WorkerCoordinatorActor()
        actor.status = "exiting"
        actor.coordinator = mock.MagicMock()
        actor.send = mock.MagicMock()

        actor.receiveMsg_TaskBoundaryFlushed(worker_coordinator.TaskBoundaryFlushed({"data": 123}, 5, {0: (10, 20)}), sender=None)

        actor.coordinator.drive_workers_for_next_task.assert_not_called()
        actor.send.assert_not_called()

    def test_worker_coordinator_updates_latest_progress_per_client(self):
        coordinator = worker_coordinator.WorkerCoordinator(
            target=mock.MagicMock(),
            config=mock.MagicMock()
        )
        coordinator.latest_progress_per_client = {
            0: (0.1, "%")
        }
        latest_progress_per_client = {
            0: (0.5, "%"),
            1: (0.75, "%")
        }

        coordinator.update_samples(latest_progress_per_client)

        self.assertEqual(latest_progress_per_client[0], coordinator.latest_progress_per_client[0])
        self.assertEqual(latest_progress_per_client[1], coordinator.latest_progress_per_client[1])

    def test_worker_sends_latest_progress_to_coordinator_and_full_samples_to_post_processor(self):
        worker = worker_coordinator.Worker()
        worker.send = mock.MagicMock()
        worker.master = mock.Mock(name="master")
        worker.sample_post_processor_actor = mock.Mock(name="sample_post_processor_actor")

        first_client_initial_sample = mock.Mock(client_id=0, task_progress=(0.1, "%"))
        second_client_sample = mock.Mock(client_id=1, task_progress=(0.5, "%"))
        first_client_latest_sample = mock.Mock(client_id=0, task_progress=(0.9, "%"))
        samples = [first_client_initial_sample, second_client_sample, first_client_latest_sample]
        profile_samples = [mock.Mock()]
        worker.sampler = mock.Mock(samples=samples)
        worker.profile_sampler = mock.Mock(samples=profile_samples)

        returned_samples = worker.send_samples()

        self.assertEqual(samples, returned_samples)
        self.assertEqual(2, worker.send.call_count)

        coordinator_msg = worker.send.call_args_list[0].args[1]
        self.assertIsInstance(coordinator_msg, worker_coordinator.UpdateProgressSamples)
        self.assertEqual(
            {
                0: first_client_latest_sample.task_progress,
                1: second_client_sample.task_progress
            },
            coordinator_msg.latest_progress_per_client
        )

        post_processor_msg = worker.send.call_args_list[1].args[1]
        self.assertIsInstance(post_processor_msg, worker_coordinator.ProcessSamples)
        self.assertEqual(samples, post_processor_msg.samples)
        self.assertEqual(profile_samples, post_processor_msg.profile_samples)

    def test_worker_sends_samples_before_joinpoint_flush_request(self):
        worker = worker_coordinator.Worker()
        worker.worker_id = 3
        worker.send = mock.MagicMock()
        worker.master = mock.Mock(name="master")
        worker.sample_post_processor_actor = mock.Mock(name="sample_post_processor_actor")
        samples = [mock.Mock(client_id=0, task_progress=None)]
        profile_samples = [mock.Mock()]
        worker.sampler = mock.Mock(samples=samples)
        worker.profile_sampler = mock.Mock(samples=profile_samples)
        joinpoint_reached = mock.MagicMock()

        returned_samples = worker.send_samples(joinpoint_reached=joinpoint_reached)

        self.assertEqual(samples, returned_samples)
        self.assertEqual(2, worker.send.call_count)
        process_samples_msg = worker.send.call_args_list[0].args[1]
        flush_joinpoint_msg = worker.send.call_args_list[1].args[1]
        self.assertIsInstance(process_samples_msg, worker_coordinator.ProcessSamples)
        self.assertEqual(samples, process_samples_msg.samples)
        self.assertEqual(profile_samples, process_samples_msg.profile_samples)
        self.assertIsInstance(flush_joinpoint_msg, worker_coordinator.FlushAndForwardJoinPoint)
        self.assertEqual(joinpoint_reached, flush_joinpoint_msg.joinpoint_reached)

    def test_worker_routes_joinpoint_through_sample_processing(self):
        worker = worker_coordinator.Worker()
        worker.worker_id = 3
        worker.current_task_index = 0
        worker.next_task_index = 0
        worker.client_allocations = mock.MagicMock()
        task_allocations = [
            worker_coordinator.ClientAllocation(client_id=0, task=worker_coordinator.JoinPoint(id=0))
        ]
        worker.client_allocations.tasks.return_value = task_allocations
        worker.client_allocations.is_joinpoint.return_value = True
        worker.executor_future = None
        worker.cancel = mock.MagicMock()
        worker.complete = mock.MagicMock()
        worker.send = mock.MagicMock()
        worker.send_samples = mock.MagicMock()
        worker.sampler = mock.MagicMock()

        worker.drive()

        worker.send.assert_not_called()
        worker.send_samples.assert_called_once()
        joinpoint_reached = worker.send_samples.call_args.kwargs["joinpoint_reached"]
        self.assertIsInstance(joinpoint_reached, worker_coordinator.JoinPointReached)
        self.assertEqual(worker.worker_id, joinpoint_reached.worker_id)
        self.assertEqual(task_allocations, joinpoint_reached.task)

    def test_worker_sends_joinpoint_to_post_processor_when_samples_are_empty(self):
        worker = worker_coordinator.Worker()
        worker.worker_id = 3
        worker.send = mock.MagicMock()
        worker.master = mock.Mock(name="master")
        worker.sample_post_processor_actor = mock.Mock(name="sample_post_processor_actor")
        worker.sampler = mock.Mock(samples=[])
        worker.profile_sampler = mock.Mock(samples=[])
        joinpoint_reached = mock.MagicMock()

        returned_samples = worker.send_samples(joinpoint_reached=joinpoint_reached)

        self.assertEqual([], returned_samples)
        worker.send.assert_called_once()
        target, msg = worker.send.call_args.args
        self.assertEqual(worker.sample_post_processor_actor, target)
        self.assertIsInstance(msg, worker_coordinator.FlushAndForwardJoinPoint)
        self.assertEqual(joinpoint_reached, msg.joinpoint_reached)

    def test_worker_sends_initial_joinpoint_to_post_processor_without_samplers(self):
        worker = worker_coordinator.Worker()
        worker.worker_id = 3
        worker.send = mock.MagicMock()
        worker.sample_post_processor_actor = mock.Mock(name="sample_post_processor_actor")
        worker.sampler = None
        worker.profile_sampler = None
        joinpoint_reached = mock.MagicMock()

        returned_samples = worker.send_samples(joinpoint_reached=joinpoint_reached)

        self.assertEqual([], returned_samples)
        worker.send.assert_called_once()
        target, msg = worker.send.call_args.args
        self.assertEqual(worker.sample_post_processor_actor, target)
        self.assertIsInstance(msg, worker_coordinator.FlushAndForwardJoinPoint)
        self.assertEqual(joinpoint_reached, msg.joinpoint_reached)

    def test_post_processor_forwarded_joinpoint_reaches_coordinator_actor(self):
        coordinator_actor = worker_coordinator.WorkerCoordinatorActor()
        coordinator_actor.coordinator = mock.MagicMock()
        task_allocations = [
            worker_coordinator.ClientAllocation(client_id=0, task=worker_coordinator.JoinPoint(id=0))
        ]
        joinpoint_reached = worker_coordinator.JoinPointReached(worker_id=3, task=task_allocations)

        coordinator_actor.receiveMsg_JoinPointReached(joinpoint_reached, sender=None)

        coordinator_actor.coordinator.joinpoint_reached.assert_called_once_with(
            joinpoint_reached.worker_id,
            joinpoint_reached.worker_timestamp,
            joinpoint_reached.task
        )


class CheckNoAwaitTests(TestCase):
    @staticmethod
    def check(operation_type, **params):
        task = workload.Task("task", workload.Operation("op", operation_type.to_hyphenated_string()), params=params)
        worker_coordinator.check_no_await(workload.TestProcedure("default", schedule=[task]))

    def test_accepts_searches_with_target_throughput(self):
        self.check(workload.OperationType.Search, **{"target-throughput": 10})
        self.check(workload.OperationType.VectorSearch, **{"target-interval": 1})

    def test_rejects_other_operations_and_unthrottled_searches(self):
        for operation_type, params in [(workload.OperationType.Bulk, {"target-throughput": 10}), (workload.OperationType.Search, {})]:
            with self.subTest(operation_type=operation_type), \
                    self.assertRaisesRegex(exceptions.SystemSetupError, r"only supports .* with a target-throughput.*\[task\]"):
                self.check(operation_type, **params)


class AsyncNoAwaitExecutorTests(TestCase):
    class RequestContext:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            return False

    class ImmediateRunner:
        def __init__(self):
            self.params = None

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            return False

        async def __call__(self, opensearch, params):
            self.params = params

    class BlockingRunner(ImmediateRunner):
        def __init__(self, started, release):
            super().__init__()
            self.started = started
            self.release = release

        async def __call__(self, opensearch, params):
            self.params = params
            self.started.set()
            await self.release.wait()

    def setUp(self):
        self.cfg = config.Config()
        self.cfg.add(config.Scope.application, "system", "env.name", "unittest")
        self.cfg.add(config.Scope.application, "system", "available.cores", 8)
        self.cfg.add(config.Scope.application, "workload", "test.mode.enabled", True)
        self.cfg.add(
            config.Scope.application,
            "client",
            "options",
            WorkerCoordinatorTests.Holder(all_client_options={"default": {"timeout": 10}})
        )

        self.task = workload.Task(
            "test-task",
            workload.Operation("test-op", workload.OperationType.Search),
            clients=2
        )
        self.sampler = mock.Mock()
        self.profile_sampler = mock.Mock()
        self.cancel = threading.Event()
        self.complete = threading.Event()
        self.schedule_handle = mock.Mock()
        self.schedule_handle.ramp_up_wait_time = 0

        opensearch_mock = mock.Mock()
        opensearch_mock.new_request_context.return_value = self.RequestContext()
        self.opensearch = {"default": opensearch_mock}

    def executor(self, client_id=0, schedule=None):
        return worker_coordinator.AsyncNoAwaitExecutor(
            client_id=client_id,
            task=self.task,
            schedule=schedule or self.schedule_handle,
            opensearch=self.opensearch,
            sampler=self.sampler,
            profile_sampler=self.profile_sampler,
            cancel=self.cancel,
            complete=self.complete,
            on_error="continue",
            config=self.cfg
        )

    @staticmethod
    async def drain(executor):
        await asyncio.gather(*set(executor._inflight_tasks))  # pylint: disable=protected-access
        await asyncio.sleep(0)

    def test_initialization(self):
        executor = self.executor()

        self.assertEqual(0, executor.client_id)
        self.assertEqual(self.task, executor.task)
        self.assertEqual(self.schedule_handle, executor.schedule_handle)
        self.assertEqual(self.opensearch, executor.opensearch)
        self.assertEqual(set(), executor._inflight_tasks)  # pylint: disable=protected-access

    @run_async
    async def test_request_returns_before_response_and_tracks_task(self):
        started = asyncio.Event()
        release = asyncio.Event()
        runner_instance = self.BlockingRunner(started, release)
        executor = self.executor()
        executor.runner = runner_instance
        params = {"body": {"query": {"match_all": {}}}, "request-timeout": 3}

        await executor._async_no_await_request(params, 0, time.perf_counter())  # pylint: disable=protected-access
        await asyncio.wait_for(started.wait(), timeout=1)

        self.assertEqual(1, len(executor._inflight_tasks))  # pylint: disable=protected-access
        self.assertNotIn("fire_and_forget", params)
        self.assertTrue(runner_instance.params["fire_and_forget"])
        self.assertEqual(3, runner_instance.params["request-timeout"])
        self.schedule_handle.before_request.assert_called_once()
        self.schedule_handle.after_request.assert_called_once()

        release.set()
        await self.drain(executor)

        self.assertEqual(set(), executor._inflight_tasks)  # pylint: disable=protected-access

    @run_async
    async def test_request_waits_until_scheduled_time(self):
        executor = self.executor()
        executor.runner = self.ImmediateRunner()

        with mock.patch(
            "osbenchmark.worker_coordinator.worker_coordinator.time.perf_counter",
            return_value=0.5
        ), mock.patch("asyncio.sleep", new=mock.AsyncMock()) as sleep:
            await executor._async_no_await_request({}, 1.0, 0.0)  # pylint: disable=protected-access

        sleep.assert_awaited_once_with(0.5)
        await self.drain(executor)

    @run_async
    async def test_late_request_still_yields_to_the_event_loop(self):
        executor = self.executor()
        executor.runner = self.ImmediateRunner()

        with mock.patch(
            "osbenchmark.worker_coordinator.worker_coordinator.time.perf_counter",
            return_value=1.5
        ), mock.patch("asyncio.sleep", new=mock.AsyncMock()) as sleep:
            await executor._async_no_await_request({}, 1.0, 0.0)  # pylint: disable=protected-access

        sleep.assert_awaited_once_with(0)
        await self.drain(executor)

    @run_async
    @mock.patch("osbenchmark.worker_coordinator.worker_coordinator.console.warn")
    async def test_reports_failed_requests(self, warn):
        class FailingRunner(self.ImmediateRunner):
            async def __call__(self, opensearch, params):
                raise ConnectionError()

        async def schedule():
            for _ in range(2):
                yield 0, metrics.SampleType.Normal, None, FailingRunner(), {}

        self.schedule_handle.return_value = schedule()
        await self.executor()()

        self.assertIn("[2] of [2] requests of client [0] failed", warn.call_args[0][0])

    @run_async
    async def test_call_drains_inflight_requests_before_returning(self):
        request_finished = asyncio.Event()

        class DelayedRunner(self.ImmediateRunner):
            async def __call__(self, opensearch, params):
                await asyncio.sleep(0)
                request_finished.set()

        runner_instance = DelayedRunner()
        schedule_handle = mock.Mock()
        schedule_handle.ramp_up_wait_time = 0

        async def schedule():
            yield 0, metrics.SampleType.Normal, None, runner_instance, {}

        schedule_handle.return_value = schedule()
        executor = self.executor(schedule=schedule_handle)

        await executor()

        self.assertTrue(request_finished.is_set())
        self.assertEqual(set(), executor._inflight_tasks)  # pylint: disable=protected-access
        self.sampler.add.assert_not_called()
        self.profile_sampler.add.assert_not_called()

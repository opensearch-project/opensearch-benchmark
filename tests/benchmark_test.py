# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

# Tests for the 3.0 CLI terminology: 'execute-test' / '--test-execution-id' are the
# primary names, and the 2.x names ('run', 'execute', '--test-run-id', '--test-runs',
# '--test-runs-id', 'list test-runs') keep working as deprecated aliases.

from unittest import mock

import pytest

from osbenchmark import benchmark


@pytest.fixture
def parse():
    def _parse(*cli_args):
        argv = ["opensearch-benchmark", *cli_args]
        cfg = mock.Mock()
        cfg.config_present.return_value = False
        with mock.patch("sys.argv", argv), mock.patch.object(benchmark.config, "Config", return_value=cfg):
            parser = benchmark.create_arg_parser()
            return parser, parser.parse_args(cli_args)
    return _parse


class TestSubcommandAliases:
    @pytest.mark.parametrize("subcommand", ["execute-test", "run", "execute"])
    def test_test_execution_subcommand_and_aliases_parse(self, parse, subcommand):
        _, args = parse(subcommand, "--workload=geonames", "--test-mode")
        assert args.subcommand == subcommand
        assert args.workload == "geonames"
        assert args.test_mode is True

    @pytest.mark.parametrize("subcommand", ["execute-test", "run", "execute"])
    @mock.patch.object(benchmark, "run_test")
    @mock.patch.object(benchmark, "configure_test")
    def test_aliases_dispatch_to_test_execution(self, configure_test, run_test, parse, subcommand):
        parser, args = parse(subcommand, "--workload=geonames", "--test-mode")
        cfg = mock.Mock()
        assert benchmark.dispatch_sub_command(parser, args, cfg) is True
        configure_test.assert_called_once_with(parser, args, cfg)
        run_test.assert_called_once_with(cfg, False)

    @pytest.mark.parametrize("flag", ["--test-execution-id", "--test-run-id", "-tid"])
    @pytest.mark.parametrize("subcommand", ["execute-test", "run"])
    def test_test_execution_id_flag_and_aliases(self, parse, subcommand, flag):
        _, args = parse(subcommand, "--workload=geonames", f"{flag}=my-id")
        assert args.test_execution_id == "my-id"

    @pytest.mark.parametrize("flag", ["--test-execution-id", "--test-run-id", "-tid"])
    def test_start_test_execution_id_flag_and_aliases(self, parse, flag):
        _, args = parse("start", "--installation-id=abc", flag, "my-id")
        assert args.test_execution_id == "my-id"

    @pytest.mark.parametrize("flag", ["--test-execution-id", "--test-run-id", "-tid"])
    def test_visualize_test_execution_id_flag_and_aliases(self, parse, flag):
        _, args = parse("visualize", flag, "my-id")
        assert args.test_execution_id == "my-id"

    @pytest.mark.parametrize("ids_flag", ["--test-executions", "--test-runs"])
    @pytest.mark.parametrize("id_flag", ["--test-execution-id", "--test-executions-id", "--test-runs-id", "-tid"])
    def test_aggregate_flags_and_aliases(self, parse, ids_flag, id_flag):
        _, args = parse("aggregate", f"{ids_flag}=a,b", id_flag, "agg-id")
        assert args.test_executions == ["a", "b"]
        assert args.test_execution_id == "agg-id"

    @pytest.mark.parametrize("configuration", ["test-executions", "test-runs"])
    @mock.patch.object(benchmark.metrics, "list_test_executions")
    def test_list_test_executions_and_alias(self, list_test_executions, parse, configuration):
        parser, args = parse("list", configuration)
        cfg = mock.Mock()
        cfg.opts.return_value = configuration
        with mock.patch.object(benchmark, "configure_builder_params"), \
                mock.patch.object(benchmark, "configure_workload_params"):
            assert benchmark.dispatch_sub_command(parser, args, cfg) is True
        list_test_executions.assert_called_once_with(cfg)


class TestDeprecationWarnings:
    @pytest.mark.parametrize("subcommand", ["run", "execute"])
    @mock.patch.object(benchmark, "console")
    def test_deprecated_subcommand_warns(self, console, subcommand):
        assert benchmark.handle_command_suggestions(["opensearch-benchmark", subcommand, "--test-mode"]) is True
        console.warn.assert_called_once_with(f"The '{subcommand}' subcommand is deprecated; use 'execute-test' instead.")

    @pytest.mark.parametrize("subcommand", ["execute-test", "list", "compare", "aggregate"])
    @mock.patch.object(benchmark, "console")
    def test_primary_subcommand_does_not_warn(self, console, subcommand):
        assert benchmark.handle_command_suggestions(["opensearch-benchmark", subcommand]) is False
        console.warn.assert_not_called()

    @pytest.mark.parametrize("argv, deprecated, replacement", [
        (["execute-test", "--test-run-id", "x"], "--test-run-id", "--test-execution-id"),
        (["execute-test", "--test-run-id=x"], "--test-run-id", "--test-execution-id"),
        (["visualize", "--test-run-id=x"], "--test-run-id", "--test-execution-id"),
        (["aggregate", "--test-runs=a,b"], "--test-runs", "--test-executions"),
        (["aggregate", "--test-executions=a,b", "--test-runs-id", "x"], "--test-runs-id", "--test-execution-id"),
    ])
    @mock.patch.object(benchmark, "console")
    def test_deprecated_option_warns(self, console, argv, deprecated, replacement):
        assert benchmark.handle_deprecated_options(["opensearch-benchmark", *argv]) == [deprecated]
        console.warn.assert_called_once_with(f"The '{deprecated}' option is deprecated; use '{replacement}' instead.")

    @mock.patch.object(benchmark, "console")
    def test_deprecated_list_configuration_warns(self, console):
        assert benchmark.handle_deprecated_options(["opensearch-benchmark", "list", "test-runs"]) == ["test-runs"]
        console.warn.assert_called_once_with("'list test-runs' is deprecated; use 'list test-executions' instead.")

    @pytest.mark.parametrize("argv", [
        ["execute-test", "--test-execution-id=x", "-tid", "y"],
        ["aggregate", "--test-executions=a,b", "--test-execution-id", "x"],
        ["list", "test-executions"],
        # a workload or tag value that happens to equal a deprecated name is not an option
        ["execute-test", "--user-tag", "test-runs"],
    ])
    @mock.patch.object(benchmark, "console")
    def test_primary_names_do_not_warn(self, console, argv):
        assert benchmark.handle_deprecated_options(["opensearch-benchmark", *argv]) == []
        console.warn.assert_not_called()

# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

from unittest import mock

import pytest

from osbenchmark import exceptions
from osbenchmark.workload_generator import helpers


def writer(output_path):
    return helpers.CustomWorkloadWriter(mock.Mock(output_path=str(output_path), workload_name="made"), "templates")


@mock.patch.object(helpers.console, "error")
def test_creates_workload_directories(console_error, tmp_path):
    writer(tmp_path / "new").make_workload_directory()

    assert sorted(p.name for p in (tmp_path / "new" / "made").iterdir()) == ["operations", "test_procedures"]
    console_error.assert_not_called()


@mock.patch.object(helpers.io, "ensure_dir", side_effect=PermissionError)
def test_fails_if_output_path_is_not_writable(_, tmp_path):
    with pytest.raises(exceptions.SystemSetupError, match="Please update the permissions"):
        writer(tmp_path).make_workload_directory()

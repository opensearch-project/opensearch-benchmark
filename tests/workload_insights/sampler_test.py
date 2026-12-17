# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

import pytest
from opensearchpy.exceptions import NotFoundError

from osbenchmark.workload_insights.analyzers import analyze
from osbenchmark.workload_insights.sampler import DEFAULT_SAMPLE_SIZE, Sampler, SamplerError

MAPPING = {"properties": {"id": {"type": "long"}, "name": {"type": "keyword"}}}


class FakeIndices:
    def __init__(self, mappings=None, settings=None, error=None):
        self.mappings = mappings if mappings is not None else {"idx": {"mappings": MAPPING}}
        self.settings = settings if settings is not None else {"idx": {"settings": {}, "defaults": {"index.max_result_window": "10000"}}}
        self.error = error
        self.settings_calls = []

    def get_mapping(self, **kwargs):
        if self.error:
            raise self.error
        return self.mappings

    def get_settings(self, **kwargs):
        self.settings_calls.append(kwargs)
        if self.error:
            raise self.error
        return self.settings


class FakeClient:
    def __init__(self, hits=None, indices=None, search_error=None):
        self.hits = hits if hits is not None else []
        self.indices = indices if indices is not None else FakeIndices()
        self.search_error = search_error
        self.searches = []

    def search(self, **kwargs):
        self.searches.append(kwargs)
        if self.search_error:
            raise self.search_error
        return {"hits": {"hits": self.hits}}


def hit(source):
    return {"_index": "idx", "_id": "1", "_score": 0.5, "_source": source}


def not_found():
    return NotFoundError(404, "index_not_found_exception", {})


class TestMapping:
    def test_returns_the_mapping_of_an_index(self):
        assert Sampler(FakeClient()).mapping("idx") == {"mappings": MAPPING}

    def test_accepts_an_alias_whose_indices_have_the_same_mapping(self):
        indices = FakeIndices(mappings={"idx-1": {"mappings": MAPPING}, "idx-2": {"mappings": dict(MAPPING)}})

        assert Sampler(FakeClient(indices=indices)).mapping("alias") == {"mappings": MAPPING}

    def test_rejects_an_alias_whose_indices_have_different_mappings(self):
        other = {"properties": {"id": {"type": "keyword"}}}
        indices = FakeIndices(mappings={"idx-1": {"mappings": MAPPING}, "idx-2": {"mappings": other}})

        with pytest.raises(SamplerError, match=r"different mappings \(idx-2 differs from idx-1\)"):
            Sampler(FakeClient(indices=indices)).mapping("alias")

    def test_rejects_an_empty_response(self):
        with pytest.raises(SamplerError, match="does not exist or has no mapping"):
            Sampler(FakeClient(indices=FakeIndices(mappings={}))).mapping("idx")

    def test_reports_a_missing_index(self):
        with pytest.raises(SamplerError, match=r"Index \[idx\] does not exist"):
            Sampler(FakeClient(indices=FakeIndices(error=not_found()))).mapping("idx")


class TestSampleRequest:
    def test_sends_a_random_score_query_with_the_seed(self):
        client = FakeClient(hits=[hit({"id": 1})])

        Sampler(client).sample("idx", size=5, seed=42)

        assert len(client.searches) == 1
        search = client.searches[0]
        assert search["index"] == "idx"
        assert search["allow_partial_search_results"] is False
        assert search["body"] == {
            "size": 5,
            "track_total_hits": False,
            "_source": True,
            "query": {
                "function_score": {
                    "query": {"match_all": {}},
                    "random_score": {"seed": 42, "field": "_seq_no"},
                    "boost_mode": "replace",
                }
            },
        }

    def test_samples_a_subset_of_the_documents_when_a_query_is_given(self):
        client = FakeClient()
        query = {"term": {"name": "a"}}

        Sampler(client).sample("idx", size=5, seed=1, query=query)

        assert client.searches[0]["body"]["query"]["function_score"]["query"] == query

    def test_uses_the_default_size(self):
        client = FakeClient()

        Sampler(client).sample("idx", seed=1)

        assert DEFAULT_SAMPLE_SIZE == 10000
        assert client.searches[0]["body"]["size"] == DEFAULT_SAMPLE_SIZE

    def test_uses_a_random_seed_when_none_is_given(self):
        client = FakeClient()

        Sampler(client).sample("idx", size=5)
        Sampler(client).sample("idx", size=5)

        seeds = [search["body"]["query"]["function_score"]["random_score"]["seed"] for search in client.searches]
        assert all(isinstance(seed, int) and 0 <= seed < 2 ** 31 - 1 for seed in seeds)
        assert seeds[0] != seeds[1]

    def test_returns_the_source_of_the_hits_in_order(self):
        client = FakeClient(hits=[hit({"id": 3}), hit({"id": 1}), hit({"id": 2})])

        assert Sampler(client).sample("idx", size=3, seed=1) == [{"id": 3}, {"id": 1}, {"id": 2}]

    def test_returns_an_empty_sample_for_an_empty_index(self):
        assert Sampler(FakeClient(hits=[])).sample("idx", size=3, seed=1) == []


class TestSampleErrors:
    @pytest.mark.parametrize("size", [0, -1, True, False, "5", 1.5, None])
    def test_rejects_an_invalid_size(self, size):
        client = FakeClient()

        with pytest.raises(SamplerError, match="positive integer"):
            Sampler(client).sample("idx", size=size, seed=1)

        assert not client.searches

    def test_rejects_a_size_above_the_default_window(self):
        client = FakeClient()

        with pytest.raises(SamplerError, match=r"larger than index.max_result_window \[10000\]"):
            Sampler(client).sample("idx", size=10001, seed=1)

        assert not client.searches

    def test_accepts_a_size_equal_to_the_window(self):
        client = FakeClient()

        Sampler(client).sample("idx", size=10000, seed=1)

        assert client.searches[0]["body"]["size"] == 10000

    def test_uses_the_window_that_is_set_on_the_index(self):
        indices = FakeIndices(settings={"idx": {"settings": {"index.max_result_window": "500"}, "defaults": {"index.max_result_window": "10000"}}})

        with pytest.raises(SamplerError, match=r"larger than index.max_result_window \[500\]"):
            Sampler(FakeClient(indices=indices)).sample("idx", size=501, seed=1)

    def test_uses_the_smallest_window_of_an_alias(self):
        indices = FakeIndices(settings={
            "idx-1": {"settings": {}, "defaults": {"index.max_result_window": "10000"}},
            "idx-2": {"settings": {"index.max_result_window": "2000"}},
        })

        with pytest.raises(SamplerError, match=r"larger than index.max_result_window \[2000\]"):
            Sampler(FakeClient(indices=indices)).sample("alias", size=2001, seed=1)

    def test_falls_back_to_the_default_window_when_the_setting_is_not_reported(self):
        client = FakeClient(indices=FakeIndices(settings={"idx": {}}))

        Sampler(client).sample("idx", size=10000, seed=1)

        with pytest.raises(SamplerError, match="larger than"):
            Sampler(client).sample("idx", size=10001, seed=1)

    def test_asks_for_the_window_of_the_index(self):
        indices = FakeIndices()

        Sampler(FakeClient(indices=indices)).sample("idx", size=1, seed=1)

        assert indices.settings_calls == [
            {"index": "idx", "name": "index.max_result_window", "include_defaults": True, "flat_settings": True}
        ]

    def test_rejects_an_index_without_source(self):
        client = FakeClient(hits=[{"_index": "idx", "_id": "1", "_score": 0.5}])

        with pytest.raises(SamplerError, match=r"_source is disabled"):
            Sampler(client).sample("idx", size=1, seed=1)

    def test_reports_a_missing_index(self):
        with pytest.raises(SamplerError, match=r"Index \[idx\] does not exist"):
            Sampler(FakeClient(search_error=not_found())).sample("idx", size=1, seed=1)

    def test_lets_other_errors_through(self):
        with pytest.raises(RuntimeError, match="boom"):
            Sampler(FakeClient(search_error=RuntimeError("boom"))).sample("idx", size=1, seed=1)


def test_sample_and_mapping_can_be_analyzed():
    client = FakeClient(hits=[hit({"id": 1, "name": "a"}), hit({"id": 3, "name": "b"}), hit({"id": 2, "name": "a"})])
    sampler = Sampler(client)

    result = analyze(sampler.mapping("idx"), sampler.sample("idx", size=3, seed=7))

    assert result.fields["id"].sample_size == 3
    assert result.fields["id"].min == 1 and result.fields["id"].max == 3
    assert result.fields["name"].cardinality == 2

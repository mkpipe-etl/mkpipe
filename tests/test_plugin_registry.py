from __future__ import annotations

import importlib.metadata
import logging
from typing import Any, List

import pytest

from mkpipe.exceptions import PluginNotFoundError
from mkpipe.plugins import registry
from mkpipe.spark.base import BaseExtractor, BaseLoader


class _FakeEntryPoint:
    def __init__(self, name: str, loader, error: Exception | None = None):
        self.name = name
        self._loader = loader
        self._error = error

    def load(self):
        if self._error is not None:
            raise self._error
        return self._loader()


@pytest.fixture(autouse=True)
def clean_caches(monkeypatch):
    monkeypatch.setattr(registry, '_EXTRACTOR_CACHE', {})
    monkeypatch.setattr(registry, '_LOADER_CACHE', {})
    monkeypatch.setattr(registry, '_FAILED_ENTRY_POINTS', set())


def _patch_entry_points(monkeypatch, *, extractors: List[Any] = (), loaders: List[Any] = ()):
    def fake_entry_points(group=None, **kwargs):
        return extractors if group == 'mkpipe.extractors' else loaders

    monkeypatch.setattr(importlib.metadata, 'entry_points', fake_entry_points)


def test_entry_point_name_may_differ_from_the_variant(monkeypatch):
    """The postgres plugin registers 'postgresql' for variant 'postgres'."""

    class _VariantExtractor(BaseExtractor, variant='fancyvariant'):
        def extract(self, table, spark, last_point=None):
            raise NotImplementedError

    _patch_entry_points(
        monkeypatch,
        extractors=[_FakeEntryPoint('fancy-plugin-name', lambda: _VariantExtractor)],
    )

    assert registry.discover_extractor('fancyvariant') is _VariantExtractor


def test_get_extractor_resolves_the_variant_without_a_prior_import(monkeypatch):
    class _ColdExtractor(BaseExtractor, variant='coldvariant'):
        def extract(self, table, spark, last_point=None):
            raise NotImplementedError

    def _import_module():
        # Importing the plugin module is what registers the variant.
        BaseExtractor._registry['coldvariant'] = _ColdExtractor
        return _ColdExtractor

    # A cold process: the class is only reachable through the entry point.
    monkeypatch.delitem(BaseExtractor._registry, 'coldvariant')
    _patch_entry_points(
        monkeypatch,
        extractors=[_FakeEntryPoint('cold-plugin', _import_module)],
    )

    assert registry.get_extractor('coldvariant') is _ColdExtractor


def test_entry_point_name_still_resolves(monkeypatch):
    class _NamedExtractor(BaseExtractor, variant='namedvariant'):
        def extract(self, table, spark, last_point=None):
            raise NotImplementedError

    _patch_entry_points(
        monkeypatch,
        extractors=[_FakeEntryPoint('namedvariant', lambda: _NamedExtractor)],
    )

    assert registry.discover_extractor('namedvariant') is _NamedExtractor


def test_broken_plugin_is_logged_and_does_not_hide_the_others(monkeypatch, caplog):
    class _WorkingExtractor(BaseExtractor, variant='workingvariant'):
        def extract(self, table, spark, last_point=None):
            raise NotImplementedError

    _patch_entry_points(
        monkeypatch,
        extractors=[
            _FakeEntryPoint('broken', None, error=ImportError('no psycopg2')),
            _FakeEntryPoint('working', lambda: _WorkingExtractor),
        ],
    )

    with caplog.at_level(logging.WARNING, logger='mkpipe.plugins.registry'):
        assert registry.discover_extractor('workingvariant') is _WorkingExtractor

    assert "mkpipe plugin 'broken'" in caplog.text
    assert 'no psycopg2' in caplog.text


def test_loader_discovery_merges_the_variant_registry(monkeypatch):
    class _VariantLoader(BaseLoader, variant='fancyloader'):
        def load(self, table, data, spark):
            raise NotImplementedError

    def _import_module():
        BaseLoader._registry['fancyloader'] = _VariantLoader
        return _VariantLoader

    _patch_entry_points(
        monkeypatch,
        loaders=[_FakeEntryPoint('fancy-loader-plugin', _import_module)],
    )

    assert registry.discover_loader('fancyloader') is _VariantLoader


def test_unknown_variant_raises_the_install_hint(monkeypatch):
    _patch_entry_points(monkeypatch)

    with pytest.raises(PluginNotFoundError, match='pip install mkpipe-extractor-nope'):
        registry.get_extractor('nope')

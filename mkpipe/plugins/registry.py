import importlib.metadata
import logging
from typing import Dict, Optional, Type

from ..exceptions import PluginNotFoundError

logger = logging.getLogger(__name__)

# Entry points that failed to load, so the warning is logged once per process
# instead of on every lookup.
_FAILED_ENTRY_POINTS: set = set()


def _discover_plugins(group: str) -> Dict[str, Type]:
    plugins = {}
    try:
        entry_points = importlib.metadata.entry_points(group=group)
    except Exception as exc:
        logger.warning('mkpipe plugin discovery failed for %s: %s', group, exc)
        return plugins

    for ep in entry_points:
        try:
            plugins[ep.name] = ep.load()
        except Exception as exc:
            # One broken plugin must not hide the others, but it must not be
            # silent either: the caller only sees "No extractor found".
            if ep.name not in _FAILED_ENTRY_POINTS:
                _FAILED_ENTRY_POINTS.add(ep.name)
                logger.warning(
                    "mkpipe plugin '%s' (%s) could not be loaded: %s: %s",
                    ep.name,
                    group,
                    type(exc).__name__,
                    exc,
                )
    return plugins


_EXTRACTOR_CACHE: Dict[str, Type] = {}
_LOADER_CACHE: Dict[str, Type] = {}


def discover_extractor(variant: str) -> Optional[Type]:
    if variant in _EXTRACTOR_CACHE:
        return _EXTRACTOR_CACHE[variant]

    from ..spark.base import BaseExtractor

    _EXTRACTOR_CACHE.update(_discover_plugins('mkpipe.extractors'))
    # An entry point's name need not match the class ``variant`` (the postgres
    # plugin registers 'postgresql' for variant 'postgres'). Loading the plugin
    # is what fills BaseExtractor._registry, so merge it after discovery:
    # without this a caller that runs before any session/jar collection (e.g.
    # the Spark-free probe) cannot resolve 'postgres'.
    _EXTRACTOR_CACHE.update(BaseExtractor._registry)
    return _EXTRACTOR_CACHE.get(variant)


def discover_loader(variant: str) -> Optional[Type]:
    if variant in _LOADER_CACHE:
        return _LOADER_CACHE[variant]

    from ..spark.base import BaseLoader

    _LOADER_CACHE.update(_discover_plugins('mkpipe.loaders'))
    _LOADER_CACHE.update(BaseLoader._registry)
    return _LOADER_CACHE.get(variant)


def get_extractor(variant: str) -> Type:
    from ..spark.base import BaseExtractor

    cls = BaseExtractor._registry.get(variant)
    if not cls:
        cls = discover_extractor(variant)
    if not cls:
        raise PluginNotFoundError(
            f"No extractor found for variant: '{variant}'. "
            f'Install the appropriate plugin package, e.g. '
            f"'pip install mkpipe-extractor-{variant}'"
        )
    return cls


def get_loader(variant: str) -> Type:
    from ..spark.base import BaseLoader

    cls = BaseLoader._registry.get(variant)
    if not cls:
        cls = discover_loader(variant)
    if not cls:
        raise PluginNotFoundError(
            f"No loader found for variant: '{variant}'. "
            f'Install the appropriate plugin package, e.g. '
            f"'pip install mkpipe-loader-{variant}'"
        )
    return cls

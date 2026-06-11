"""
Instance-aware management of the master xray config.

XRayConfigManager owns the master XRayConfig and the mapping of xray-instance
name -> the set of inbound tags that instance is responsible for. It produces
per-instance config slices (so each local/remote xray process serves a disjoint
subset of inbounds) and a thread-safe snapshot of inbounds_by_tag for
subscription generation.

A classic single-core deployment has exactly one instance, DEFAULT_INSTANCE,
that owns every inbound — behaviour is then identical to using the bare
XRayConfig directly, so this layer is fully backward compatible.
"""
import threading
from copy import deepcopy
from typing import Dict, List, Optional

from app.xray.config import XRayConfig

DEFAULT_INSTANCE = "default"


class XRayConfigManager:
    def __init__(self, config: XRayConfig):
        self._lock = threading.RLock()
        self._config = config
        # name -> {"tags": Optional[List[str]], "api_port": Optional[int]}
        # tags == None means "every inbound not explicitly claimed by another
        # instance" (the catch-all default instance).
        self._instances: Dict[str, dict] = {
            DEFAULT_INSTANCE: {"tags": None, "api_port": None}
        }

    @property
    def config(self) -> XRayConfig:
        with self._lock:
            return self._config

    def set_config(self, config: XRayConfig) -> None:
        with self._lock:
            self._config = config

    def instances(self) -> List[str]:
        with self._lock:
            return list(self._instances.keys())

    def assign(self, name: str, tags: Optional[List[str]], api_port: int = None) -> None:
        """Register or replace an instance and the inbound tags it owns."""
        with self._lock:
            self._instances[name] = {"tags": tags, "api_port": api_port}

    def remove(self, name: str) -> None:
        with self._lock:
            if name != DEFAULT_INSTANCE:
                self._instances.pop(name, None)

    def owned_tags(self, name: str) -> List[str]:
        """Inbound tags served by ``name`` given current assignments."""
        with self._lock:
            spec = self._instances.get(name) or {}
            tags = spec.get("tags")
            if tags is not None:
                return [t for t in tags if t in self._config.inbounds_by_tag]
            # catch-all: every tag not explicitly claimed by another instance
            claimed = set()
            for other, ospec in self._instances.items():
                if other == name:
                    continue
                if ospec.get("tags"):
                    claimed.update(ospec["tags"])
            return [t for t in self._config.inbounds_by_tag if t not in claimed]

    def slice_for(self, name: str, include_db_users: bool = True) -> XRayConfig:
        """Build the config slice a given instance should run."""
        with self._lock:
            tags = self.owned_tags(name)
            api_port = (self._instances.get(name) or {}).get("api_port")
            base = self._config.include_db_users() if include_db_users else self._config
            return base.slice_inbounds(tags, api_port=api_port)

    def snapshot(self) -> Dict[str, dict]:
        """Immutable copy of inbounds_by_tag for safe concurrent reads."""
        with self._lock:
            return deepcopy(self._config.inbounds_by_tag)

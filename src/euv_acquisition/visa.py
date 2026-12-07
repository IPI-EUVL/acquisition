"""VISA resource enumeration and idle selection without instrument I/O."""
from __future__ import annotations

import importlib
import json
import os
from pathlib import Path
import socket


def discover_visa_resources(resource_manager_factory=None):
    """List resource names without opening or querying any instrument."""
    factory = resource_manager_factory or importlib.import_module("pyvisa").ResourceManager
    manager = factory()
    try:
        return tuple(sorted(set(manager.list_resources("?*::INSTR"))))
    finally:
        manager.close()


class VisaWaveformSourceFactory:
    """A service's selected scope; the service serializes changes while idle."""

    def __init__(self, factory, *, resource_name=None, selectable=True, selection_path=None,
                 resource_manager_factory=None):
        self._factory = factory
        self._selectable = selectable
        self._selection_path = None if selection_path is None else Path(selection_path)
        self._manager_factory = resource_manager_factory
        self._resources = ()
        selected = None
        if self._selection_path is not None and self._selection_path.is_file():
            saved = json.loads(self._selection_path.read_text(encoding="utf-8"))
            selected = self._validate_resource(saved["resource"])
        if resource_name is not None:
            resource_name = self._validate_resource(resource_name)
            if (selected is not None and resource_name != selected and self._selection_path is not None
                    and any((self._selection_path.parent / "finite-waveforms").glob("*.json"))):
                raise ValueError("Retained waveforms require the previous VISA instrument; recover them before changing it.")
            selected = resource_name
        self.selected_resource = selected
        if selected is not None:
            self._save(selected)

    @staticmethod
    def _validate_resource(resource):
        if not isinstance(resource, str) or not resource.strip() or any(ord(c) < 32 for c in resource):
            raise ValueError("Select a nonempty VISA resource name.")
        return resource.strip()

    def _save(self, resource):
        if self._selection_path is None:
            return
        self._selection_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._selection_path.with_suffix(".tmp")
        with temporary.open("w", encoding="utf-8") as output:
            json.dump({"resource": resource}, output)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, self._selection_path)

    def status(self):
        return {"resources": list(self._resources), "selected_resource": self.selected_resource,
                "selection_supported": self._selectable, "host": socket.gethostname()}

    def instruments(self):
        self._resources = discover_visa_resources(self._manager_factory)
        return self.status()

    def select(self, resource):
        resource = self._validate_resource(resource)
        if not self._selectable and resource != self.selected_resource:
            raise ValueError("This service has a fixed VISA instrument shared with continuous acquisition; change its startup configuration.")
        self._save(resource)
        self.selected_resource = resource
        return self.status()

    def require_selected(self):
        if self.selected_resource is None:
            raise ValueError("No VISA instrument is selected; choose the scope before starting waveform capture.")

    def __call__(self, config):
        self.require_selected()
        return self._factory(config, resource_name=self.selected_resource)

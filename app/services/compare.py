"""Shallow structural diff between two versioned flow snapshots."""
from __future__ import annotations

from typing import Any


def _components(snapshot: dict[str, Any]) -> dict[str, dict[str, dict[str, Any]]]:
    """Flatten a snapshot into ``{component_type: {id: minimal_dict}}``."""
    contents = snapshot.get("flowContents", {})
    out: dict[str, dict[str, dict[str, Any]]] = {
        "processors": {},
        "connections": {},
        "processGroups": {},
        "controllerServices": {},
        "inputPorts": {},
        "outputPorts": {},
        "funnels": {},
        "labels": {},
    }

    def walk(group: dict[str, Any]) -> None:
        for proc in group.get("processors", []) or []:
            out["processors"][proc.get("identifier", "")] = {
                "name": proc.get("name"),
                "type": proc.get("type"),
                "properties": proc.get("properties", {}),
                "scheduling": proc.get("schedulingPeriod"),
            }
        for conn in group.get("connections", []) or []:
            out["connections"][conn.get("identifier", "")] = {
                "name": conn.get("name"),
                "source": conn.get("source", {}).get("name"),
                "destination": conn.get("destination", {}).get("name"),
            }
        for cs in group.get("controllerServices", []) or []:
            out["controllerServices"][cs.get("identifier", "")] = {
                "name": cs.get("name"),
                "type": cs.get("type"),
            }
        for port in group.get("inputPorts", []) or []:
            out["inputPorts"][port.get("identifier", "")] = {"name": port.get("name")}
        for port in group.get("outputPorts", []) or []:
            out["outputPorts"][port.get("identifier", "")] = {"name": port.get("name")}
        for f in group.get("funnels", []) or []:
            out["funnels"][f.get("identifier", "")] = {}
        for label in group.get("labels", []) or []:
            out["labels"][label.get("identifier", "")] = {"value": label.get("value")}
        for child in group.get("processGroups", []) or []:
            out["processGroups"][child.get("identifier", "")] = {"name": child.get("name")}
            walk(child)

    walk(contents)
    return out


def diff_snapshots(a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
    """Return ``{kind: {"added": [...], "removed": [...], "changed": [...]}}``."""
    left = _components(a)
    right = _components(b)
    summary: dict[str, Any] = {}

    for kind in left.keys() | right.keys():
        l = left.get(kind, {})
        r = right.get(kind, {})
        added = [{"id": k, **v} for k, v in r.items() if k not in l]
        removed = [{"id": k, **v} for k, v in l.items() if k not in r]
        changed = []
        for k in l.keys() & r.keys():
            if l[k] != r[k]:
                changed.append({"id": k, "before": l[k], "after": r[k]})
        summary[kind] = {
            "added": added,
            "removed": removed,
            "changed": changed,
            "unchanged": len((l.keys() & r.keys())) - len(changed),
        }
    summary["totals"] = {
        "added": sum(len(v["added"]) for v in summary.values() if isinstance(v, dict)),
        "removed": sum(len(v["removed"]) for v in summary.values() if isinstance(v, dict)),
        "changed": sum(len(v["changed"]) for v in summary.values() if isinstance(v, dict)),
    }
    return summary

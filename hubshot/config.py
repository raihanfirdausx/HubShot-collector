from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any
import re

import yaml

from . import PROPERTY_SLOTS

OBJECTS = {
    "contacts": {"name": ["firstname", "lastname", "email"], "core": ["firstname", "lastname"]},
    "companies": {"name": ["name"], "core": ["name"]},
    "deals": {"name": ["dealname"], "core": ["dealname"]},
}


@dataclass(frozen=True)
class ObjectConfig:
    enabled: bool
    properties: tuple[str, ...]


@dataclass(frozen=True)
class Config:
    portal_id: str | None
    objects: dict[str, ObjectConfig]
    history_months: int = 13
    schedule_time: str = "02:00"
    schedule_timezone: str = "GMT+7"


def _expect_mapping(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be a YAML mapping")
    return value


def load_config(path: str | Path) -> Config:
    config_path = Path(path).expanduser().resolve()
    if not config_path.is_file():
        raise ValueError(f"Configuration file not found: {config_path}")
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    root = _expect_mapping(raw, "configuration")
    if root.get("format_version") != 1:
        raise ValueError("hubshot.config.yml must set format_version: 1")

    history_months = root.get("history_months", 13)
    if history_months != 13:
        raise ValueError("v1 supports a 13 month history window")

    schedule = _expect_mapping(root.get("schedule", {}), "schedule")
    schedule_time = schedule.get("time", "02:00")
    schedule_timezone = schedule.get("timezone", "GMT+7")
    if not isinstance(schedule_time, str) or not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", schedule_time) or int(schedule_time[-2:]) % 5 != 0:
        raise ValueError("schedule.time must be a 24-hour HH:MM value in 5-minute increments")
    if not isinstance(schedule_timezone, str) or not re.fullmatch(r"GMT[+-](?:0?\d|1[0-4])(?::(?:00|15|30|45))?", schedule_timezone):
        raise ValueError("schedule.timezone must be a fixed GMT offset, such as GMT+7 or GMT-3:30")

    object_root = _expect_mapping(root.get("objects"), "objects")
    unknown = sorted(set(object_root) - set(OBJECTS))
    if unknown:
        raise ValueError("Unsupported object type(s): " + ", ".join(unknown))

    parsed: dict[str, ObjectConfig] = {}
    if not object_root:
        raise ValueError("Enable at least one supported object")
    for object_type, raw_object in object_root.items():
        value = _expect_mapping(raw_object, f"objects.{object_type}")
        enabled = value.get("enabled", True)
        if not isinstance(enabled, bool):
            raise ValueError(f"objects.{object_type}.enabled must be true or false")
        properties = value.get("properties", [])
        if not isinstance(properties, list) or any(not isinstance(prop, str) for prop in properties):
            raise ValueError(f"objects.{object_type}.properties must be a list of property names")
        properties = [prop.strip() for prop in properties]
        if any(not prop for prop in properties):
            raise ValueError(f"objects.{object_type}.properties cannot contain empty names")
        if len(set(properties)) != len(properties):
            raise ValueError(f"objects.{object_type}.properties contains duplicates")
        if len(properties) > PROPERTY_SLOTS:
            raise ValueError(f"objects.{object_type} has {len(properties)} flexible properties; maximum is {PROPERTY_SLOTS}")
        reserved = {"id", "record_name", "snapshot_date", "is_deleted", "hs_lastmodifieddate"}
        reserved |= set(OBJECTS[object_type]["core"])
        collision = sorted(set(properties) & reserved)
        if collision:
            raise ValueError(f"objects.{object_type}.properties includes reserved/core fields: {', '.join(collision)}")
        parsed[object_type] = ObjectConfig(enabled=enabled, properties=tuple(properties))

    portal_id = root.get("portal_id")
    if portal_id is not None and (not isinstance(portal_id, str) or not portal_id.strip()):
        raise ValueError("portal_id must be a non-empty string when provided")

    return Config(portal_id=portal_id, objects=parsed, history_months=history_months, schedule_time=schedule_time, schedule_timezone=schedule_timezone)

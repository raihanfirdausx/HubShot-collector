from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
import uuid
from datetime import date, datetime, timezone, timedelta, timedelta
from pathlib import Path
from typing import Any

import yaml

from . import CHECKPOINT_CADENCE, FORMAT_VERSION, HISTORY_MONTHS, MAX_ASSET_BYTES, ROWS_PER_CHUNK, VERSION
from .config import Config, ObjectConfig, load_config
from .github import GitHubClient
from .hubspot import HubSpotClient, HubSpotError, PAGE_SIZE, _timestamp_ms
from .storage import normalize_record, split_and_write

MANIFEST_TAG = "hubshot-manifest"
RUN_BUDGET_SECONDS = 4 * 60 * 60
OVERLAP_MS = 5 * 60 * 1000
GITHUB_TARGET = "main"


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _local_now(config) -> datetime:
    match = __import__('re').fullmatch(r"GMT([+-])(\d{1,2})(?::(\d{2}))?", config.schedule_timezone)
    if not match:
        raise RuntimeError(f"Invalid fixed GMT offset: {config.schedule_timezone}")
    minutes = (int(match.group(2)) * 60 + int(match.group(3) or 0)) * (1 if match.group(1) == '+' else -1)
    return datetime.now(timezone.utc) + timedelta(minutes=minutes)


def _local_now(config) -> datetime:
    import re
    match = re.fullmatch(r"GMT([+-])(\d{1,2})(?::(\d{2}))?", config.schedule_timezone)
    if not match:
        raise RuntimeError(f"Invalid fixed GMT offset: {config.schedule_timezone}")
    minutes = (int(match.group(2)) * 60 + int(match.group(3) or 0)) * (1 if match.group(1) == '+' else -1)
    return datetime.now(timezone.utc) + timedelta(minutes=minutes)


def _month_tag(day: str) -> str:
    return f"hubshot-data-{day[:7]}"


def _empty_manifest(portal_id: str) -> dict[str, Any]:
    return {
        "format_version": FORMAT_VERSION,
        "collector_version": VERSION,
        "portal_id": portal_id,
        "generated_at": _iso(_now()),
        "history_months": HISTORY_MONTHS,
        "checkpoint_cadence": CHECKPOINT_CADENCE,
        "objects": {},
        "lookups": [],
        "runs": [],
        "watermarks": {},
        "baseline_progress": None,
    }


def _load_manifest(github: GitHubClient, release: dict[str, Any], portal_id: str) -> dict[str, Any]:
    current = github.get_release(MANIFEST_TAG) or release
    assets = github.assets(current)
    asset = next((item for item in assets if item.get("name") == "manifest.json"), None)
    if asset is None:
        asset = next((item for item in assets if item.get("name") == "manifest.previous.json"), None)
    if asset is None:
        return _empty_manifest(portal_id)
    try:
        manifest = json.loads(github.download_asset(asset).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("The stored HubShot manifest is invalid; no new snapshot was written") from exc
    if manifest.get("format_version") != FORMAT_VERSION:
        raise RuntimeError(f"Unsupported manifest format version: {manifest.get('format_version')}")
    if str(manifest.get("portal_id")) != portal_id:
        raise RuntimeError("HubSpot portal ID does not match the existing snapshot repository")
    return manifest


def _object_properties(config: ObjectConfig, object_type: str) -> list[str]:
    core = {
        "contacts": ["firstname", "lastname", "email"],
        "companies": ["name"],
        "deals": ["dealname"],
    }[object_type]
    # HubSpot uses different API property names for contacts vs companies/deals;
    # storage normalizes both to the stable HubShot column `hs_lastmodifieddate`.
    modified_property = "lastmodifieddate" if object_type == "contacts" else "hs_lastmodifieddate"
    return list(dict.fromkeys(core + list(config.properties) + [modified_property]))


def _configuration_hash(properties: list[str]) -> str:
    return hashlib.sha256(json.dumps(properties, separators=(",", ":")).encode()).hexdigest()


def _prepare_object_manifest(manifest: dict[str, Any], object_type: str, properties: list[str], day: str) -> bool:
    objects = manifest.setdefault("objects", {})
    entry = objects.setdefault(object_type, {"properties": [], "property_history": {}, "checkpoints": [], "deltas": []})
    old = set(entry.get("properties", []))
    current = set(properties)
    history = entry.setdefault("property_history", {})
    changed = old != current
    for prop in current - old:
        history[prop] = {"tracked_since": day, "tracked_until": None}
    for prop in old - current:
        if prop in history and history[prop].get("tracked_until") is None:
            history[prop]["tracked_until"] = day
    for prop in current & old:
        history.setdefault(prop, {"tracked_since": day, "tracked_until": None})
    entry["properties"] = properties
    return changed


def _manifest_release(github: GitHubClient) -> dict[str, Any]:
    return github.get_or_create_release(MANIFEST_TAG, "HubShot manifest", GITHUB_TARGET)


def _save_manifest(github: GitHubClient, manifest: dict[str, Any], run_id: str) -> None:
    manifest["generated_at"] = _iso(_now())
    github.publish_manifest(_manifest_release(github), manifest, run_id)


def _release_for_day(github: GitHubClient, day: str) -> dict[str, Any]:
    return github.get_or_create_release(_month_tag(day), f"HubShot data {day[:7]}", GITHUB_TARGET)


def _flush_rows(
    github: GitHubClient,
    release: dict[str, Any],
    rows: list[dict[str, str | None]],
    properties: list[str],
    output_dir: Path,
    prefix: str,
    run_id: str,
    next_chunk: int,
) -> tuple[list[dict[str, Any]], int, int]:
    if not rows:
        return [], next_chunk, 0
    local_prefix = f"{prefix}-{run_id}-{next_chunk:04d}"
    paths = split_and_write(rows, properties, output_dir, local_prefix, MAX_ASSET_BYTES)
    uploaded: list[dict[str, Any]] = []
    total = 0
    for path in paths:
        if path.stat().st_size >= MAX_ASSET_BYTES:
            raise RuntimeError("A Parquet asset reached the configured size ceiling")
        asset = github.upload(release, path, path.name, "application/vnd.apache.parquet")
        uploaded.append(asset)
        total += path.stat().st_size
    return uploaded, next_chunk + len(paths), len(rows)


def _checkpoint(github: GitHubClient, hubspot: HubSpotClient, manifest: dict[str, Any], config: Config, object_type: str, day: str, run_id: str, started: float, output_dir: Path) -> bool:
    object_config = config.objects[object_type]
    requested = _object_properties(object_config, object_type)
    state = manifest.get("baseline_progress")
    signature = _configuration_hash(requested)
    if not state or state.get("date") != day or state.get("signatures", {}).get(object_type) != signature:
        state = {"date": day, "started_ms": int(_now().timestamp() * 1000), "signatures": {key: _configuration_hash(_object_properties(value, key)) for key, value in config.objects.items() if value.enabled}, "objects": {}}
        manifest["baseline_progress"] = state
    object_state = state.setdefault("objects", {}).setdefault(object_type, {"after": None, "chunk": 0, "assets": [], "rows": 0, "done": False})
    if object_state.get("done"):
        return True

    release = _release_for_day(github, day)
    buffered: list[dict[str, str | None]] = []
    cursor = object_state.get("after")
    current_after = cursor
    for page in hubspot.list_object_pages(object_type, requested, after=cursor):
        results, next_after = page
        for item in results:
            buffered.append(normalize_record(object_type, item, list(object_config.properties), day))
        current_after = next_after

        if len(buffered) >= ROWS_PER_CHUNK:
            uploaded, next_chunk, rows_written = _flush_rows(github, release, buffered, list(object_config.properties), output_dir, f"v1-checkpoint-{object_type}-{day}", run_id, int(object_state["chunk"]))
            object_state["assets"].extend(asset["name"] for asset in uploaded)
            object_state["chunk"] = next_chunk
            object_state["rows"] += rows_written
            object_state["after"] = current_after
            buffered.clear()
            _save_manifest(github, manifest, run_id)

        if time.monotonic() - started >= RUN_BUDGET_SECONDS:
            if buffered:
                uploaded, next_chunk, rows_written = _flush_rows(github, release, buffered, list(object_config.properties), output_dir, f"v1-checkpoint-{object_type}-{day}", run_id, int(object_state["chunk"]))
                object_state["assets"].extend(asset["name"] for asset in uploaded)
                object_state["chunk"] = next_chunk
                object_state["rows"] += rows_written
                buffered.clear()
            object_state["after"] = current_after
            _save_manifest(github, manifest, run_id)
            return False

        if not next_after:
            break

    if buffered:
        uploaded, next_chunk, rows_written = _flush_rows(github, release, buffered, list(object_config.properties), output_dir, f"v1-checkpoint-{object_type}-{day}", run_id, int(object_state["chunk"]))
        object_state["assets"].extend(asset["name"] for asset in uploaded)
        object_state["chunk"] = next_chunk
        object_state["rows"] += rows_written
    object_state["after"] = None
    object_state["done"] = True
    entry = manifest["objects"][object_type]
    entry["checkpoints"].append({"date": day, "release_tag": release["tag_name"], "assets": object_state["assets"], "row_count": object_state["rows"], "properties": list(object_config.properties)})
    _save_manifest(github, manifest, run_id)
    return True


def _collect_delta(github: GitHubClient, hubspot: HubSpotClient, manifest: dict[str, Any], object_type: str, object_config: ObjectConfig, day: str, now_ms: int, run_id: str, output_dir: Path) -> dict[str, Any]:
    properties = _object_properties(object_config, object_type)
    previous = int(manifest.get("watermarks", {}).get(object_type, max(now_ms - 24 * 60 * 60 * 1000, 0)))
    low_ms = max(0, previous - OVERLAP_MS)
    rows_by_id: dict[str, dict[str, Any]] = {}
    for item in hubspot.search_window(object_type, properties, low_ms, now_ms):
        record_id = str(item.get("id", ""))
        old = rows_by_id.get(record_id)
        if old is None or (_timestamp_ms(item) or 0) >= (_timestamp_ms(old) or 0):
            rows_by_id[record_id] = item
    for item in hubspot.archived_since(object_type, properties, low_ms):
        record_id = str(item.get("id", ""))
        old = rows_by_id.get(record_id)
        if old is None or (_timestamp_ms(item) or 0) >= (_timestamp_ms(old) or 0):
            rows_by_id[record_id] = item

    rows = [
        normalize_record(object_type, item, list(object_config.properties), day, deleted=bool(item.get("archived")))
        for item in rows_by_id.values()
    ]
    release = _release_for_day(github, day)
    prefix = f"v1-delta-{object_type}-{day}"
    uploaded, _, rows_written = _flush_rows(github, release, rows, list(object_config.properties), output_dir, prefix, run_id, 0)
    manifest["objects"][object_type]["deltas"].append({"date": day, "release_tag": release["tag_name"], "assets": [asset["name"] for asset in uploaded], "row_count": rows_written, "properties": list(object_config.properties)})
    manifest.setdefault("watermarks", {})[object_type] = now_ms
    return {"rows": rows_written, "assets": [asset["name"] for asset in uploaded], "from_ms": low_ms, "to_ms": now_ms}


def _collect_lookups(hubspot: HubSpotClient, manifest: dict[str, Any], day: str) -> dict[str, Any]:
    lookups: dict[str, Any] = {"date": day, "portal_id": manifest["portal_id"], "owners": hubspot.owners(), "properties": {}, "pipelines": {}}
    for object_type in ("contacts", "companies", "deals"):
        schemas = hubspot.property_schema(object_type)
        lookups["properties"][object_type] = [
            {"name": item.get("name"), "label": item.get("label"), "type": item.get("type"), "field_type": item.get("fieldType"), "options": [{"value": option.get("value"), "label": option.get("label")} for option in item.get("options", [])]}
            for item in schemas
            if item.get("name") and not item.get("archived", False)
        ]
    lookups["pipelines"]["deals"] = hubspot.pipelines("deals")
    return lookups


def _prune(github: GitHubClient, manifest: dict[str, Any], day: str) -> None:
    today = date.fromisoformat(day)
    month_index = today.year * 12 + today.month - 1 - 12
    keep_year, keep_month_index = divmod(month_index, 12)
    keep_from_month = f"{keep_year:04d}-{keep_month_index + 1:02d}"
    cutoff_month = keep_from_month
    for release in github.releases():
        tag = str(release.get("tag_name", ""))
        if not tag.startswith("hubshot-data-"):
            continue
        month = tag.removeprefix("hubshot-data-")
        if month < keep_from_month:
            github.prune_release(int(release["id"]))

    for object_entry in manifest.get("objects", {}).values():
        object_entry["checkpoints"] = [item for item in object_entry.get("checkpoints", []) if str(item.get("date", ""))[:7] >= keep_from_month]
        object_entry["deltas"] = [item for item in object_entry.get("deltas", []) if str(item.get("date", ""))[:7] >= cutoff_month]
    manifest["lookups"] = [item for item in manifest.get("lookups", []) if str(item.get("date", ""))[:7] >= cutoff_month]
    manifest["runs"] = [item for item in manifest.get("runs", []) if str(item.get("date", ""))[:7] >= cutoff_month]


def main() -> None:
    start = time.monotonic()
    run_id = uuid.uuid4().hex[:10]
    now = _now()
    day = now.date().isoformat()
    config_path = os.environ.get("HUBSHOT_CONFIG_PATH", "hubshot.config.yml")
    manifest: dict[str, Any] | None = None
    github: GitHubClient | None = None
    run: dict[str, Any] | None = None
    try:
        config = load_config(config_path)
        schedule_now = _local_now(config)
        schedule_day = schedule_now.date().isoformat()
        day = schedule_day
        mode = os.environ.get("HUBSHOT_RUN_MODE", "auto").lower()
        if mode == "scheduled" and schedule_now.strftime("%H:%M") != config.schedule_time:
            print(f"HubShot scheduled run skipped: local time {schedule_now.strftime('%H:%M')} does not match configured {config.schedule_time} {config.schedule_timezone}.")
            return
        hubspot = HubSpotClient(os.environ.get("HUBSPOT_SERVICE_KEY") or os.environ.get("HUBSPOT_PRIVATE_APP_TOKEN", ""))
        github = GitHubClient(os.environ.get("GITHUB_REPOSITORY", ""), os.environ.get("GITHUB_TOKEN", ""))
        portal_id = hubspot.portal_id()
        if config.portal_id and config.portal_id != portal_id:
            raise RuntimeError("Configured portal_id does not match the authenticated HubSpot portal")
        manifest_release = _manifest_release(github)
        manifest = _load_manifest(github, manifest_release, portal_id)
        manifest.setdefault("objects", {})
        if mode == "manual":
            manifest["baseline_progress"] = None
            for entry in manifest.get("objects", {}).values():
                entry["checkpoints"] = [item for item in entry.get("checkpoints", []) if item.get("date") != day]
                entry["deltas"] = [item for item in entry.get("deltas", []) if item.get("date") != day]
            manifest["lookups"] = [item for item in manifest.get("lookups", []) if item.get("date") != day]

        changed: dict[str, bool] = {}
        for object_type, object_config in config.objects.items():
            if object_config.enabled:
                previous = manifest.get("objects", {}).get(object_type, {})
                was_enabled = bool(previous.get("enabled", bool(previous.get("checkpoints"))))
                changed[object_type] = _prepare_object_manifest(manifest, object_type, list(object_config.properties), day)
                manifest["objects"][object_type]["enabled"] = True
                changed[object_type] = changed[object_type] or not was_enabled
            else:
                existing = manifest.setdefault("objects", {}).setdefault(object_type, {"properties": [], "property_history": {}, "checkpoints": [], "deltas": []})
                existing["enabled"] = False
        enabled = [name for name, value in config.objects.items() if value.enabled]
        if mode not in {"auto", "baseline", "daily", "manual", "scheduled"}:
            raise RuntimeError("HUBSHOT_RUN_MODE must be auto, baseline, daily, manual, or scheduled")

        progress = manifest.get("baseline_progress")
        signatures = {key: _configuration_hash(_object_properties(value, key)) for key, value in config.objects.items() if value.enabled}
        if progress and progress.get("signatures") != signatures:
            progress = None
            manifest["baseline_progress"] = None
        checkpoint_day = str(progress.get("date")) if progress else day
        need_checkpoint = mode in {"baseline", "manual"} or bool(progress) or any(
            changed.get(name, False) or not any(str(cp.get("date", ""))[:7] == day[:7] for cp in manifest.get("objects", {}).get(name, {}).get("checkpoints", []))
            for name in enabled
        )
        if mode == "daily" and (progress or any(not manifest.get("objects", {}).get(name, {}).get("checkpoints") for name in enabled)):
            raise RuntimeError("A complete baseline is required before daily mode")

        run = {"id": run_id, "date": day, "status": "running", "started_at": _iso(now), "baseline": need_checkpoint, "objects": {}}
        manifest.setdefault("runs", []).append(run)
        _save_manifest(github, manifest, run_id)

        with tempfile.TemporaryDirectory(prefix="hubshot-") as temp:
            output_dir = Path(temp)
            if need_checkpoint:
                for object_type in enabled:
                    complete = _checkpoint(github, hubspot, manifest, config, object_type, checkpoint_day, run_id, start, output_dir)
                    run["objects"][object_type] = {"checkpoint_complete": complete, "rows": manifest["baseline_progress"]["objects"][object_type]["rows"]}
                    if not complete:
                        run["status"] = "partial"
                        run["completed_at"] = _iso(_now())
                        _save_manifest(github, manifest, run_id)
                        print("HubShot checkpoint paused safely; the next scheduled or manual run will resume it.")
                        return
                baseline_started_ms = int((manifest.get("baseline_progress") or {}).get("started_ms", now.timestamp() * 1000))
                manifest["baseline_progress"] = None
                for object_type in enabled:
                    manifest.setdefault("watermarks", {}).setdefault(object_type, baseline_started_ms)
                now_ms = int(now.timestamp() * 1000)
                for object_type in enabled:
                    delta = _collect_delta(github, hubspot, manifest, object_type, config.objects[object_type], day, now_ms, run_id, output_dir)
                    run["objects"][object_type]["catchup_delta"] = delta
            else:
                now_ms = int(now.timestamp() * 1000)
                for object_type in enabled:
                    run["objects"][object_type] = _collect_delta(github, hubspot, manifest, object_type, config.objects[object_type], day, now_ms, run_id, output_dir)

            lookups = _collect_lookups(hubspot, manifest, day)
            lookup_release = _release_for_day(github, day)
            lookup_name = f"v1-lookups-{day}-{run_id}.json"
            lookup_body = json.dumps(lookups, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            github.upload_bytes(lookup_release, lookup_body, lookup_name, "application/json")
            manifest.setdefault("lookups", []).append({"date": day, "release_tag": lookup_release["tag_name"], "asset": lookup_name})
            run["status"] = "success"
            run["completed_at"] = _iso(_now())
            run["elapsed_seconds"] = round(time.monotonic() - start, 2)
            _prune(github, manifest, day)
            _save_manifest(github, manifest, run_id)
            github.publish_browser_data(manifest)
        print(f"HubShot run completed: {day}; objects={','.join(enabled)}; status=success")
    except Exception as exc:
        # Errors are deliberately summarized without exception bodies or request data.
        print(f"HubShot run failed: {type(exc).__name__}: {str(exc)[:240]}")
        if manifest is not None and github is not None and run is not None:
            run["status"] = "failed"
            run["completed_at"] = _iso(_now())
            try:
                _save_manifest(github, manifest, run_id)
            except Exception:
                print("Could not update the manifest with this failed run status.")
        raise


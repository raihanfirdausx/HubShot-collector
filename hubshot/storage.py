from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq


TECHNICAL_COLUMNS = ["id", "record_name", "snapshot_date", "is_deleted", "hs_lastmodifieddate"]


def _string_value(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _modified_ms(item: dict[str, Any], *, deleted: bool) -> str | None:
    values = item.get("properties") or {}
    value = item.get("archivedAt") if deleted else values.get("lastmodifieddate") or values.get("hs_lastmodifieddate") or item.get("updatedAt")
    if value is None:
        return None
    try:
        number = int(float(value))
        return str(number if number > 10**11 else number * 1000)
    except (ValueError, TypeError):
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            parsed = parsed.replace(tzinfo=parsed.tzinfo or timezone.utc)
            return str(int(parsed.timestamp() * 1000))
        except (ValueError, TypeError):
            return _string_value(value)


def normalize_record(object_type: str, item: dict[str, Any], properties: list[str], snapshot_date: str, *, deleted: bool = False) -> dict[str, str | None]:
    values = item.get("properties") or {}
    record_id = str(item.get("id") or "")
    if object_type == "contacts":
        first = (values.get("firstname") or "").strip()
        last = (values.get("lastname") or "").strip()
        record_name = " ".join(part for part in (first, last) if part).strip() or values.get("email") or ""
    elif object_type == "companies":
        record_name = values.get("name") or ""
    else:
        record_name = values.get("dealname") or ""

    row: dict[str, str | None] = {
        "id": record_id,
        "record_name": str(record_name),
        "snapshot_date": snapshot_date,
        "is_deleted": "true" if deleted else "false",
        "hs_lastmodifieddate": _modified_ms(item, deleted=deleted),
    }
    for prop in properties:
        row[prop] = _string_value(values.get(prop))
    return row


def write_parquet(path: Path, rows: list[dict[str, str | None]], properties: list[str]) -> int:
    columns = TECHNICAL_COLUMNS + [prop for prop in properties if prop not in TECHNICAL_COLUMNS]
    schema = pa.schema([(name, pa.string()) for name in columns])
    table = pa.Table.from_pylist(rows, schema=schema)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path, compression="zstd", version="1.0", row_group_size=min(max(len(rows), 1), 50_000), write_statistics=False)
    return path.stat().st_size


def split_and_write(rows: list[dict[str, str | None]], properties: list[str], output_dir: Path, name_prefix: str, max_bytes: int, next_index: int = 0) -> list[Path]:
    if not rows:
        return []
    path = output_dir / f"{name_prefix}-{next_index:04d}.parquet"
    size = write_parquet(path, rows, properties)
    if size <= max_bytes:
        return [path]
    path.unlink(missing_ok=True)
    if len(rows) <= 1:
        raise ValueError("A single row exceeds the configured Parquet asset target; reduce property payload size")
    mid = len(rows) // 2
    left = split_and_write(rows[:mid], properties, output_dir, name_prefix, max_bytes, next_index)
    right = split_and_write(rows[mid:], properties, output_dir, name_prefix, max_bytes, next_index + len(left))
    return left + right

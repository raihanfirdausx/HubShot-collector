from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Iterator

import requests

API = "https://api.hubapi.com"
SEARCH_RESULT_CAP = 10_000
PAGE_SIZE = 100
LAST_MODIFIED_PROPERTY = {
    "contacts": "lastmodifieddate",
    "companies": "hs_lastmodifieddate",
    "deals": "hs_lastmodifieddate",
}


class HubSpotError(RuntimeError):
    pass


class HubSpotClient:
    def __init__(self, token: str, timeout: int = 60) -> None:
        if not token:
            raise ValueError("HUBSPOT_SERVICE_KEY is required")
        self._session = requests.Session()
        self._session.headers.update({
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": "HubShot-Collector/1.0",
        })
        self.timeout = timeout

    def _request(self, method: str, path: str, *, params: dict[str, Any] | None = None, json_body: dict[str, Any] | None = None) -> dict[str, Any]:
        url = f"{API}{path}"
        for attempt in range(6):
            try:
                response = self._session.request(method, url, params=params, json=json_body, timeout=self.timeout)
            except requests.RequestException as exc:
                if attempt == 5:
                    raise HubSpotError(f"HubSpot network request failed for {path}: {type(exc).__name__}") from None
                time.sleep(min(2 ** attempt, 30))
                continue

            if response.status_code == 429 or response.status_code >= 500:
                if attempt == 5:
                    raise HubSpotError(f"HubSpot returned HTTP {response.status_code} for {path} after retries")
                retry_after = response.headers.get("Retry-After")
                try:
                    delay = float(retry_after) if retry_after else min(2 ** attempt, 30)
                except ValueError:
                    delay = min(2 ** attempt, 30)
                time.sleep(min(max(delay, 0.5), 60))
                continue

            if not response.ok:
                # For this read-only request, expose only HubSpot validation category/code/message;
                # never log response context or CRM record values.
                detail = ""
                try:
                    payload = response.json()
                    parts = []
                    category = payload.get("category")
                    if isinstance(category, str):
                        parts.append(category)
                    message = payload.get("message")
                    if isinstance(message, str):
                        parts.append(message[:240])
                    errors = payload.get("errors")
                    if isinstance(errors, list):
                        codes = [item.get("code") for item in errors if isinstance(item, dict) and isinstance(item.get("code"), str)]
                        if codes:
                            parts.append("codes=" + ",".join(codes[:5]))
                    if parts:
                        detail = " (" + "; ".join(parts) + ")"
                except (ValueError, AttributeError):
                    pass
                raise HubSpotError(f"HubSpot returned HTTP {response.status_code} for {path}{detail}")
            try:
                return response.json()
            except ValueError:
                raise HubSpotError(f"HubSpot returned invalid JSON for {path}") from None
        raise HubSpotError(f"HubSpot request failed for {path}")

    def portal_id(self) -> str:
        data = self._request("GET", "/account-info/v3/details")
        value = data.get("portalId")
        if value is None:
            raise HubSpotError("HubSpot account details did not include portalId")
        return str(value)

    def list_objects(self, object_type: str, properties: list[str], *, archived: bool = False) -> Iterator[dict[str, Any]]:
        after: str | None = None
        while True:
            params: dict[str, Any] = {"limit": PAGE_SIZE, "properties": ",".join(properties), "archived": str(archived).lower()}
            if after:
                params["after"] = after
            page = self._request("GET", f"/crm/v3/objects/{object_type}", params=params)
            yield from page.get("results", [])
            after = (page.get("paging") or {}).get("next", {}).get("after")
            if not after:
                break

    def list_object_pages(self, object_type: str, properties: list[str], *, after: str | None = None) -> Iterator[tuple[list[dict[str, Any]], str | None]]:
        """Yield one page and its next cursor so baseline progress can be resumed."""
        if not isinstance(properties, (list, tuple)) or any(not isinstance(prop, str) or not prop for prop in properties):
            raise HubSpotError(
                f"Internal collector error: invalid property selection for {object_type} "
                f"(received {type(properties).__name__})"
            )
        cursor = after
        while True:
            params: dict[str, Any] = {"limit": PAGE_SIZE, "properties": ",".join(properties), "archived": "false"}
            if cursor:
                params["after"] = cursor
            page = self._request("GET", f"/crm/v3/objects/{object_type}", params=params)
            results = page.get("results", [])
            next_cursor = (page.get("paging") or {}).get("next", {}).get("after")
            yield results, str(next_cursor) if next_cursor else None
            if not next_cursor:
                return
            cursor = str(next_cursor)

    def search_window(self, object_type: str, properties: list[str], low_ms: int, high_ms: int) -> list[dict[str, Any]]:
        """Search an inclusive timestamp range, subdividing any range above HubSpot's query cap."""
        if low_ms > high_ms:
            return []
        rows: dict[str, dict[str, Any]] = {}
        after: str | None = None
        body: dict[str, Any] = {
            "filterGroups": [{"filters": [{
                "propertyName": LAST_MODIFIED_PROPERTY[object_type],
                "operator": "BETWEEN",
                "value": str(low_ms),
                "highValue": str(high_ms),
            }]}],
            "properties": properties,
            "limit": PAGE_SIZE,
        }
        while True:
            request_body = dict(body)
            if after:
                request_body["after"] = after
            page = self._request("POST", f"/crm/v3/objects/{object_type}/search", json_body=request_body)
            for item in page.get("results", []):
                rows[str(item.get("id", ""))] = item
            total = int(page.get("total", 0))
            next_after = (page.get("paging") or {}).get("next", {}).get("after")
            if total >= SEARCH_RESULT_CAP:
                break
            if not next_after:
                return list(rows.values())
            after = str(next_after)

        if high_ms - low_ms <= 1:
            raise HubSpotError(f"Search window for {object_type} still reaches the 10,000-result cap at 1ms resolution")
        mid = (low_ms + high_ms) // 2
        combined: dict[str, dict[str, Any]] = {}
        for item in self.search_window(object_type, properties, low_ms, mid):
            combined[str(item.get("id", ""))] = item
        for item in self.search_window(object_type, properties, mid, high_ms):
            record_id = str(item.get("id", ""))
            previous = combined.get(record_id)
            if previous is None or _last_modified(item) >= _last_modified(previous):
                combined[record_id] = item
        return list(combined.values())

    def archived_since(self, object_type: str, properties: list[str], after_ms: int) -> Iterator[dict[str, Any]]:
        for item in self.list_objects(object_type, properties, archived=True):
            archived_at = _timestamp_ms(item.get("archivedAt"))
            if archived_at is not None and archived_at >= after_ms:
                yield item

    def property_schema(self, object_type: str) -> list[dict[str, Any]]:
        data = self._request("GET", f"/crm/v3/properties/{object_type}")
        return data.get("results", [])

    def pipelines(self, object_type: str) -> list[dict[str, Any]]:
        data = self._request("GET", f"/crm/v3/pipelines/{object_type}")
        return data.get("results", [])

    def owners(self) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        after: str | None = None
        while True:
            params: dict[str, Any] = {"limit": PAGE_SIZE}
            if after:
                params["after"] = after
            page = self._request("GET", "/crm/v3/owners/", params=params)
            result.extend(page.get("results", []))
            after = (page.get("paging") or {}).get("next", {}).get("after")
            if not after:
                return result


def _timestamp_ms(item: dict[str, Any] | str | int | float | None) -> int | None:
    if item is None:
        return None
    if isinstance(item, dict):
        properties = item.get("properties", {})
        value = (item.get("archivedAt") or properties.get("lastmodifieddate")
                 or properties.get("hs_lastmodifieddate") or item.get("updatedAt"))
    else:
        value = item
    try:
        if value is None:
            return None
        try:
            number = int(float(value))
            return number if number > 10**11 else number * 1000
        except (ValueError, TypeError):
            stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            return int(stamp.replace(tzinfo=stamp.tzinfo or timezone.utc).timestamp() * 1000)
    except (ValueError, TypeError):
        return None


def _last_modified(item: dict[str, Any]) -> int:
    return _timestamp_ms(item) or 0

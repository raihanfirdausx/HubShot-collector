from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote

import requests

API = "https://api.github.com"
API_VERSION = "2022-11-28"


class GitHubError(RuntimeError):
    pass


class GitHubClient:
    def __init__(self, repository: str, token: str) -> None:
        if not repository or "/" not in repository:
            raise ValueError("GITHUB_REPOSITORY must be owner/repo")
        if not token:
            raise ValueError("GITHUB_TOKEN is required")
        self.repository = repository
        self.owner, self.repo = repository.split("/", 1)
        self._session = requests.Session()
        self._session.headers.update({
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": API_VERSION,
            "User-Agent": "HubShot-Collector/1.0",
        })

    def _request(self, method: str, path: str, *, json_body: Any = None, raw: bytes | None = None, content_type: str | None = None, accept: str | None = None, allow_404: bool = False) -> requests.Response | None:
        url = path if path.startswith("https://") else f"{API}{path}"
        headers: dict[str, str] = {}
        if content_type:
            headers["Content-Type"] = content_type
        if accept:
            headers["Accept"] = accept
        for attempt in range(6):
            try:
                response = self._session.request(method, url, json=json_body, data=raw, headers=headers or None, timeout=120)
            except requests.RequestException as exc:
                if attempt == 5:
                    raise GitHubError(f"GitHub request failed for {path}: {type(exc).__name__}") from None
                time.sleep(min(2 ** attempt, 30))
                continue
            if allow_404 and response.status_code == 404:
                return None
            if response.status_code == 429 or response.status_code >= 500:
                if attempt == 5:
                    raise GitHubError(f"GitHub returned HTTP {response.status_code} for {path} after retries")
                delay = response.headers.get("Retry-After")
                try:
                    seconds = float(delay) if delay else min(2 ** attempt, 30)
                except ValueError:
                    seconds = min(2 ** attempt, 30)
                time.sleep(min(max(seconds, 0.5), 60))
                continue
            if not response.ok:
                raise GitHubError(f"GitHub returned HTTP {response.status_code} for {path}")
            return response
        raise GitHubError(f"GitHub request failed for {path}")

    def _repo_path(self, suffix: str) -> str:
        return f"/repos/{quote(self.owner, safe='')}/{quote(self.repo, safe='')}{suffix}"

    def get_release(self, tag: str) -> dict[str, Any] | None:
        response = self._request("GET", self._repo_path(f"/releases/tags/{quote(tag, safe='')}"), allow_404=True)
        return response.json() if response is not None else None

    def get_or_create_release(self, tag: str, name: str, target: str = "main") -> dict[str, Any]:
        release = self.get_release(tag)
        if release:
            return release
        response = self._request("POST", self._repo_path("/releases"), json_body={
            "tag_name": tag,
            "target_commitish": target,
            "name": name,
            "body": "HubShot private data assets. Keep this repository private.",
            "draft": False,
            "prerelease": False,
            "generate_release_notes": False,
        })
        assert response is not None
        return response.json()

    def releases(self) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        page = 1
        while True:
            response = self._request("GET", self._repo_path(f"/releases?per_page=100&page={page}"))
            assert response is not None
            values = response.json()
            result.extend(values)
            if len(values) < 100:
                return result
            page += 1

    def upload(self, release: dict[str, Any], path: Path, asset_name: str, content_type: str) -> dict[str, Any]:
        template = str(release.get("upload_url", "")).split("{", 1)[0]
        if not template:
            raise GitHubError("GitHub release response did not include upload_url")
        url = f"{template}?name={quote(asset_name, safe='')}"
        response = self._request("POST", url, raw=path.read_bytes(), content_type=content_type)
        assert response is not None
        return response.json()

    def upload_bytes(self, release: dict[str, Any], body: bytes, asset_name: str, content_type: str) -> dict[str, Any]:
        template = str(release.get("upload_url", "")).split("{", 1)[0]
        if not template:
            raise GitHubError("GitHub release response did not include upload_url")
        url = f"{template}?name={quote(asset_name, safe='')}"
        response = self._request("POST", url, raw=body, content_type=content_type)
        assert response is not None
        return response.json()

    def download_asset(self, asset: dict[str, Any]) -> bytes:
        response = self._request("GET", f"/repos/{self.owner}/{self.repo}/releases/assets/{asset['id']}", accept="application/octet-stream")
        assert response is not None
        if response.status_code == 302:
            raise GitHubError("Unexpected redirect: download client did not follow GitHub asset redirect")
        return response.content

    def assets(self, release: dict[str, Any]) -> list[dict[str, Any]]:
        return list(release.get("assets") or [])

    def delete_asset(self, asset_id: int) -> None:
        self._request("DELETE", self._repo_path(f"/releases/assets/{asset_id}"))

    def rename_asset(self, asset_id: int, name: str) -> dict[str, Any]:
        response = self._request("PATCH", self._repo_path(f"/releases/assets/{asset_id}"), json_body={"name": name})
        assert response is not None
        return response.json()

    def publish_manifest(self, release: dict[str, Any], manifest: dict[str, Any], run_id: str) -> None:
        """Upload first, then swap names while keeping one recoverable previous manifest."""
        encoded = json.dumps(manifest, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        temp_name = f"manifest-{run_id}.tmp.json"
        backup_name = "manifest.previous.json"
        self.upload_bytes(release, encoded, temp_name, "application/json")
        current = self.get_release(str(release["tag_name"])) or release
        found = {asset.get("name"): asset for asset in self.assets(current)}
        old = found.get("manifest.json")
        previous = found.get(backup_name)
        temporary = found.get(temp_name)
        if previous:
            self.delete_asset(int(previous["id"]))
        if old:
            old = self.rename_asset(int(old["id"]), backup_name)
        try:
            if not temporary:
                current = self.get_release(str(release["tag_name"])) or release
                temporary = next((a for a in self.assets(current) if a.get("name") == temp_name), None)
            if not temporary:
                raise GitHubError("Temporary manifest asset was not visible after upload")
            self.rename_asset(int(temporary["id"]), "manifest.json")
        except Exception:
            # Keep the old manifest if the swap did not complete; best-effort recovery only.
            current = self.get_release(str(release["tag_name"])) or release
            current_assets = {asset.get("name"): asset for asset in self.assets(current)}
            candidate = current_assets.get(backup_name)
            if candidate and "manifest.json" not in current_assets:
                try:
                    self.rename_asset(int(candidate["id"]), "manifest.json")
                except Exception:
                    pass
            raise

    def prune_release(self, release_id: int) -> None:
        self._request("DELETE", self._repo_path(f"/releases/{release_id}"))

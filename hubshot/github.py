from __future__ import annotations

import json
import base64
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote

import requests

API = "https://api.github.com"
API_VERSION = "2022-11-28"
DATA_BRANCH = "hubshot-data"
GIT_BLOB_CHUNK_BYTES = 8 * 1024 * 1024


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

    def publish_browser_data(self, manifest: dict[str, Any]) -> None:
        """Mirror the active 13-month data window to a browser-readable Git tree.

        GitHub's API origin supports browser CORS, unlike the release-asset CDN.
        A parentless rolling commit avoids keeping each daily data tree in Git history.
        """
        old_tree: dict[str, str] = {}
        old_index: dict[str, dict[str, Any]] = {}
        release_cache: dict[str, dict[str, Any]] = {}
        ref_path = self._repo_path(f"/git/ref/heads/{DATA_BRANCH}")
        ref = self._request("GET", ref_path, allow_404=True)
        if ref is not None:
            commit_sha = ref.json()["object"]["sha"]
            commit_response = self._request("GET", self._repo_path(f"/git/commits/{commit_sha}"))
            assert commit_response is not None
            tree_sha = commit_response.json()["tree"]["sha"]
            tree_response = self._request("GET", self._repo_path(f"/git/trees/{tree_sha}?recursive=1"))
            assert tree_response is not None
            tree_data = tree_response.json()
            if tree_data.get("truncated"):
                raise GitHubError("The HubShot data branch is too large to index safely")
            old_tree = {item["path"]: item["sha"] for item in tree_data.get("tree", []) if item.get("type") == "blob"}
            index_sha = old_tree.get("asset-index.json")
            if index_sha:
                blob_response = self._request("GET", self._repo_path(f"/git/blobs/{index_sha}"))
                assert blob_response is not None
                blob = blob_response.json()
                old_index = json.loads(base64.b64decode(blob["content"]).decode("utf-8"))

        old_shas = set(old_tree.values())
        next_index: dict[str, dict[str, Any]] = {}
        tree_entries: list[dict[str, str]] = []
        for tag, name in _manifest_assets(manifest):
            key = f"{tag}/{name}"
            existing = old_index.get(key)
            if existing and all(sha in old_shas for sha in existing.get("chunks", [])):
                chunks = list(existing["chunks"])
                size = int(existing.get("size", 0))
            else:
                if tag not in release_cache:
                    release = self.get_release(tag)
                    if release:
                        release_cache[tag] = release
                release = release_cache.get(tag)
                if not release:
                    raise GitHubError(f"Cannot mirror missing data release {tag}")
                asset = next((item for item in self.assets(release) if item.get("name") == name), None)
                if not asset:
                    raise GitHubError(f"Cannot mirror missing release asset {name}")
                content = self.download_asset(asset)
                chunks = []
                for offset in range(0, len(content), GIT_BLOB_CHUNK_BYTES):
                    raw = content[offset:offset + GIT_BLOB_CHUNK_BYTES]
                    response = self._request("POST", self._repo_path("/git/blobs"), json_body={
                        "content": base64.b64encode(raw).decode("ascii"),
                        "encoding": "base64",
                    })
                    assert response is not None
                    chunks.append(response.json()["sha"])
                size = len(content)
            next_index[key] = {"chunks": chunks, "size": size}
            for number, sha in enumerate(chunks):
                tree_entries.append({
                    "path": f"assets/{tag}/{name}/{number:06d}",
                    "mode": "100644",
                    "type": "blob",
                    "sha": sha,
                })

        manifest_bytes = json.dumps(manifest, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        response = self._request("POST", self._repo_path("/git/blobs"), json_body={
            "content": base64.b64encode(manifest_bytes).decode("ascii"),
            "encoding": "base64",
        })
        assert response is not None
        manifest_sha = response.json()["sha"]
        tree_entries.append({"path": "manifest.json", "mode": "100644", "type": "blob", "sha": manifest_sha})

        index_bytes = json.dumps(next_index, separators=(",", ":")).encode("utf-8")
        response = self._request("POST", self._repo_path("/git/blobs"), json_body={
            "content": base64.b64encode(index_bytes).decode("ascii"),
            "encoding": "base64",
        })
        assert response is not None
        index_sha = response.json()["sha"]
        tree_entries.append({"path": "asset-index.json", "mode": "100644", "type": "blob", "sha": index_sha})

        response = self._request("POST", self._repo_path("/git/trees"), json_body={"tree": tree_entries})
        assert response is not None
        new_tree_sha = response.json()["sha"]
        response = self._request("POST", self._repo_path("/git/commits"), json_body={
            "message": "Publish HubShot browser data",
            "tree": new_tree_sha,
            "parents": [],
        })
        assert response is not None
        new_commit_sha = response.json()["sha"]
        if ref is None:
            self._request("POST", self._repo_path("/git/refs"), json_body={"ref": f"refs/heads/{DATA_BRANCH}", "sha": new_commit_sha})
        else:
            self._request("PATCH", self._repo_path(f"/git/refs/heads/{DATA_BRANCH}"), json_body={"sha": new_commit_sha, "force": True})


def _manifest_assets(manifest: dict[str, Any]) -> list[tuple[str, str]]:
    assets: set[tuple[str, str]] = set()
    for entry in manifest.get("objects", {}).values():
        for reference in [*entry.get("checkpoints", []), *entry.get("deltas", [])]:
            tag = str(reference.get("release_tag", ""))
            for name in reference.get("assets", []):
                assets.add((tag, str(name)))
    for reference in manifest.get("lookups", []):
        assets.add((str(reference.get("release_tag", "")), str(reference.get("asset", ""))))
    return sorted((tag, name) for tag, name in assets if tag and name)


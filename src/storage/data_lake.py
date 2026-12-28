"""Local S3 Data Lake simulator implementing zones, immutability, versioning, manifests, and encryption metadata."""

from __future__ import annotations

import hashlib
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.common.config import load_pipeline_config, resolve_repo_path
from src.storage.iam_simulator import IAMPolicySimulator, PermissionDeniedError


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


class LocalS3Lake:
    """Filesystem mirror of an Amazon S3 data lake with zone isolation and IAM enforcement."""

    def __init__(
        self,
        root: Path | None = None,
        config: dict[str, Any] | None = None,
        iam_simulator: IAMPolicySimulator | None = None,
    ) -> None:
        self.config = config or load_pipeline_config()
        storage_cfg = self.config["storage"]
        self.bucket_name: str = self.config["project"]["bucket_name"]
        self.root: Path = Path(root) if root else resolve_repo_path(storage_cfg["local_root"])
        self.zones: dict[str, str] = storage_cfg["zones"]
        self.versioning_enabled: bool = bool(storage_cfg.get("versioning_enabled", True))
        self.encryption_at_rest: str = str(storage_cfg.get("encryption_at_rest", "aws:kms"))
        self.block_public_access: bool = bool(storage_cfg.get("block_public_access", True))
        self.kms_key_alias: str = self.config["project"].get("kms_key_alias", "alias/metromart-datalake-kms")
        self.iam = iam_simulator or IAMPolicySimulator()
        self.manifest_path = self.root / self.zones["metadata"] / "manifest.jsonl"
        self.versions_dir = self.root / self.zones["metadata"] / "object_versions"
        self.ensure_layout()

    def ensure_layout(self) -> dict[str, str]:
        paths: dict[str, str] = {}
        for zone_name, prefix in self.zones.items():
            zone_dir = self.root / prefix
            zone_dir.mkdir(parents=True, exist_ok=True)
            paths[zone_name] = str(zone_dir)
        self.versions_dir.mkdir(parents=True, exist_ok=True)
        (self.root / self.zones["analytics"] / "athena-results").mkdir(parents=True, exist_ok=True)
        (self.root / self.zones["analytics"] / "reports").mkdir(parents=True, exist_ok=True)
        return paths

    def _check_access(self, role: str, action: str, key: str) -> None:
        decision = self.iam.evaluate(role=role, action=action, object_key=key)
        if not decision["allowed"]:
            raise PermissionDeniedError(
                f"Access denied: role={role} action={action} key={key} reason={decision['reason']}"
            )

    def _key_to_path(self, key: str) -> Path:
        clean_key = key.lstrip("/").replace("\\", "/")
        return self.root / Path(clean_key)

    def _archive_previous_version(self, key: str, existing_path: Path) -> str | None:
        if not self.versioning_enabled or not existing_path.exists():
            return None
        prev_hash = sha256_file(existing_path)[:12]
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        ver_id = f"v-{ts}-{prev_hash}"
        ver_path = self.versions_dir / f"{key.replace('/', '__')}__{ver_id}"
        ver_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(existing_path, ver_path)
        return ver_id

    def put_file(
        self,
        local_src: Path,
        key: str,
        role: str = "ingestion",
        source: str = "unknown",
        run_id: str = "manual",
        allow_overwrite_raw: bool = False,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        clean_key = key.lstrip("/").replace("\\", "/")
        self._check_access(role=role, action="s3:PutObject", key=clean_key)

        dest = self._key_to_path(clean_key)
        if clean_key.startswith(f"{self.zones['raw']}/") and dest.exists() and not allow_overwrite_raw:
            raise FileExistsError(f"Immutable raw zone forbids overwriting existing object: {clean_key}")

        previous_version_id = self._archive_previous_version(clean_key, dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(local_src, dest)

        checksum = sha256_file(dest)
        size_bytes = dest.stat().st_size
        version_id = f"v-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}-{checksum[:10]}"
        entry = {
            "bucket": self.bucket_name,
            "key": clean_key,
            "s3_uri": f"s3://{self.bucket_name}/{clean_key}",
            "source": source,
            "run_id": run_id,
            "role": role,
            "arrival_time": datetime.now(timezone.utc).isoformat(),
            "size_bytes": size_bytes,
            "sha256": checksum,
            "version_id": version_id,
            "previous_version_id": previous_version_id,
            "encryption": self.encryption_at_rest,
            "kms_key_alias": self.kms_key_alias,
            "public_access_blocked": self.block_public_access,
            "metadata": metadata or {},
        }
        self._append_manifest(entry)
        return entry

    def put_bytes(
        self,
        payload: bytes,
        key: str,
        role: str = "ingestion",
        source: str = "unknown",
        run_id: str = "manual",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        clean_key = key.lstrip("/").replace("\\", "/")
        self._check_access(role=role, action="s3:PutObject", key=clean_key)
        dest = self._key_to_path(clean_key)
        if clean_key.startswith(f"{self.zones['raw']}/") and dest.exists():
            raise FileExistsError(f"Immutable raw zone forbids overwriting existing object: {clean_key}")

        previous_version_id = self._archive_previous_version(clean_key, dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(payload)
        checksum = sha256_bytes(payload)
        version_id = f"v-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}-{checksum[:10]}"
        entry = {
            "bucket": self.bucket_name,
            "key": clean_key,
            "s3_uri": f"s3://{self.bucket_name}/{clean_key}",
            "source": source,
            "run_id": run_id,
            "role": role,
            "arrival_time": datetime.now(timezone.utc).isoformat(),
            "size_bytes": len(payload),
            "sha256": checksum,
            "version_id": version_id,
            "previous_version_id": previous_version_id,
            "encryption": self.encryption_at_rest,
            "kms_key_alias": self.kms_key_alias,
            "public_access_blocked": self.block_public_access,
            "metadata": metadata or {},
        }
        self._append_manifest(entry)
        return entry

    def get_bytes(self, key: str, role: str = "analytics_readonly") -> bytes:
        clean_key = key.lstrip("/").replace("\\", "/")
        self._check_access(role=role, action="s3:GetObject", key=clean_key)
        path = self._key_to_path(clean_key)
        if not path.exists():
            raise FileNotFoundError(f"Object not found in lake: {clean_key}")
        return path.read_bytes()

    def delete_object(self, key: str, role: str) -> None:
        clean_key = key.lstrip("/").replace("\\", "/")
        self._check_access(role=role, action="s3:DeleteObject", key=clean_key)
        path = self._key_to_path(clean_key)
        if path.exists():
            self._archive_previous_version(clean_key, path)
            path.unlink()

    def list_objects(self, prefix: str = "", role: str = "transformation") -> list[dict[str, Any]]:
        clean_prefix = prefix.lstrip("/").replace("\\", "/")
        probe_key = clean_prefix if clean_prefix.endswith("/") else f"{clean_prefix}/"
        if clean_prefix and role == "analytics_readonly":
            self._check_access(role=role, action="s3:ListBucket", key=probe_key)
        base = self.root / Path(clean_prefix) if clean_prefix else self.root
        if not base.exists():
            return []
        files = [base] if base.is_file() else sorted(p for p in base.rglob("*") if p.is_file())
        out: list[dict[str, Any]] = []
        for f in files:
            rel_key = f.relative_to(self.root).as_posix()
            out.append({"key": rel_key, "size_bytes": f.stat().st_size, "path": str(f)})
        return out

    def _append_manifest(self, entry: dict[str, Any]) -> None:
        self.manifest_path.parent.mkdir(parents=True, exist_ok=True)
        with self.manifest_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry) + "\n")

    def read_manifest(self) -> list[dict[str, Any]]:
        if not self.manifest_path.exists():
            return []
        entries: list[dict[str, Any]] = []
        with self.manifest_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    entries.append(json.loads(line))
        return entries

    def zone_summary(self) -> dict[str, dict[str, Any]]:
        summary: dict[str, dict[str, Any]] = {}
        for zone_name, prefix in self.zones.items():
            zone_path = self.root / prefix
            if not zone_path.exists():
                summary[zone_name] = {"file_count": 0, "total_bytes": 0}
                continue
            files = [p for p in zone_path.rglob("*") if p.is_file()]
            summary[zone_name] = {
                "file_count": len(files),
                "total_bytes": sum(p.stat().st_size for p in files),
            }
        return summary

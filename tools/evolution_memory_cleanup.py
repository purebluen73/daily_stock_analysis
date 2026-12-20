"""Audit and safely clean the runtime evolution-memory state.

The production state files are intentionally untracked and may live outside the
repository.  This module never discovers a production directory, reads runtime
configuration, or changes the freeze switch.  Callers must provide an explicit
base directory.  The command is read-only unless ``--apply`` is supplied.

The cleanup policy follows the S2-D evidence record:

* ``pattern_library.json`` and ``stock_memory.json`` have no trustworthy
  provenance.  Existing files are backed up and reset to ``{}``.
* ``llm_calibration.json``, ``report_strategy_context.json`` and
  ``rotation_pool_b.json`` are backed up and isolated as quarantine files.
* ``concept_db.json`` and ``data/theme_registry.json`` are deliberately outside
  this tool's scope.  They belong to the S2-A/S2-B concept-ledger cleanup.

All mutations are recorded in a manifest.  Rollback refuses to overwrite a
file that changed after cleanup unless the caller explicitly uses ``force``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping


TOOL_VERSION = "1"
TARGETS: tuple[tuple[str, str, str], ...] = (
    (
        "data/pattern_library.json",
        "reset_empty",
        "historical pattern observations have no trustworthy provenance",
    ),
    (
        "data/stock_memory.json",
        "reset_empty",
        "trap-prone and last-call feedback was accumulated under a polluted attribution path",
    ),
    (
        "data/llm_calibration.json",
        "quarantine",
        "calibration mixes the polluted period and lacks a verified settled-outcome ledger",
    ),
    (
        "data/report_strategy_context.json",
        "quarantine",
        "historical report context can feed polluted decisions back into the live chain",
    ),
    (
        "data/rotation_pool_b.json",
        "quarantine",
        "rotation-pool age is not propagated and the state is disconnected from a verified consumer",
    ),
)


@dataclass(frozen=True)
class Assessment:
    relative_path: str
    action: str
    reason: str
    exists: bool
    readable_json: bool | None
    status: str
    sha256: str | None
    detail: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "relative_path": self.relative_path,
            "action": self.action,
            "reason": self.reason,
            "exists": self.exists,
            "readable_json": self.readable_json,
            "status": self.status,
            "sha256": self.sha256,
            "detail": self.detail,
        }


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _safe_target(base_dir: Path, relative_path: str) -> Path:
    base = base_dir.resolve()
    target = (base / relative_path).resolve()
    if target != base and base not in target.parents:
        raise ValueError(f"target escapes base directory: {relative_path}")
    return target


def _read_json_status(path: Path) -> tuple[bool | None, str | None]:
    try:
        with path.open("r", encoding="utf-8") as handle:
            json.load(handle)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return False, f"unreadable JSON: {exc}"
    return True, None


def _is_empty_object(path: Path) -> bool:
    try:
        with path.open("r", encoding="utf-8") as handle:
            return json.load(handle) == {}
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return False


def assess(base_dir: str | os.PathLike[str]) -> list[Assessment]:
    """Inspect cleanup targets without changing any file."""

    base = Path(base_dir).expanduser().resolve()
    result: list[Assessment] = []
    for relative_path, action, reason in TARGETS:
        path = _safe_target(base, relative_path)
        if path.is_symlink():
            result.append(
                Assessment(relative_path, action, reason, True, None, "blocked", None, "target is a symlink")
            )
            continue
        if not path.exists():
            result.append(Assessment(relative_path, action, reason, False, None, "absent", None))
            continue
        if path.is_symlink() or not path.is_file():
            result.append(
                Assessment(relative_path, action, reason, True, None, "blocked", None, "target is not a regular file")
            )
            continue
        digest = _sha256(path)
        readable, detail = _read_json_status(path)
        status = (
            "blocked"
            if not readable
            else "clean_empty" if action == "reset_empty" and _is_empty_object(path) else "contaminated"
        )
        result.append(Assessment(relative_path, action, reason, True, readable, status, digest, detail))
    return result


def _timestamp() -> str:
    return time.strftime("%Y%m%d-%H%M%S", time.localtime()) + f"-{time.time_ns() % 1_000_000:06d}"


def _atomic_json_write(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as handle:
        temporary = Path(handle.name)
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    temporary.replace(path)


def _backup_path(path: Path, stamp: str) -> Path:
    return path.with_name(f"{path.name}.bak.{stamp}")


def _unique_quarantine_path(path: Path, stamp: str) -> Path:
    return path.with_name(f"{path.name}.quarantine.{stamp}")


def cleanup(base_dir: str | os.PathLike[str], *, apply: bool = False) -> dict[str, Any]:
    """Create a cleanup plan, optionally applying it, and return its manifest.

    ``apply=False`` performs no writes.  In apply mode, every existing target is
    backed up beside itself and copied into a timestamped central directory
    before reset or quarantine.  Invalid JSON and non-regular files abort before
    the first mutation.
    """

    base = Path(base_dir).expanduser().resolve()
    assessments = assess(base)
    blocked = [item for item in assessments if item.status == "blocked"]
    if blocked:
        paths = ", ".join(item.relative_path for item in blocked)
        raise ValueError(f"cleanup blocked until targets are inspected manually: {paths}")

    stamp = _timestamp()
    backup_dir = base / "backups" / f"evolution-memory-cleanup_{stamp}"
    manifest: dict[str, Any] = {
        "tool": "evolution_memory_cleanup",
        "tool_version": TOOL_VERSION,
        "base_dir": str(base),
        "created_at_epoch": time.time(),
        "stamp": stamp,
        "applied": bool(apply),
        "freeze_required": True,
        "unfreeze_assessment": assess_unfreeze(),
        "targets": [item.as_dict() for item in assessments],
        "files": [],
    }
    if not apply:
        return manifest

    existing = [item for item in assessments if item.exists and item.status != "clean_empty"]
    backup_dir.mkdir(parents=True, exist_ok=False)
    manifest_path = backup_dir / "manifest.json"
    records: list[dict[str, Any]] = []
    try:
        for item in existing:
            source = _safe_target(base, item.relative_path)
            same_path_backup = _backup_path(source, stamp)
            central_backup = backup_dir / Path(item.relative_path).name
            shutil.copy2(source, same_path_backup)
            shutil.copy2(source, central_backup)
            record = {
                "relative_path": item.relative_path,
                "action": item.action,
                "before_sha256": item.sha256,
                "same_path_backup": str(same_path_backup),
                "central_backup": str(central_backup),
                "quarantine_path": None,
                "quarantine_sha256": None,
                "after_sha256": None,
            }
            records.append(record)
        manifest["files"] = records
        manifest["manifest_path"] = str(manifest_path)
        manifest["status"] = "backed_up"
        _atomic_json_write(manifest_path, manifest)

        for record in records:
            source = _safe_target(base, record["relative_path"])
            if record["action"] == "reset_empty":
                _atomic_json_write(source, {})
            elif record["action"] == "quarantine":
                quarantine = _unique_quarantine_path(source, stamp)
                source.replace(quarantine)
                record["quarantine_path"] = str(quarantine)
                record["quarantine_sha256"] = _sha256(quarantine)
            else:  # pragma: no cover - TARGETS is intentionally closed above.
                raise ValueError(f"unknown cleanup action: {record['action']}")
            if source.exists():
                record["after_sha256"] = _sha256(source)
        manifest["status"] = "completed"
        _atomic_json_write(manifest_path, manifest)
    except Exception as exc:
        # Restore every target from its same-path backup so a failed batch never
        # leaves a mixture of reset and original state.  Keep the backup folder
        # and manifest for forensic review.
        for record in records:
            source = _safe_target(base, record["relative_path"])
            quarantine = Path(record["quarantine_path"]) if record.get("quarantine_path") else None
            if quarantine is not None and quarantine.exists() and not source.exists():
                quarantine.replace(source)
            backup = Path(record["same_path_backup"])
            if backup.is_file():
                shutil.copy2(backup, source)
        manifest["status"] = "rolled_back_after_error"
        manifest["error"] = f"{type(exc).__name__}: {exc}"
        _atomic_json_write(manifest_path, manifest)
        raise
    return manifest


def rollback(manifest_path: str | os.PathLike[str], *, force: bool = False) -> dict[str, Any]:
    """Restore files from an applied cleanup manifest."""

    manifest_file = Path(manifest_path).expanduser().resolve()
    manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    if not manifest.get("applied"):
        raise ValueError("manifest is a dry-run plan and has nothing to roll back")

    # Phase one is read-only.  Validate every record before the first restore
    # write so a later changed file cannot leave earlier files half-restored.
    plans: list[tuple[dict[str, Any], Path, Path, Path]] = []
    for record in manifest.get("files", []):
        base = Path(manifest["base_dir"])
        target = _safe_target(base, record["relative_path"])
        backup = Path(record.get("same_path_backup", ""))
        if not backup.is_file():
            raise FileNotFoundError(str(backup))
        action = record.get("action")
        expected_after = record.get("after_sha256")
        quarantine = Path(record["quarantine_path"]) if record.get("quarantine_path") else Path()
        expected_quarantine = record.get("quarantine_sha256")
        if action == "reset_empty":
            if not expected_after:
                raise ValueError(f"rollback manifest lacks after_sha256: {record['relative_path']}")
            if not force and (not target.is_file() or _sha256(target) != expected_after):
                raise ValueError(f"refusing rollback over changed file: {record['relative_path']}")
        elif action == "quarantine":
            if not expected_quarantine or not quarantine.is_file():
                raise ValueError(f"rollback manifest lacks quarantine evidence: {record['relative_path']}")
            if not force and _sha256(quarantine) != expected_quarantine:
                raise ValueError(f"refusing rollback over changed quarantine: {record['relative_path']}")
            if target.exists() and not force:
                raise ValueError(f"rollback target already exists: {record['relative_path']}")
        else:
            raise ValueError(f"unknown rollback action: {action}")
        plans.append((record, target, backup, quarantine))

    # Phase two performs writes only after every record passed phase one.
    restored: list[str] = []
    for record, target, backup, quarantine in plans:
        if record["action"] == "quarantine":
            if target.exists():
                target.unlink()
            quarantine.replace(target)
        shutil.copy2(backup, target)
        restored.append(record["relative_path"])
    return {"manifest_path": str(manifest_file), "restored": restored}


def assess_unfreeze(
    *,
    production_clean: bool = False,
    non_wait_observations: int = 0,
    attribution_kappa: float | None = None,
    calibration_ece: float | None = None,
    oos_ci_lower_bound: float | None = None,
) -> dict[str, Any]:
    """Return a conservative four-gate unfreeze assessment.

    Missing evidence fails closed.  This function reports eligibility only and
    never changes ``EVOLUTION_MEMORY_WRITE_FROZEN`` or any runtime configuration.
    """

    gates = {
        "production_clean": bool(production_clean),
        "non_wait_observations": int(non_wait_observations) >= 30,
        "attribution_kappa": attribution_kappa is not None and attribution_kappa >= 0.70,
        "calibration_ece": calibration_ece is not None and calibration_ece <= 0.10,
        "oos_ci_lower_bound": oos_ci_lower_bound is not None and oos_ci_lower_bound > 0.0,
    }
    return {
        "eligible": all(gates.values()),
        "recommended_frozen": True,
        "gates": gates,
        "thresholds": {
            "non_wait_observations": ">= 30",
            "attribution_kappa": ">= 0.70",
            "calibration_ece": "<= 0.10",
            "oos_ci_lower_bound": "> 0.0",
        },
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-dir", required=True, help="explicit runtime state root")
    parser.add_argument("--apply", action="store_true", help="apply reset/quarantine after backup")
    parser.add_argument("--rollback", metavar="MANIFEST", help="restore from an applied manifest")
    parser.add_argument("--force", action="store_true", help="allow rollback over changed files")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.rollback:
        result = rollback(args.rollback, force=args.force)
    else:
        result = cleanup(args.base_dir, apply=args.apply)
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

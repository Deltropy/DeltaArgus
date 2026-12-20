"""Workspace-scoped Git commit and rollback guardrails (never touches engine/)."""

from __future__ import annotations

import subprocess
from collections.abc import Sequence
from pathlib import Path


class GitGuardError(RuntimeError):
    """Raised when a workspace Git operation fails or attempts to touch protected paths."""


def is_git_repo(repo_root: Path) -> bool:
    return (repo_root / ".git").exists()


def _run_git(repo_root: Path, args: Sequence[str]) -> str:
    proc = subprocess.run(
        ["git", *args],
        cwd=repo_root,
        check=False,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise GitGuardError(f"git {' '.join(args)} failed: {proc.stderr.strip() or proc.stdout.strip()}")
    return proc.stdout.strip()


def _assert_workspace_paths(repo_root: Path, paths: Sequence[Path]) -> list[str]:
    workspace_root = (repo_root / "workspace").resolve()
    rel_paths: list[str] = []
    for p in paths:
        resolved = p.resolve()
        try:
            resolved.relative_to(workspace_root)
        except ValueError as exc:
            raise GitGuardError(f"Refusing Git mutation outside workspace/: {resolved}") from exc
        rel_paths.append(str(resolved.relative_to(repo_root.resolve())))
    return rel_paths


def commit_workspace_paths(repo_root: Path, paths: Sequence[Path], message: str) -> str | None:
    """Stage and atomically commit only allowed paths inside workspace/; returns short SHA."""
    if not is_git_repo(repo_root):
        return None
    rel_paths = _assert_workspace_paths(repo_root, paths)
    if not rel_paths:
        return None

    _run_git(repo_root, ["add", "--", *rel_paths])
    status = _run_git(repo_root, ["status", "--porcelain", "--", *rel_paths])
    if not status:
        return _run_git(repo_root, ["rev-parse", "--short", "HEAD"])
    _run_git(repo_root, ["commit", "-m", message, "--", *rel_paths])
    return _run_git(repo_root, ["rev-parse", "--short", "HEAD"])


def rollback_workspace_paths(repo_root: Path, paths: Sequence[Path]) -> None:
    """Discard tracked modifications and remove untracked files strictly inside workspace/."""
    if not is_git_repo(repo_root):
        return
    rel_paths = _assert_workspace_paths(repo_root, paths)
    if not rel_paths:
        return

    # Restore tracked files (ignore errors if all files in path are newly untracked).
    subprocess.run(
        ["git", "checkout", "HEAD", "--", *rel_paths],
        cwd=repo_root,
        check=False,
        capture_output=True,
        text=True,
    )
    _run_git(repo_root, ["clean", "-fd", "--", *rel_paths])

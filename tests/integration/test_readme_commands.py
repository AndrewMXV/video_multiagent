"""Guard test: the README's run instructions must not drift from the real CLI.

This is the T24 verification. It is deliberately an *integration* test (it
imports the composition/interfaces layers) but touches no database: it only
introspects the Typer command table and reads files on disk.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from typer.main import get_command

from vpipe.interfaces.cli import app

# Repository root = three parents up from this file: tests/integration/<file>.
REPO_ROOT = Path(__file__).resolve().parents[2]
README = REPO_ROOT / "README.md"

# The CLI verbs the DoD (spec §13) promises the README documents.
DOCUMENTED_COMMANDS = {"migrate", "seed", "run-relay", "run-engine", "run-worker"}

# The three slice workers a reader must know to pass to `run-worker <type>`.
WORKER_TYPES = {"library_scanner", "movie_analysis", "clip_discovery"}

# DoD §13 entry points a fresh clone must contain for the instructions to work.
REQUIRED_FILES = [
    "pyproject.toml",
    "alembic.ini",
    "docker-compose.yml",
    "config/base.yaml",
    "config/local.yaml",
    "config/docker.yaml",
    "config/pipelines/clip_pipeline.yaml",
    "src/vpipe/interfaces/cli.py",
    "src/vpipe/interfaces/main.py",
    "src/vpipe/composition/container.py",
]


def _cli_command_names() -> set[str]:
    """Resolved Click command names for the Typer app (hyphenated)."""
    click_command = get_command(app)
    return set(click_command.commands.keys())  # type: ignore[attr-defined]


def test_readme_file_exists() -> None:
    assert README.is_file(), f"README.md missing at {README}"


def test_cli_exposes_all_documented_commands() -> None:
    names = _cli_command_names()
    missing = DOCUMENTED_COMMANDS - names
    assert not missing, f"CLI is missing documented commands: {sorted(missing)}"


def test_readme_documents_every_cli_command() -> None:
    text = README.read_text(encoding="utf-8")
    for command in sorted(_cli_command_names()):
        assert f"vpipe {command}" in text, (
            f"README does not document CLI command 'vpipe {command}'"
        )


def test_readme_mentions_each_worker_type() -> None:
    text = README.read_text(encoding="utf-8")
    for worker in sorted(WORKER_TYPES):
        assert worker in text, f"README never mentions worker type '{worker}'"


def test_readme_covers_local_and_docker_swap() -> None:
    text = README.read_text(encoding="utf-8")
    assert "APP_PROFILE=local" in text, "README omits the local profile invocation"
    assert "APP_PROFILE=docker" in text, "README omits the docker profile invocation"
    assert "uvicorn" in text, "README omits the uvicorn app-serving command"


@pytest.mark.parametrize("relative", REQUIRED_FILES)
def test_dod_entrypoint_files_exist(relative: str) -> None:
    assert (REPO_ROOT / relative).is_file(), f"DoD file missing: {relative}"

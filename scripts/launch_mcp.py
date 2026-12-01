#!/usr/bin/env python3
"""Start the MCP server from a private environment built from requirements.lock.

Plugin hosts run this file with any Python 3.10+ interpreter. The first start
creates a virtual environment, installs the hash-pinned lockfile from wheels
only, and then replaces this process with the server. Later starts reuse it.
stdout is reserved for the MCP protocol: installer output goes to a log file.
"""

from __future__ import annotations

import fcntl
import hashlib
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOCK = ROOT / "requirements.lock"
SERVER = ROOT / "scripts" / "agent_mcp.py"
MINIMUM_PYTHON = (3, 10)


def _data_root() -> Path:
    # Claude Code provides a per-plugin directory that survives updates and is
    # removed on uninstall. Other hosts share the user's cache directory.
    claude = os.environ.get("CLAUDE_PLUGIN_DATA", "")
    if claude and not claude.startswith("${"):
        return Path(claude)
    if sys.platform == "darwin":
        cache = Path.home() / "Library" / "Caches"
    else:
        cache = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache")
    return cache / "autonomous-library-agent"


def _environment_dir() -> Path:
    # One environment per lockfile and interpreter; an upgrade never mutates an
    # environment that a running server from another version still uses.
    key = hashlib.sha256(
        LOCK.read_bytes()
        + f"{sys.implementation.cache_tag}|{platform.machine()}|{sys.executable}".encode()
    ).hexdigest()[:16]
    return _data_root() / "venvs" / key


def _python(environment: Path) -> Path:
    return environment / "bin" / "python"


def _log(environment: Path) -> Path:
    return environment.with_name(f"{environment.name}.log")


def _install(environment: Path) -> None:
    with open(_log(environment), "w") as log:

        def run(*command: str | Path) -> None:
            subprocess.run(
                [str(part) for part in command], check=True, stdout=log, stderr=log
            )

        uv = shutil.which("uv")
        if uv:
            run(uv, "venv", "--quiet", "--python", sys.executable, environment)
            run(
                uv, "pip", "install", "--quiet", "--python", _python(environment),
                "--require-hashes", "--no-build", "--no-deps", "-r", LOCK,
            )
        else:
            run(sys.executable, "-m", "venv", environment)
            run(
                _python(environment), "-m", "pip", "install", "--quiet",
                "--disable-pip-version-check", "--no-input",
                "--require-hashes", "--only-binary", ":all:", "--no-deps", "-r", LOCK,
            )


def setup() -> Path:
    """Build the environment once; concurrent starts wait on the same lock."""
    environment = _environment_dir()
    ready = environment / ".ready"
    if ready.exists():
        return environment
    environment.parent.mkdir(parents=True, exist_ok=True)
    with open(environment.parent / ".lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not ready.exists():
            # A previous attempt that stopped before the marker is discarded.
            shutil.rmtree(environment, ignore_errors=True)
            _install(environment)
            ready.touch()
    return environment


def main() -> int:
    if sys.version_info < MINIMUM_PYTHON:
        print(
            "autonomous-library-agent needs Python 3.10 or later as python3; "
            f"found {platform.python_version()} at {sys.executable}",
            file=sys.stderr,
        )
        return 1
    if sys.argv[1:] == ["--setup"]:
        print(setup())
        return 0
    environment = _environment_dir()
    if not (environment / ".ready").exists():
        print(
            f"autonomous-library-agent: installing dependencies into {environment} "
            "(first start only)",
            file=sys.stderr,
        )
        # A separate session lets the installation finish even if the host stops
        # waiting for this server, so the next start reuses its work.
        installer = subprocess.run(
            [sys.executable, __file__, "--setup"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            start_new_session=True,
        )
        if installer.returncode:
            print(
                "autonomous-library-agent: dependency installation failed; "
                f"see {_log(environment)}",
                file=sys.stderr,
            )
            return 1
    python = str(_python(environment))
    os.execv(python, [python, str(SERVER)])


if __name__ == "__main__":
    raise SystemExit(main())

"""Resolve the local binaries and Docker socket used by Phase 6."""

import os
from pathlib import Path
import shutil
import subprocess


SOURCE_ROOT = Path(__file__).resolve().parents[1]
TOOLS = (
    SOURCE_ROOT / ".aaif-tools" if (SOURCE_ROOT / "pyproject.toml").is_file()
    else Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "lastsignal"
)


class SetupError(RuntimeError):
    """A required local runtime is missing or misconfigured."""


def executable(name: str, override: str) -> str:
    override_path = os.environ.get(override)
    if override_path is not None:
        if path := shutil.which(override_path):
            return os.path.abspath(path)
        raise SetupError(f"{override} must point to an executable {name}")

    directory = TOOLS / "opensandbox" if name == "opensandbox-server" else TOOLS
    if path := shutil.which(str(directory / "bin" / name)):
        return path
    if path := shutil.which(name):
        return os.path.abspath(path)
    raise SetupError(f"Install {name} on PATH or set {override} to its executable path")


def sandbox_environment() -> dict[str, str]:
    """Use a local Docker socket without changing the user's Docker context."""
    env = os.environ.copy()
    if env.get("DOCKER_HOST"):
        return env

    docker = shutil.which("docker")
    if docker is not None:
        contexts = [()] if env.get("DOCKER_CONTEXT") else [(), ("colima",)]
        for context in contexts:
            try:
                endpoint = subprocess.run(
                    [docker, "context", "inspect", "--format", "{{.Endpoints.docker.Host}}", *context],
                    capture_output=True, text=True, timeout=3, check=False,
                )
            except (OSError, subprocess.TimeoutExpired):
                break
            host = endpoint.stdout.strip()
            if endpoint.returncode == 0 and host.startswith("unix://") and Path(host[7:]).is_socket():
                env["DOCKER_HOST"] = host
                return env
    elif Path("/var/run/docker.sock").is_socket():
        return env

    raise SetupError("Start a local Docker engine or set DOCKER_HOST to its socket")

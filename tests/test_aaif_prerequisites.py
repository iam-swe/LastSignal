import os
from pathlib import Path
from subprocess import CompletedProcess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from aaif_integration.prerequisites import SetupError, executable, sandbox_environment


class PrerequisiteTest(unittest.TestCase):
    def test_project_local_runtime_is_resolved_without_a_path_entry(self):
        with TemporaryDirectory() as directory:
            tools = Path(directory)
            for name, subdirectory, override in (
                ("agentgateway", "bin", "LASTSIGNAL_AGENTGATEWAY"),
                ("opensandbox-server", "opensandbox/bin", "LASTSIGNAL_OPENSANDBOX_SERVER"),
            ):
                with self.subTest(name=name), patch("aaif_integration.prerequisites.TOOLS", tools):
                    runtime = tools / subdirectory / name
                    runtime.parent.mkdir(parents=True)
                    runtime.touch(mode=0o700)
                    with patch.dict(os.environ, {"PATH": ""}, clear=True):
                        self.assertEqual(executable(name, override), str(runtime))
                    with patch.dict(os.environ, {override: str(tools / "missing")}, clear=True):
                        with self.assertRaisesRegex(SetupError, override):
                            executable(name, override)

    def test_colima_socket_is_used_when_default_context_has_no_socket(self):
        def inspect(command, **kwargs):
            socket_path = "/local/colima.sock" if command[-1] == "colima" else "/var/run/docker.sock"
            return CompletedProcess(command, 0, stdout=f"unix://{socket_path}\n")

        with (
            patch.dict(os.environ, {}, clear=True),
            patch("aaif_integration.prerequisites.shutil.which", return_value="/bin/docker"),
            patch("aaif_integration.prerequisites.subprocess.run", side_effect=inspect),
            patch.object(Path, "is_socket", autospec=True, side_effect=lambda path: path == Path("/local/colima.sock")),
        ):
            self.assertEqual(sandbox_environment()["DOCKER_HOST"], "unix:///local/colima.sock")
            self.assertNotIn("DOCKER_HOST", os.environ)

    def test_explicit_docker_host_is_preserved(self):
        with patch.dict(os.environ, {"DOCKER_HOST": "unix:///local/explicit.sock"}, clear=True):
            self.assertEqual(sandbox_environment()["DOCKER_HOST"], "unix:///local/explicit.sock")

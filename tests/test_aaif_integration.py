import json
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

if not all(find_spec(name) for name in ("a2a", "grpc_tools", "openenv", "opensandbox")):
    raise unittest.SkipTest("Install the aaif extra for the integration adapter tests")

from aaif_integration.gateway import ReleasePolicy, messages
from aaif_integration.openenv_app import REQUIRED_CHECKS, run_episode
from ledger import create_authorized_execution, get_execution, init_db, revoke_authority


class IntegrationAdapterTest(unittest.IsolatedAsyncioTestCase):
    async def test_extmcp_admission_rechecks_grant_after_revocation(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            authority = create_authorized_execution(db)
            root = authority.execution.execution_id
            request = messages.McpRequest(method="tools/call", mcp_request=json.dumps({
                "name": "start_release", "arguments": {
                    "execution_id": "release",
                    "parent_execution_id": root,
                    "grant_epoch": authority.grant.epoch,
                    "grant_token": authority.grant.token,
                },
            }).encode())
            policy = ReleasePolicy(db)
            admitted = await policy.CheckRequest(request, None)
            self.assertEqual(admitted.WhichOneof("result"), "pass")

            revoke_authority(db, root, control_token=authority.control_token)
            denied = await policy.CheckRequest(request, None)
            self.assertEqual(denied.WhichOneof("result"), "error")
            self.assertEqual(denied.error.code, messages.AuthorizationError.PERMISSION_DENIED)
            self.assertEqual(policy.denials, 1)
            self.assertIsNone(get_execution(db, "release"))

    async def test_openenv_reward_requires_receipt_and_every_live_check(self):
        good_checks = dict.fromkeys(REQUIRED_CHECKS, True)
        incomplete = {name: value for name, value in good_checks.items() if name != "router_fallback_observed"}
        for verdict, checks, expected in (
            ("verified", good_checks, 1.0),
            ("verified", incomplete, 0.0),
            ("indeterminate", good_checks, 0.0),
        ):
            with self.subTest(verdict=verdict, expected=expected):
                with patch("aaif_integration.openenv_app.run_scenario",
                           return_value={"receipt": {"verdict": verdict}, "checks": checks}):
                    result = await run_episode()
                self.assertTrue(result["done"])
                self.assertEqual(result["reward"], expected)

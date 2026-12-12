import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import worker


class MockRouterLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.state_path = Path(self.temp_dir.name) / "router_state.json"
        self.router = worker.MockRouterClient(str(self.state_path))
        self.failure_setting = patch.object(worker, "SIMULATE_ROUTER_FAILURE", False)
        self.failure_setting.start()
        self.addCleanup(self.failure_setting.stop)
        self.addCleanup(self.temp_dir.cleanup)

    def read_state(self):
        return json.loads(self.state_path.read_text(encoding="utf-8"))

    def provision(self, username="subscriber-1"):
        return self.router.apply_action(
            "CREATE_SECRET",
            {
                "pppoeUsername": username,
                "pppoePassword": "test-password",
                "routerProfile": "standard-50",
            },
        )

    def test_create_secret_is_repeatable_and_updates_credentials(self):
        self.provision()
        self.router.apply_action(
            "CREATE_SECRET",
            {
                "pppoeUsername": "subscriber-1",
                "pppoePassword": "updated-password",
                "routerProfile": "standard-100",
            },
        )

        secrets = self.read_state()["secrets"]
        self.assertEqual(list(secrets), ["subscriber-1"])
        self.assertEqual(secrets["subscriber-1"]["password"], "updated-password")
        self.assertEqual(secrets["subscriber-1"]["profile"], "standard-100")

    def test_update_speed_changes_only_the_assigned_profile(self):
        self.provision()
        self.router.apply_action(
            "UPDATE_SPEED",
            {
                "pppoeUsername": "subscriber-1",
                "routerProfile": "standard-100",
                "downloadMbps": 100,
                "uploadMbps": 25,
            },
        )

        secret = self.read_state()["secrets"]["subscriber-1"]
        self.assertEqual(secret["profile"], "standard-100")
        self.assertEqual(secret["password"], "test-password")

    def test_suspend_and_restore_apply_profiles_and_drop_session(self):
        self.provision()
        state = self.read_state()
        state["active_sessions"]["subscriber-1"] = {"id": "session-1"}
        self.state_path.write_text(json.dumps(state), encoding="utf-8")

        with patch.object(worker, "SUSPENDED_PROFILE", "suspended"):
            self.router.apply_action(
                "SUSPEND_CLIENT", {"pppoeUsername": "subscriber-1"}
            )
        suspended_state = self.read_state()
        self.assertEqual(
            suspended_state["secrets"]["subscriber-1"]["profile"], "suspended"
        )
        self.assertNotIn("subscriber-1", suspended_state["active_sessions"])

        self.router.apply_action(
            "RESTORE_CLIENT",
            {
                "pppoeUsername": "subscriber-1",
                "routerProfile": "standard-50",
            },
        )
        self.assertEqual(
            self.read_state()["secrets"]["subscriber-1"]["profile"],
            "standard-50",
        )

    def test_delete_removes_secret_and_active_session(self):
        self.provision()
        state = self.read_state()
        state["active_sessions"]["subscriber-1"] = {"id": "session-1"}
        self.state_path.write_text(json.dumps(state), encoding="utf-8")

        self.router.apply_action(
            "DELETE_SECRET", {"pppoeUsername": "subscriber-1"}
        )

        final_state = self.read_state()
        self.assertNotIn("subscriber-1", final_state["secrets"])
        self.assertNotIn("subscriber-1", final_state["active_sessions"])

    def test_update_of_missing_secret_reports_error(self):
        with self.assertRaisesRegex(ValueError, "does not exist"):
            self.router.apply_action(
                "SUSPEND_CLIENT", {"pppoeUsername": "missing-subscriber"}
            )

    def test_mock_router_state_is_isolated_per_organization(self):
        state_file = Path(self.temp_dir.name) / "router_state.json"
        with (
            patch.object(worker, "ROUTER_MODE", "mock"),
            patch.object(worker, "MOCK_ROUTER_STATE_FILE", str(state_file)),
        ):
            first = worker.create_router("org-first")
            second = worker.create_router("org-second")
            first.apply_action(
                "CREATE_SECRET",
                {
                    "pppoeUsername": "same-name",
                    "pppoePassword": "first",
                    "routerProfile": "first-plan",
                },
            )

        self.assertNotEqual(first.state_path, second.state_path)
        self.assertIn("same-name", first.refresh_from_disk()["secrets"])
        self.assertNotIn("same-name", second.refresh_from_disk()["secrets"])

    def test_live_router_mode_is_disabled_for_tenant_safety(self):
        with patch.object(worker, "ROUTER_MODE", "live"):
            with self.assertRaisesRegex(RuntimeError, "multi-tenant"):
                worker.create_router("org-first")


if __name__ == "__main__":
    unittest.main()

"""Offline checks for the bundle topology (not Databricks CLI validation)."""
import unittest
from pathlib import Path
import yaml

ROOT = Path(__file__).resolve().parents[1]


class BundleTests(unittest.TestCase):
    def test_targets_and_job_dependencies(self):
        bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
        self.assertEqual(set(bundle["targets"]), {"dev", "stage", "live"})
        catalogs = {k: v["variables"]["catalog"] for k, v in bundle["targets"].items()}
        self.assertEqual(catalogs, {k: f"product_{k}" for k in ("dev", "stage", "live")})
        self.assertEqual([k for k, v in bundle["targets"].items() if v.get("default")], ["dev"])
        path = ROOT / "resources/products_job.yml"
        job = yaml.safe_load(path.read_text())["resources"]["jobs"]["products_elt"]
        self.assertNotIn("schedule", job)
        self.assertEqual(job["max_concurrent_runs"], 1)
        self.assertEqual([t["task_key"] for t in job["tasks"]], ["bronze", "silver", "gold"])
        for task, previous in zip(job["tasks"], [None, "bronze", "silver"]):
            self.assertEqual(task.get("depends_on", []), [{"task_key": previous}] if previous else [])
            self.assertTrue((path.parent / task["notebook_task"]["notebook_path"]).is_file())
            self.assertEqual(task["notebook_task"]["base_parameters"]["catalog"], "${var.catalog}")
            self.assertNotIn("existing_cluster_id", task)
            self.assertNotIn("new_cluster", task)

    
    def test_cicd_security_policy(self):
        """Validate Extended GitFlow and CI/CD security controls."""

        workflow_path = ROOT / ".github/workflows/products-ci.yml"

        workflow = yaml.load(
            workflow_path.read_text(),
            Loader=yaml.BaseLoader
        )

        # Only the expected CI and DEV jobs are permitted.
        self.assertEqual(
            set(workflow["jobs"]),
            {"validate", "deploy-dev"}
        )

        # Enforce least privilege at workflow level.
        self.assertEqual(
            workflow["permissions"],
            {"contents": "read"}
        )

        ci = workflow["jobs"]["validate"]
        dev = workflow["jobs"]["deploy-dev"]

        # CI must remain credential-free.
        self.assertNotIn("environment", ci)
        self.assertNotIn("secrets.", str(ci))
        self.assertNotIn("DATABRICKS_CLIENT_SECRET", str(ci))

        # DEV deployment must depend on successful CI.
        self.assertEqual(dev["needs"], "validate")

        # DEV must use the protected dev environment.
        self.assertEqual(dev["environment"], "dev")

        # Validate the expected branch and event policy.
        expected_condition = """
            github.event_name == 'push' &&
            (
                startsWith(github.ref, 'refs/heads/feature/') ||
                startsWith(github.ref, 'refs/heads/release/') ||
                startsWith(github.ref, 'refs/heads/hotfix/')
            )
        """

        self.assertEqual(
            "".join(dev["if"].split()),
            "".join(expected_condition.split())
        )

        # Prevent simultaneous DEV deployments.
        self.assertEqual(
            dev["concurrency"]["group"],
            "databricks-products-dev"
        )

        self.assertEqual(
            dev["concurrency"]["cancel-in-progress"],
            "false"
        )

        # Verify OAuth M2M authentication configuration.
        auth_steps = [
            step for step in dev["steps"]
            if step.get("env", {}).get("DATABRICKS_AUTH_TYPE")
            == "oauth-m2m"
        ]

        self.assertEqual(len(auth_steps), 1)

        auth_env = auth_steps[0]["env"]

        self.assertEqual(
            auth_env["DATABRICKS_HOST"],
            "${{ vars.DATABRICKS_HOST }}"
        )

        self.assertEqual(
            auth_env["DATABRICKS_CLIENT_ID"],
            "${{ vars.DATABRICKS_CLIENT_ID }}"
        )

        self.assertEqual(
            auth_env["DATABRICKS_CLIENT_SECRET"],
            "${{ secrets.DATABRICKS_CLIENT_SECRET }}"
        )

        # Do not allow STAGE or LIVE jobs at this phase.
        self.assertNotIn("deploy-stage", workflow["jobs"])
        self.assertNotIn("deploy-live", workflow["jobs"])


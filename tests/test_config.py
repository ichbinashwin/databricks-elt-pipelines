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

    def test_ci_is_validation_only(self):
        workflow = yaml.load((ROOT / ".github/workflows/products-ci.yml").read_text(),
                             Loader=yaml.BaseLoader)
        self.assertEqual(workflow["permissions"], {"contents": "read"})
        self.assertEqual(set(workflow["jobs"]), {"validate"})
        self.assertNotIn("environment", workflow["jobs"]["validate"])
        for step in workflow["jobs"]["validate"]["steps"]:
            self.assertNotIn("databricks bundle deploy", step.get("run", ""))

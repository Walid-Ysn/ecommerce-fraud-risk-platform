"""Tests de la partie M3 (sans serveur : ni Airflow, ni MLflow, ni PostgreSQL requis)."""
import ast
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd

try:
    import yaml
except ImportError:
    yaml = None

try:
    from governance import catalog, erase, retention
    from serving import publish
except ImportError:                                  # environnement M1 seul
    catalog = None

ROOT = Path(__file__).resolve().parents[1]


@unittest.skipIf(catalog is None, "requirements-m2.txt et requirements-m3.txt non installés")
class GovernanceTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        patcher = mock.patch.dict(os.environ, {"LAKE_DIR": folder.name})
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_erasure_removes_the_customer_and_is_replayed(self):
        from common import lake
        gone, kept = "a" * 32, "b" * 32
        rows = pd.DataFrame({"transaction_id": ["1", "2"], "customer_id_hash": [gone, kept]})
        lake.overwrite("silver.transactions_clean", rows)
        erase.request(gone)
        self.assertEqual(list(lake.read("silver.transactions_clean").customer_id_hash), [kept])
        lake.overwrite("silver.transactions_clean", rows)        # un rechargement le ramène...
        erase.apply()                                            # ...la liste est ré-appliquée
        self.assertEqual(list(lake.read("silver.transactions_clean").customer_id_hash), [kept])

    def test_erasure_rejects_anything_but_a_pseudonym(self):
        for value in ("", "tous", ".*", "abc; rm -rf /"):
            with self.assertRaises(ValueError):
                erase.validate_customer(value)

    def test_retention_deletes_only_old_raw_rows(self):
        from common import lake
        lake.overwrite("bronze.transactions_raw", pd.DataFrame({
            "event_key": ["old", "new"],
            "ingestion_timestamp": ["2026-01-01T00:00:00Z", "2026-12-01T00:00:00Z"]}))
        removed = retention.purge(90, now="2026-12-15T00:00:00Z")
        self.assertEqual(removed["bronze.transactions_raw"], 1)
        self.assertEqual(list(lake.read("bronze.transactions_raw").event_key), ["new"])

    def test_catalog_describes_every_column_of_a_real_table(self):
        from common import lake
        lake.overwrite("silver.transactions_clean",
                       pd.DataFrame({"transaction_id": ["1"], "customer_id_hash": ["a" * 32]}))
        table = next(t for t in catalog.build()["tables"] if t["table"] == "silver.transactions_clean")
        self.assertEqual(table["rows"], 1)
        self.assertTrue(table["updated_at"])
        self.assertTrue(all(c["description"] for c in table["columns"]))


@unittest.skipIf(catalog is None, "requirements-m2.txt et requirements-m3.txt non installés")
class PublishTest(unittest.TestCase):
    def test_dashboards_never_see_the_lakehouse_identifier(self):
        frame = pd.DataFrame({"transaction_id": ["1", "2"], "customer_id_hash": ["a" * 32] * 2})
        with mock.patch.dict(os.environ, {"SERVING_PSEUDONYM_KEY": "cle-de-test"}):
            out = publish._private(frame)
        self.assertNotIn("customer_id_hash", out.columns)
        self.assertEqual(out.customer_ref.nunique(), 1)
        self.assertNotIn("aaaa", out.customer_ref.iloc[0])

    def test_publication_requires_a_key(self):
        with mock.patch.dict(os.environ, {"SERVING_PSEUDONYM_KEY": ""}):
            with self.assertRaises(RuntimeError):
                publish.customer_ref(pd.Series(["a"]))


class ConfigurationTest(unittest.TestCase):
    @unittest.skipIf(yaml is None, "PyYAML non installé (requirements-m3.txt)")
    def test_compose_declares_full_platform_and_verification_contract(self):
        compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
        services = compose["services"]
        required = {
            "postgres", "kafka", "kafka-connect", "producer", "pipeline", "speed",
            "airflow-init", "airflow-webserver", "airflow-scheduler", "mlflow",
            "superset-init", "superset", "exporter", "prometheus", "grafana", "verification",
        }
        self.assertTrue(required.issubset(services))
        full_services = {name for name, service in services.items()
                         if "full" in service.get("profiles", [])}
        self.assertTrue(required - {"verification", "kafka", "kafka-connect"} <= full_services)
        self.assertIn("verif", services["verification"]["profiles"])
        self.assertTrue({"airflow-webserver", "mlflow", "superset", "prometheus", "grafana"}
                        <= set(services["verification"]["depends_on"]))
        airflow_init = services["airflow-init"]["command"][2]
        self.assertLess(airflow_init.index("airflow sync-perm"),
                        airflow_init.index("airflow users create --username analyste"))
        self.assertIn("$$AIRFLOW_VIEWER_PASSWORD", airflow_init)
        self.assertIn("$$MLFLOW_BACKEND_STORE_URI", services["mlflow"]["command"])
        self.assertIn("$$SUPERSET_ADMIN_USER", services["superset-init"]["command"][2])
        env = services["verification"]["environment"]
        self.assertIn("SUPERSET_VIEWER_PASSWORD", env)
        self.assertIn("GRAFANA_ADMIN_PASSWORD", env)
        launcher = (ROOT / "lancer_m3.bat").read_text(encoding="utf-8")
        self.assertIn("%%S in (producer speed mlflow airflow-init superset-init)", launcher)
        self.assertIn("--profile full --profile verif run --rm --build verification", launcher)

    def test_dag_tasks_call_existing_modules(self):
        tree = ast.parse((ROOT / "dags" / "fraud_pipeline.py").read_text(encoding="utf-8"))
        modules = [word for node in ast.walk(tree)
                   if isinstance(node, ast.Constant) and isinstance(node.value, str)
                   for before, word in zip(node.value.split(), node.value.split()[1:]) if before == "-m"]
        self.assertGreaterEqual(len(modules), 12)
        for module in modules:
            self.assertTrue((ROOT / (module.replace(".", "/") + ".py")).exists(), module)

    def test_grafana_dashboard_is_valid(self):
        data = json.loads((ROOT / "dashboards/grafana/json/monitoring.json").read_text(encoding="utf-8"))
        self.assertEqual(data["uid"], "monitoring-fraude")
        self.assertTrue(data["panels"])

    def test_env_file_is_generated_once_and_complete(self):
        from scripts import preparer_env
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / ".env"
            preparer_env.main(path)
            first = path.read_text(encoding="utf-8")
            preparer_env.main(path)
            self.assertEqual(path.read_text(encoding="utf-8"), first)
        example = (ROOT / ".env.example").read_text(encoding="utf-8")
        for line in first.splitlines():
            if "=" in line and not line.startswith("#"):
                self.assertIn(line.split("=")[0] + "=", example)
        self.assertNotIn("POSTGRES_PASSWORD=\n", first)


if __name__ == "__main__":
    unittest.main()

"""Catalogue de métadonnées : schéma et état réels des tables + description et règles.

    python -m governance.catalog

Écrit reports/catalog.json et reports/catalog.md et, si MART_DB_URL est défini,
les tables mart.catalog_tables, mart.catalog_columns et mart.catalog_lineage.
"""
import json
import logging
import os
from pathlib import Path

import pandas as pd
import yaml
from deltalake import DeltaTable

from common import config, lake

log = logging.getLogger("catalog")
DEFINITION = Path(__file__).with_name("catalog.yml")


def definition() -> dict:
    return yaml.safe_load(DEFINITION.read_text(encoding="utf-8"))


def last_write_ms(delta: DeltaTable):
    """Date (ms) de la dernière transaction Delta, ou None."""
    commit = next(iter(delta.history(1)), None)          # liste ou générateur selon la version
    return commit.get("timestamp") if commit else None


def inspect(table: str) -> dict:
    """Ce que la table Delta dit d'elle-même."""
    if not lake.exists(table):
        return {"rows": 0, "delta_version": -1, "updated_at": None, "columns": []}
    delta = DeltaTable(lake.path(table))
    stamp = last_write_ms(delta)
    return {"rows": delta.to_pyarrow_dataset().count_rows(),
            "delta_version": delta.version(),
            "updated_at": pd.Timestamp(stamp, unit="ms", tz="UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
            if stamp else None,
            "columns": [{"name": f.name, "type": str(f.type.type if hasattr(f.type, "type") else f.type)}
                        for f in delta.schema().fields]}


def build() -> dict:
    meta = definition()
    descriptions = meta.get("columns", {})
    tables = []
    for name, info in meta["tables"].items():
        actual = inspect(name)
        columns = [{**c, "description": descriptions.get(c["name"], "")} for c in actual.pop("columns")]
        tables.append({"table": name, "layer": name.split(".")[0], **info, **actual, "columns": columns})
    return {"generated_at": lake.utcnow(), "tables": tables}


def frames(catalog: dict) -> dict:
    tables = pd.DataFrame([
        {**{k: t[k] for k in ("table", "layer", "description", "owner", "classification",
                              "retention", "readers", "rows", "delta_version", "updated_at")}}
        for t in catalog["tables"]]).rename(columns={"table": "table_name", "rows": "row_count"})
    columns = pd.DataFrame([
        {"table_name": t["table"], "column_name": c["name"], "data_type": c["type"],
         "description": c["description"]} for t in catalog["tables"] for c in t["columns"]],
        columns=["table_name", "column_name", "data_type", "description"])
    lineage = pd.DataFrame([{"source": s, "target": t["table"]}
                            for t in catalog["tables"] for s in t["sources"]])
    return {"catalog_tables": tables, "catalog_columns": columns, "catalog_lineage": lineage}


def markdown(catalog: dict) -> str:
    lines = [f"# Catalogue de données (généré le {catalog['generated_at']})", ""]
    for t in catalog["tables"]:
        lines += [f"## {t['table']}", "", t["description"] + ".", "",
                  f"- Responsable : {t['owner']}", f"- Classification : {t['classification']}",
                  f"- Conservation : {t['retention']}", f"- Lecteurs : {t['readers']}",
                  f"- Provenance : {', '.join(t['sources'])}",
                  f"- Lignes : {t['rows']} (version Delta {t['delta_version']}, {t['updated_at']})", "",
                  "| Colonne | Type | Description |", "|---|---|---|"]
        lines += [f"| {c['name']} | {c['type']} | {c['description']} |" for c in t["columns"]]
        lines.append("")
    return "\n".join(lines)


def run() -> dict:
    catalog = build()
    out = config.reports_dir()
    out.mkdir(parents=True, exist_ok=True)
    (out / "catalog.json").write_text(json.dumps(catalog, indent=2, ensure_ascii=False), encoding="utf-8")
    (out / "catalog.md").write_text(markdown(catalog), encoding="utf-8")
    if os.getenv("MART_DB_URL"):
        from sqlalchemy import create_engine

        from serving.publish import write

        engine = create_engine(os.environ["MART_DB_URL"])
        try:
            write(frames(catalog), engine)
        finally:
            engine.dispose()
    log.info("Catalogue : %d tables", len(catalog["tables"]))
    return catalog


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run()

"""Suite Great Expectations exécutée à l'entrée de la couche Silver.

Le lot candidat est validé AVANT d'être écrit : s'il échoue, Silver n'est pas modifiée.
Le lot brut est aussi évalué, pour montrer dans le rapport ce que le nettoyage corrige.
"""
import json
import logging
import os

os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")   # aucune télémétrie
import great_expectations as gx                           # noqa: E402
import great_expectations.expectations as gxe             # noqa: E402
from great_expectations.data_context.types.base import ProgressBarsConfig  # noqa: E402
import pandas as pd                                       # noqa: E402

from common import config, lake, schema                   # noqa: E402

logging.getLogger("great_expectations").setLevel(logging.WARNING)


def expectations() -> list:
    out = [gxe.ExpectColumnValuesToNotBeNull(column=c) for c in schema.REQUIRED_FIELDS]
    out += [
        gxe.ExpectColumnValuesToBeUnique(column="transaction_id"),
        gxe.ExpectColumnValuesToBeBetween(
            column="amount", min_value=schema.AMOUNT_MIN, max_value=schema.AMOUNT_MAX),
        gxe.ExpectColumnValuesToBeInSet(column="currency", value_set=schema.CURRENCIES),
        gxe.ExpectColumnValuesToBeInSet(column="country", value_set=schema.COUNTRIES),
        gxe.ExpectColumnValuesToBeInSet(column="payment_method", value_set=schema.PAYMENT_VALUES),
        gxe.ExpectColumnValuesToBeInSet(column="merchant_category", value_set=schema.CATEGORY_VALUES),
        gxe.ExpectColumnValuesToBeInSet(column="schema_version", value_set=[schema.SCHEMA_VERSION]),
        gxe.ExpectColumnValuesToBeInSet(column="is_fraud_simulated", value_set=[0, 1]),
    ]
    return out


def validate(frame: pd.DataFrame, stage: str) -> dict:
    context = gx.get_context(mode="ephemeral")
    context.variables.progress_bars = ProgressBarsConfig(globally=False)
    batch = (context.data_sources.add_pandas("pandas")
             .add_dataframe_asset(stage)
             .add_batch_definition_whole_dataframe("all")
             .get_batch(batch_parameters={"dataframe": frame}))
    suite = context.suites.add(gx.ExpectationSuite(name=f"transactions_{stage}"))
    for expectation in expectations():
        suite.add_expectation(expectation)
    result = batch.validate(suite)
    rows = [{"expectation": r.expectation_config.type,
             "column": r.expectation_config.kwargs.get("column"),
             "success": bool(r.success),
             "unexpected_count": int(r.result.get("unexpected_count", 0) or 0)}
            for r in result.results]
    return {"stage": stage, "rows": len(frame), "success": bool(result.success),
            "evaluated_at": lake.utcnow(), "results": rows}


def write_report(reports: list) -> None:
    out = config.reports_dir()
    out.mkdir(parents=True, exist_ok=True)
    (out / "quality_report.json").write_text(json.dumps(reports, indent=2), encoding="utf-8")
    lines = ["# Rapport de qualité (Great Expectations)", ""]
    for report in reports:
        lines += [f"## {report['stage']} : {report['rows']} lignes, "
                  f"{'SUCCÈS' if report['success'] else 'ÉCHEC'}", "",
                  "| Contrôle | Colonne | Résultat | Valeurs en défaut |", "|---|---|---|---|"]
        lines += [f"| {r['expectation']} | {r['column']} | {'OK' if r['success'] else 'KO'} "
                  f"| {r['unexpected_count']} |" for r in report["results"]]
        lines.append("")
    (out / "quality_report.md").write_text("\n".join(lines), encoding="utf-8")

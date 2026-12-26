"""Crée (ou met à jour) la connexion, les jeux de données, les graphiques et le
tableau de bord métier dans Superset. Relancer ne crée pas de doublon.

Lancé par le service superset-init, après `superset init`.
"""
import json
import os
import uuid

from superset.app import create_app

app = create_app()

with app.app_context():
    from superset import db, security_manager
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    DATABASE = "Restitution (tables Gold)"
    DASHBOARD = "Pilotage du risque de fraude"

    database = db.session.query(Database).filter_by(database_name=DATABASE).one_or_none()
    if database is None:
        database = Database(database_name=DATABASE)
        db.session.add(database)
    database.set_sqlalchemy_uri(os.environ["BI_DB_URL"])      # rôle en lecture seule
    database.expose_in_sqllab = True
    db.session.commit()

    def dataset(name, time_column=None):
        table = (db.session.query(SqlaTable)
                 .filter_by(table_name=name, schema="mart", database_id=database.id).one_or_none())
        if table is None:
            table = SqlaTable(table_name=name, schema="mart", database=database)
            db.session.add(table)
            db.session.commit()
        table.fetch_metadata()
        table.main_dttm_col = time_column
        db.session.commit()
        return table

    kpi = dataset("kpi_transactions", "day")
    customers = dataset("customer_risk", "last_event")
    scoring = dataset("fraud_scoring", "event_timestamp")
    reconciliation = dataset("reconciliation", "day")
    models = dataset("model_metrics")
    quality = dataset("quality_results", "evaluated_at")
    catalog = dataset("catalog_tables")

    def metric(expression, label):
        return {"expressionType": "SQL", "sqlExpression": expression, "label": label}

    def chart(name, table, viz_type, params):
        item = db.session.query(Slice).filter_by(slice_name=name).one_or_none()
        if item is None:
            item = Slice(slice_name=name)
            db.session.add(item)
        item.viz_type = viz_type
        item.datasource_type = "table"
        item.datasource_id = table.id
        item.params = json.dumps({"viz_type": viz_type, "datasource": f"{table.id}__table",
                                  "time_range": "No filter", "adhoc_filters": [], **params})
        db.session.commit()
        return item

    def big_number(name, table, expression, label, number_format="SMART_NUMBER"):
        return chart(name, table, "big_number_total", {
            "metric": metric(expression, label), "y_axis_format": number_format, "subheader": label})

    def raw_table(name, table, columns, order=None, limit=100):
        return chart(name, table, "table", {
            "query_mode": "raw", "all_columns": columns, "row_limit": limit,
            "order_by_cols": [json.dumps(order)] if order else []})

    rows = [
        [(big_number("Transactions", kpi, "SUM(tx_count)", "transactions"), 3, 30),
         (big_number("Montant total (EUR)", kpi, "SUM(amount_eur)", "euros"), 3, 30),
         (big_number("Transactions suspectes", kpi, "SUM(suspect_count)", "alertes du modèle"), 3, 30),
         (big_number("Taux de suspicion", kpi, "SUM(suspect_count)::float / NULLIF(SUM(tx_count),0)",
                     "part des transactions", ".2%"), 3, 30)],
        [(chart("Montant par jour et par canal (EUR)", kpi, "echarts_timeseries_line", {
            "x_axis": "day", "time_grain_sqla": "P1D", "groupby": ["channel"],
            "metrics": [metric("SUM(amount_eur)", "montant EUR")], "row_limit": 10000,
            "y_axis_format": "SMART_NUMBER"}), 8, 50),
         (chart("Clients par niveau de risque", customers, "pie", {
             "groupby": ["risk_level"], "metric": metric("COUNT(*)", "clients"),
             "row_limit": 10, "show_labels": True, "label_type": "key_percent"}), 4, 50)],
        [(chart("Alertes par pays", kpi, "echarts_timeseries_bar", {
            "x_axis": "country", "groupby": [], "metrics": [metric("SUM(suspect_count)", "alertes")],
            "row_limit": 50}), 6, 50),
         (chart("Taux de suspicion par segment client", kpi, "echarts_timeseries_bar", {
             "x_axis": "customer_segment", "groupby": [], "y_axis_format": ".2%",
             "metrics": [metric("SUM(suspect_count)::float / NULLIF(SUM(tx_count),0)", "taux")],
             "row_limit": 50}), 6, 50)],
        [(raw_table("Clients les plus à risque", customers,
                    ["customer_ref", "customer_segment", "main_country", "tx_count",
                     "total_amount_eur", "risk_score", "risk_level"], ["risk_score", False], 25), 6, 60),
         (raw_table("Dernières transactions suspectes", scoring,
                    ["event_timestamp", "transaction_id", "amount_eur", "country",
                     "merchant_category", "score", "scored_by_speed"], ["event_timestamp", False], 25), 6, 60)],
        [(raw_table("Réconciliation batch / temps réel", reconciliation,
                    ["day", "silver_total", "from_stream", "scored_batch", "scored_speed",
                     "mean_abs_score_gap", "missing_in_batch"], ["day", False], 15), 6, 50),
         (raw_table("Modèles comparés (données synthétiques)", models,
                    ["model", "published", "precision", "recall", "f1", "pr_auc", "roc_auc"]), 6, 50)],
        [(raw_table("Contrôles qualité Great Expectations", quality,
                    ["stage", "expectation", "column_name", "success", "unexpected_count"]), 6, 50),
         (raw_table("Catalogue des tables", catalog,
                    ["table_name", "owner", "classification", "retention", "row_count"]), 6, 50)],
    ]
    # La requête "Dernières transactions suspectes" ne garde que les alertes.
    suspects = rows[3][1][0]
    params = json.loads(suspects.params)
    params["adhoc_filters"] = [{"expressionType": "SQL", "clause": "WHERE",
                                "sqlExpression": "is_suspect = true"}]
    suspects.params = json.dumps(params)
    db.session.commit()

    dashboard = db.session.query(Dashboard).filter_by(slug="fraude").one_or_none()
    if dashboard is None:
        dashboard = Dashboard(slug="fraude")
        db.session.add(dashboard)
    position = {"DASHBOARD_VERSION_KEY": "v2",
                "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
                "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
                "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": DASHBOARD}}}
    slices = []
    for number, row in enumerate(rows, start=1):
        row_id = f"ROW-{number}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                            "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for item, width, height in row:
            key = f"CHART-{item.id}"
            position[row_id]["children"].append(key)
            position[key] = {"type": "CHART", "id": key, "children": [],
                             "parents": ["ROOT_ID", "GRID_ID", row_id],
                             "meta": {"chartId": item.id, "width": width, "height": height,
                                      "sliceName": item.slice_name,
                                      "uuid": str(item.uuid or uuid.uuid4())}}
            slices.append(item)
    dashboard.dashboard_title = DASHBOARD
    dashboard.published = True
    dashboard.position_json = json.dumps(position)
    dashboard.slices = slices
    db.session.commit()

    # Rôle « Analyste » : lecture des tableaux de bord, sans SQL Lab ni modification.
    role = security_manager.add_role("Analyste")
    permissions = list(security_manager.find_role("Gamma").permissions)
    for table in (kpi, customers, scoring, reconciliation, models, quality, catalog):
        permissions.append(security_manager.add_permission_view_menu("datasource_access", table.perm)
                           or security_manager.find_permission_view_menu("datasource_access", table.perm))
    role.permissions = [p for p in dict.fromkeys(permissions) if p is not None]
    viewer = security_manager.find_user(username=os.environ["SUPERSET_VIEWER_USER"])
    if viewer is None:
        security_manager.add_user(os.environ["SUPERSET_VIEWER_USER"], "Analyste", "Risque",
                                  "analyste@example.invalid", role,
                                  password=os.environ["SUPERSET_VIEWER_PASSWORD"])
    db.session.commit()
    print(f"Tableau de bord prêt : /superset/dashboard/fraude/ ({len(slices)} graphiques)")

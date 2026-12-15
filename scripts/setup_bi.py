"""Создаёт подключение, dataset, метрики и дашборд Superset для ДЗ-3."""

import json
import os
from urllib.parse import quote_plus

from superset import db, security_manager
from superset.app import create_app


TITLE = "Постсоветские страны — развитие"
SLUG = "post-soviet-development"
METRICS = [
    ("total_population", "Население, чел.", "SUM(population)", ",.0f"),
    (
        "gdp_per_capita_ppp",
        "ВВП на душу, межд. $ 2021",
        "SUM(gdp_ppp) / NULLIF(SUM(population) "
        "FILTER (WHERE gdp_ppp IS NOT NULL), 0)",
        ",.2f",
    ),
    (
        "weighted_life_expectancy",
        "Продолжительность жизни, лет",
        "SUM(life_expectancy * population) / NULLIF(SUM(population) "
        "FILTER (WHERE life_expectancy IS NOT NULL), 0)",
        ",.2f",
    ),
]


def main():
    app = create_app()
    with app.app_context():
        from superset.connectors.sqla.models import SqlaTable, SqlMetric
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        admin = security_manager.find_user(
            username=os.environ["SUPERSET_ADMIN_USERNAME"]
        )
        if admin is None:
            raise RuntimeError("Сначала выполните superset-init")

        existing = db.session.query(Dashboard).filter_by(slug=SLUG).one_or_none()
        if existing:
            print(f"Дашборд уже существует: /superset/dashboard/{SLUG}/")
            return

        database = (
            db.session.query(Database)
            .filter_by(database_name="Post-Soviet World")
            .one_or_none()
        )
        if database is None:
            database = Database(
                database_name="Post-Soviet World", expose_in_sqllab=True
            )
            database.sqlalchemy_uri = (
                "postgresql+psycopg2://bi_reader:bi_password@postgres:5432/"
                + quote_plus(os.environ["POSTGRES_DB"])
            )
            db.session.add(database)
            db.session.flush()

        dataset = (
            db.session.query(SqlaTable)
            .filter_by(
                database_id=database.id,
                schema="dm",
                table_name="post_soviet_development",
            )
            .one_or_none()
        )
        if dataset is None:
            dataset = SqlaTable(
                database=database,
                schema="dm",
                table_name="post_soviet_development",
                owners=[admin],
                main_dttm_col="year_date",
            )
            db.session.add(dataset)
            db.session.flush()
        dataset.fetch_metadata()
        dataset.main_dttm_col = "year_date"
        dataset.description = "Одна строка на страну бывшего СССР и год."

        for name, label, expression, number_format in METRICS:
            metric = next(
                (item for item in dataset.metrics if item.metric_name == name), None
            )
            if metric is None:
                metric = SqlMetric(metric_name=name, table=dataset)
                db.session.add(metric)
            metric.verbose_name = label
            metric.expression = expression
            metric.d3format = number_format
        db.session.flush()

        common = {
            "datasource": f"{dataset.id}__table",
            "time_range": "No filter",
            "granularity_sqla": "year_date",
            "adhoc_filters": [],
            "row_limit": 1000,
        }
        specs = [
            (
                "Население",
                "big_number_total",
                {"metric": "total_population", "y_axis_format": ",.0f"},
            ),
            (
                "ВВП на душу",
                "big_number_total",
                {"metric": "gdp_per_capita_ppp", "y_axis_format": ",.2f"},
            ),
            (
                "Продолжительность жизни",
                "big_number_total",
                {"metric": "weighted_life_expectancy", "y_axis_format": ",.2f"},
            ),
            (
                "Динамика ВВП на душу",
                "echarts_timeseries_line",
                {
                    "metrics": ["gdp_per_capita_ppp"],
                    "x_axis": "year_date",
                    "time_grain_sqla": "P1Y",
                    "groupby": [],
                    "y_axis_format": ",.0f",
                    "x_axis_title": "Год",
                    "y_axis_title": "Международные $ 2021",
                },
            ),
            (
                "ВВП на душу по странам",
                "echarts_timeseries_bar",
                {
                    "metrics": ["gdp_per_capita_ppp"],
                    "x_axis": "entity_name",
                    "groupby": [],
                    "order_desc": True,
                    "y_axis_format": ",.0f",
                    "x_axis_title": "Страна",
                    "y_axis_title": "Международные $ 2021",
                },
            ),
        ]

        charts = []
        for name, chart_type, options in specs:
            chart = (
                db.session.query(Slice)
                .filter_by(
                    slice_name=name,
                    datasource_id=dataset.id,
                    datasource_type="table",
                )
                .first()
            )
            if chart is None:
                chart = Slice(
                    slice_name=name,
                    datasource_id=dataset.id,
                    datasource_type="table",
                    owners=[admin],
                )
                db.session.add(chart)
            chart.viz_type = chart_type
            chart.params = json.dumps(
                {**common, "viz_type": chart_type, **options}, ensure_ascii=False
            )
            db.session.flush()
            charts.append(chart)

        positions = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
            "GRID_ID": {
                "id": "GRID_ID",
                "type": "GRID",
                "children": ["ROW-1", "ROW-2"],
                "parents": ["ROOT_ID"],
            },
            "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": TITLE}},
        }
        for row, row_charts in ((1, charts[:3]), (2, charts[3:])):
            row_id = f"ROW-{row}"
            chart_ids = [f"CHART-{chart.id}" for chart in row_charts]
            positions[row_id] = {
                "id": row_id,
                "type": "ROW",
                "children": chart_ids,
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            }
            for chart, chart_id in zip(row_charts, chart_ids):
                positions[chart_id] = {
                    "id": chart_id,
                    "type": "CHART",
                    "children": [],
                    "parents": ["ROOT_ID", "GRID_ID", row_id],
                    "meta": {
                        "chartId": chart.id,
                        "sliceName": chart.slice_name,
                        "uuid": str(chart.uuid),
                        "width": 4 if row == 1 else 6,
                        "height": 22 if row == 1 else 50,
                    },
                }

        period = "2020-01-01 : 2021-01-01"
        root_scope = {"rootPath": ["ROOT_ID"], "excluded": []}
        period_scope = {"rootPath": ["ROOT_ID"], "excluded": [charts[3].id]}
        filters = [
            {
                "id": "NATIVE_FILTER-period",
                "name": "Год",
                "filterType": "filter_time",
                "targets": [{}],
                "scope": period_scope,
                "cascadeParentIds": [],
                "controlValues": {},
                "defaultDataMask": {
                    "extraFormData": {"time_range": period},
                    "filterState": {"value": period},
                    "ownState": {},
                },
                "type": "NATIVE_FILTER",
            },
            {
                "id": "NATIVE_FILTER-country",
                "name": "Страна",
                "filterType": "filter_select",
                "targets": [
                    {"datasetId": dataset.id, "column": {"name": "entity_name"}}
                ],
                "scope": root_scope,
                "cascadeParentIds": [],
                "controlValues": {
                    "multiSelect": True,
                    "enableEmptyFilter": False,
                    "defaultToFirstItem": False,
                    "searchAllOptions": False,
                },
                "defaultDataMask": {
                    "extraFormData": {},
                    "filterState": {},
                    "ownState": {},
                },
                "type": "NATIVE_FILTER",
            },
        ]

        dashboard = Dashboard(
            dashboard_title=TITLE,
            slug=SLUG,
            published=True,
            owners=[admin],
            slices=charts,
            position_json=json.dumps(positions, ensure_ascii=False),
            json_metadata=json.dumps(
                {
                    "native_filter_configuration": filters,
                    "color_scheme": "supersetColors",
                    "refresh_frequency": 0,
                },
                ensure_ascii=False,
            ),
        )
        db.session.add(dashboard)
        db.session.commit()
        print(f"Готово: /superset/dashboard/{SLUG}/")


if __name__ == "__main__":
    main()


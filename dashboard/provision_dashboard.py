"""Provision the Sentiment Analysis dashboard in Apache Superset."""

import json
import os
import time
from urllib.parse import quote_plus

import psycopg2
import requests


# ============================================================
# CONFIGURATION
# ============================================================

BASE_URL = "http://localhost:8088"

ADMIN_USER = "admin"
ADMIN_PASSWORD = os.environ["SUPERSET_ADMIN_PASSWORD"]

PG_USER = os.environ["POSTGRES_USER"]
PG_PASSWORD = os.environ["POSTGRES_PASSWORD"]
PG_DATABASE = os.environ["POSTGRES_DB"]

DASHBOARD_TITLE = "Sentiment Analysis Dashboard"
DATABASE_NAME = "Sentiment Analytics"


session = requests.Session()
session.headers.update({
    "Content-Type": "application/json",
})


# ============================================================
# WAIT FOR GOLD TABLES
# ============================================================

def wait_for_tables():
    """Wait until both Gold tables are available."""

    for attempt in range(120):
        connection = None

        try:
            connection = psycopg2.connect(
                host="postgres",
                port=5432,
                dbname=PG_DATABASE,
                user=PG_USER,
                password=PG_PASSWORD,
                connect_timeout=5,
            )

            with connection.cursor() as cursor:
                cursor.execute("""
                    SELECT COUNT(*)
                    FROM information_schema.tables
                    WHERE table_schema = 'public'
                    AND table_name IN (
                        'gold_sentiment_hourly',
                        'gold_top_words'
                    )
                """)

                if cursor.fetchone()[0] == 2:
                    print("Gold tables are ready.")
                    return

        except Exception as exc:
            print(
                f"Waiting for PostgreSQL "
                f"({attempt + 1}/120): {str(exc)[:150]}"
            )

        finally:
            if connection:
                connection.close()

        time.sleep(10)

    raise RuntimeError("Gold tables were not created in time.")


# ============================================================
# SUPERSET API HELPERS
# ============================================================

def api(method, endpoint, **kwargs):
    """Send an authenticated request to the Superset API."""

    response = session.request(
        method,
        f"{BASE_URL}{endpoint}",
        timeout=60,
        **kwargs,
    )

    if not response.ok:
        raise RuntimeError(
            f"{method} {endpoint} failed: "
            f"{response.status_code} - {response.text}"
        )

    if response.content:
        return response.json()

    return {}


def login():
    """Authenticate and configure CSRF protection."""

    result = api(
        "POST",
        "/api/v1/security/login",
        json={
            "username": ADMIN_USER,
            "password": ADMIN_PASSWORD,
            "provider": "db",
            "refresh": True,
        },
    )

    session.headers["Authorization"] = (
        f"Bearer {result['access_token']}"
    )

    csrf = api(
        "GET",
        "/api/v1/security/csrf_token/",
    )

    session.headers["X-CSRFToken"] = csrf["result"]
    session.headers["Referer"] = BASE_URL

    print("Superset authentication successful.")


# ============================================================
# DATABASE
# ============================================================

def get_database():
    """Get or create the PostgreSQL database connection."""

    databases = api("GET", "/api/v1/database/")

    for database in databases.get("result", []):
        if database.get("database_name") == DATABASE_NAME:
            print("Using existing Superset database.")
            return database["id"]

    uri = (
        "postgresql+psycopg2://"
        f"{quote_plus(PG_USER)}:"
        f"{quote_plus(PG_PASSWORD)}"
        f"@postgres:5432/{PG_DATABASE}"
    )

    result = api(
        "POST",
        "/api/v1/database/",
        json={
            "database_name": DATABASE_NAME,
            "sqlalchemy_uri": uri,
            "expose_in_sqllab": True,
            "allow_ctas": False,
            "allow_cvas": False,
            "allow_dml": False,
            "allow_file_upload": False,
        },
    )

    print("Created Superset database connection.")

    return result["id"]


# ============================================================
# DATASETS
# ============================================================

def get_dataset(database_id, table_name):
    """Get or register a physical PostgreSQL dataset."""

    datasets = api("GET", "/api/v1/dataset/")

    for dataset in datasets.get("result", []):
        database = dataset.get("database") or {}

        existing_database_id = (
            database.get("id")
            if isinstance(database, dict)
            else database
        )

        if (
            dataset.get("table_name") == table_name
            and dataset.get("schema") == "public"
            and existing_database_id == database_id
        ):
            print(f"Using existing dataset: {table_name}")
            return dataset["id"]

    result = api(
        "POST",
        "/api/v1/dataset/",
        json={
            "database": database_id,
            "schema": "public",
            "table_name": table_name,
        },
    )

    print(f"Registered dataset: {table_name}")

    return result["id"]


def get_sql_dataset(database_id, name, sql):
    """Get or create a virtual dataset."""

    datasets = api("GET", "/api/v1/dataset/")

    for dataset in datasets.get("result", []):
        if dataset.get("table_name") == name:
            print(f"Using existing virtual dataset: {name}")
            return dataset["id"]

    result = api(
        "POST",
        "/api/v1/dataset/",
        json={
            "database": database_id,
            "schema": "public",
            "table_name": name,
            "sql": sql,
        },
    )

    print(f"Created virtual dataset: {name}")

    return result["id"]


# ============================================================
# DASHBOARD
# ============================================================

def get_dashboard():
    """Get or create the dashboard."""

    dashboards = api("GET", "/api/v1/dashboard/")

    for dashboard in dashboards.get("result", []):
        if dashboard.get("dashboard_title") == DASHBOARD_TITLE:
            print("Using existing dashboard.")
            return dashboard["id"]

    result = api(
        "POST",
        "/api/v1/dashboard/",
        json={
            "dashboard_title": DASHBOARD_TITLE,
            "published": True,
            "slug": "sentiment-analysis-dashboard",
        },
    )

    print("Created dashboard.")

    return result["id"]


# ============================================================
# CHARTS
# ============================================================

def get_chart(
    dataset_id,
    name,
    viz_type,
    params,
    dashboard_id,
):
    """Create or update a chart without duplicating it."""

    charts = api("GET", "/api/v1/chart/")

    chart_id = None

    for chart in charts.get("result", []):
        if chart.get("slice_name") == name:
            chart_id = chart["id"]
            break

    payload = {
        "slice_name": name,
        "datasource_id": dataset_id,
        "datasource_type": "table",
        "viz_type": viz_type,
        "params": json.dumps(params),
        "dashboards": [dashboard_id],
    }

    if chart_id is not None:
        api(
            "PUT",
            f"/api/v1/chart/{chart_id}",
            json=payload,
        )

        print(f"Updated chart: {name}")

        return chart_id

    result = api(
        "POST",
        "/api/v1/chart/",
        json=payload,
    )

    print(f"Created chart: {name}")

    return result["id"]


def sql_metric(
    column,
    label,
    option_name,
    aggregation="SUM",
):
    """Create a Superset SQL metric."""

    return {
        "expressionType": "SQL",
        "sqlExpression": f"{aggregation}({column})",
        "label": label,
        "hasCustomLabel": True,
        "optionName": option_name,
    }


# ============================================================
# DASHBOARD LAYOUT
# ============================================================

def update_layout(dashboard_id, chart_ids):
    """
    Dashboard layout:

    Row 1: Four KPI cards
    Row 2: Hourly trend + sentiment distribution
    Row 3: Posts by language + positive rate by language
    Rows 4-5: Word clouds (positive, negative, French, Arabic)

    No table charts are included.
    """

    if len(chart_ids) != 12:
        raise ValueError(
            f"Expected 12 charts, received {len(chart_ids)}"
        )

    layout = {
        "DASHBOARD_VERSION_KEY": "v2",

        "ROOT_ID": {
            "id": "ROOT_ID",
            "type": "ROOT",
            "children": ["GRID_ID"],
            "meta": {},
        },

        "GRID_ID": {
            "id": "GRID_ID",
            "type": "GRID",
            "children": [],
            "meta": {},
        },
    }

    sections = [
        # Four KPI cards
        (chart_ids[0:4], [3, 3, 3, 3], 24),

        # Hourly trend + distribution
        (chart_ids[4:6], [8, 4], 50),

        # Languages
        (chart_ids[6:8], [4, 8], 50),

        # Word clouds
        (chart_ids[8:10], [6, 6], 50),
        (chart_ids[10:12], [6, 6], 50),
    ]

    for row_index, (row_charts, widths, height) in enumerate(sections):
        row_id = f"ROW-{row_index + 1}"

        chart_keys = [
            f"CHART-{chart_id}"
            for chart_id in row_charts
        ]

        layout["GRID_ID"]["children"].append(row_id)

        layout[row_id] = {
            "id": row_id,
            "type": "ROW",
            "children": chart_keys,
            "meta": {},
        }

        for chart_id, chart_key, width in zip(
            row_charts,
            chart_keys,
            widths,
        ):
            layout[chart_key] = {
                "id": chart_key,
                "type": "CHART",
                "children": [],
                "meta": {
                    "chartId": chart_id,
                    "width": width,
                    "height": height,
                },
            }

    api(
        "PUT",
        f"/api/v1/dashboard/{dashboard_id}",
        json={
            "position_json": json.dumps(layout),
            "published": True,
            "json_metadata": json.dumps({
                "show_native_filters": True,
                "refresh_frequency": 60,
                "cross_filters_enabled": True,
            }),
        },
    )

    print("Dashboard layout updated.")


# ============================================================
# MAIN
# ============================================================

def main():

    # 1. Wait for Gold tables
    wait_for_tables()

    # 2. Authenticate
    login()

    # 3. Register database
    database_id = get_database()

    # 4. Register physical datasets
    words_dataset = get_dataset(
        database_id,
        "gold_top_words",
    )

    # 5. Create or retrieve dashboard
    dashboard_id = get_dashboard()

    # ========================================================
    # VIRTUAL DATASET SQL
    # ========================================================

    kpi_sql = """
        SELECT
            SUM(nb_posts) AS total_posts,
            SUM(nb_positive) AS positive_posts,
            SUM(nb_negative) AS negative_posts,
            ROUND(
                100.0 * SUM(nb_positive)
                / NULLIF(SUM(nb_posts), 0),
                2
            ) AS positive_rate
        FROM gold_sentiment_hourly
    """

    trend_sql = """
        SELECT
            CAST(hour AS TIMESTAMP) AS hour,
            SUM(nb_positive) AS positive_posts,
            SUM(nb_negative) AS negative_posts
        FROM gold_sentiment_hourly
        GROUP BY hour
    """

    distribution_sql = """
        SELECT
            sentiment,
            SUM(total) AS total
        FROM (
            SELECT
                'positive' AS sentiment,
                SUM(nb_positive) AS total
            FROM gold_sentiment_hourly

            UNION ALL

            SELECT
                'negative' AS sentiment,
                SUM(nb_negative) AS total
            FROM gold_sentiment_hourly
        ) AS sentiment_totals
        GROUP BY sentiment
    """

    # ========================================================
    # REGISTER VIRTUAL DATASETS
    # ========================================================

    kpi_dataset = get_sql_dataset(
        database_id,
        "dashboard_sentiment_kpis",
        kpi_sql,
    )

    trend_dataset = get_sql_dataset(
        database_id,
        "dashboard_sentiment_trend",
        trend_sql,
    )

    distribution_dataset = get_sql_dataset(
        database_id,
        "dashboard_sentiment_distribution",
        distribution_sql,
    )

    # ========================================================
    # CREATE CHARTS
    # ========================================================

    chart_ids = []

    # --------------------------------------------------------
    # 1. TOTAL POSTS
    # --------------------------------------------------------

    chart_ids.append(
        get_chart(
            kpi_dataset,
            "Total Posts",
            "big_number_total",
            {
                "datasource": f"{kpi_dataset}__table",
                "viz_type": "big_number_total",
                "metric": sql_metric(
                    "total_posts",
                    "Total Posts",
                    "metric_total_posts",
                ),
            },
            dashboard_id,
        )
    )

    # --------------------------------------------------------
    # 2. POSITIVE POSTS
    # --------------------------------------------------------

    chart_ids.append(
        get_chart(
            kpi_dataset,
            "Positive Posts",
            "big_number_total",
            {
                "datasource": f"{kpi_dataset}__table",
                "viz_type": "big_number_total",
                "metric": sql_metric(
                    "positive_posts",
                    "Positive Posts",
                    "metric_positive_posts",
                ),
            },
            dashboard_id,
        )
    )

    # --------------------------------------------------------
    # 3. NEGATIVE POSTS
    # --------------------------------------------------------

    chart_ids.append(
        get_chart(
            kpi_dataset,
            "Negative Posts",
            "big_number_total",
            {
                "datasource": f"{kpi_dataset}__table",
                "viz_type": "big_number_total",
                "metric": sql_metric(
                    "negative_posts",
                    "Negative Posts",
                    "metric_negative_posts",
                ),
            },
            dashboard_id,
        )
    )

    # --------------------------------------------------------
    # 4. POSITIVE RATE
    # --------------------------------------------------------

    chart_ids.append(
        get_chart(
            kpi_dataset,
            "Positive Rate",
            "big_number_total",
            {
                "datasource": f"{kpi_dataset}__table",
                "viz_type": "big_number_total",
                "metric": sql_metric(
                    "positive_rate",
                    "Positive Rate",
                    "metric_positive_rate",
                    aggregation="MAX",
                ),
            },
            dashboard_id,
        )
    )

    # --------------------------------------------------------
    # 5. HOURLY SENTIMENT EVOLUTION
    # --------------------------------------------------------

    chart_ids.append(
        get_chart(
            trend_dataset,
            "Hourly Sentiment Evolution",
            "echarts_timeseries_line",
            {
                "datasource": f"{trend_dataset}__table",
                "viz_type": "echarts_timeseries_line",

                # Superset temporal column
                "granularity_sqla": "hour",
                "time_grain_sqla": "PT1H",
                "time_range": "No filter",

                "x_axis": "hour",

                "metrics": [
                    sql_metric(
                        "positive_posts",
                        "Positive Posts",
                        "metric_trend_positive",
                    ),
                    sql_metric(
                        "negative_posts",
                        "Negative Posts",
                        "metric_trend_negative",
                    ),
                ],

                "groupby": [],
                "row_limit": 1000,
            },
            dashboard_id,
        )
    )

    # --------------------------------------------------------
    # 6. SENTIMENT DISTRIBUTION
    # --------------------------------------------------------

    chart_ids.append(
        get_chart(
            distribution_dataset,
            "Sentiment Distribution",
            "pie",
            {
                "datasource": f"{distribution_dataset}__table",
                "viz_type": "pie",

                "groupby": ["sentiment"],

                "metric": sql_metric(
                    "total",
                    "Total Posts",
                    "metric_distribution_total",
                ),

                "row_limit": 100,
            },
            dashboard_id,
        )
    )

    # --------------------------------------------------------
    # 7-8. RÉPARTITION ET TENDANCE PAR LANGUE
    # --------------------------------------------------------

    hourly_dataset = get_dataset(database_id, "gold_sentiment_hourly")

    chart_ids.append(
        get_chart(
            hourly_dataset,
            "Posts by Language",
            "pie",
            {
                "datasource": f"{hourly_dataset}__table",
                "viz_type": "pie",
                "groupby": ["lang"],
                "metric": sql_metric("nb_posts", "Posts", "metric_lang_posts"),
                "row_limit": 10,
            },
            dashboard_id,
        )
    )

    chart_ids.append(
        get_chart(
            hourly_dataset,
            "Positive Rate by Language",
            "echarts_timeseries_line",
            {
                "datasource": f"{hourly_dataset}__table",
                "viz_type": "echarts_timeseries_line",
                "granularity_sqla": "hour",
                "time_grain_sqla": "PT1H",
                "time_range": "No filter",
                "x_axis": "hour",
                "metrics": [{
                    "expressionType": "SQL",
                    "sqlExpression":
                        "100.0 * SUM(nb_positive) / NULLIF(SUM(nb_posts), 0)",
                    "label": "Positive %",
                    "hasCustomLabel": True,
                    "optionName": "metric_lang_rate",
                }],
                "groupby": ["lang"],
                "row_limit": 1000,
            },
            dashboard_id,
        )
    )

    # --------------------------------------------------------
    # 9-12. NUAGES DE MOTS
    # --------------------------------------------------------

    clouds = [
        ("Word Cloud - Positive", "sentiment", "positive"),
        ("Word Cloud - Negative", "sentiment", "negative"),
        ("Word Cloud - French", "lang", "fr"),
        ("Word Cloud - Arabic", "lang", "ar"),
    ]

    for name, column, value in clouds:
        chart_ids.append(
            get_chart(
                words_dataset,
                name,
                "word_cloud",
                {
                    "datasource": f"{words_dataset}__table",
                    "viz_type": "word_cloud",
                    "series": "word",
                    "metric": sql_metric("count", "Word Count", "metric_cloud"),
                    "adhoc_filters": [{
                        "clause": "WHERE",
                        "subject": column,
                        "operator": "==",
                        "comparator": value,
                        "expressionType": "SIMPLE",
                    }],
                    "row_limit": 80,
                    "size_from": 12,
                    "size_to": 60,
                    "rotation": "flat",
                },
                dashboard_id,
            )
        )

    # ========================================================
    # UPDATE DASHBOARD LAYOUT
    # ========================================================

    update_layout(
        dashboard_id,
        chart_ids,
    )

    # ========================================================
    # FINISHED
    # ========================================================

    print("\n======================================")
    print("SENTIMENT DASHBOARD PROVISIONED")
    print(f"Charts configured: {len(chart_ids)}")
    print("Table charts excluded from dashboard.")
    print(f"{BASE_URL}/dashboard/{dashboard_id}/")
    print("======================================")


if __name__ == "__main__":
    main()
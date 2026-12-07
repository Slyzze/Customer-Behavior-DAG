"""Customer Behavior Analysis DAG.

Construit chaque jour les objets analytiques de suivi de l'engagement client,
des achats répétés et de la rétention par cohorte d'un site e-commerce :

1. chargement incrémental des événements de la veille (MERGE idempotent) ;
2. contrôle qualité : la partition du jour n'est pas vide ;
3. métriques par session, puis par client (RFM, statut d'activité) ;
4. vues de reporting : segments clients et rétention par cohorte.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.decorators import dag
from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator
from airflow.utils.task_group import TaskGroup

WAREHOUSE_CONN_ID = "snowflake_default"  # adapter pour Redshift ou Postgres

DEFAULT_ARGS = {
    "owner": "analytics_engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "conn_id": WAREHOUSE_CONN_ID,
}


@dag(
    dag_id="customer_behavior",
    schedule="0 3 * * *",  # tous les jours à 3 h UTC
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    template_searchpath=["/opt/airflow/sql"],
    tags=["analytics", "customer_behavior"],
    doc_md=__doc__,
)
def customer_behavior():
    load_events = SQLExecuteQueryOperator(
        task_id="load_events_incremental",
        sql="staging/load_events_incremental.sql",
    )

    check_events = SQLCheckOperator(
        task_id="check_events_not_empty",
        sql="checks/events_not_empty.sql",
    )

    with TaskGroup(group_id="transforms") as transforms:
        session_metrics = SQLExecuteQueryOperator(
            task_id="session_metrics",
            sql="transforms/create_session_metrics.sql",
        )
        customer_metrics = SQLExecuteQueryOperator(
            task_id="customer_metrics",
            sql="transforms/create_customer_metrics.sql",
        )
        session_metrics >> customer_metrics

    with TaskGroup(group_id="reporting") as reporting:
        SQLExecuteQueryOperator(
            task_id="customer_behavior_report",
            sql="reporting/customer_behavior_report.sql",
        )
        SQLExecuteQueryOperator(
            task_id="cohort_retention",
            sql="reporting/cohort_retention.sql",
        )

    load_events >> check_events >> transforms >> reporting


customer_behavior()

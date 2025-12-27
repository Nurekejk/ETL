from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from clickhouse_hook import ClickHouseHook
import os

default_args = {
    "retries": 1,  # по ТЗ "retries ≥ 1"
}

with DAG(
    dag_id="etl_clickhouse_pipeline",
    start_date=datetime(2024, 12, 1),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args
) as dag:

    def create_tables():
        hook = ClickHouseHook()
        for file in ["ddl_raw.sql", "ddl_stg.sql", "ddl_dm.sql"]:
            sql_path = f"/opt/airflow/sql/{file}"
            with open(sql_path, "r") as f:
                hook.run(f.read())

    def load_raw():
        hook = ClickHouseHook()

    # Загрузка RAW событий
        hook.run("""
            INSERT INTO raw.events_raw
            SELECT *
            FROM file('events.csv', 'CSVWithNames');
        """)

        # Загрузка RAW пользователей
        hook.run("""
            INSERT INTO raw.users_raw
            SELECT *
            FROM file('users.csv', 'CSVWithNames');
        """)

    def build_stg(**context):
        ds = context["ds"]  # дата запуска DAG
        hook = ClickHouseHook()

        # удаляем данные на эту дату → ИДЕМПОТЕНТНОСТЬ
        hook.run(f"ALTER TABLE stg.events DELETE WHERE toDate(event_ts) = toDate('{ds}');")

        # вставляем очищенные и дедуплицированные события
        hook.run(f"""
        INSERT INTO stg.events
        SELECT
            event_id,
            coalesce(event_ts, toDateTime('1970-01-01 00:00:00')),
            user_id,
            merchant_id,
            event_type,
            toFloat64OrZero(replaceAll(amount, ' ', '')),
            updated_at
        FROM (
            SELECT *,
                row_number() OVER (PARTITION BY event_id ORDER BY updated_at DESC) AS rn
            FROM raw.events_raw
        )
        WHERE rn = 1 AND toDate(coalesce(event_ts, updated_at)) = toDate('{ds}');
        """)

        # обновляем пользователей
        hook.run("TRUNCATE TABLE stg.users;")  # безопасно
        hook.run("INSERT INTO stg.users SELECT * FROM raw.users_raw;")

    def build_dm(**context):
        ds = context["ds"]
        hook = ClickHouseHook()

        # удаляем старый результат за дату → ИДЕМПОТЕНТНО
        hook.run(f"ALTER TABLE dm.merchant_daily DELETE WHERE event_date = toDate('{ds}');")

        # пересчёт витрины за {{ ds }}
        hook.run(f"""
        INSERT INTO dm.merchant_daily
        SELECT
            toDate(e.event_ts) AS event_date,
            e.merchant_id,
            u.city,
            countIf(e.event_type = 'open') AS events_open,
            countIf(e.event_type = 'add_to_cart') AS events_add_to_cart,
            countIf(e.event_type = 'purchase') AS events_purchase,
            sumIf(e.amount, e.event_type = 'purchase') AS purchase_amount_sum,
            if(countIf(e.event_type = 'open') = 0, 0,
               countIf(e.event_type = 'purchase') / countIf(e.event_type = 'open')) AS conversion_rate
        FROM stg.events e
        LEFT JOIN stg.users u ON e.user_id = u.user_id
        WHERE toDate(e.event_ts) = toDate('{ds}')
        GROUP BY event_date, merchant_id, city;
        """)

    create_tables = PythonOperator(task_id="create_tables", python_callable=create_tables)
    load_raw = PythonOperator(task_id="load_raw", python_callable=load_raw)
    build_stg = PythonOperator(task_id="build_stg", python_callable=build_stg, provide_context=True)
    build_dm = PythonOperator(task_id="build_dm", python_callable=build_dm, provide_context=True)

    create_tables >> load_raw >> build_stg >> build_dm
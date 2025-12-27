import os

from airflow.hooks.base import BaseHook
from clickhouse_driver import Client


class ClickHouseHook(BaseHook):
    """
    Простой кастомный хук для ClickHouse.

    - Берёт параметры подключения из ENV:
      CLICKHOUSE_HOST, CLICKHOUSE_PORT, CLICKHOUSE_DB, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD
    - Использует clickhouse-driver (native TCP протокол, порт 9000)
    - Метод run(sql: str) умеет выполнять сразу несколько стейтментов из одного файла,
      разделяя их по ';' (ClickHouse не любит multi-statement одним запросом).
    """

    def __init__(self) -> None:
        super().__init__()

        self.host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
        self.port = int(os.getenv("CLICKHOUSE_PORT", "9000"))
        self.db = os.getenv("CLICKHOUSE_DB", "default")
        self.user = os.getenv("CLICKHOUSE_USER", "default")
        self.password = os.getenv("CLICKHOUSE_PASSWORD", "")

        self.client = Client(
            host=self.host,
            port=self.port,
            database=self.db,
            user=self.user,
            password=self.password,
        )

    def run(self, sql: str):
        """
        Выполняет один или несколько SQL-стейтментов.

        sql может быть:
        - одним запросом: "CREATE TABLE ..."
        - или файлом с несколькими запросами, разделёнными ';'

        Мы режем строку по ';' и выполняем каждый кусок отдельно.
        """
        statements = [s.strip() for s in sql.split(";") if s.strip()]
        results = []
        for stmt in statements:
            results.append(self.client.execute(stmt))
        return results
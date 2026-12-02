
from datetime import datetime

import pymysql
import psycopg2

from airflow.sdk import dag, task
from airflow.sdk.bases.hook import BaseHook


@dag(
    dag_id="test_database_connections",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["testing", "database"],
)
def test_database_connections():

    @task
    def test_mysql():
        mysql = BaseHook.get_connection("mysql_source")

        conn = pymysql.connect(
            host=mysql.host,
            port=mysql.port or 3306,
            user=mysql.login,
            password=mysql.password or "",
            database=mysql.schema,
            connect_timeout=10,
        )

        cursor = conn.cursor()
        cursor.execute("SHOW TABLES")
        tables = [row[0] for row in cursor.fetchall()]

        print("MYSQL CONNECTION: SUCCESS")
        print("Tables:", tables)

        conn.close()

    @task
    def test_postgresql():
        pg = BaseHook.get_connection("warehouse_target")

        conn = psycopg2.connect(
            host=pg.host,
            port=pg.port or 5432,
            user=pg.login,
            password=pg.password,
            dbname=pg.schema,
            connect_timeout=10,
        )

        cursor = conn.cursor()
        cursor.execute("SELECT current_database()")

        print("POSTGRESQL CONNECTION: SUCCESS")
        print("Database:", cursor.fetchone()[0])

        conn.close()

    test_mysql() 
    test_postgresql()


test_database_connections()

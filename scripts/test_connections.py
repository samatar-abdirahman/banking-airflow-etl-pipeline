
from airflow.hooks.base import BaseHook
import pymysql
import psycopg2

print("Testing MySQL...")

mysql = BaseHook.get_connection("mysql_source")

conn = pymysql.connect(
    host=mysql.host,
    port=mysql.port or 3306,
    user=mysql.login,
    password=mysql.password or "",
    database=mysql.schema,
    connect_timeout=10
)

cur = conn.cursor()
cur.execute("SHOW TABLES")
print("MYSQL SUCCESS:", [x[0] for x in cur.fetchall()])
conn.close()

print("\nTesting PostgreSQL...")

pg = BaseHook.get_connection("warehouse_target")

conn = psycopg2.connect(
    host=pg.host,
    port=pg.port or 5432,
    user=pg.login,
    password=pg.password,
    dbname=pg.schema,
    connect_timeout=10
)

cur = conn.cursor()
cur.execute("SELECT current_database()")
print("POSTGRESQL SUCCESS:", cur.fetchone()[0])
conn.close()

print("\nALL CONNECTION TESTS PASSED!")

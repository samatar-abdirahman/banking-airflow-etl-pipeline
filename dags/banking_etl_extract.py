
import json

import pandas as pd
import pymysql
import psycopg2
import pendulum

from airflow.sdk import dag, task
from airflow.sdk.bases.hook import BaseHook


SOURCE_TABLES = {
    "branches": "branch_id",
    "customers": "customer_id",
    "accounts": "account_id",
    "transactions": "transaction_id",
    "loans": "loan_id",
}

# Hargeisa / East Africa Time (UTC+3)
TIMEZONE = "Africa/Mogadishu"


@dag(
    dag_id="banking_etl_pipeline",
    schedule="0 16 * * *",
    start_date=pendulum.datetime(
        2026, 12, 1, tz=TIMEZONE
    ),
    catchup=False,
    max_active_runs=1,
    tags=["banking", "etl", "mysql", "postgres", "incremental"],
)
def banking_etl_pipeline():

    # ==========================================
    # 1. EXTRACT - Extract only NEW records
    # ==========================================

    @task
    def extract():

        mysql = BaseHook.get_connection("mysql_source")
        pg = BaseHook.get_connection("warehouse_target")

        source_conn = pymysql.connect(
            host=mysql.host,
            port=mysql.port or 3306,
            user=mysql.login,
            password=mysql.password or "",
            database=mysql.schema,
            connect_timeout=10,
            cursorclass=pymysql.cursors.DictCursor,
        )

        warehouse_conn = psycopg2.connect(
            host=pg.host,
            port=pg.port or 5432,
            user=pg.login,
            password=pg.password,
            dbname=pg.schema,
        )

        extracted_files = {}

        try:
            warehouse_cursor = warehouse_conn.cursor()
            source_cursor = source_conn.cursor()

            for table, primary_key in SOURCE_TABLES.items():

                # Check whether warehouse table exists
                warehouse_cursor.execute(
                    "SELECT to_regclass(%s)",
                    (f"public.{table}",)
                )

                table_exists = warehouse_cursor.fetchone()[0]

                if table_exists:
                    # Find the latest loaded ID
                    warehouse_cursor.execute(
                        f'SELECT COALESCE(MAX("{primary_key}"::BIGINT), 0) '
                        f'FROM "{table}"'
                    )

                    last_id = warehouse_cursor.fetchone()[0]

                else:
                    last_id = 0

                print(f"TABLE: {table}")
                print(f"LAST LOADED ID: {last_id}")

                # Extract only records with NEW IDs
                source_cursor.execute(
                    f"SELECT * FROM `{table}` "
                    f"WHERE `{primary_key}` > %s "
                    f"ORDER BY `{primary_key}`",
                    (last_id,)
                )

                records = source_cursor.fetchall()

                if records:

                    file_path = f"/tmp/{table}_raw.json"

                    with open(
                        file_path, "w", encoding="utf-8"
                    ) as file:

                        json.dump(
                            records,
                            file,
                            default=str,
                            ensure_ascii=False
                        )

                    extracted_files[table] = file_path

                print(f"NEW RECORDS EXTRACTED: {len(records)}")

            source_cursor.close()
            warehouse_cursor.close()

        finally:
            source_conn.close()
            warehouse_conn.close()

        print("INCREMENTAL EXTRACTION COMPLETED")

        return extracted_files

    # ==========================================
    # 2. TRANSFORM - Clean extracted data
    # ==========================================

    @task
    def transform(extracted_files):

        transformed_files = {}

        for table, file_path in extracted_files.items():

            with open(file_path, "r", encoding="utf-8") as file:
                records = json.load(file)

            df = pd.DataFrame(records)

            original_count = len(df)

            # Remove duplicate rows
            df = df.drop_duplicates()

            # Clean string columns
            for column in df.select_dtypes(
                include=["object"]
            ).columns:

                df[column] = df[column].apply(
                    lambda value: value.strip()
                    if isinstance(value, str)
                    else value
                )

            # Replace empty strings with NULL
            df = df.replace(r"^\s*$", None, regex=True)

            transformed_path = f"/tmp/{table}_clean.json"

            df.to_json(
                transformed_path,
                orient="records",
                date_format="iso"
            )

            transformed_files[table] = transformed_path

            print(f"TRANSFORMED: {table}")
            print(f"BEFORE: {original_count}")
            print(f"AFTER: {len(df)}")
            print(
                f"DUPLICATES REMOVED: "
                f"{original_count - len(df)}"
            )

        print("TRANSFORMATION COMPLETED")

        return transformed_files

    # ==========================================
    # 3. LOAD - Load new records into Warehouse
    # ==========================================

    @task
    def load(transformed_files):

        if not transformed_files:
            print("NO NEW DATA TO LOAD")
            return

        pg = BaseHook.get_connection("warehouse_target")

        conn = psycopg2.connect(
            host=pg.host,
            port=pg.port or 5432,
            user=pg.login,
            password=pg.password,
            dbname=pg.schema,
        )

        try:
            cursor = conn.cursor()

            for table, file_path in transformed_files.items():

                with open(
                    file_path, "r", encoding="utf-8"
                ) as file:
                    records = json.load(file)

                if not records:
                    print(f"NO DATA TO LOAD: {table}")
                    continue

                primary_key = SOURCE_TABLES[table]
                columns = list(records[0].keys())

                if primary_key not in columns:
                    raise ValueError(
                        f"Missing primary key in {table}: "
                        f"{primary_key}"
                    )

                # Create table if it does not exist
                column_definitions = [
                    f'"{column}" TEXT'
                    for column in columns
                ]

                create_sql = f'''
                    CREATE TABLE IF NOT EXISTS "{table}" (
                        {", ".join(column_definitions)}
                    )
                '''

                cursor.execute(create_sql)

                # Check existing primary key constraint
                cursor.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM pg_constraint
                        WHERE conrelid = to_regclass(%s)
                        AND contype = 'p'
                    )
                    """,
                    (f"public.{table}",)
                )

                has_primary_key = cursor.fetchone()[0]

                # Add primary key if missing
                if not has_primary_key:

                    cursor.execute(
                        f'ALTER TABLE "{table}" '
                        f'ADD PRIMARY KEY ("{primary_key}")'
                    )

                # Prepare UPSERT query
                column_names = ", ".join(
                    f'"{column}"' for column in columns
                )

                placeholders = ", ".join(
                    ["%s"] * len(columns)
                )

                update_columns = [
                    column for column in columns
                    if column != primary_key
                ]

                if update_columns:

                    conflict_action = (
                        "DO UPDATE SET " + ", ".join(
                            f'"{column}" = EXCLUDED."{column}"'
                            for column in update_columns
                        )
                    )

                else:
                    conflict_action = "DO NOTHING"

                insert_sql = f'''
                    INSERT INTO "{table}" ({column_names})
                    VALUES ({placeholders})
                    ON CONFLICT ("{primary_key}")
                    {conflict_action}
                '''

                for record in records:

                    values = [
                        None if record.get(column) is None
                        else str(record.get(column))
                        for column in columns
                    ]

                    cursor.execute(insert_sql, values)

                conn.commit()

                print(f"UPSERT COMPLETED: {table}")
                print(f"NEW RECORDS PROCESSED: {len(records)}")

            cursor.close()

        except Exception:
            conn.rollback()
            raise

        finally:
            conn.close()

        print("DATA LOADING COMPLETED")

    # ==========================================
    # ETL WORKFLOW
    # ==========================================

    extracted = extract()

    transformed = transform(extracted)

    load(transformed)


banking_etl_pipeline()

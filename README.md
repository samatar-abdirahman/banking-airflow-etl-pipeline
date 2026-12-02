# Banking ETL Pipeline with Apache Airflow

## Project Overview

This project implements an automated **Banking ETL Pipeline** using Apache Airflow to extract data from a Bank Management System, transform and clean the data using Python and Pandas, and load it into a PostgreSQL Data Warehouse.

The pipeline is designed to run automatically on a daily schedule and uses incremental extraction to retrieve only newly added records from the source database.

## Architecture

```text
Bank Management System
        |
        | MySQL Database
        v
   Apache Airflow
        |
        v
      EXTRACT
  Retrieve New Records
        |
        v
     TRANSFORM
  Clean and Process Data
        |
        v
       LOAD
  PostgreSQL Data Warehouse
```

## Technologies Used

- **Apache Airflow 3.3.1** – Workflow orchestration and scheduling
- **Python** – ETL development
- **Pandas** – Data cleaning and transformation
- **MySQL** – Source database
- **PostgreSQL** – Data warehouse
- **Docker & Docker Compose** – Containerization and service management
- **PyMySQL** – MySQL database connectivity
- **Psycopg2** – PostgreSQL database connectivity

## ETL Workflow

### 1. Extract

The extraction task connects to the MySQL database of the Bank Management System.

It extracts data from five source tables:

- branches
- customers
- accounts
- transactions
- loans

The pipeline uses incremental extraction based on each table's primary key. It checks the latest loaded ID in the PostgreSQL Data Warehouse and retrieves only records with new IDs.

### 2. Transform

The transformation task uses Python and Pandas to clean the extracted data.

Operations include:

- Removing duplicate records
- Trimming unnecessary whitespace from string values
- Replacing empty strings with NULL values
- Preparing cleaned records for loading

### 3. Load

The loading task transfers the transformed records into PostgreSQL.

It uses:

- Automatic table creation when required
- Primary key constraints
- UPSERT operations with `ON CONFLICT`
- Incremental loading to avoid duplicate records

## Scheduling

Apache Airflow automatically schedules the pipeline to execute every day at:

**4:00 PM – Africa/Mogadishu (Hargeisa Time, UTC+3)**

The workflow is managed by Airflow Scheduler, allowing the ETL process to run without manually triggering it each day.

## Data Warehouse

The destination database is PostgreSQL.

Database name: `banking_warehouse`

The warehouse contains five tables:

| Table | Description |
|---|---|
| branches | Branch information |
| customers | Customer information |
| accounts | Banking account information |
| transactions | Banking transaction records |
| loans | Loan information |

## Project Structure

```text
banking-airflow-etl-pipeline/
│
├── dags/
│   └── banking_etl_extract.py
│
├── scripts/
│
├── config/
│
├── logs/
│
├── plugins/
│
├── docker-compose.yaml
├── Dockerfile
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## Setup and Installation

### Prerequisites

- Python
- Docker Desktop
- Docker Compose
- MySQL
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/YOUR_USERNAME/banking-airflow-etl-pipeline.git

cd banking-airflow-etl-pipeline
```

### 2. Configure Environment Variables

Create a `.env` file using `.env.example` as a reference.

Configure the required Airflow and PostgreSQL environment variables.

Do not commit real passwords or database credentials to GitHub.

### 3. Start Docker Services

```bash
docker compose up -d
```

### 4. Access Airflow

Open the Airflow web interface:

```text
http://localhost:8081
```

Configure the required MySQL source and PostgreSQL warehouse connections in Airflow.

### 5. Run the Pipeline

Enable the `banking_etl_pipeline` DAG in the Airflow interface.

The pipeline can run automatically according to its configured schedule or be triggered manually.

## Key Features

- Automated ETL workflow orchestration
- Scheduled daily execution
- Incremental data extraction
- Data cleaning and transformation
- PostgreSQL Data Warehouse
- UPSERT-based loading
- Docker-based environment
- Separate source and destination databases

## Current Limitation

The current incremental extraction logic identifies new records using primary key values. It does not independently detect updates to existing source records when their primary keys remain unchanged.

## Future Improvements

- Data quality validation
- Advanced error handling and retry strategies
- ETL monitoring and alerting
- Apache Airflow reporting and performance monitoring
- Support for detecting updated source records

## Author

**Samatar Abdirahman Ali**

 Data Engineering

---

*This project was developed as a practical Data Engineering project to demonstrate automated ETL pipeline development, workflow orchestration, data transformation, and data warehousing.*

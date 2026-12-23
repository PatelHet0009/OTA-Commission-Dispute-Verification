"""Load database settings from input data and create database connections."""

import logging
from pathlib import Path
from typing import Any

from google.cloud import bigquery
from google.oauth2 import service_account

logger = logging.getLogger(__name__)


def load_config(input_data: dict[str, Any]) -> dict[str, Any]:
    """Build database configuration from the contents of default.json."""
    run_mode = input_data.get("run_mode", "bigquery")
    config: dict[str, Any] = {"run_mode": run_mode}

    postgres_fields = ("host", "port", "database", "user", "password")
    if all(field in input_data for field in postgres_fields):
        config["postgres"] = {
            field: input_data[field] for field in postgres_fields
        }
    elif run_mode == "postgres":
        missing = [field for field in postgres_fields if field not in input_data]
        raise KeyError(f"Missing Postgres config key(s) in input_data: {missing}")

    bigquery_fields = (
        "project_id",
        "dataset",
        "bigquery_credentials_file",
    )
    if any(field in input_data for field in bigquery_fields):
        config["bigquery"] = {
            "project_id": input_data.get("project_id"),
            "dataset": input_data.get("dataset"),
            "credentials_file": input_data.get("bigquery_credentials_file"),
        }
    elif run_mode == "bigquery":
        raise KeyError(
            "Missing BigQuery config key(s) in input_data: "
            "project_id, dataset, bigquery_credentials_file"
        )

    logger.info("Database config built from input_data")
    return config


def get_bigquery_client(config: dict[str, Any]) -> bigquery.Client:
    """Create a BigQuery client from inline credentials or a credentials file."""
    bigquery_config = config.get("bigquery", {})
    credentials_file = bigquery_config.get("credentials_file")
    if not credentials_file:
        raise ValueError(
            "bigquery_credentials_file must contain service-account credentials "
            "or a path to a service-account JSON file."
        )

    if isinstance(credentials_file, dict):
        credentials = service_account.Credentials.from_service_account_info(
            credentials_file
        )
    else:
        credentials_path = Path(credentials_file).expanduser()
        if not credentials_path.is_file():
            raise FileNotFoundError(
                f"BigQuery credentials file was not found: {credentials_path}"
            )
        credentials = service_account.Credentials.from_service_account_file(
            str(credentials_path)
        )
    project_id = bigquery_config.get("project_id") or credentials.project_id
    if not project_id:
        raise ValueError(
            "Set project_id in default.json or include it in the service-account file."
        )

    client = bigquery.Client(project=project_id, credentials=credentials)
    logger.info("BigQuery client configured for project: %s", project_id)
    return client


def get_postgres_connection(config: dict[str, Any]) -> Any:
    """Create a Postgres connection from settings provided in default.json."""
    try:
        import psycopg2
    except ImportError as error:
        raise RuntimeError(
            "psycopg2 is required when run_mode is 'postgres'."
        ) from error

    postgres_config = config["postgres"]
    missing = [
        field
        for field in ("host", "port", "database", "user", "password")
        if not postgres_config.get(field)
    ]
    if missing:
        raise ValueError(
            f"Missing Postgres connection value(s) in default.json: {missing}"
        )

    connection = psycopg2.connect(
        host=postgres_config["host"],
        port=postgres_config["port"],
        database=postgres_config["database"],
        user=postgres_config["user"],
        password=postgres_config["password"],
    )
    logger.info(
        "Postgres connected — %s:%s/%s",
        postgres_config["host"],
        postgres_config["port"],
        postgres_config["database"],
    )
    return connection


def get_connection(config: dict[str, Any]) -> Any:
    """Return the connection selected by run_mode."""
    mode = config.get("run_mode", "bigquery")
    if mode == "bigquery":
        return get_bigquery_client(config)
    if mode == "postgres":
        return get_postgres_connection(config)
    raise ValueError(f"Unknown run_mode: {mode}. Use 'bigquery' or 'postgres'.")

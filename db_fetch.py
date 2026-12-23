"""
Fetches OTA invoice records and their line-item details from BigQuery.
"""

import argparse
import json
import logging
import time
from pathlib import Path

from google.cloud import bigquery

if __package__:
    from .db_config import get_bigquery_client, load_config
else:
    from db_config import get_bigquery_client, load_config

logger = logging.getLogger(__name__)

DEFAULT_TABLE_DATASETS = {
    "ota_invoice": "silver_ota",
    "ota_invoice_details": "silver_ota",
}


def get_table_ref(config: dict, table_key: str) -> str:
    """
    Get a fully qualified table reference from config.
    Supports both nested and plain-string table definitions.
    """
    tables = config.get("tables", {})
    table_def = tables.get(table_key, table_key)

    if isinstance(table_def, dict):
        dataset = (
            table_def.get("dataset")
            or DEFAULT_TABLE_DATASETS.get(table_key)
            or config.get("bigquery", {}).get("dataset", "")
        )
        table = table_def.get("table", table_key)
    else:
        dataset = (
            DEFAULT_TABLE_DATASETS.get(table_key)
            or config.get("bigquery", {}).get("dataset", "")
        )
        table = table_def

    return f"{dataset}.{table}" if dataset else table


def run_query_with_retry(client, query: str, job_config=None, attempts: int = 3,
                         base_delay: float = 2.0) -> list:
    """Run a BigQuery query, retrying transient failures before giving up."""
    last_error = None
    for attempt in range(1, attempts + 1):
        try:
            return list(client.query(query, job_config=job_config).result())
        except Exception as error:
            last_error = error
            if attempt < attempts:
                delay = base_delay * (2 ** (attempt - 1))
                logger.error(
                    f"Query attempt {attempt}/{attempts} failed, "
                    f"retrying in {delay:.0f}s: {error}"
                )
                time.sleep(delay)
    raise last_error


def _fetch_invoice_table(client, config: dict, table_key: str,
                         property_code: str = None) -> list[dict]:
    """Fetch all rows from an OTA invoice table, optionally by property."""
    table = get_table_ref(config, table_key)
    query = f"SELECT * FROM {table}"
    query_parameters = []
    if property_code:
        query += "\nWHERE property_code = @property_code"
        query_parameters.append(
            bigquery.ScalarQueryParameter("property_code", "STRING", property_code)
        )

    job_config = bigquery.QueryJobConfig(query_parameters=query_parameters)

    try:
        logger.info(f"Fetching {table_key} from BigQuery...")
        rows = run_query_with_retry(client, query, job_config=job_config)
        records = [dict(row) for row in rows]
        logger.info(f"Fetched {len(records)} record(s) from {table_key}")
        return records
    except Exception as error:
        logger.error(f"BigQuery fetch for {table_key} failed: {error}")
        raise


def fetch_ota_invoice(client, config: dict,
                      property_code: str = None) -> list[dict]:
    """Fetch OTA invoice rows from silver_ota.ota_invoice."""
    return _fetch_invoice_table(client, config, "ota_invoice", property_code)


def fetch_ota_invoice_details(client, config: dict,
                              property_code: str = None) -> list[dict]:
    """Fetch OTA invoice detail rows from silver_ota.ota_invoice_details."""
    return _fetch_invoice_table(
        client, config, "ota_invoice_details", property_code
    )


def fetch_ota_invoice_data(client, config: dict,
                            property_code: str = None) -> dict[str, list[dict]]:
    """Fetch invoice headers and invoice details as separate record lists."""
    return {
        "ota_invoice": fetch_ota_invoice(client, config, property_code),
        "ota_invoice_details": fetch_ota_invoice_details(
            client, config, property_code
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Fetch OTA invoices and invoice details from BigQuery."
    )
    parser.add_argument(
        "--input-json",
        type=Path,
        default=Path(__file__).with_name("default.json"),
        help="Input JSON containing project_id (optional) and property_code.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(__file__).with_name("exports"),
        help="Directory for the fetched JSON files.",
    )
    parser.add_argument(
        "--property-code",
        help="Override the property_code value in the input JSON.",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%H:%M:%S",
    )

    try:
        with args.input_json.open("r", encoding="utf-8-sig") as input_file:
            input_data = json.load(input_file)
        if not isinstance(input_data, dict):
            raise ValueError("Input JSON must contain an object.")

        config = load_config(input_data)
        property_code = args.property_code or input_data.get("property_code")
        if property_code is not None:
            property_code = str(property_code).strip() or None
        if not config.get("bigquery", {}).get("project_id"):
            logger.info(
                "No project_id supplied; using the project configured in BigQuery credentials."
            )

        client = get_bigquery_client(config)
        fetched = fetch_ota_invoice_data(client, config, property_code)

        args.output_dir.mkdir(parents=True, exist_ok=True)
        output_paths = {
            "ota_invoice": args.output_dir / "ota_invoice.json",
            "ota_invoice_details": args.output_dir / "ota_invoice_details.json",
        }
        for table_key, output_path in output_paths.items():
            with output_path.open("w", encoding="utf-8") as output_file:
                json.dump(fetched[table_key], output_file, indent=2, default=str)
                output_file.write("\n")
            logger.info(
                "Saved %d %s record(s) to %s.",
                len(fetched[table_key]),
                table_key,
                output_path,
            )
        logger.info("BigQuery fetch completed successfully.")
    except Exception:
        logger.exception("BigQuery fetch failed.")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
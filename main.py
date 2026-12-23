"""Quantum machine orchestration for OTA commission dispute reviews."""

import json
import logging
from pathlib import Path
from typing import Any, Callable

try:
    from quantum.CoreEngine import CoreEngine
except ImportError as error:
    _CORE_ENGINE_IMPORT_ERROR: ImportError | None = error

    class CoreEngine:
        def __init__(self) -> None:
            raise RuntimeError(
                "Quantum CoreEngine is unavailable; use this script in standalone mode."
            ) from _CORE_ENGINE_IMPORT_ERROR
else:
    _CORE_ENGINE_IMPORT_ERROR = None

if __package__:
    from .db_config import (
        get_bigquery_client,
        get_postgres_connection,
        load_config,
    )
    from .db_fetch import fetch_ota_invoice_details
    from .dispute_verification import DisputeVerification
else:
    from db_config import get_bigquery_client, get_postgres_connection, load_config
    from db_fetch import fetch_ota_invoice_details
    from dispute_verification import DisputeVerification


DISPUTE_PROPERTY_CODES = ("GAD52", "SGFNO")
DISPUTE_STATUS_FILTERS = ("DISPUTED", "HOTEL_STAFF", "DISPUTED_MANUAL")
DISPUTE_CHANNEL = "OTA"
RESOLVED_STATUS = "RESOLVED"
ACCEPTED_CHANGE_USER_ID = "-1"
ACCEPTED_ACTION_LOG_DETAIL = {
    "event": "Dispute accepted",
    "description": "The OTA accepted the commission claim.",
}


def _load_input_config() -> dict[str, Any]:
    config_path = Path(__file__).with_name("default.json")
    with config_path.open("r", encoding="utf-8-sig") as config_file:
        input_config = json.load(config_file)
    if not isinstance(input_config, dict):
        raise ValueError(f"{config_path.name} must contain a JSON object.")
    return input_config


def _quote_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _open_configured_postgres_connection() -> Any:
    input_config = _load_input_config()
    return get_postgres_connection(load_config(input_config))


def _fetch_invoice_details() -> list[dict[str, Any]]:
    config = load_config(_load_input_config())
    client = get_bigquery_client(config)
    try:
        return [
            detail
            for property_code in DISPUTE_PROPERTY_CODES
            for detail in fetch_ota_invoice_details(
                client,
                config,
                property_code=property_code,
            )
        ]
    finally:
        client.close()


def _fetch_dispute_rows() -> tuple[list[dict[str, Any]], list[str]]:
    connection = _open_configured_postgres_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT kcu.column_name
                FROM information_schema.table_constraints AS tc
                JOIN information_schema.key_column_usage AS kcu
                  ON tc.constraint_name = kcu.constraint_name
                 AND tc.table_schema = kcu.table_schema
                WHERE tc.constraint_type = 'PRIMARY KEY'
                  AND tc.table_schema = %s
                  AND tc.table_name = %s
                ORDER BY kcu.ordinal_position
                """,
                ("public", "disputes"),
            )
            primary_key_columns = [row[0] for row in cursor.fetchall()]
            if not primary_key_columns:
                raise RuntimeError(
                    "public.disputes must have a primary key so accepted "
                    "disputes can be updated without inserting or changing "
                    "unrelated rows."
                )

            selected_columns = list(
                dict.fromkeys(
                    [
                        *primary_key_columns,
                        "dispute_id",
                        "property_code",
                        "dispute_channel",
                        "dispute_status",
                        "pms_res_id",
                        "ota_res_id",
                    ]
                )
            )
            quoted_columns = ", ".join(
                _quote_identifier(column) for column in selected_columns
            )
            property_code_placeholders = ", ".join(
                "%s" for _ in DISPUTE_PROPERTY_CODES
            )
            cursor.execute(
                f"""
                SELECT {quoted_columns}
                FROM "public"."disputes"
                WHERE "property_code" IN ({property_code_placeholders})
                  AND "dispute_channel" = %s
                  AND "dispute_status" IN (%s, %s, %s)
                """,
                (
                    *DISPUTE_PROPERTY_CODES,
                    DISPUTE_CHANNEL,
                    *DISPUTE_STATUS_FILTERS,
                ),
            )
            rows = [
                dict(zip(selected_columns, row))
                for row in cursor.fetchall()
            ]
    finally:
        connection.close()

    valid_rows = [
        row
        for row in rows
        if row.get("pms_res_id") is not None
        and str(row["pms_res_id"]).strip()
        and row.get("ota_res_id") is not None
        and str(row["ota_res_id"]).strip()
    ]
    skipped_rows = len(rows) - len(valid_rows)
    if skipped_rows:
        logging.getLogger(__name__).warning(
            "Skipped %d matching dispute row(s) with a missing PMS or OTA reservation ID.",
            skipped_rows,
        )
    return valid_rows, primary_key_columns


def _mark_accepted_disputes_resolved(
    dispute_rows: list[dict[str, Any]],
    primary_key_columns: list[str],
    reservation_reviews: list[dict[str, Any]],
) -> int:
    accepted_dispute_ids = {
        str(review.get("dispute_id", "")).strip()
        for review in reservation_reviews
        if review.get("decision") == "ACCEPTED"
        and str(review.get("dispute_id", "")).strip()
    }
    rows_to_update = [
        row
        for row in dispute_rows
        if str(row.get("dispute_id", "")).strip() in accepted_dispute_ids
        and str(row.get("property_code", "")).strip().upper()
        in DISPUTE_PROPERTY_CODES
        and row.get("dispute_channel", DISPUTE_CHANNEL) == DISPUTE_CHANNEL
        and row.get("dispute_status") in DISPUTE_STATUS_FILTERS
    ]
    if not rows_to_update:
        return 0

    connection = _open_configured_postgres_connection()
    updated_count = 0
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s
                  AND table_name = %s
                """,
                ("public", "action_log"),
            )
            action_log_columns = {row[0] for row in cursor.fetchall()}
            changed_by_column = next(
                (
                    column
                    for column in ("changed_by", "chnaged_by")
                    if column in action_log_columns
                ),
                None,
            )
            change_time_column = "changed_at"
            required_log_columns = {
                "log_id",
                "action_id",
                "dispute_id",
                "old_status",
                "new_status",
                "detail",
                "pms_res_id",
            }
            missing_log_columns = sorted(
                required_log_columns - action_log_columns
            )
            if changed_by_column is None:
                missing_log_columns.append("changed_by")
            if change_time_column not in action_log_columns:
                missing_log_columns.append(change_time_column)
            if missing_log_columns:
                raise RuntimeError(
                    "Cannot write accepted-dispute action logs; "
                    f"public.action_log is missing required column(s): "
                    f"{sorted(missing_log_columns)}."
                )

            cursor.execute(
                """
                SELECT kcu.column_name,
                       ccu.table_schema,
                       ccu.table_name,
                       ccu.column_name
                FROM information_schema.table_constraints AS tc
                JOIN information_schema.key_column_usage AS kcu
                  ON tc.constraint_name = kcu.constraint_name
                 AND tc.table_schema = kcu.table_schema
                JOIN information_schema.constraint_column_usage AS ccu
                  ON ccu.constraint_name = tc.constraint_name
                 AND ccu.constraint_schema = tc.constraint_schema
                WHERE tc.constraint_type = 'FOREIGN KEY'
                  AND tc.table_schema = %s
                  AND tc.table_name = %s
                  AND kcu.column_name = %s
                """,
                ("public", "action_log", changed_by_column),
            )
            changed_by_references = cursor.fetchone()
            if changed_by_references:
                _, user_schema, user_table, user_column = changed_by_references
                cursor.execute(
                    f"SELECT 1 FROM {_quote_identifier(user_schema)}."
                    f"{_quote_identifier(user_table)} "
                    f"WHERE {_quote_identifier(user_column)} = %s LIMIT 1",
                    (ACCEPTED_CHANGE_USER_ID,),
                )
                if cursor.fetchone() is None:
                    raise RuntimeError(
                        f"action_log.{changed_by_column} references "
                        f"{user_schema}.{user_table}.{user_column}, but "
                        f"{ACCEPTED_CHANGE_USER_ID!r} does not exist there. "
                        "Set ACCEPTED_CHANGE_USER_ID to an existing user key."
                    )

            cursor.execute(
                """
                SELECT column_default, is_identity
                FROM information_schema.columns
                WHERE table_schema = %s
                  AND table_name = %s
                  AND column_name = %s
                """,
                ("public", "action_log", "log_id"),
            )
            log_id_metadata = cursor.fetchone()
            log_id_sequence = None
            if log_id_metadata and not (
                log_id_metadata[0] or log_id_metadata[1] == "YES"
            ):
                cursor.execute(
                    "SELECT pg_get_serial_sequence(%s, %s)",
                    ("public.action_log", "log_id"),
                )
                sequence_row = cursor.fetchone()
                log_id_sequence = sequence_row[0] if sequence_row else None
                if not log_id_sequence:
                    raise RuntimeError(
                        "Cannot insert accepted-dispute action logs: "
                        "public.action_log.log_id has no default, identity, "
                        "or associated sequence."
                    )

            primary_key_condition = " AND ".join(
                f"{_quote_identifier(column)} IS NOT DISTINCT FROM %s"
                for column in primary_key_columns
            )
            for row in rows_to_update:
                primary_key_values = [
                    row[column] for column in primary_key_columns
                ]
                cursor.execute(
                    f"""
                    UPDATE "public"."disputes"
                    SET "dispute_status" = %s
                    WHERE {primary_key_condition}
                      AND "property_code" = %s
                      AND "dispute_channel" = %s
                      AND "dispute_status" IN (%s, %s, %s)
                      AND "pms_res_id" IS NOT DISTINCT FROM %s
                      AND "ota_res_id" IS NOT DISTINCT FROM %s
                      AND "dispute_status" IS DISTINCT FROM %s
                    """,
                    (
                        RESOLVED_STATUS,
                        *primary_key_values,
                        row["property_code"],
                        DISPUTE_CHANNEL,
                        *DISPUTE_STATUS_FILTERS,
                        row["pms_res_id"],
                        row["ota_res_id"],
                        RESOLVED_STATUS,
                    ),
                )
                if cursor.rowcount > 1:
                    raise RuntimeError(
                        "Updating one dispute primary key matched multiple rows."
                    )
                if cursor.rowcount != 1:
                    continue

                cursor.execute(
                    """
                    SELECT "action_id", "action_status"
                    FROM "public"."actions"
                    WHERE "dispute_id" = %s
                      AND "property_code" = %s
                      AND "action_status" IN (%s, %s, %s)
                    FOR UPDATE
                    """,
                    (
                        row["dispute_id"],
                        row["property_code"],
                        *DISPUTE_STATUS_FILTERS,
                    ),
                )
                action_rows = cursor.fetchall()
                for action_id, old_status in action_rows:
                    cursor.execute(
                        """
                        UPDATE "public"."actions"
                        SET "action_status" = %s
                        WHERE "action_id" = %s
                          AND "dispute_id" = %s
                          AND "property_code" = %s
                          AND "action_status" = %s
                        """,
                        (
                            RESOLVED_STATUS,
                            action_id,
                            row["dispute_id"],
                            row["property_code"],
                            old_status,
                        ),
                    )
                    if cursor.rowcount != 1:
                        continue

                    log_columns = [
                        "action_id",
                        "dispute_id",
                        "old_status",
                        "new_status",
                        changed_by_column,
                        change_time_column,
                        "detail",
                        "pms_res_id",
                    ]
                    log_value_sql_parts = [
                        "%s",
                        "%s",
                        "%s",
                        "%s",
                        "%s",
                        "CURRENT_TIMESTAMP",
                        "%s::json",
                        "%s",
                    ]
                    log_params = [
                        action_id,
                        row["dispute_id"],
                        old_status,
                        RESOLVED_STATUS,
                        ACCEPTED_CHANGE_USER_ID,
                        json.dumps(ACCEPTED_ACTION_LOG_DETAIL),
                        row["pms_res_id"],
                    ]
                    if log_id_sequence:
                        log_columns.insert(0, "log_id")
                        log_value_sql_parts.insert(0, "nextval(%s)")
                        log_params.insert(0, log_id_sequence)
                    log_column_sql = ", ".join(
                        _quote_identifier(column) for column in log_columns
                    )
                    log_value_sql = ", ".join(log_value_sql_parts)
                    cursor.execute(
                        f"""
                        INSERT INTO "public"."action_log" ({log_column_sql})
                        VALUES ({log_value_sql})
                        """,
                        tuple(log_params),
                    )
                    updated_count += 1
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()
    return updated_count


def _log_resolved_disputes_without_acceptance_event() -> int:
    """Add missing acceptance logs for already-resolved OTA dispute/action pairs."""
    connection = _open_configured_postgres_connection()
    inserted_count = 0
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s
                  AND table_name = %s
                """,
                ("public", "action_log"),
            )
            action_log_columns = {row[0] for row in cursor.fetchall()}

            changed_by_column = next(
                (
                    column
                    for column in ("changed_by", "chnaged_by")
                    if column in action_log_columns
                ),
                None,
            )
            required_columns = {"action_id", "dispute_id", "detail"}
            missing_columns = sorted(required_columns - action_log_columns)
            if missing_columns:
                raise RuntimeError(
                    "Cannot backfill acceptance logs; public.action_log is "
                    f"missing required column(s): {missing_columns}."
                )

            if changed_by_column:
                cursor.execute(
                    """
                    SELECT ccu.table_schema, ccu.table_name, ccu.column_name
                    FROM information_schema.table_constraints AS tc
                    JOIN information_schema.key_column_usage AS kcu
                      ON tc.constraint_name = kcu.constraint_name
                     AND tc.table_schema = kcu.table_schema
                    JOIN information_schema.constraint_column_usage AS ccu
                      ON ccu.constraint_name = tc.constraint_name
                     AND ccu.constraint_schema = tc.constraint_schema
                    WHERE tc.constraint_type = 'FOREIGN KEY'
                      AND tc.table_schema = %s
                      AND tc.table_name = %s
                      AND kcu.column_name = %s
                    """,
                    ("public", "action_log", changed_by_column),
                )
                changed_by_reference = cursor.fetchone()
                if changed_by_reference:
                    user_schema, user_table, user_column = changed_by_reference
                    cursor.execute(
                        f"SELECT 1 FROM {_quote_identifier(user_schema)}."
                        f"{_quote_identifier(user_table)} "
                        f"WHERE {_quote_identifier(user_column)} = %s LIMIT 1",
                        (ACCEPTED_CHANGE_USER_ID,),
                    )
                    if cursor.fetchone() is None:
                        raise RuntimeError(
                            f"action_log.{changed_by_column} references "
                            f"{user_schema}.{user_table}.{user_column}, but "
                            f"{ACCEPTED_CHANGE_USER_ID!r} does not exist there."
                        )

            insert_columns = ["action_id", "dispute_id"]
            select_values = ["a.\"action_id\"", "d.\"dispute_id\""]
            if "old_status" in action_log_columns:
                insert_columns.append("old_status")
                select_values.append("NULL")
            if "new_status" in action_log_columns:
                insert_columns.append("new_status")
                select_values.append("d.\"dispute_status\"")
            if changed_by_column:
                insert_columns.append(changed_by_column)
                select_values.append("%s")
            if "changed_at" in action_log_columns:
                insert_columns.append("changed_at")
                select_values.append("CURRENT_TIMESTAMP")
            if "detail" in action_log_columns:
                insert_columns.append("detail")
                select_values.append("%s::json")
            if "pms_res_id" in action_log_columns:
                insert_columns.append("pms_res_id")
                select_values.append("d.\"pms_res_id\"")
            if "property_code" in action_log_columns:
                insert_columns.append("property_code")
                select_values.append("d.\"property_code\"")
            if "dispute_channel" in action_log_columns:
                insert_columns.append("dispute_channel")
                select_values.append("d.\"dispute_channel\"")

            property_placeholders = ", ".join(
                "%s" for _ in DISPUTE_PROPERTY_CODES
            )
            cursor.execute(
                f"""
                INSERT INTO "public"."action_log" (
                    {", ".join(_quote_identifier(column) for column in insert_columns)}
                )
                SELECT {", ".join(select_values)}
                FROM "public"."disputes" AS d
                JOIN "public"."actions" AS a
                  ON a."dispute_id" = d."dispute_id"
                 AND a."property_code" = d."property_code"
                WHERE d."property_code" IN ({property_placeholders})
                  AND d."dispute_channel" = %s
                  AND d."dispute_status" = %s
                  AND a."action_status" = %s
                  AND NOT EXISTS (
                      SELECT 1
                      FROM "public"."action_log" AS existing_log
                      WHERE existing_log."action_id" = a."action_id"
                        AND existing_log."dispute_id" = d."dispute_id"
                        AND existing_log."detail"->>'event' = %s
                  )
                """,
                (
                    *(
                        [ACCEPTED_CHANGE_USER_ID]
                        if changed_by_column
                        else []
                    ),
                    json.dumps(ACCEPTED_ACTION_LOG_DETAIL),
                    *DISPUTE_PROPERTY_CODES,
                    DISPUTE_CHANNEL,
                    RESOLVED_STATUS,
                    RESOLVED_STATUS,
                    ACCEPTED_ACTION_LOG_DETAIL["event"],
                ),
            )
            inserted_count = cursor.rowcount
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()
    return inserted_count


def _run_standalone() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%H:%M:%S",
    )
    logger = logging.getLogger(__name__)
    dispute_rows, primary_key_columns = _fetch_dispute_rows()
    if not dispute_rows:
        logger.info(
            "No matching disputes for %s with status %s were found.",
            ", ".join(DISPUTE_PROPERTY_CODES),
            " or ".join(DISPUTE_STATUS_FILTERS),
        )
        backfilled_count = _log_resolved_disputes_without_acceptance_event()
        logger.info(
            "Added %d missing acceptance log row(s) for already-resolved disputes.",
            backfilled_count,
        )
        return

    verification = DisputeVerification()
    dispute_actions = [
        {
            "property_code": row["property_code"],
            "action_status": "DISPUTE",
            "dispute_id": row["dispute_id"],
            "pms_res_id": row["pms_res_id"],
            "ota_res_id": row["ota_res_id"],
        }
        for row in dispute_rows
    ]
    counts = verification.prepare(
        {
            "actions": dispute_actions,
            "invoice_details": _fetch_invoice_details(),
        },
        {},
    )
    logger.info(
        "Validated %d dispute row(s) and %d invoice detail row(s).",
        counts["target_dispute_actions"],
        counts["invoice_detail_rows_validated"],
    )

    output = verification.process()
    updated_count = _mark_accepted_disputes_resolved(
        dispute_rows,
        primary_key_columns,
        output["reservation_reviews"],
    )
    backfilled_count = _log_resolved_disputes_without_acceptance_event()
    for review in output["reservation_reviews"]:
        logger.info(
            "Dispute result: pms_res_id=%s, ota_res_id=%s, "
            "commission_amount=%s, decision=%s; %s",
            review["pms_res_id"],
            review["ota_res_id"],
            review["commission_amount"],
            review["decision"],
            review["reason"],
        )

    summary = output["summary"]
    logger.info(
        "Review summary: %d dispute(s), %d accepted, %d rejected; "
        "%d action(s) updated and logged with status %s; %d missing log(s) "
        "backfilled for previously resolved actions.",
        summary["total"],
        summary["accepted"],
        summary["rejected"],
        updated_count,
        RESOLVED_STATUS,
        backfilled_count,
    )


class OTADisputeReviewMachine(CoreEngine):
    """Run dispute verification through the Quantum machine lifecycle."""

    input_data: dict[str, Any] = {}

    def __init__(self) -> None:
        super().__init__()
        self.input_data = {}
        self._verification = DisputeVerification()
        self._output: dict[str, Any] = {}
        self._dispute_rows: list[dict[str, Any]] = []
        self._dispute_primary_key_columns: list[str] = []
        self._failed = False

    def _execute_stage(
        self,
        stage_name: str,
        callback: Callable[[dict[str, Any], list[str]], None],
        operation: Callable[[], dict[str, Any]],
    ) -> None:
        error_list = self.get_error_list()
        if self._failed:
            self.machine_logger.warning(
                f"Skipping {stage_name}: an earlier lifecycle stage failed."
            )
            callback({}, error_list)
            return

        try:
            self.machine_logger.info(f"Starting {stage_name}.")
            stage_data = operation()
            self.machine_logger.info(f"{stage_name} completed.")
        except Exception as error:
            self._failed = True
            message = f"{stage_name} failed: {error}"
            self.machine_logger.error(message)
            error_list.append(message)
            stage_data = {}

        callback(stage_data, error_list)

    def receiving(
        self,
        input_data: dict[str, Any],
        dependent_machine_data: dict[str, Any],
        callback: Callable[[dict[str, Any], list[str]], None],
    ) -> None:
        def receive() -> dict[str, Any]:
            if not isinstance(input_data, dict):
                raise ValueError("input_data must be a JSON object.")

            self.input_data = input_data
            self.machine_logger.info(
                "Received machine input."
            )
            return {"stage": "receiving"}

        self._execute_stage("Receiving", callback, receive)

    def pre_processing(
        self,
        callback: Callable[[dict[str, Any], list[str]], None],
    ) -> None:
        def preprocess() -> dict[str, Any]:
            invoice_details = _fetch_invoice_details()
            (
                self._dispute_rows,
                self._dispute_primary_key_columns,
            ) = _fetch_dispute_rows()
            dispute_actions = [
                {
                    "property_code": row["property_code"],
                    "action_status": "DISPUTE",
                    "dispute_id": row["dispute_id"],
                    "pms_res_id": row["pms_res_id"],
                    "ota_res_id": row["ota_res_id"],
                }
                for row in self._dispute_rows
            ]
            counts = self._verification.prepare(
                {
                    **self.input_data,
                    "actions": dispute_actions,
                    "invoice_details": invoice_details,
                },
                {},
            )
            self.machine_logger.info(
                "Validated "
                f"{counts['actions_validated']} action row(s) and "
                f"{counts['invoice_detail_rows_validated']} invoice detail "
                f"row(s); {counts['target_dispute_actions']} target dispute "
                "row(s) will be reviewed."
            )
            return {"stage": "pre_processing", **counts}

        self._execute_stage("Pre-processing", callback, preprocess)

    def processing(
        self,
        callback: Callable[[dict[str, Any], list[str]], None],
    ) -> None:
        def process() -> dict[str, Any]:
            self._output = self._verification.process()
            updated_count = _mark_accepted_disputes_resolved(
                self._dispute_rows,
                self._dispute_primary_key_columns,
                self._output["reservation_reviews"],
            )
            backfilled_count = _log_resolved_disputes_without_acceptance_event()
            self.machine_logger.info(
                "%d accepted action(s) updated and logged with status %s; "
                "%d missing log(s) backfilled for already-resolved actions.",
                updated_count,
                RESOLVED_STATUS,
                backfilled_count,
            )
            for review in self._output["reservation_reviews"]:
                self.machine_logger.info(
                    "Dispute result: "
                    f"pms_res_id={review['pms_res_id']}, "
                    f"ota_res_id={review['ota_res_id']}, "
                    f"property_code={review['property_code']}, "
                    f"detail_rows={review['bigquery_detail_rows']}, "
                    f"commission_amount={review['commission_amount']}, "
                    f"decision={review['decision']}; {review['reason']}"
                )

            summary = self._output["summary"]
            self.machine_logger.info(
                "Processing summary: "
                f"{summary['total']} dispute(s), "
                f"{summary['accepted']} accepted, "
                f"{summary['rejected']} rejected."
            )
            for property_code, counts in self._verification.property_summary.items():
                self.machine_logger.info(
                    f"{property_code}: {counts.get('ACCEPTED', 0)} accepted, "
                    f"{counts.get('REJECTED', 0)} rejected."
                )
            return {
                "stage": "processing",
                "summary": summary,
            }

        self._execute_stage("Processing", callback, process)

    def post_processing(
        self,
        callback: Callable[[dict[str, Any], list[str]], None],
    ) -> None:
        def summarize() -> dict[str, Any]:
            summary = self._output.get("summary", {})
            self.machine_logger.info(
                "Post-processing completed with "
                f"{summary.get('total', 0)} reservation review(s)."
            )
            return {"stage": "post_processing", "summary": summary}

        self._execute_stage("Post-processing", callback, summarize)

    def packaging_shipping(
        self,
        callback: Callable[[dict[str, Any], list[str]], None],
    ) -> None:
        self._execute_stage(
            "Packaging & shipping",
            callback,
            lambda: self._output,
        )


if __name__ == "__main__":
    if _CORE_ENGINE_IMPORT_ERROR is None:
        machine = OTADisputeReviewMachine()
        machine.start()
    else:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s | %(levelname)-7s | %(message)s",
            datefmt="%H:%M:%S",
        )
        logging.getLogger(__name__).warning(
            "Quantum CoreEngine could not load (%s); running standalone.",
            _CORE_ENGINE_IMPORT_ERROR,
        )
        _run_standalone()

#!/usr/bin/env python3
"""
High-Performance PostgreSQL Data Migration Tool: Live DB -> Local DB.

Migrates relational data efficiently from a LIVE/Production PostgreSQL database
to a LOCAL PostgreSQL database using server-side streaming cursors, bulk
multi-row batch insertion, automated sequence resynchronization, and conflict handling.

Compatible with both psycopg2 (installed by default) and psycopg 3.

Features:
  - Bulk Batch Inserts: 50x-100x faster than row-by-row execution.
  - Memory Safe: Server-side named cursors stream data in chunks without RAM spikes.
  - Live Read-Only Safety: Enforces READ ONLY session on the source database.
  - Schema Alignment: Adds missing source columns to local tables using source
    PostgreSQL types; added columns are nullable and do not copy source defaults.
  - Auto Sequence Reset: Resets PostgreSQL auto-increment sequences (SERIAL / IDENTITY)
    so subsequent local inserts won't fail with duplicate key violations.
  - Conflict Resolution: Supports 'update' (default upsert), 'do-nothing', or 'error'.
  - Optional Truncation: Clean mirror mode (--truncate) with foreign key awareness.
  - Flexible Filtering: Filter by --where (e.g. property_code or date) and --limit.
  - Flexible Config: CLI arguments, environment variables, or default.json.
  - Dry-Run Mode: Validates connections, schemas, column alignment, and counts without writing.

Usage Examples:
  # Migrate live actions (and referenced rev_users) to the local database:
  python migrate_live_to_local.py

  # Update existing local action statuses based on local disputes:
  python migrate_live_to_local.py --resolve-action-status --local-dsn "******localhost:5432/dbname"

  # Preview the live-to-local action migration without writing:
  python migrate_live_to_local.py --dry-run

  # Explicitly run live-to-local table migration:
  python migrate_live_to_local.py --tables actions

  # Basic run using environment variables (LIVE_PG_DSN and LOCAL_PG_DSN):
  python migrate_live_to_local.py --tables disputes,actions

  # Explicit DSNs via CLI:
  python migrate_live_to_local.py \\
      --live-dsn "postgresql://user:pass@live-host:5432/dbname" \\
      --local-dsn "postgresql://postgres:postgres@localhost:5432/dbname"

  # Dry run (verify schema & count rows without touching local DB):
  python migrate_live_to_local.py --dry-run

  # Preview local action-status updates without a live database connection:
  python migrate_live_to_local.py --resolve-action-status --dry-run --local-dsn "******localhost:5432/dbname"

  # Truncate local tables first for a clean fresh copy:
  python migrate_live_to_local.py --truncate

  # Filter by specific property code:
  python migrate_live_to_local.py --where "property_code = 'GAD52'"

  # Migrate specific tables:
  python migrate_live_to_local.py --tables disputes,actions

  # Migrate actions (referenced rev_users and disputes are copied first):
  python migrate_live_to_local.py --tables actions

  # Missing actions and referenced-parent columns are added to the local schema.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Generator, Sequence

# ---------------------------------------------------------------------------
# Driver Compatibility: prefer psycopg2 (installed in repo), fallback to psycopg
# ---------------------------------------------------------------------------
HAVE_PSYCOPG2 = False
HAVE_PSYCOPG3 = False

try:
    import psycopg2
    import psycopg2.extras
    import psycopg2.sql as psql
    HAVE_PSYCOPG2 = True
except ImportError:
    pass

if not HAVE_PSYCOPG2:
    try:
        import psycopg
        from psycopg import sql as psql
        HAVE_PSYCOPG3 = True
    except ImportError:
        pass

if not HAVE_PSYCOPG2 and not HAVE_PSYCOPG3:
    sys.exit(
        "ERROR: Neither 'psycopg2' nor 'psycopg' (v3) is installed in this Python environment.\n"
        "Please install one: pip install psycopg2-binary  OR  pip install 'psycopg[binary]'"
    )

# ---------------------------------------------------------------------------
# Logging Setup
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("db_migrate")

DEFAULT_BATCH_SIZE: int = 2000
DISPUTE_STATUSES_FOR_ACTION_RESOLUTION: tuple[str, ...] = (
    "DISPUTED",
    "HOTEL_STAFF",
)
RESOLVED_ACTION_STATUS = "RESOLVED"


@dataclass
class MigrationStats:
    """Statistics for a single table migration."""
    table_name: str
    source_rows: int = 0
    inserted_rows: int = 0
    conflicts_or_skipped: int = 0
    elapsed_seconds: float = 0.0
    sequences_updated: list[str] = field(default_factory=list)

    @property
    def rows_per_second(self) -> float:
        if self.elapsed_seconds > 0:
            return round(self.inserted_rows / self.elapsed_seconds, 1)
        return 0.0


# ---------------------------------------------------------------------------
# Connection Helpers
# ---------------------------------------------------------------------------
def connect_db(dsn: str, readonly: bool = False):
    """Establish a PostgreSQL connection with optional read-only safety."""
    if HAVE_PSYCOPG2:
        conn = psycopg2.connect(dsn)
        if readonly:
            conn.set_session(readonly=True, autocommit=False)
        return conn
    else:
        conn = psycopg.connect(dsn)
        if readonly:
            with conn.cursor() as cur:
                cur.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY;")
        return conn


def get_table_columns(conn, table_name: str, schema: str = "public") -> list[str]:
    """Retrieve ordered column names for a given table from information_schema."""
    query = """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position;
    """
    with conn.cursor() as cur:
        cur.execute(query, (schema, table_name))
        return [row[0] for row in cur.fetchall()]


def get_table_json_columns(
    conn,
    table_name: str,
    schema: str = "public",
) -> dict[str, str]:
    """Return JSON/JSONB column names and their PostgreSQL types."""
    query = """
        SELECT column_name, udt_name
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
          AND udt_name IN ('json', 'jsonb');
    """
    with conn.cursor() as cur:
        cur.execute(query, (schema, table_name))
        return {row[0]: row[1] for row in cur.fetchall()}


def get_table_primary_keys(conn, table_name: str, schema: str = "public") -> list[str]:
    """Retrieve primary key column names for a table."""
    query = """
        SELECT kcu.column_name
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
          ON tc.constraint_name = kcu.constraint_name
         AND tc.table_schema = kcu.table_schema
        WHERE tc.constraint_type = 'PRIMARY KEY'
          AND tc.table_schema = %s
          AND tc.table_name = %s
        ORDER BY kcu.ordinal_position;
    """
    with conn.cursor() as cur:
        cur.execute(query, (schema, table_name))
        return [row[0] for row in cur.fetchall()]


def quote_identifier(identifier: str) -> str:
    """Quote a PostgreSQL identifier obtained from schema metadata."""
    return '"' + identifier.replace('"', '""') + '"'


def get_foreign_keys_to_table(
    conn,
    table_name: str,
    referenced_table: str,
    schema: str = "public",
) -> dict[str, list[tuple[str, str]]]:
    """Return foreign-key column mappings to a referenced table."""
    query = """
        SELECT tc.constraint_name, kcu.column_name, ccu.column_name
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
          AND ccu.table_schema = %s
          AND ccu.table_name = %s
        ORDER BY tc.constraint_name, kcu.ordinal_position;
    """
    with conn.cursor() as cur:
        cur.execute(query, (schema, table_name, schema, referenced_table))
        constraints: dict[str, list[tuple[str, str]]] = {}
        for constraint_name, source_column, referenced_column in cur.fetchall():
            constraints.setdefault(constraint_name, []).append(
                (source_column, referenced_column)
            )
        return constraints


def validate_matching_schema(
    live_conn,
    local_conn,
    table_name: str,
    schema: str = "public",
) -> None:
    """Fail before copying if the local table is missing live columns."""
    source_columns = set(get_table_columns(live_conn, table_name, schema))
    target_columns = set(get_table_columns(local_conn, table_name, schema))
    if not source_columns:
        raise RuntimeError(f"Source table '{schema}.{table_name}' does not exist.")
    if not target_columns:
        raise RuntimeError(f"Target table '{schema}.{table_name}' does not exist.")

    missing_columns = sorted(source_columns - target_columns)
    if missing_columns:
        raise RuntimeError(
            f"Cannot migrate '{schema}.{table_name}': these source columns are "
            f"missing from the local table: {missing_columns}. Update the local "
            "schema, then retry; the migration will not silently omit them."
        )


def add_missing_columns_from_source(
    live_conn,
    local_conn,
    table_name: str,
    schema: str = "public",
    dry_run: bool = False,
) -> list[str]:
    """Add source-only columns to the local table using their PostgreSQL types."""
    source_query = """
        SELECT a.attname,
               format_type(a.atttypid, a.atttypmod),
               a.attgenerated,
               a.attidentity
        FROM pg_attribute AS a
        JOIN pg_class AS c ON c.oid = a.attrelid
        JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = %s
          AND c.relname = %s
          AND a.attnum > 0
          AND NOT a.attisdropped
        ORDER BY a.attnum;
    """
    with live_conn.cursor() as cur:
        cur.execute(source_query, (schema, table_name))
        source_definitions = cur.fetchall()

    if not source_definitions:
        raise RuntimeError(f"Source table '{schema}.{table_name}' does not exist.")

    target_columns = set(get_table_columns(local_conn, table_name, schema))
    if not target_columns:
        raise RuntimeError(f"Target table '{schema}.{table_name}' does not exist.")

    missing_definitions = [
        (name, data_type, generated, identity)
        for name, data_type, generated, identity in source_definitions
        if name not in target_columns
    ]
    if not missing_definitions:
        return []

    unsupported_columns = [
        name
        for name, _, generated, identity in missing_definitions
        if generated or identity
    ]
    if unsupported_columns:
        raise RuntimeError(
            f"Cannot automatically add generated or identity source columns "
            f"to '{schema}.{table_name}': {unsupported_columns}. Add these "
            "columns and their generation rules to the local schema manually."
        )

    missing_names = [name for name, *_ in missing_definitions]
    if dry_run:
        logger.info(
            "[%s] [DRY-RUN] Would add nullable source columns to local table: %s",
            table_name,
            ", ".join(missing_names),
        )
        return missing_names

    additions = ", ".join(
        f"ADD COLUMN {quote_identifier(name)} {data_type}"
        for name, data_type, _, _ in missing_definitions
    )
    statement = (
        f"ALTER TABLE {quote_identifier(schema)}.{quote_identifier(table_name)} "
        f"{additions};"
    )
    try:
        with local_conn.cursor() as cur:
            cur.execute(statement)
        local_conn.commit()
    except Exception:
        local_conn.rollback()
        raise

    logger.info(
        "[%s] Added %d nullable column(s) to local table: %s",
        table_name,
        len(missing_names),
        ", ".join(missing_names),
    )
    validate_matching_schema(live_conn, local_conn, table_name, schema)
    return missing_names


def prepare_referenced_parent_migration(
    live_conn,
    local_conn,
    parent_table_name: str,
    child_table_name: str = "actions",
    child_where_clause: str | None = None,
    parent_where_clause: str | None = None,
    schema: str = "public",
    dry_run: bool = False,
) -> tuple[str | None, str | None, dict[str, int]]:
    """Build parent/child filters and count children with missing parent rows."""
    constraints = get_foreign_keys_to_table(
        local_conn, child_table_name, parent_table_name, schema
    )
    if not constraints:
        return None, None, {}

    add_missing_columns_from_source(
        live_conn,
        local_conn,
        parent_table_name,
        schema,
        dry_run=dry_run,
    )
    parent_table = f"{quote_identifier(schema)}.{quote_identifier(parent_table_name)}"
    filtered_parents = (
        f"(SELECT * FROM {parent_table}"
        + (
            f" WHERE ({parent_where_clause})"
            if parent_where_clause
            else ""
        )
        + ")"
    )
    child_table = f"{quote_identifier(schema)}.{quote_identifier(child_table_name)}"
    parent_alias = quote_identifier("source_parent")
    outer_parent_alias = quote_identifier(parent_table_name)
    child_alias = quote_identifier("source_child")
    filtered_children = (
        f"(SELECT * FROM {child_table}"
        + (
            f" WHERE ({child_where_clause})"
            if child_where_clause
            else ""
        )
        + f") AS {child_alias}"
    )
    parent_filters = []
    valid_child_filters = []
    orphan_counts: dict[str, int] = {}

    for constraint_name, column_pairs in constraints.items():
        parent_join_conditions = " AND ".join(
            f"{child_alias}.{quote_identifier(action_column)} = "
            f"{parent_alias}.{quote_identifier(user_column)}"
            for action_column, user_column in column_pairs
        )
        child_columns_present = " AND ".join(
            f"{child_alias}.{quote_identifier(action_column)} IS NOT NULL"
            for action_column, _ in column_pairs
        )
        outer_child_columns_present = " AND ".join(
            f"{quote_identifier(schema)}.{quote_identifier(child_table_name)}."
            f"{quote_identifier(action_column)} IS NOT NULL"
            for action_column, _ in column_pairs
        )
        outer_parent_join_conditions = " AND ".join(
            f"{quote_identifier(schema)}.{quote_identifier(child_table_name)}."
            f"{quote_identifier(action_column)} = "
            f"{outer_parent_alias}.{quote_identifier(user_column)}"
            for action_column, user_column in column_pairs
        )
        source_parent_exists = (
            f"EXISTS (SELECT 1 FROM {filtered_parents} AS {parent_alias} "
            f"WHERE {parent_join_conditions})"
        )
        source_orphan_condition = (
            f"({child_columns_present} AND "
            f"NOT {source_parent_exists})"
        )
        outer_parent_exists = (
            f"EXISTS (SELECT 1 FROM {filtered_parents} AS {outer_parent_alias} "
            f"WHERE {outer_parent_join_conditions})"
        )
        outer_orphan_condition = (
            f"({outer_child_columns_present} AND "
            f"NOT {outer_parent_exists})"
        )
        valid_child_filters.append(f"NOT {outer_orphan_condition}")

        missing_query = (
            f"SELECT COUNT(*) FROM {filtered_children} "
            f"WHERE {source_orphan_condition}"
        )
        with live_conn.cursor() as cur:
            cur.execute(missing_query)
            orphan_count = cur.fetchone()[0]
        orphan_counts[constraint_name] = orphan_count
        if orphan_count:
            logger.warning(
                "[%s] Skipping %d source row(s) due to missing referenced "
                "rows in '%s' for foreign key '%s'.",
                child_table_name,
                orphan_count,
                parent_table_name,
                constraint_name,
            )

        parent_filters.append(
            f"EXISTS (SELECT 1 FROM {filtered_children} "
            f"WHERE "
            + " AND ".join(
                f"{child_alias}.{quote_identifier(action_column)} = "
                f"{quote_identifier(schema)}.{quote_identifier(parent_table_name)}."
                f"{quote_identifier(user_column)}"
                for action_column, user_column in column_pairs
            )
            + ")"
        )

    child_filter = " AND ".join(
        f"({valid_filter})" for valid_filter in valid_child_filters
    )
    return (
        " OR ".join(f"({parent_filter})" for parent_filter in parent_filters),
        child_filter,
        orphan_counts,
    )


def resolve_local_action_status_from_disputes(
    local_conn,
    schema: str = "public",
    dry_run: bool = False,
) -> int:
    """Resolve existing local actions related to disputed or hotel-staff disputes."""
    required_columns = {
        "actions": {"dispute_id", "action_status"},
        "disputes": {"dispute_id", "dispute_status"},
    }
    for table_name, required in required_columns.items():
        existing = set(get_table_columns(local_conn, table_name, schema))
        missing = sorted(required - existing)
        if missing:
            raise RuntimeError(
                f"Cannot resolve action statuses: '{schema}.{table_name}' is "
                f"missing required column(s): {missing}."
            )

    actions_table = (
        f"{quote_identifier(schema)}.{quote_identifier('actions')}"
    )
    disputes_table = (
        f"{quote_identifier(schema)}.{quote_identifier('disputes')}"
    )
    eligibility = f"""
        EXISTS (
            SELECT 1
            FROM {disputes_table} AS d
            WHERE d.{quote_identifier('dispute_id')} =
                  a.{quote_identifier('dispute_id')}
              AND d.{quote_identifier('dispute_status')} IN (%s, %s)
        )
    """
    count_query = f"""
        SELECT COUNT(*)
        FROM {actions_table} AS a
        WHERE {eligibility}
          AND a.{quote_identifier('action_status')} IS DISTINCT FROM %s
    """
    params = (*DISPUTE_STATUSES_FOR_ACTION_RESOLUTION, RESOLVED_ACTION_STATUS)
    with local_conn.cursor() as cur:
        cur.execute(count_query, params)
        candidate_count = cur.fetchone()[0]

    if dry_run:
        logger.info(
            "[actions] [DRY-RUN] Would set action_status to %s for %d existing "
            "row(s) matching disputes with status %s.",
            RESOLVED_ACTION_STATUS,
            candidate_count,
            " or ".join(DISPUTE_STATUSES_FOR_ACTION_RESOLUTION),
        )
        return 0

    update_query = f"""
        UPDATE {actions_table} AS a
        SET {quote_identifier('action_status')} = %s
        WHERE {eligibility}
          AND a.{quote_identifier('action_status')} IS DISTINCT FROM %s
    """
    update_params = (
        RESOLVED_ACTION_STATUS,
        *DISPUTE_STATUSES_FOR_ACTION_RESOLUTION,
        RESOLVED_ACTION_STATUS,
    )
    try:
        with local_conn.cursor() as cur:
            cur.execute(update_query, update_params)
            updated_count = cur.rowcount
        local_conn.commit()
    except Exception:
        local_conn.rollback()
        raise

    logger.info(
        "[actions] Updated %d existing row(s): action_status = %s.",
        updated_count,
        RESOLVED_ACTION_STATUS,
    )
    return updated_count


def get_table_sequences(conn, table_name: str, schema: str = "public") -> list[tuple[str, str]]:
    """Find all sequences associated with columns in this table (col_name, seq_name)."""
    query = """
        SELECT a.attname AS column_name,
               pg_get_serial_sequence(format('%%I.%%I', n.nspname, c.relname), a.attname) AS seq_name
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid
        WHERE n.nspname = %s
          AND c.relname = %s
          AND a.attnum > 0
          AND NOT a.attisdropped
          AND pg_get_serial_sequence(format('%%I.%%I', n.nspname, c.relname), a.attname) IS NOT NULL;
    """
    with conn.cursor() as cur:
        cur.execute(query, (schema, table_name))
        return [(row[0], row[1]) for row in cur.fetchall() if row[1]]


def reset_table_sequences(conn, table_name: str, schema: str = "public") -> list[str]:
    """
    Update sequence current values to MAX(column_value) + 1.
    Prevents duplicate-key errors on subsequent local inserts.
    """
    sequences = get_table_sequences(conn, table_name, schema)
    updated = []
    if not sequences:
        return updated

    with conn.cursor() as cur:
        for col_name, seq_name in sequences:
            # Query the max value currently in target table
            cur.execute(f'SELECT COALESCE(MAX("{col_name}"), 0) FROM "{schema}"."{table_name}";')
            max_val = cur.fetchone()[0]
            new_val = max(max_val, 1)
            is_called = max_val > 0
            cur.execute("SELECT setval(%s, %s, %s);", (seq_name, new_val, is_called))
            updated.append(f"{seq_name} -> {new_val}")
    return updated


# ---------------------------------------------------------------------------
# Fast Bulk Insertion Implementation
# ---------------------------------------------------------------------------
def bulk_insert_rows(
    cur,
    table_name: str,
    columns: list[str],
    rows: list[tuple],
    on_conflict: str = "do-nothing",
    primary_keys: list[str] | None = None,
    schema: str = "public",
    json_column_types: dict[str, str] | None = None,
) -> int:
    """
    Insert a batch of rows in a single network round-trip.
    Uses execute_values when psycopg2 is present, or multi-row insert for psycopg 3.
    Returns the number of affected rows.
    """
    if not rows:
        return 0

    json_column_types = json_column_types or {}
    adapted_rows = []
    for row in rows:
        if len(row) != len(columns):
            raise ValueError(
                f"Row for '{schema}.{table_name}' has {len(row)} values, "
                f"but {len(columns)} columns were specified."
            )
        adapted_row = []
        for column, value in zip(columns, row):
            if column in json_column_types and value is not None:
                json_type = json_column_types[column]
                if HAVE_PSYCOPG2:
                    value = psycopg2.extras.Json(value)
                else:
                    from psycopg.types.json import Json, Jsonb

                    value = Jsonb(value) if json_type == "jsonb" else Json(value)
            elif isinstance(value, dict):
                raise TypeError(
                    f"Column '{schema}.{table_name}.{column}' returned a "
                    "Python dict, but the local column is not JSON or JSONB."
                )
            adapted_row.append(value)
        adapted_rows.append(tuple(adapted_row))

    col_names_quoted = ", ".join(f'"{c}"' for c in columns)

    if on_conflict == "do-nothing":
        conflict_clause = "ON CONFLICT DO NOTHING"
    elif on_conflict == "update" and primary_keys:
        pk_quoted = ", ".join(f'"{pk}"' for pk in primary_keys)
        update_assignments = ", ".join(
            f'"{c}" = EXCLUDED."{c}"' for c in columns if c not in primary_keys
        )
        if update_assignments:
            changed_values = " OR ".join(
                (
                    f'target."{c}"::jsonb IS DISTINCT FROM '
                    f'EXCLUDED."{c}"::jsonb'
                    if c in json_column_types
                    else f'target."{c}" IS DISTINCT FROM EXCLUDED."{c}"'
                )
                for c in columns
                if c not in primary_keys
            )
            conflict_clause = (
                f"ON CONFLICT ({pk_quoted}) DO UPDATE SET {update_assignments} "
                f"WHERE {changed_values}"
            )
        else:
            conflict_clause = f"ON CONFLICT ({pk_quoted}) DO NOTHING"
    else:
        conflict_clause = ""

    if HAVE_PSYCOPG2:
        sql = f"""
            INSERT INTO "{schema}"."{table_name}" AS target ({col_names_quoted})
            VALUES %s
            {conflict_clause}
        """
        psycopg2.extras.execute_values(
            cur, sql, adapted_rows, page_size=len(adapted_rows)
        )
        return cur.rowcount if cur.rowcount >= 0 else len(rows)
    else:
        # psycopg 3 path using parameterized multi-row VALUES
        placeholders = []
        flat_values = []
        for row in adapted_rows:
            placeholders.append("(" + ", ".join(["%s"] * len(columns)) + ")")
            flat_values.extend(row)
        values_sql = ", ".join(placeholders)
        sql = f"""
            INSERT INTO "{schema}"."{table_name}" AS target ({col_names_quoted})
            VALUES {values_sql}
            {conflict_clause}
        """
        cur.execute(sql, flat_values)
        return cur.rowcount if cur.rowcount >= 0 else len(rows)


# ---------------------------------------------------------------------------
# Core Table Migration Engine
# ---------------------------------------------------------------------------
def migrate_table(
    live_conn,
    local_conn,
    table_name: str,
    batch_size: int = DEFAULT_BATCH_SIZE,
    where_clause: str | None = None,
    limit: int | None = None,
    truncate_target: bool = False,
    on_conflict: str = "do-nothing",
    schema: str = "public",
    dry_run: bool = False,
) -> MigrationStats:
    """Migrates a single table from live to local with streaming & bulk inserts."""
    stats = MigrationStats(table_name=table_name)
    start_time = time.perf_counter()

    # 1. Fetch column metadata
    source_cols = get_table_columns(live_conn, table_name, schema)
    target_cols = get_table_columns(local_conn, table_name, schema)
    target_json_column_types = get_table_json_columns(
        local_conn, table_name, schema
    )

    if not source_cols:
        raise RuntimeError(f"Source table '{schema}.{table_name}' does not exist or has no columns.")
    if not target_cols:
        raise RuntimeError(f"Target table '{schema}.{table_name}' does not exist or has no columns.")

    # Match common columns
    target_col_set = set(target_cols)
    common_cols = [c for c in source_cols if c in target_col_set]
    if not common_cols:
        raise RuntimeError(f"No common columns between source and target for '{schema}.{table_name}'.")

    missing_in_target = set(source_cols) - target_col_set
    if missing_in_target:
        logger.warning(
            f"[{table_name}] Columns in source but missing in target (will be skipped): {sorted(missing_in_target)}"
        )

    # Primary keys for upsert handling
    pk_columns = get_table_primary_keys(local_conn, table_name, schema)
    if on_conflict == "update":
        if not pk_columns:
            raise RuntimeError(
                f"Cannot update conflicts for '{schema}.{table_name}': target table has no primary key."
            )
        missing_pk_columns = set(pk_columns) - set(common_cols)
        if missing_pk_columns:
            raise RuntimeError(
                f"Cannot update conflicts for '{schema}.{table_name}': primary key columns are "
                f"missing from the shared columns: {sorted(missing_pk_columns)}."
            )

    if batch_size <= 0:
        raise ValueError("--batch-size must be greater than zero.")
    if limit is not None and limit < 0:
        raise ValueError("--limit cannot be negative.")

    # 2. Build Source Query
    col_select_sql = ", ".join(f'"{c}"' for c in common_cols)
    query_parts = [f'SELECT {col_select_sql} FROM "{schema}"."{table_name}"']
    if where_clause:
        query_parts.append(f"WHERE {where_clause}")
    if limit is not None:
        query_parts.append(f"LIMIT {limit}")
    source_query = " ".join(query_parts)

    # Estimate row count on source
    if where_clause:
        base_count = f'SELECT COUNT(*) FROM "{schema}"."{table_name}" WHERE {where_clause}'
    else:
        base_count = f'SELECT COUNT(*) FROM "{schema}"."{table_name}"'

    if limit is not None:
        count_query = f'SELECT LEAST({limit}, ({base_count}))'
    else:
        count_query = base_count

    with live_conn.cursor() as cur:
        cur.execute(count_query)
        total_source_count = cur.fetchone()[0]
    stats.source_rows = total_source_count

    logger.info(
        f"[{table_name}] Source matching rows: {total_source_count:,} | Common columns: {len(common_cols)}"
    )

    if dry_run:
        logger.info(f"[{table_name}] [DRY-RUN] Would copy up to {total_source_count:,} rows. Skipping write.")
        stats.elapsed_seconds = time.perf_counter() - start_time
        return stats

    # 3. Optional Truncation
    if truncate_target:
        logger.warning(f"[{table_name}] TRUNCATING target table '{schema}.{table_name}' CASCADE...")
        with local_conn.cursor() as cur:
            cur.execute(f'TRUNCATE TABLE "{schema}"."{table_name}" CASCADE;')
        local_conn.commit()

    # 4. Stream from live & batch insert into local
    # Using named cursor on source for memory-safe streaming
    cursor_name = f"cur_stream_{table_name}_{int(time.time())}"
    total_fetched = 0
    total_inserted = 0

    with live_conn.cursor(name=cursor_name) as src_cur:
        if hasattr(src_cur, "itersize"):
            src_cur.itersize = batch_size

        src_cur.execute(source_query)

        with local_conn.cursor() as dst_cur:
            while True:
                chunk = src_cur.fetchmany(batch_size)
                if not chunk:
                    break

                chunk_len = len(chunk)
                total_fetched += chunk_len

                affected = bulk_insert_rows(
                    dst_cur,
                    table_name=table_name,
                    columns=common_cols,
                    rows=chunk,
                    json_column_types=target_json_column_types,
                    on_conflict=on_conflict,
                    primary_keys=pk_columns,
                    schema=schema,
                )
                total_inserted += affected

                elapsed = time.perf_counter() - start_time
                pct = (
                    f"{(total_fetched / total_source_count * 100):.1f}%"
                    if total_source_count > 0
                    else "100%"
                )
                speed = total_inserted / elapsed if elapsed > 0 else 0
                logger.info(
                    f"[{table_name}] Progress: {total_fetched:,}/{total_source_count:,} ({pct}) "
                    f"| Inserted: {total_inserted:,} | Rate: {speed:.0f} rows/s"
                )

        local_conn.commit()

    # 5. Reset Sequences on Target
    updated_seqs = reset_table_sequences(local_conn, table_name, schema)
    stats.sequences_updated = updated_seqs
    if updated_seqs:
        logger.info(f"[{table_name}] Synchronized sequences: {', '.join(updated_seqs)}")

    stats.inserted_rows = total_inserted
    stats.conflicts_or_skipped = max(0, total_fetched - total_inserted)
    stats.elapsed_seconds = time.perf_counter() - start_time
    return stats


# ---------------------------------------------------------------------------
# Configuration Loader
# ---------------------------------------------------------------------------
def resolve_config(args: argparse.Namespace) -> tuple[str, str]:
    """
    Resolve LIVE and LOCAL DSNs from:
    1. Direct CLI flags (--live-dsn, --local-dsn)
    2. Environment variables (LIVE_PG_DSN, LOCAL_PG_DSN)
    3. Input JSON file (--input-json or default.json)
    """
    live_dsn = args.live_dsn or os.environ.get("LIVE_PG_DSN")
    local_dsn = args.local_dsn or os.environ.get("LOCAL_PG_DSN")

    # If either is missing, check default.json
    json_path = Path(args.input_json) if args.input_json else Path(__file__).with_name("default.json")
    if (not live_dsn or not local_dsn) and json_path.is_file():
        try:
            with json_path.open("r", encoding="utf-8-sig") as f:
                data = json.load(f)
            # Check if default.json contains postgres config
            host = data.get("host")
            port = data.get("port", 5432)
            db = data.get("database")
            user = data.get("user")
            pwd = data.get("password")

            if host and db and user and not live_dsn:
                live_dsn = f"postgresql://{user}:{pwd}@{host}:{port}/{db}"
                logger.info(f"Loaded live DB configuration from {json_path.name}")
        except Exception as e:
            logger.debug(f"Could not load connection details from {json_path}: {e}")

    # Fallback default for local DSN if common local development
    if not local_dsn and os.environ.get("LOCAL_PG_DSN"):
        local_dsn = os.environ.get("LOCAL_PG_DSN")

    if not live_dsn or not local_dsn:
        error_lines = ["Missing required connection settings:"]
        if not live_dsn:
            error_lines.append("  - LIVE database: Provide via --live-dsn, LIVE_PG_DSN env var, or default.json")
        if not local_dsn:
            error_lines.append("  - LOCAL database: Provide via --local-dsn or LOCAL_PG_DSN env var")
        error_lines.append("\nExample:")
        error_lines.append('  python migrate_live_to_local.py --live-dsn "postgresql://user:pass@live:5432/db" --local-dsn "postgresql://postgres:postgres@localhost:5432/db"')
        sys.exit("\n".join(error_lines))

    return live_dsn, local_dsn


# ---------------------------------------------------------------------------
# CLI & Main Entrypoint
# ---------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Optimized, high-throughput live to local PostgreSQL data migration tool.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    # Connection args
    conn_group = parser.add_argument_group("Database Connections")
    conn_group.add_argument("--live-dsn", help="Source (Live) PostgreSQL DSN connection string.")
    conn_group.add_argument("--local-dsn", help="Target (Local) PostgreSQL DSN connection string.")
    conn_group.add_argument(
        "--input-json",
        type=Path,
        default=Path(__file__).with_name("default.json"),
        help="Path to default.json configuration file (default: utils/default.json).",
    )

    # Migration scope args
    scope_group = parser.add_argument_group("Scope & Filtering")
    scope_group.add_argument(
        "--tables",
        type=str,
        help=(
            "Run live-to-local migration for these tables (default: actions)."
        ),
    )
    scope_group.add_argument(
        "--resolve-action-status",
        action="store_true",
        help=(
            "Update existing local action statuses from local disputes instead "
            "of migrating data from the live database."
        ),
    )
    scope_group.add_argument(
        "--property-code",
        type=str,
        help="Shortcut to filter rows by property_code (e.g. --property-code GAD52).",
    )
    scope_group.add_argument(
        "--where",
        type=str,
        help="Custom SQL WHERE condition applied to source extraction (e.g. \"created_at >= '2026-01-01'\").",
    )
    scope_group.add_argument(
        "--limit",
        type=int,
        help="Maximum rows to fetch per table (useful for quick staging or testing).",
    )

    # Performance & Strategy
    perf_group = parser.add_argument_group("Performance & Execution Strategy")
    perf_group.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"Number of rows per bulk insert batch (default: {DEFAULT_BATCH_SIZE}).",
    )
    perf_group.add_argument(
        "--on-conflict",
        choices=["do-nothing", "update", "error"],
        default="update",
        help="Conflict resolution behavior (default: update). 'update' requires primary keys.",
    )
    perf_group.add_argument(
        "--truncate",
        action="store_true",
        help="Truncate local target table(s) with CASCADE before inserting (clean mirror).",
    )
    perf_group.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate connections, schemas, column alignment, and counts without writing.",
    )

    return parser


def print_summary_table(results: list[MigrationStats]) -> None:
    """Print an aligned ASCII summary report."""
    headers = ("TABLE", "SOURCE ROWS", "INSERTED", "CONFLICTS/SKIPPED", "TIME (s)", "RATE (row/s)")
    rows = [
        (
            r.table_name,
            f"{r.source_rows:,}",
            f"{r.inserted_rows:,}",
            f"{r.conflicts_or_skipped:,}",
            f"{r.elapsed_seconds:.2f}",
            f"{r.rows_per_second:,.1f}",
        )
        for r in results
    ]

    widths = [max(len(h), *(len(row[i]) for row in rows)) for i, h in enumerate(headers)]
    divider = "  ".join("-" * w for w in widths)

    print("\n" + "=" * len(divider))
    print("MIGRATION SUMMARY REPORT")
    print("=" * len(divider))
    print("  ".join(h.ljust(widths[i]) if i == 0 else h.rjust(widths[i]) for i, h in enumerate(headers)))
    print(divider)
    for row in rows:
        print("  ".join(row[i].ljust(widths[i]) if i == 0 else row[i].rjust(widths[i]) for i in range(len(row))))
    print(divider)


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    if args.resolve_action_status:
        if args.tables is not None:
            parser.error("--resolve-action-status cannot be combined with --tables.")
        if args.property_code or args.where or args.limit is not None or args.truncate:
            parser.error(
                "--property-code, --where, --limit, and --truncate apply only "
                "to live-to-local table migrations."
            )
        local_dsn = args.local_dsn or os.environ.get("LOCAL_PG_DSN")
        if not local_dsn:
            parser.error(
                "Provide the local database via --local-dsn or LOCAL_PG_DSN."
            )

        logger.info("Running local action-status resolution from disputes.")
        if args.dry_run:
            logger.warning(
                "DRY RUN MODE ENABLED: No action_status values will be changed."
            )
        local_conn = None
        try:
            logger.info("Connecting to LOCAL database...")
            local_conn = connect_db(local_dsn, readonly=args.dry_run)
            resolve_local_action_status_from_disputes(
                local_conn,
                dry_run=args.dry_run,
            )
        except KeyboardInterrupt:
            logger.warning("\nAction-status update interrupted by user.")
            sys.exit(130)
        except Exception as exc:
            logger.exception("Action-status update failed: %s", exc)
            sys.exit(1)
        finally:
            if local_conn is not None:
                local_conn.close()
        return

    live_dsn, local_dsn = resolve_config(args)
    tables = (
        [t.strip() for t in args.tables.split(",") if t.strip()]
        if args.tables
        else ["actions"]
    )

    # Construct where clause if property-code given
    where_conditions = []
    if args.property_code:
        clean_code = args.property_code.replace("'", "''")
        where_conditions.append(f"property_code = '{clean_code}'")
    if args.where:
        where_conditions.append(f"({args.where})")

    combined_where = " AND ".join(where_conditions) if where_conditions else None
    if args.truncate and (combined_where or args.limit is not None):
        parser.error("--truncate cannot be combined with filters or --limit; it could remove rows that are not copied back.")

    driver_name = "psycopg2" if HAVE_PSYCOPG2 else "psycopg (v3)"
    logger.info(f"Database Driver: {driver_name}")
    logger.info(f"Target Tables in order: {tables}")
    if combined_where:
        logger.info(f"Filter condition: WHERE {combined_where}")
    if args.dry_run:
        logger.warning("DRY RUN MODE ENABLED: No changes will be written to local database.")

    overall_start = time.perf_counter()
    results: list[MigrationStats] = []

    try:
        # Establish connections
        logger.info("Connecting to LIVE database (READ-ONLY mode)...")
        live_conn = connect_db(live_dsn, readonly=True)

        logger.info("Connecting to LOCAL database...")
        local_conn = connect_db(local_dsn, readonly=False)

        action_where_clause = combined_where
        action_log_where_clause = combined_where
        if "action_log" in tables:
            (
                referenced_actions_filter,
                _,
                action_log_orphans,
            ) = prepare_referenced_parent_migration(
                live_conn,
                local_conn,
                parent_table_name="actions",
                child_table_name="action_log",
                child_where_clause=combined_where,
                dry_run=args.dry_run,
            )
            if any(action_log_orphans.values()):
                logger.warning(
                    "[action_log] Rows with missing referenced actions are "
                    "excluded; valid rows will still be migrated."
                )

            if referenced_actions_filter:
                action_parent_filters = []
                action_parent_migrations = []
                for parent_table_name in ("rev_users", "disputes"):
                    (
                        referenced_parent_filter,
                        valid_parent_filter,
                        orphan_counts,
                    ) = prepare_referenced_parent_migration(
                        live_conn,
                        local_conn,
                        parent_table_name=parent_table_name,
                        child_table_name="actions",
                        child_where_clause=referenced_actions_filter,
                        dry_run=args.dry_run,
                    )
                    if valid_parent_filter:
                        action_parent_filters.append(valid_parent_filter)
                    if any(orphan_counts.values()):
                        logger.warning(
                            "[action_log] Referenced actions with missing %s "
                            "are excluded.",
                            parent_table_name,
                        )
                    if referenced_parent_filter:
                        action_parent_migrations.append(
                            (parent_table_name, referenced_parent_filter)
                        )

                for parent_table_name, parent_where_clause in action_parent_migrations:
                    logger.info(
                        "Copying %s rows required by action_log first.",
                        parent_table_name,
                    )
                    parent_stats = migrate_table(
                        live_conn=live_conn,
                        local_conn=local_conn,
                        table_name=parent_table_name,
                        batch_size=args.batch_size,
                        where_clause=parent_where_clause,
                        on_conflict=args.on_conflict,
                        dry_run=args.dry_run,
                    )
                    results.append(parent_stats)

                eligible_actions_filter = " AND ".join(
                    f"({condition})"
                    for condition in [referenced_actions_filter]
                    + action_parent_filters
                )
                (
                    _,
                    eligible_action_log_filter,
                    excluded_action_log_counts,
                ) = prepare_referenced_parent_migration(
                    live_conn,
                    local_conn,
                    parent_table_name="actions",
                    child_table_name="action_log",
                    child_where_clause=combined_where,
                    parent_where_clause=eligible_actions_filter,
                    dry_run=args.dry_run,
                )
                if any(excluded_action_log_counts.values()):
                    logger.warning(
                        "[action_log] Rows referencing actions that cannot be "
                        "migrated with their required parents will be excluded."
                    )

                action_log_action_id = quote_identifier("action_id")
                action_log_actions_filter = (
                    f"EXISTS (SELECT 1 FROM "
                    f"{quote_identifier('public')}.{quote_identifier('actions')} "
                    f"WHERE {quote_identifier('public')}.{quote_identifier('actions')}."
                    f"{action_log_action_id} = "
                    f"{quote_identifier('public')}.{quote_identifier('action_log')}."
                    f"{action_log_action_id} AND ({eligible_actions_filter}))"
                )
                action_log_user_source_filter = (
                    f"({combined_where}) AND ({action_log_actions_filter})"
                    if combined_where
                    else action_log_actions_filter
                )
                (
                    referenced_log_users_filter,
                    valid_log_user_filter,
                    missing_log_user_counts,
                ) = prepare_referenced_parent_migration(
                    live_conn,
                    local_conn,
                    parent_table_name="rev_users",
                    child_table_name="action_log",
                    child_where_clause=action_log_user_source_filter,
                    dry_run=args.dry_run,
                )
                if any(missing_log_user_counts.values()):
                    logger.warning(
                        "[action_log] Rows with missing changed_by users are "
                        "excluded; valid rows will still be migrated."
                    )
                if referenced_log_users_filter:
                    logger.info(
                        "Copying rev_users rows referenced by eligible action_log rows."
                    )
                    log_user_stats = migrate_table(
                        live_conn=live_conn,
                        local_conn=local_conn,
                        table_name="rev_users",
                        batch_size=args.batch_size,
                        where_clause=referenced_log_users_filter,
                        on_conflict=args.on_conflict,
                        dry_run=args.dry_run,
                    )
                    results.append(log_user_stats)

                logger.info("Copying actions required by action_log first.")
                action_stats = migrate_table(
                    live_conn=live_conn,
                    local_conn=local_conn,
                    table_name="actions",
                    batch_size=args.batch_size,
                    where_clause=eligible_actions_filter,
                    on_conflict=args.on_conflict,
                    dry_run=args.dry_run,
                )
                results.append(action_stats)

                action_log_filters = [
                    condition
                    for condition in (
                        eligible_action_log_filter,
                        valid_log_user_filter,
                    )
                    if condition
                ]
                if action_log_filters:
                    action_log_where_clause = " AND ".join(
                        f"({condition})"
                        for condition in (
                            ([combined_where] if combined_where else [])
                            + action_log_filters
                        )
                    )
                else:
                    action_log_where_clause = combined_where
            else:
                action_log_where_clause = combined_where

        if "actions" in tables:
            add_missing_columns_from_source(
                live_conn,
                local_conn,
                "actions",
                dry_run=args.dry_run,
            )
            parent_migrations = []
            valid_action_filters = []
            for parent_table_name in ("rev_users", "disputes"):
                (
                    referenced_parent_filter,
                    valid_parent_filter,
                    orphan_counts,
                ) = prepare_referenced_parent_migration(
                    live_conn,
                    local_conn,
                    parent_table_name=parent_table_name,
                    child_where_clause=combined_where,
                    dry_run=args.dry_run,
                )
                if valid_parent_filter:
                    valid_action_filters.append(valid_parent_filter)
                if any(orphan_counts.values()):
                    logger.warning(
                        "[actions] Rows with missing referenced %s are excluded; "
                        "valid rows will still be migrated.",
                        parent_table_name,
                    )
                if referenced_parent_filter:
                    parent_where_clause = referenced_parent_filter
                    if parent_table_name == "disputes" and parent_table_name in tables:
                        parent_where_clause = combined_where
                    if parent_table_name in tables:
                        tables.remove(parent_table_name)
                    parent_migrations.append(
                        (parent_table_name, parent_where_clause)
                    )

            if valid_action_filters:
                action_where_clause = " AND ".join(
                    f"({condition})"
                    for condition in ([combined_where] if combined_where else [])
                    + valid_action_filters
                )

            for parent_table_name, parent_where_clause in parent_migrations:
                logger.info(
                    "Copying %s rows referenced by eligible actions first.",
                    parent_table_name,
                )
                parent_stats = migrate_table(
                    live_conn=live_conn,
                    local_conn=local_conn,
                    table_name=parent_table_name,
                    batch_size=args.batch_size,
                    where_clause=parent_where_clause,
                    on_conflict=args.on_conflict,
                    dry_run=args.dry_run,
                )
                results.append(parent_stats)

        for table in tables:
            stats = migrate_table(
                live_conn=live_conn,
                local_conn=local_conn,
                table_name=table,
                batch_size=args.batch_size,
                where_clause=(
                    action_where_clause
                    if table == "actions"
                    else action_log_where_clause
                    if table == "action_log"
                    else combined_where
                ),
                limit=args.limit,
                truncate_target=args.truncate,
                on_conflict=args.on_conflict,
                dry_run=args.dry_run,
            )
            results.append(stats)

        total_elapsed = time.perf_counter() - overall_start
        print_summary_table(results)
        logger.info(f"All operations finished in {total_elapsed:.2f} seconds.")

    except KeyboardInterrupt:
        logger.warning("\nMigration interrupted by user. Aborting.")
        sys.exit(130)
    except Exception as exc:
        logger.exception(f"Migration failed: {exc}")
        sys.exit(1)
    finally:
        try:
            if "live_conn" in locals():
                live_conn.close()
        except Exception:
            pass
        try:
            if "local_conn" in locals():
                local_conn.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()

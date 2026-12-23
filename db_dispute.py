"""
Review OTA commission disputes or check an invoice's total commission amount.

For a single invoice number, zero commission is ACCEPTED and any nonzero
commission is REJECTED. Missing or incomplete invoice evidence produces
NO ENTRY. Without an invoice number, action notes and booking-level evidence
are used to prepare a broader dispute review.
"""

import argparse
import csv
import json
import logging
import re
from collections import defaultdict
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

CENT = Decimal("0.01")
logger = logging.getLogger("ota_dispute_review")

NOTE_PATTERNS = {
    "billed": re.compile(r"OTA billed\s+([\d,]+(?:\.\d{1,2})?)\s+in commission", re.I),
    "commissionable": re.compile(
        r"commissionable value is\s+([\d,]+(?:\.\d{1,2})?)", re.I
    ),
    "rate_and_correct": re.compile(
        r"correct commission at\s+([\d.]+)%\s+is\s+([\d,]+(?:\.\d{1,2})?)",
        re.I,
    ),
}


def read_csv(path: Path, required_columns: set[str]) -> list[dict[str, str]]:
    """Read a CSV and report missing columns explicitly."""
    logger.info("Reading CSV: %s", path)
    with path.open("r", newline="", encoding="utf-8-sig") as csv_file:
        reader = csv.DictReader(csv_file)
        missing = required_columns - set(reader.fieldnames or [])
        if missing:
            logger.error("CSV %s is missing required columns: %s", path, sorted(missing))
            raise ValueError(f"{path} is missing required column(s): {sorted(missing)}")
        rows = list(reader)
        logger.info(
            "Loaded %d row(s) from %s with %d column(s).",
            len(rows),
            path.name,
            len(reader.fieldnames or []),
        )
        logger.debug("CSV columns in %s: %s", path.name, reader.fieldnames)
        return rows


def read_review_input(path: Path) -> tuple[date, date, list[str]]:
    """Load and validate the review dates and optional reservation ID list."""
    with path.open("r", encoding="utf-8-sig") as input_file:
        config = json.load(input_file)
    if not isinstance(config, dict):
        raise ValueError(f"{path} must contain a JSON object.")

    try:
        period_start = date.fromisoformat(config["month_start"])
        period_end = date.fromisoformat(config["month_end"])
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(
            f"{path} must contain valid month_start and month_end dates "
            "in YYYY-MM-DD format."
        ) from error
    if period_start > period_end:
        raise ValueError("month_start must be on or before month_end.")

    reservation_ids = config.get("res_ids", [])
    if not isinstance(reservation_ids, list) or any(
        not isinstance(reservation_id, (str, int))
        or isinstance(reservation_id, bool)
        for reservation_id in reservation_ids
    ):
        raise ValueError("res_ids must be a JSON array of strings or integers.")
    normalized_ids = list(dict.fromkeys(
        str(reservation_id).strip()
        for reservation_id in reservation_ids
        if str(reservation_id).strip()
    ))
    return period_start, period_end, normalized_ids


def parse_decimal(value: str | None) -> Decimal | None:
    """Parse a decimal amount, returning None for blank or invalid values."""
    if value is None or not value.strip():
        return None
    try:
        return Decimal(value.replace(",", "").strip())
    except InvalidOperation:
        return None


def parse_action_note(note: str) -> dict[str, Decimal] | None:
    """Extract billed commission and the stated correct commission from a note."""
    matches = {
        name: pattern.search(note or "")
        for name, pattern in NOTE_PATTERNS.items()
    }
    if any(match is None for match in matches.values()):
        return None

    billed = parse_decimal(matches["billed"].group(1))
    commissionable = parse_decimal(matches["commissionable"].group(1))
    rate = parse_decimal(matches["rate_and_correct"].group(1))
    correct = parse_decimal(matches["rate_and_correct"].group(2))
    if any(value is None for value in (billed, commissionable, rate, correct)):
        return None

    return {
        "billed": billed,
        "commissionable": commissionable,
        "rate": rate,
        "correct": correct,
    }


def build_detail_index(
    detail_rows: list[dict[str, str]],
) -> dict[tuple[str, str], list[dict[str, object]]]:
    """Group detail rows by property, OTA booking number, and invoice number."""
    grouped = defaultdict(list)
    for row in detail_rows:
        property_code = row["property_code"].strip()
        book_number = row["book_number"].strip()
        invoice_number = row["invoice_number"].strip()
        if property_code and book_number and invoice_number:
            grouped[(property_code, book_number, invoice_number)].append(row)

    by_booking = defaultdict(list)
    for (property_code, book_number, invoice_number), rows in grouped.items():
        commissions = [parse_decimal(row["commission_amount"]) for row in rows]
        original_amounts = [parse_decimal(row["original_amount"]) for row in rows]
        total_commission = (
            sum(commissions, Decimal("0"))
            if all(value is not None for value in commissions)
            else None
        )
        total_original = (
            sum(original_amounts, Decimal("0"))
            if all(value is not None for value in original_amounts)
            else None
        )
        rates = sorted({
            row["commission_rate_pct"].strip()
            for row in rows
            if row["commission_rate_pct"].strip()
        })
        results = sorted({
            row["result"].strip()
            for row in rows
            if row["result"].strip()
        })
        by_booking[(property_code, book_number)].append({
            "invoice_number": invoice_number,
            "rows": rows,
            "commission": total_commission,
            "original_amount": total_original,
            "rates": rates,
            "results": results,
        })

    return by_booking


def index_invoice_headers(
    invoice_rows: list[dict[str, str]],
) -> dict[tuple[str, str], list[dict[str, str]]]:
    """Index invoice-header rows for period, status, and amount verification."""
    by_invoice = defaultdict(list)
    for row in invoice_rows:
        key = (row["property_code"].strip(), row["invoice_number"].strip())
        if key[0] and key[1]:
            by_invoice[key].append(row)
    return by_invoice


def review_action(
    action: dict[str, str],
    detail_index: dict[tuple[str, str], list[dict[str, object]]],
    invoice_index: dict[tuple[str, str], list[dict[str, str]]],
    period_start: date,
    period_end: date,
) -> dict[str, str]:
    """Determine the dispute result and provide the supporting invoice evidence."""
    property_code = action["property_code"].strip()
    book_number = action["ota_res_id"].strip()
    note_values = parse_action_note(action.get("notes", ""))
    booking_details = detail_index.get((property_code, book_number), [])

    billed = note_values["billed"] if note_values else None
    correct = note_values["correct"] if note_values else None
    commissionable = note_values["commissionable"] if note_values else None
    rate = note_values["rate"] if note_values else None

    groups_with_headers = []
    for group in booking_details:
        headers = invoice_index.get((property_code, group["invoice_number"]), [])
        if headers:
            groups_with_headers.append((group, headers))

    in_period_groups = []
    known_periods = set()
    missing_period = False
    for group, headers in groups_with_headers:
        for header in headers:
            start_text = header["period_start_date"].strip()
            end_text = header["period_end_date"].strip()
            try:
                header_start = date.fromisoformat(start_text)
                header_end = date.fromisoformat(end_text)
            except ValueError:
                missing_period = True
                continue
            known_periods.add((start_text, end_text))
            if header_start == period_start and header_end == period_end:
                in_period_groups.append((group, headers))

    period_text = f"{period_start.isoformat()} to {period_end.isoformat()}"
    period_status = "UNKNOWN"
    exact_matches = [
        (group, headers)
        for group, headers in in_period_groups
        if billed is not None
        and group["commission"] is not None
        and abs(group["commission"] - billed) <= CENT
    ]

    selected = exact_matches[0][0] if len(exact_matches) == 1 else None
    selected_headers = exact_matches[0][1] if len(exact_matches) == 1 else []
    invoice_number = selected["invoice_number"] if selected else ""
    detail_commission = selected["commission"] if selected else None
    original_amount = selected["original_amount"] if selected else None
    detail_count = len(selected["rows"]) if selected else 0
    rates = ", ".join(selected["rates"]) if selected else ""
    results = ", ".join(selected["results"]) if selected else ""

    header_statuses = sorted({
        row["status"].strip()
        for row in selected_headers
        if row["status"].strip()
    })
    invoice_status = ", ".join(header_statuses)
    header_invoice_amounts = sorted({
        row["invoice_amount"].strip()
        for row in selected_headers
        if row["invoice_amount"].strip()
    })
    header_commission_amounts = sorted({
        row["total_commission_amount"].strip()
        for row in selected_headers
        if row["total_commission_amount"].strip()
    })
    invoice_periods = "; ".join(
        f"{start} to {end}" for start, end in sorted(known_periods)
    )

    if not booking_details:
        decision = "REVIEW"
        reason = "No invoice detail row matches this property code and OTA booking number."
    elif not groups_with_headers:
        decision = "REVIEW"
        reason = "Invoice detail matched, but no invoice header was found."
    elif not in_period_groups and known_periods and not missing_period:
        period_status = "OUT_OF_PERIOD"
        decision = "OUT_OF_PERIOD"
        reason = (
            f"Matched invoice period(s) {invoice_periods} do not match "
            f"the requested period {period_text}."
        )
    elif not in_period_groups:
        decision = "REVIEW"
        reason = "Invoice header is missing valid service-period dates."
    elif not note_values:
        period_status = "IN_PERIOD"
        decision = "REVIEW"
        reason = "Action note does not contain the billed and correct commission figures."
    elif len(exact_matches) > 1:
        period_status = "IN_PERIOD"
        decision = "REVIEW"
        reason = "More than one invoice detail group in the requested period matches the billed commission."
    elif not exact_matches:
        period_status = "IN_PERIOD"
        candidates = ", ".join(sorted(
            str(group["invoice_number"]) for group, _ in in_period_groups
        ))
        decision = "REVIEW"
        reason = (
            "No invoice detail commission total for the requested period matches "
            "the billed amount in the action note."
            + (f" Candidate invoice(s): {candidates}." if candidates else "")
        )
    elif len(selected_headers) != 1:
        period_status = "IN_PERIOD"
        decision = "REVIEW"
        reason = "Invoice matched, but its header is missing or ambiguous."
    elif billed > correct + CENT:
        period_status = "IN_PERIOD"
        decision = "ACCEPTED"
        reason = (
            f"Invoice details confirm {billed:.2f} billed; action note states "
            f"{correct:.2f} is correct at {rate:.2f}% on {commissionable:.2f}."
        )
    else:
        period_status = "IN_PERIOD"
        decision = "REJECTED"
        reason = (
            f"Invoice details confirm {billed:.2f} billed; action note states "
            f"{correct:.2f} is correct at {rate:.2f}% on {commissionable:.2f}; "
            "the billed amount does not exceed the correct commission."
        )

    return {
        "action_id": action["action_id"],
        "dispute_id": action["dispute_id"],
        "property_code": property_code,
        "action_status": action["action_status"],
        "action_type": action["action_type"],
        "invoice_number": invoice_number,
        "candidate_invoice_numbers": ", ".join(sorted({
            str(group["invoice_number"]) for group in booking_details
        })),
        "book_number": book_number,
        "requested_period_start": period_start.isoformat(),
        "requested_period_end": period_end.isoformat(),
        "invoice_periods_found": invoice_periods,
        "period_status": period_status,
        "invoice_status": invoice_status,
        "invoice_amount": ", ".join(header_invoice_amounts),
        "invoice_total_commission_amount": ", ".join(header_commission_amounts),
        "currency": action.get("currency", ""),
        "detail_row_count": str(detail_count),
        "detail_original_amount": f"{original_amount:.2f}" if original_amount is not None else "",
        "detail_commission_amount": (
            f"{detail_commission:.2f}" if detail_commission is not None else ""
        ),
        "detail_commission_rate_pct": rates,
        "detail_results": results,
        "ota_billed_commission": f"{billed:.2f}" if billed is not None else "",
        "commissionable_amount_from_note": (
            f"{commissionable:.2f}" if commissionable is not None else ""
        ),
        "correct_commission_from_note": (
            f"{correct:.2f}" if correct is not None else ""
        ),
        "correct_commission_rate_pct": f"{rate:.2f}" if rate is not None else "",
        "dispute_decision": decision,
        "decision_reason": reason,
        "action_notes": action.get("notes", ""),
    }


def review_disputes(
    actions_path: Path,
    details_path: Path,
    invoices_path: Path,
    output_path: Path,
    period_start: date,
    period_end: date,
) -> list[dict[str, str]]:
    """Review actions marked DISPUTE for all properties and write a result CSV."""
    actions = read_csv(
        actions_path,
        {
            "action_id", "dispute_id", "property_code", "action_status",
            "action_type", "ota_res_id", "currency", "notes",
        },
    )
    details = read_csv(
        details_path,
        {
            "invoice_number", "property_code", "book_number", "result",
            "original_amount", "commission_amount", "commission_rate_pct",
        },
    )
    invoices = read_csv(
        invoices_path,
        {
            "invoice_number", "property_code", "status", "period_start_date",
            "period_end_date", "invoice_amount", "total_commission_amount",
        },
    )

    detail_index = build_detail_index(details)
    invoice_index = index_invoice_headers(invoices)
    dispute_actions = [
        action
        for action in actions
        if action["property_code"].strip()
        and action["action_status"].strip().upper() == "DISPUTE"
    ]
    reports = [
        review_action(
            action, detail_index, invoice_index, period_start, period_end
        )
        for action in dispute_actions
    ]
    reports.sort(key=lambda row: (row["property_code"], row["action_id"]))

    if not reports:
        raise ValueError(
            "No actions with action_status=DISPUTE were found for any property."
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8-sig") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=list(reports[0]))
        writer.writeheader()
        writer.writerows(reports)
    return reports


def review_invoice_commission(
    details_path: Path,
    invoices_path: Path,
    invoice_number: str,
    period_start: date,
    period_end: date,
) -> dict[str, str] | None:
    """Accept a zero-commission invoice and reject one with any commission."""
    invoice_number = invoice_number.replace(",", "").strip()
    details = read_csv(
        details_path,
        {"invoice_number", "property_code", "commission_amount"},
    )
    invoices = read_csv(
        invoices_path,
        {"invoice_number", "property_code", "period_start_date", "period_end_date"},
    )

    invoice_keys = set()
    for row in invoices:
        property_code = row["property_code"].strip()
        if (
            not property_code
            or row["invoice_number"].replace(",", "").strip() != invoice_number
        ):
            continue
        try:
            header_start = date.fromisoformat(row["period_start_date"].strip())
            header_end = date.fromisoformat(row["period_end_date"].strip())
        except ValueError:
            continue
        if header_start == period_start and header_end == period_end:
            invoice_keys.add((property_code, invoice_number))

    matching_details = [
        row
        for row in details
        if (
            row["property_code"].strip(),
            row["invoice_number"].replace(",", "").strip(),
        ) in invoice_keys
    ]
    if not matching_details:
        return None

    commissions = [parse_decimal(row["commission_amount"]) for row in matching_details]
    if any(amount is None for amount in commissions):
        return None
    total_commission = sum(commissions, Decimal("0"))
    decision = "ACCEPTED" if total_commission == 0 else "REJECTED"

    return {
        "invoice_number": invoice_number,
        "property_codes": ", ".join(sorted({row["property_code"].strip() for row in matching_details})),
        "period_start": period_start.isoformat(),
        "period_end": period_end.isoformat(),
        "detail_row_count": str(len(matching_details)),
        "commission_amount": f"{total_commission:.2f}",
        "decision": decision,
    }


def review_all_reservations(
    details_path: Path,
    invoices_path: Path,
    output_path: Path,
    period_start: date,
    period_end: date,
) -> list[dict[str, str]]:
    """Review every reservation with invoice details in the selected period."""
    details = read_csv(
        details_path,
        {
            "invoice_number", "property_code", "book_number",
            "commission_amount", "original_amount", "currency_code",
        },
    )
    invoices = read_csv(
        invoices_path,
        {
            "invoice_number", "property_code", "period_start_date",
            "period_end_date",
        },
    )

    monthly_invoice_keys = set()
    for row in invoices:
        property_code = row["property_code"].strip()
        try:
            header_start = date.fromisoformat(row["period_start_date"].strip())
            header_end = date.fromisoformat(row["period_end_date"].strip())
        except ValueError:
            continue
        if header_start == period_start and header_end == period_end:
            monthly_invoice_keys.add(
                (property_code, row["invoice_number"].replace(",", "").strip())
            )

    reservations = defaultdict(list)
    for row in details:
        property_code = row["property_code"].strip()
        invoice_number = row["invoice_number"].replace(",", "").strip()
        book_number = row["book_number"].strip()
        if (
            property_code
            and book_number
            and (property_code, invoice_number) in monthly_invoice_keys
        ):
            reservations[(property_code, book_number)].append(row)

    if not reservations:
        raise ValueError(
            f"No reservation detail rows found for "
            f"{period_start.isoformat()} to {period_end.isoformat()}."
        )

    reports = []
    for (property_code, book_number), rows in sorted(reservations.items()):
        commissions = [parse_decimal(row["commission_amount"]) for row in rows]
        original_amounts = [parse_decimal(row["original_amount"]) for row in rows]
        commission_total = (
            sum(commissions, Decimal("0"))
            if all(amount is not None for amount in commissions)
            else None
        )
        original_total = (
            sum(original_amounts, Decimal("0"))
            if all(amount is not None for amount in original_amounts)
            else None
        )
        if commission_total is None:
            decision = "NO ENTRY"
            commission_text = ""
        else:
            decision = "ACCEPTED" if commission_total == 0 else "REJECTED"
            commission_text = f"{commission_total:.2f}"

        reports.append({
            "property_code": property_code,
            "reservation_id": book_number,
            "invoice_numbers": ", ".join(sorted({
                row["invoice_number"].replace(",", "").strip() for row in rows
            })),
            "period_start": period_start.isoformat(),
            "period_end": period_end.isoformat(),
            "detail_row_count": str(len(rows)),
            "currency_codes": ", ".join(sorted({
                row["currency_code"].strip() for row in rows
                if row["currency_code"].strip()
            })),
            "original_amount": f"{original_total:.2f}" if original_total is not None else "",
            "commission_amount": commission_text,
            "decision": decision,
        })

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8-sig") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=list(reports[0]))
        writer.writeheader()
        writer.writerows(reports)
    return reports


def review_disputed_reservations(
    actions_path: Path,
    details_path: Path,
    invoices_path: Path,
    output_path: Path,
    period_start: date,
    period_end: date,
    reservation_ids: list[str],
    invoice_number: str | None = None,
) -> list[dict[str, str]]:
    """Review disputed reservations whose invoice periods match the input dates."""
    logger.info("Starting disputed reservation review.")
    actions = read_csv(
        actions_path,
        {
            "action_id", "dispute_id", "property_code", "action_status",
            "action_type", "ota_res_id",
        },
    )
    details = read_csv(
        details_path,
        {"invoice_number", "property_code", "book_number", "commission_amount"},
    )
    invoices = read_csv(
        invoices_path,
        {"invoice_number", "property_code", "period_start_date", "period_end_date"},
    )

    matching_invoice_keys = set()
    for invoice in invoices:
        try:
            invoice_start = date.fromisoformat(invoice["period_start_date"].strip())
            invoice_end = date.fromisoformat(invoice["period_end_date"].strip())
        except ValueError:
            continue
        if invoice_start == period_start and invoice_end == period_end:
            property_code = invoice["property_code"].strip()
            invoice_id = invoice["invoice_number"].replace(",", "").strip()
            if property_code and invoice_id:
                matching_invoice_keys.add((property_code, invoice_id))
    logger.info(
        "Found %d invoice(s) with period %s through %s.",
        len(matching_invoice_keys),
        period_start.isoformat(),
        period_end.isoformat(),
    )

    detail_index = defaultdict(list)
    for row in details:
        property_code = row["property_code"].strip()
        book_number = row["book_number"].strip()
        invoice_id = row["invoice_number"].replace(",", "").strip()
        if (
            property_code
            and book_number
            and (property_code, invoice_id) in matching_invoice_keys
        ):
            detail_index[(property_code, book_number)].append(row)
    logger.info(
        "Indexed %d property/reservation key(s) from %d period-matched invoice detail row(s).",
        len(detail_index),
        sum(len(rows) for rows in detail_index.values()),
    )

    requested_ids = set(reservation_ids)
    if requested_ids:
        logger.info("Filtering to %d requested reservation ID(s).", len(requested_ids))
    else:
        logger.info("No res_ids provided; reviewing all disputes in the date range.")
    requested_invoice = (
        invoice_number.replace(",", "").strip() if invoice_number else None
    )
    if requested_invoice:
        logger.info("Filtering disputed reservations to invoice number %s.", requested_invoice)
    else:
        logger.info("Reviewing DISPUTE actions across all properties.")
    reports = []
    property_codes = set()
    non_dispute_count = 0
    missing_detail_count = 0
    matched_requested_ids = set()
    for action in actions:
        property_code = action["property_code"].strip()
        action_status = action["action_status"].strip().upper()
        if action_status != "DISPUTE":
            non_dispute_count += 1
            continue
        if not property_code:
            logger.warning("Skipping a DISPUTE action with no property_code.")
            continue
        reservation_id = action["ota_res_id"].strip()
        if requested_ids and reservation_id not in requested_ids:
            continue
        matched_requested_ids.add(reservation_id)
        property_codes.add(property_code)

        booking_rows = detail_index.get((property_code, reservation_id), [])
        if not booking_rows:
            missing_detail_count += 1
        if requested_invoice:
            booking_rows = [
                row for row in booking_rows
                if row["invoice_number"].replace(",", "").strip() == requested_invoice
            ]

        commission_amounts = [
            parse_decimal(row["commission_amount"]) for row in booking_rows
        ]
        if any(amount is None for amount in commission_amounts):
            logger.error(
                "Invalid commission amount for property_code=%s, ota_res_id=%s.",
                property_code,
                reservation_id,
            )
            raise ValueError(
                f"Missing or invalid commission_amount for "
                f"{property_code} reservation {reservation_id}."
            )

        total_commission = sum(commission_amounts, Decimal("0"))
        decision = "REJECTED" if total_commission != 0 else "ACCEPTED"
        reports.append({
            "action_id": action["action_id"],
            "dispute_id": action["dispute_id"],
            "property_code": property_code,
            "action_status": action["action_status"],
            "action_type": action["action_type"],
            "ota_res_id": reservation_id,
            "period_start_date": period_start.isoformat(),
            "period_end_date": period_end.isoformat(),
            "invoice_numbers": ", ".join(sorted({
                row["invoice_number"].replace(",", "").strip()
                for row in booking_rows
                if row["invoice_number"].strip()
            })),
            "bigquery_detail_rows": str(len(booking_rows)),
            "commission_amount": f"{total_commission:.2f}",
            "decision": decision,
            "reason": (
                f"BigQuery has no detail rows for reservation {reservation_id}; "
                "accepted as no commission found."
                if not booking_rows
                else (
                    f"BigQuery detail commission total is {total_commission:.2f}; "
                    + (
                        "a nonzero commission was found."
                        if decision == "REJECTED"
                        else "commission total is zero."
                    )
                )
            ),
        })

    reports.sort(key=lambda row: (row["property_code"], row["action_id"]))
    logger.info("Action filtering complete: %d non-DISPUTE row(s).", non_dispute_count)
    missing_requested_ids = requested_ids - matched_requested_ids
    if missing_requested_ids:
        raise ValueError(
            "These res_ids do not match any DISPUTE action: "
            + ", ".join(sorted(missing_requested_ids))
        )
    if not reports:
        raise ValueError(
            "No DISPUTE actions matched the requested invoice period and filters."
        )

    property_summaries = defaultdict(
        lambda: {
            "disputes": 0,
            "accepted": 0,
            "rejected": 0,
            "without_details": 0,
            "commission": Decimal("0"),
        }
    )
    for property_code in property_codes:
        property_summaries[property_code]
    for report in reports:
        summary = property_summaries[report["property_code"]]
        summary["disputes"] += 1
        summary[report["decision"].lower()] += 1
        if report["bigquery_detail_rows"] == "0":
            summary["without_details"] += 1
        summary["commission"] += Decimal(report["commission_amount"])
    headers = (
        "PROPERTY",
        "DISPUTES",
        "ACCEPTED",
        "REJECTED",
        "NO DETAIL",
        "COMMISSION",
    )
    table_rows = [
        (
            property_code,
            str(summary["disputes"]),
            str(summary["accepted"]),
            str(summary["rejected"]),
            str(summary["without_details"]),
            f"{summary['commission']:,.2f}",
        )
        for property_code, summary in sorted(property_summaries.items())
    ]
    widths = [
        max(len(header), *(len(row[index]) for row in table_rows))
        for index, header in enumerate(headers)
    ]
    table_lines = [
        "  ".join(header.ljust(widths[index]) for index, header in enumerate(headers)),
        "  ".join("-" * width for width in widths),
    ]
    table_lines.extend(
        "  ".join(
            value.rjust(widths[index]) if index else value.ljust(widths[index])
            for index, value in enumerate(row)
        )
        for row in table_rows
    )
    logger.info(
        "PROPERTY SUMMARY\n%s\nNo detail = no matching invoice detail rows; "
        "these are currently counted as ACCEPTED.",
        "\n".join(table_lines),
    )
    logger.info(
        "Disputes without matching invoice details: %d.",
        missing_detail_count,
    )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    logger.info("Writing %d review row(s) to %s.", len(reports), output_path)
    with output_path.open("w", newline="", encoding="utf-8-sig") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=list(reports[0]))
        writer.writeheader()
        writer.writerows(reports)
    logger.info("Report successfully written.")
    return reports


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Review OTA commission disputes from CSV exports."
    )
    downloads = Path.home() / "Downloads"
    parser.add_argument(
        "--input-json",
        type=Path,
        default=Path(__file__).with_name("default.json"),
        help="JSON file containing month_start, month_end, and optional res_ids",
    )
    parser.add_argument(
        "--actions",
        type=Path,
        default=downloads / "actions_202610211544.csv",
        help="Actions CSV file",
    )
    parser.add_argument(
        "--details",
        type=Path,
        default=downloads / "bq-results-20261021-132201-1792588939264.csv",
        help="OTA invoice details CSV",
    )
    parser.add_argument(
        "--invoices",
        type=Path,
        default=downloads / "bq-results-20261021-132312-1792588999913.csv",
        help="OTA invoice headers CSV containing service-period dates",
    )
    parser.add_argument(
        "--invoice-number",
        help="Check this invoice: zero total commission is ACCEPTED; nonzero is REJECTED",
    )
    parser.add_argument(
        "--all-reservations",
        action="store_true",
        help="Compatibility option: include every reservation in DISPUTE actions",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="Output CSV path (default: Downloads\\dispute_review_<start>_to_<end>.csv)",
    )
    parser.add_argument(
        "--log-file",
        type=Path,
        help="Log file path (default: next to the output CSV with a .log extension)",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Write detailed DEBUG diagnostics to the terminal and log file",
    )
    args = parser.parse_args()

    try:
        period_start, period_end, reservation_ids = read_review_input(args.input_json)
    except (OSError, json.JSONDecodeError, ValueError) as error:
        parser.error(f"Could not read review input {args.input_json}: {error}")

    output_path = args.output or (
        downloads
        / (
            f"dispute_review_{period_start.isoformat()}_to_{period_end.isoformat()}_"
            f"{args.invoice_number.replace(',', '').strip()}.csv"
            if args.invoice_number
            else (
                f"dispute_review_{period_start.isoformat()}_to_"
                f"{period_end.isoformat()}.csv"
            )
        )
    )
    log_path = args.log_file or output_path.with_suffix(".log")
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_level = logging.DEBUG if args.verbose else logging.INFO
    logger.setLevel(log_level)
    logger.propagate = False
    logger.handlers.clear()
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%H:%M:%S",
    )
    console_handler = logging.StreamHandler()
    console_handler.setLevel(log_level)
    console_handler.setFormatter(formatter)
    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setLevel(log_level)
    file_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    logger.addHandler(file_handler)
    logger.info("OTA dispute review started.")
    logger.info(
        "Invoice period filter: %s through %s.",
        period_start.isoformat(),
        period_end.isoformat(),
    )
    logger.info(
        "Reservation ID filter: %s.",
        ", ".join(reservation_ids) if reservation_ids else "all DISPUTE IDs",
    )
    logger.info("Input JSON path: %s.", args.input_json)
    logger.info("Actions CSV path: %s.", args.actions)
    logger.info("Invoice details CSV path: %s.", args.details)
    logger.info("Invoice headers CSV path: %s.", args.invoices)
    logger.info("Report CSV path: %s.", output_path)
    logger.info("Diagnostic log path: %s.", log_path)
    if args.verbose:
        logger.debug("Verbose diagnostic logging is enabled.")

    required_files = [
        ("actions", args.actions),
        ("details", args.details),
        ("invoices", args.invoices),
    ]
    for label, input_path in required_files:
        if not input_path.is_file():
            logger.error("%s CSV was not found: %s.", label, input_path)
            parser.error(
                f"{label} CSV was not found: {input_path}. "
                f"Pass its path with --{label}."
            )

    try:
        reports = review_disputed_reservations(
            args.actions,
            args.details,
            args.invoices,
            output_path,
            period_start,
            period_end,
            reservation_ids,
            args.invoice_number,
        )
    except Exception:
        logger.exception("Dispute review failed.")
        raise
    counts = defaultdict(int)
    for report in reports:
        counts[report["decision"]] += 1
    logger.info("Wrote %d reservation review row(s) to %s.", len(reports), output_path)
    logger.info(
        "Review complete: %d reservation(s), %d accepted, %d rejected.",
        len(reports),
        counts["ACCEPTED"],
        counts["REJECTED"],
    )
    logger.info("Review completed successfully.")


if __name__ == "__main__":
    main()
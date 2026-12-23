"""Business rules for verifying OTA commission disputes."""

from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
from typing import Any


TARGET_PROPERTY_CODES = {"CA556", "GAD52", "SGFNO"}
REQUIRED_ACTION_FIELDS = {"property_code", "action_status", "ota_res_id"}
REQUIRED_DETAIL_FIELDS = {"property_code", "book_number", "commission_amount"}


class DisputeVerification:
    """Validate dispute inputs and classify actions against invoice details."""

    def __init__(self) -> None:
        self._actions: list[dict[str, Any]] = []
        self._invoice_details: list[dict[str, Any]] = []
        self.property_summary: dict[str, dict[str, int]] = {}

    @staticmethod
    def _text(value: Any) -> str:
        if value is None:
            return ""
        if isinstance(value, float) and value.is_integer():
            return str(int(value))
        return str(value).strip()

    @classmethod
    def _decimal(cls, value: Any, description: str) -> Decimal:
        if value is None or not cls._text(value):
            raise ValueError(f"{description} is missing.")
        try:
            amount = Decimal(cls._text(value).replace(",", ""))
        except InvalidOperation as error:
            raise ValueError(
                f"{description} is not a valid number: {value!r}."
            ) from error
        if not amount.is_finite():
            raise ValueError(f"{description} must be a finite number: {value!r}.")
        return amount

    @staticmethod
    def _get_records(
        input_data: dict[str, Any],
        dependent_machine_data: dict[str, Any],
        key: str,
    ) -> list[dict[str, Any]]:
        records = input_data.get(key)
        if records is None:
            records = dependent_machine_data.get(key)
        if not isinstance(records, list):
            raise ValueError(
                f"'{key}' must be a list of record objects in input_data "
                "or dependent_machine_data."
            )
        if any(not isinstance(record, dict) for record in records):
            raise ValueError(f"Every item in '{key}' must be a JSON object.")
        return records

    def prepare(
        self,
        input_data: dict[str, Any],
        dependent_machine_data: dict[str, Any],
    ) -> dict[str, int]:
        """Load, validate, and normalize action and invoice-detail records."""
        if not isinstance(input_data, dict):
            raise ValueError("input_data must be a JSON object.")
        if not isinstance(dependent_machine_data, dict):
            raise ValueError("dependent_machine_data must be a JSON object.")

        actions = self._get_records(input_data, dependent_machine_data, "actions")
        invoice_details = self._get_records(
            input_data, dependent_machine_data, "invoice_details"
        )

        for row_number, action in enumerate(actions, start=1):
            missing = REQUIRED_ACTION_FIELDS - action.keys()
            if missing:
                raise ValueError(
                    f"Action row {row_number} is missing required field(s): "
                    f"{sorted(missing)}."
                )
            if (
                self._text(action.get("property_code")).upper()
                in TARGET_PROPERTY_CODES
                and self._text(action.get("action_status")).upper() == "DISPUTE"
            ):
                empty = [
                    field
                    for field in REQUIRED_ACTION_FIELDS
                    if not self._text(action.get(field))
                ]
                if empty:
                    raise ValueError(
                        f"Dispute action row {row_number} has empty required "
                        f"field(s): {sorted(empty)}."
                    )

        for row_number, detail in enumerate(invoice_details, start=1):
            missing = REQUIRED_DETAIL_FIELDS - detail.keys()
            if missing:
                raise ValueError(
                    f"Invoice detail row {row_number} is missing required "
                    f"field(s): {sorted(missing)}."
                )
            empty = [
                field
                for field in REQUIRED_DETAIL_FIELDS
                if not self._text(detail.get(field))
            ]
            if empty:
                raise ValueError(
                    f"Invoice detail row {row_number} has empty required "
                    f"field(s): {sorted(empty)}."
                )

        self._actions = [
            {
                **action,
                "property_code": self._text(action.get("property_code")).upper(),
                "action_status": self._text(action.get("action_status")).upper(),
                "ota_res_id": self._text(action.get("ota_res_id")),
            }
            for action in actions
        ]
        self._invoice_details = [
            {
                **detail,
                "property_code": self._text(detail.get("property_code")).upper(),
                "book_number": self._text(detail.get("book_number")),
                "invoice_number": self._text(detail.get("invoice_number")),
            }
            for detail in invoice_details
        ]
        target_disputes = sum(
            action["property_code"] in TARGET_PROPERTY_CODES
            and action["action_status"] == "DISPUTE"
            for action in self._actions
        )
        return {
            "actions_validated": len(self._actions),
            "invoice_detail_rows_validated": len(self._invoice_details),
            "target_dispute_actions": target_disputes,
        }

    def process(self) -> dict[str, Any]:
        """Match target dispute actions and return decisions and totals."""
        details_by_reservation: dict[
            tuple[str, str], list[dict[str, Any]]
        ] = defaultdict(list)
        for detail in self._invoice_details:
            property_code = detail["property_code"]
            reservation_id = detail["book_number"]
            if property_code in TARGET_PROPERTY_CODES and reservation_id:
                details_by_reservation[(property_code, reservation_id)].append(
                    detail
                )

        reviews = []
        for action in self._actions:
            property_code = action["property_code"]
            if (
                property_code not in TARGET_PROPERTY_CODES
                or action["action_status"] != "DISPUTE"
            ):
                continue

            reservation_id = action["ota_res_id"]
            matching_details = details_by_reservation.get(
                (property_code, reservation_id), []
            )
            total_commission = sum(
                (
                    self._decimal(
                        detail.get("commission_amount"),
                        f"commission_amount for {property_code} "
                        f"reservation {reservation_id}",
                    )
                    for detail in matching_details
                ),
                Decimal("0"),
            )
            decision = "REJECTED" if total_commission != 0 else "ACCEPTED"

            if not matching_details:
                reason = (
                    f"No invoice detail rows were found for reservation "
                    f"{reservation_id}; no commission was found."
                )
            elif total_commission != 0:
                reason = (
                    "Invoice details contain commission totaling "
                    f"{total_commission:.2f}."
                )
            else:
                reason = "Invoice detail commission total is zero."

            reviews.append({
                "action_id": self._text(action.get("action_id")),
                "dispute_id": self._text(action.get("dispute_id")),
                "property_code": property_code,
                "action_status": action["action_status"],
                "action_type": self._text(action.get("action_type")),
                "pms_res_id": self._text(action.get("pms_res_id")),
                "ota_res_id": reservation_id,
                "invoice_numbers": sorted({
                    detail["invoice_number"]
                    for detail in matching_details
                    if detail["invoice_number"]
                }),
                "bigquery_detail_rows": len(matching_details),
                "commission_amount": f"{total_commission:.2f}",
                "decision": decision,
                "reason": reason,
            })

        reviews.sort(key=lambda row: (row["property_code"], row["action_id"]))
        accepted = sum(row["decision"] == "ACCEPTED" for row in reviews)
        rejected = sum(row["decision"] == "REJECTED" for row in reviews)
        property_counts: dict[str, Counter[str]] = defaultdict(Counter)
        for review in reviews:
            property_counts[review["property_code"]][review["decision"]] += 1

        self.property_summary = {
            property_code: dict(counts)
            for property_code, counts in sorted(property_counts.items())
        }
        return {
            "reservation_reviews": reviews,
            "summary": {
                "total": len(reviews),
                "accepted": accepted,
                "rejected": rejected,
            },
        }

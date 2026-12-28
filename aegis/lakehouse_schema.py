"""Iceberg field IDs and row identities for the version 1 invoice history contract."""

from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, LongType, NestedField, StringType, TimestamptzType

HISTORY_NAMESPACE = "invoice_history"
HISTORY_PROPERTIES = {"format-version": "2", "aegis.history.contract-version": "1"}

COMMON = (
    NestedField(1, "source_id", StringType(), required=True),
    NestedField(2, "run_id", StringType(), required=True),
    NestedField(3, "seq", LongType(), required=True),
    NestedField(4, "invoice_id", LongType(), required=True),
    NestedField(5, "revision_id", StringType(), required=True),
    NestedField(6, "input_kind", StringType(), required=True),
    NestedField(7, "contract_version", IntegerType(), required=True),
)
REVISION_KEY = (1, 2, 3)

HISTORY_SCHEMAS = {
    "invoice_header_history": Schema(
        *COMMON,
        NestedField(8, "gross_fils", LongType(), required=True),
        NestedField(9, "currency", StringType(), required=True),
        NestedField(10, "occurred_at", TimestamptzType(), required=True),
        identifier_field_ids=REVISION_KEY,
    ),
    "invoice_line_history": Schema(
        *COMMON,
        NestedField(8, "line", IntegerType(), required=True),
        NestedField(9, "net_fils", LongType(), required=True),
        identifier_field_ids=(*REVISION_KEY, 8),
    ),
    "invoice_tax_history": Schema(
        *COMMON,
        NestedField(8, "tax_fils", LongType(), required=True),
        identifier_field_ids=REVISION_KEY,
    ),
}

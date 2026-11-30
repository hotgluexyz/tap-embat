"""Company-scoped bank-feed streams, preserving Embat's native field names."""

from datetime import datetime, timezone
from typing import ClassVar

from tap_embat.client import SCHEMAS_DIR, EmbatStream


class CompaniesStream(EmbatStream):
    """Companies accessible to the service user, optionally restricted by config."""

    name = "companies"
    path = "/companies"
    primary_keys: ClassVar[list[str]] = ["id"]
    next_page_token_jsonpath = None
    schema_filepath = SCHEMAS_DIR / "companies.json"

    def parse_response(self, response):
        companies = response.json()["data"]
        selected = self.config.get("company_ids")
        if selected:
            missing = set(selected) - {company["id"] for company in companies}
            if missing:
                raise ValueError("Configured company_ids include inaccessible companies.")
        yield from (company for company in companies if not selected or company["id"] in selected)

    def get_child_context(self, record, context):
        return {"companyId": record["id"]}


class ProductsStream(EmbatStream):
    """Active, visible bank accounts, cards, credit lines, and wallets."""

    name = "products"
    path = "/products/{companyId}"
    parent_stream_type = CompaniesStream
    next_page_token_jsonpath = None
    schema_filepath = SCHEMAS_DIR / "products.json"


class TransactionsStream(EmbatStream):
    """Bank movements, including later changes to previously imported records."""

    name = "transactions"
    path = "/transactions/{companyId}"
    parent_stream_type = CompaniesStream
    replication_key = "updatedAt"
    is_sorted = False
    schema_filepath = SCHEMAS_DIR / "transactions.json"

    def get_records(self, context):
        context = dict(context)
        start = self.get_starting_timestamp(context) or self.get_config_start_date()
        context["startUpdatedAt"] = start.isoformat() if start else None
        context["endUpdatedAt"] = datetime.now(timezone.utc).isoformat()
        yield from super().get_records(context)

    def get_url_params(self, context, next_page_token):
        params = super().get_url_params(context, next_page_token)
        if context.get("startUpdatedAt"):
            # Inclusive replay keeps equal-timestamp records at the bookmark.
            params["startUpdatedAt"] = context["startUpdatedAt"]
        params["endUpdatedAt"] = context["endUpdatedAt"]
        return params


class BalancesStream(EmbatStream):
    """All daily snapshots, reread to capture corrections to historical balances."""

    name = "balances"
    path = "/balances/{companyId}"
    parent_stream_type = CompaniesStream
    schema_filepath = SCHEMAS_DIR / "balances.json"
    # No date bounds means all history, paginated, without the API's 90-day
    # restriction on explicitly bounded ranges. updatedAt cannot be filtered.

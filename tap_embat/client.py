"""Shared REST transport for Embat's public API."""

from pathlib import Path
from typing import ClassVar

from hotglue_singer_sdk.streams import RESTStream

SCHEMAS_DIR = Path(__file__).parent / "schemas"


class EmbatStream(RESTStream):
    """Read JSON data envelopes using the tap's shared, renewable credentials."""

    records_jsonpath = "$.data[*]"
    next_page_token_jsonpath = "$.nextPageToken"
    primary_keys: ClassVar[list[str]] = ["companyId", "id"]
    replication_key = None

    @property
    def url_base(self):
        return self.config["api_url"].rstrip("/")

    @property
    def authenticator(self):
        return self._tap.authenticator

    @property
    def requests_session(self):
        return self.authenticator.session

    def request_decorator(self, func):
        # The HTTP adapter owns bounded retries, including Retry-After. Do not
        # multiply those attempts with the SDK's separate backoff decorator.
        return func

    def get_url_params(self, context, next_page_token):
        params = {}
        if self.next_page_token_jsonpath:
            params["limit"] = self.config["page_size"]
            if next_page_token:
                params["nextPageToken"] = next_page_token
        return params

    def post_process(self, row, context=None):
        if context and "companyId" in context:
            row["companyId"] = context["companyId"]
        return row

"""Singer tap for Embat bank-feed extraction."""

from hotglue_singer_sdk import Tap
from hotglue_singer_sdk import typing as th

from tap_embat.auth import EmbatAuthenticator
from tap_embat.streams import BalancesStream, CompaniesStream, ProductsStream, TransactionsStream


class TapEmbat(Tap):
    """Extract bank products, transactions, and daily balances per company."""

    name = "tap-embat"
    config_jsonschema = th.PropertiesList(
        th.Property("email", th.StringType, required=True, description="Embat service-user email."),
        th.Property(
            "password",
            th.StringType,
            required=True,
            description="Service-user password. MFA must be disabled for this user.",
        ),
        th.Property(
            "api_url",
            th.StringType,
            default="https://api.embat.io",
            description="Embat public API URL. Use HTTPS.",
        ),
        th.Property(
            "company_ids",
            th.ArrayType(th.StringType),
            description="Only extract these companies; omitted or empty means all accessible companies.",
        ),
        th.Property(
            "start_date",
            th.DateTimeType,
            description="Initial transaction updatedAt lower bound, inclusive; omitted reads all history.",
        ),
        th.Property(
            "page_size",
            th.IntegerType,
            default=500,
            description="Transactions/balances page size (1–2000).",
        ),
    ).to_dict()
    config_jsonschema["properties"]["page_size"].update(minimum=1, maximum=2000)
    config_jsonschema["properties"]["api_url"]["pattern"] = r"^https://"

    def discover_streams(self):
        streams = [
            cls(self)
            for cls in (CompaniesStream, ProductsStream, TransactionsStream, BalancesStream)
        ]
        self.authenticator = EmbatAuthenticator(streams[0])
        return streams


if __name__ == "__main__":
    TapEmbat.cli()

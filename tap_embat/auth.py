"""Embat service-user authentication; credentials and tokens stay in memory."""

from time import monotonic

import requests
from hotglue_singer_sdk.authenticators import APIAuthenticatorBase
from hotglue_singer_sdk.exceptions import FatalAPIError
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class EmbatAuthenticator(APIAuthenticatorBase):
    """Share a token across streams and renew before its 60-minute expiry."""

    def __init__(self, stream):
        super().__init__(stream)
        self.session = requests.Session()
        retry = Retry(
            total=4,
            backoff_factor=1,
            backoff_jitter=0.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset({"GET", "POST"}),
            respect_retry_after_header=True,
            raise_on_status=False,
        )
        self.session.mount("https://", HTTPAdapter(max_retries=retry))
        self._token = None
        self._expires_at = 0

    def authenticate_request(self, request):
        if self._token is None or monotonic() >= self._expires_at:
            # Start the lifetime before the request, not after a delayed response.
            expires_at = monotonic() + 55 * 60
            response = self.session.post(
                self.config["api_url"].rstrip("/") + "/authentication/token",
                json={"email": self.config["email"], "password": self.config["password"]},
                timeout=60,
            )
            if response.status_code != 200:
                raise FatalAPIError(
                    f"Embat authentication failed (HTTP {response.status_code}). "
                    "Use an activated service user without MFA."
                )
            self._token = response.json()["idToken"]
            self._expires_at = expires_at
        request.headers["Authorization"] = "Bearer " + self._token

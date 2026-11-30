"""Observable extraction, state, and authentication contracts."""

import json
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import pytest
import responses
from hotglue_singer_sdk.exceptions import FatalAPIError, RetriableAPIError

from tap_embat.tap import TapEmbat

BASE = "https://api.embat.io"
CONFIG = {"email": "service@example.com", "password": "test-password", "page_size": 1}


def messages(capsys):
    return [json.loads(line) for line in capsys.readouterr().out.splitlines() if line]


def test_discovery_without_authentication():
    catalog = TapEmbat(config=CONFIG).catalog_dict
    streams = {s["stream"]: s for s in catalog["streams"]}
    assert set(streams) == {"companies", "products", "transactions", "balances"}
    for name, stream in streams.items():
        assert stream["key_properties"] == (["id"] if name == "companies" else ["companyId", "id"])
        assert stream.get("replication_key") == ("updatedAt" if name == "transactions" else None)
    assert streams["transactions"]["schema"]["properties"]["amount"]["type"] == ["number", "null"]
    assert "currency" in streams["transactions"]["schema"]["properties"]["product"]["properties"]


@responses.activate
def test_paginated_sync_and_company_partitioned_resume(capsys):
    responses.post(BASE + "/authentication/token", json={"idToken": "token"})
    responses.get(
        BASE + "/companies",
        json={
            "data": [
                {"id": "a", "legalName": "A"},
                {"id": "b", "legalName": "B"},
            ]
        },
    )
    seen = []
    phase = [0]

    def transactions(request):
        company = urlparse(request.url).path.split("/")[-1]
        params = parse_qs(urlparse(request.url).query)
        seen.append((phase[0], company, params))
        assert "sync" not in params
        assert request.headers["Authorization"] == "Bearer token"
        if company == "a":
            if phase[0] == 0 and "nextPageToken" not in params:
                body = {
                    "data": [{"id": "new", "amount": -7.25, "updatedAt": "2026-01-04T00:00:00Z"}],
                    "nextPageToken": "page+2",
                }
            elif phase[0] == 0:
                body = {
                    "data": [{"id": "old", "amount": 19.50, "updatedAt": "2026-01-02T00:00:00Z"}]
                }
            else:
                # Same timestamp as the bookmark: a strict greater-than filter loses this record.
                assert params["startUpdatedAt"] == ["2026-01-04T00:00:00+00:00"]
                body = {"data": [{"id": "equal", "amount": 0, "updatedAt": "2026-01-04T00:00:00Z"}]}
        else:
            if phase[0] == 1:
                assert params["startUpdatedAt"] == ["2026-01-03T00:00:00+00:00"]
            body = {"data": [{"id": "other", "amount": 11, "updatedAt": "2026-01-03T00:00:00Z"}]}
        return 200, {}, json.dumps(body)

    for company in ("a", "b"):
        responses.get(
            BASE + f"/products/{company}",
            json={
                "data": [
                    {
                        "id": "shared",
                        "companyId": company,
                        "currency": "GBP",
                        "reconciliation": None,
                    }
                ]
            },
        )
        responses.get(
            BASE + f"/balances/{company}",
            json={"data": [{"id": "daily", "balance": -2.5, "product": None}]},
        )
        responses.add_callback(
            responses.GET, BASE + f"/transactions/{company}", callback=transactions
        )

    tap = TapEmbat(config={**CONFIG, "start_date": "2026-01-01T00:00:00Z"})
    tap.sync_all()
    output = messages(capsys)
    records = [m for m in output if m["type"] == "RECORD"]
    assert {
        (m["record"]["companyId"], m["record"]["id"], m["record"]["amount"])
        for m in records
        if m["stream"] == "transactions"
    } == {("a", "new", -7.25), ("a", "old", 19.5), ("b", "other", 11)}
    assert len([m for m in records if m["stream"] == "balances"]) == 2
    a_pages = [params for _, company, params in seen if company == "a"]
    assert a_pages[1]["nextPageToken"] == ["page+2"]
    assert a_pages[0]["endUpdatedAt"] == a_pages[1]["endUpdatedAt"]
    assert a_pages[0]["startUpdatedAt"] == a_pages[1]["startUpdatedAt"]
    state = [m["value"] for m in output if m["type"] == "STATE"][-1]
    phase[0] = 1
    TapEmbat(config=CONFIG, state=state).sync_all()
    resumed = messages(capsys)
    assert {
        m["record"]["id"]
        for m in resumed
        if m["type"] == "RECORD" and m["stream"] == "transactions"
    } == {"equal", "other"}


@responses.activate
def test_company_selection_and_token_renewal(capsys):
    responses.post(BASE + "/authentication/token", json={"idToken": "first"})
    responses.post(BASE + "/authentication/token", json={"idToken": "renewed"})
    responses.get(
        BASE + "/companies",
        json={"data": [{"id": "a", "legalName": "A"}, {"id": "b", "legalName": "B"}]},
    )
    # First request authenticates at t=0; subsequent requests after t=3300 renew.
    clock = [0]

    def products(request):
        assert request.headers["Authorization"] == "Bearer first"
        clock[0] = 3301
        return 200, {}, json.dumps({"data": [{"id": "p", "companyId": "a"}]})

    def movements(request):
        assert request.headers["Authorization"] == "Bearer renewed"
        return 200, {}, json.dumps({"data": []})

    responses.add_callback(responses.GET, BASE + "/products/a", callback=products)
    responses.add_callback(responses.GET, BASE + "/transactions/a", callback=movements)
    responses.add_callback(responses.GET, BASE + "/balances/a", callback=movements)
    with patch("tap_embat.auth.monotonic", side_effect=lambda: clock[0]):
        TapEmbat(config={**CONFIG, "company_ids": ["a"]}).sync_all()
    output = messages(capsys)
    assert [
        m["record"]["id"] for m in output if m["type"] == "RECORD" and m["stream"] == "companies"
    ] == ["a"]


@responses.activate
def test_mfa_authentication_fails_without_leaking_credentials(capsys):
    responses.post(
        BASE + "/authentication/token", status=401, json={"detail": "sensitive-response"}
    )
    with pytest.raises(FatalAPIError, match="without MFA") as error:
        TapEmbat(config=CONFIG).sync_all()
    assert "sensitive-response" not in str(error.value)
    assert CONFIG["password"] not in capsys.readouterr().out


@pytest.mark.parametrize("status", [429, 503])
@responses.activate
def test_transient_errors_recover_but_retries_are_bounded(status, capsys):
    responses.post(BASE + "/authentication/token", json={"idToken": "token"})
    responses.get(BASE + "/companies", status=status, headers={"Retry-After": "1"})
    responses.get(BASE + "/companies", json={"data": []})
    TapEmbat(config=CONFIG).sync_all()
    assert any(m["type"] == "STATE" for m in messages(capsys))

    responses.reset()
    responses.post(BASE + "/authentication/token", json={"idToken": "token"})
    responses.get(BASE + "/companies", status=status, headers={"Retry-After": "1"})
    with pytest.raises(RetriableAPIError):
        TapEmbat(config=CONFIG).sync_all()
    assert len([call for call in responses.calls if call.request.method == "GET"]) == 5

import json

from pipeline import (
    clean_record,
    fetch_all_assets,
    get_tenant_risk_summary,
    init_db,
    save_assets,
)

def test_db_initializes_owners(tmp_path):
    conn = init_db(str(tmp_path / "test.db"))
    assert conn.execute("SELECT COUNT(*) FROM asset_owners").fetchone()[0] == 3
    conn.close()


def test_clean_record_normalizes_and_scrubs_nested_metadata():
    raw = {
        "asset_id": "ast-1",
        "name": "example",
        "tenant_id": " Tenant_A ",
        "owner_id": "own-1",
        "provider": "AWS",
        "risk_score": "42",
        "metadata": {
            "region": "us-east-1",
            "contact_email": "admin@example.com",
            "api_key": "should-not-be-saved",
            "raw_config": '{"model":"gpt-4","secret_token":"should-not-be-saved"}',
        },
    }

    cleaned = clean_record(raw)

    assert cleaned["tenant_id"] == "tenant_a"
    assert cleaned["risk_score"] == 42
    assert cleaned["region"] == "us-east-1"
    metadata = json.loads(cleaned["raw_metadata"])
    assert "contact_email" not in metadata
    assert "api_key" not in metadata
    assert "secret_token" not in metadata["raw_config"]


def test_clean_record_handles_missing_metadata_and_null_risk_score():
    raw = {
        "asset_id": "ast-2",
        "name": "example",
        "tenant_id": "TENANT_B",
        "owner_id": "own-2",
        "provider": "GCP",
        "risk_score": None,
        "metadata": None,
    }

    cleaned = clean_record(raw)

    assert cleaned["tenant_id"] == "tenant_b"
    assert cleaned["risk_score"] is None
    assert cleaned["region"] == "unknown"
    assert json.loads(cleaned["raw_metadata"]) == {}


def test_save_assets_upserts_by_asset_id_and_is_idempotent(tmp_path):
    conn = init_db(str(tmp_path / "test.db"))
    records = [
        {
            "asset_id": "ast-1", "name": "original", "tenant_id": "tenant_a",
            "owner_id": "own-1", "provider": "AWS", "risk_score": 42,
            "region": "us-east-1", "raw_metadata": "{}",
        },
        {
            "asset_id": "ast-2", "name": "second", "tenant_id": "tenant_a",
            "owner_id": "own-2", "provider": "GCP", "risk_score": None,
            "region": "us-east-1", "raw_metadata": "{}",
        },
        {
            "asset_id": "ast-3", "name": "third", "tenant_id": "tenant_b",
            "owner_id": "own-3", "provider": "Azure", "risk_score": 60,
            "region": "eastus", "raw_metadata": "{}",
        },
        {
            "asset_id": "ast-4", "name": "fourth", "tenant_id": "tenant_b",
            "owner_id": "own-2", "provider": "GCP", "risk_score": 85,
            "region": "asia-south1", "raw_metadata": "{}",
        },
    ]

    save_assets(conn, records)
    updated_records = [dict(record) for record in records]
    updated_records[0]["name"] = "updated"
    updated_records[0]["risk_score"] = 92
    save_assets(conn, updated_records)

    assert conn.execute("SELECT COUNT(*) FROM cloud_assets").fetchone()[0] == 4
    assert conn.execute(
        "SELECT name, risk_score FROM cloud_assets WHERE asset_id = ?", ("ast-1",)
    ).fetchone() == ("updated", 92)
    conn.close()


def test_tenant_risk_summary_joins_assets_to_their_owners(tmp_path):
    conn = init_db(str(tmp_path / "test.db"))
    save_assets(conn, [{
        "asset_id": "ast-1", "name": "asset", "tenant_id": "tenant_a",
        "owner_id": "own-1", "provider": "AWS", "risk_score": 80,
        "region": "us-east-1", "raw_metadata": "{}",
    }])

    assert get_tenant_risk_summary(conn) == [("tenant_a", "Security", 1, 80.0)]
    conn.close()


class FakeResponse:
    def __init__(self, status_code, payload=None, headers=None):
        self.status_code = status_code
        self._payload = payload or {}
        self.headers = headers or {}

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def test_fetch_all_assets_paginates_and_retries_transient_errors(monkeypatch):
    responses = iter([
        FakeResponse(200, {"data": [{"asset_id": "ast-1"}], "next_page": 2}),
        FakeResponse(429, headers={"Retry-After": "0"}),
        FakeResponse(200, {"data": [{"asset_id": "ast-2"}], "next_page": 3}),
        FakeResponse(500),
        FakeResponse(200, {"data": [{"asset_id": "ast-3"}], "next_page": None}),
    ])
    requests_made = []
    sleeps = []

    def fake_get(url, timeout):
        requests_made.append((url, timeout))
        return next(responses)

    monkeypatch.setattr("pipeline.requests.get", fake_get)
    monkeypatch.setattr("pipeline.time.sleep", sleeps.append)

    assets = fetch_all_assets("http://api.example/assets", timeout=7, max_retries=2)

    assert [asset["asset_id"] for asset in assets] == ["ast-1", "ast-2", "ast-3"]
    assert [url for url, _ in requests_made] == [
        "http://api.example/assets?page=1",
        "http://api.example/assets?page=2",
        "http://api.example/assets?page=2",
        "http://api.example/assets?page=3",
        "http://api.example/assets?page=3",
    ]
    assert all(timeout == 7 for _, timeout in requests_made)
    assert sleeps == [0.0, 1.0]

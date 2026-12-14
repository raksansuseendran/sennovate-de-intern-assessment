import json, sqlite3, requests, time
from pydantic import BaseModel, field_validator

API_BASE_URL = "http://127.0.0.1:8000/api/v1/assets"
DB_PATH = "assets.db"

def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute("CREATE TABLE IF NOT EXISTS asset_owners (owner_id TEXT PRIMARY KEY, owner_name TEXT NOT NULL, department TEXT NOT NULL)")
    cur.executemany("INSERT OR IGNORE INTO asset_owners VALUES (?, ?, ?)", [
        ("own-1", "Alice Sharma", "Security"), ("own-2", "Bob Verma", "Data Platform"), ("own-3", "Charlie Rao", "AI Engineering"),
    ])
    cur.execute("""
        CREATE TABLE IF NOT EXISTS cloud_assets (
            asset_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            owner_id TEXT NOT NULL,
            provider TEXT NOT NULL,
            risk_score INTEGER,
            region TEXT NOT NULL,
            raw_metadata TEXT NOT NULL
        )
    """)

    conn.commit()
    return conn

def _retry_delay(response: requests.Response, attempt: int) -> float:
    """Use the server-provided delay for rate limits, otherwise back off exponentially."""
    if response.status_code == 429:
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            try:
                return max(0.0, float(retry_after))
            except ValueError:
                pass
    return float(2 ** attempt)


def fetch_all_assets(
    base_url: str = API_BASE_URL, *, timeout: float = 10, max_retries: int = 3
) -> list[dict]:
    """Fetch every API page, retrying transient rate-limit and server failures."""
    all_records = []
    page = 1
    seen_pages = set()

    while page is not None:
        if page in seen_pages:
            raise ValueError(f"API returned a repeated next_page value: {page}")
        seen_pages.add(page)

        for attempt in range(max_retries + 1):
            try:
                response = requests.get(f"{base_url}?page={page}", timeout=timeout)
            except requests.RequestException:
                if attempt == max_retries:
                    raise
                time.sleep(float(2 ** attempt))
                continue

            if response.status_code in (429, 500):
                if attempt == max_retries:
                    response.raise_for_status()
                time.sleep(_retry_delay(response, attempt))
                continue

            response.raise_for_status()
            payload = response.json()
            all_records.extend(payload.get("data", []))
            page = payload.get("next_page")
            if page is not None:
                page = int(page)
            break

    return all_records

SECRET_FIELDS = {"api_key", "secret_token"}
PII_FIELDS = {"contact_email"}


def _is_sensitive_field(key: object) -> bool:
    """Return whether a JSON key is sensitive in the supplied API payload."""
    normalized_key = str(key).strip().lower()
    return normalized_key in SECRET_FIELDS | PII_FIELDS


def _scrub_metadata(value: object) -> object:
    """Recursively remove PII/secrets, including fields embedded in JSON strings."""
    if isinstance(value, dict):
        return {
            key: _scrub_metadata(item)
            for key, item in value.items()
            if not _is_sensitive_field(key)
        }
    if isinstance(value, list):
        return [_scrub_metadata(item) for item in value]
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return value
        if isinstance(parsed, (dict, list)):
            return json.dumps(_scrub_metadata(parsed), separators=(",", ":"), sort_keys=True)
    return value


def clean_record(raw: dict) -> dict:
    """Produce the database-safe representation of an untrusted API record."""
    metadata = _scrub_metadata(raw.get("metadata") or {})
    if not isinstance(metadata, dict):
        metadata = {}
    candidate = {
        "asset_id": raw.get("asset_id"),
        "name": raw.get("name"),
        "tenant_id": raw.get("tenant_id"),
        "owner_id": raw.get("owner_id"),
        "provider": raw.get("provider"),
        "risk_score": raw.get("risk_score"),
        "region": metadata.get("region") or "unknown",
        "raw_metadata": json.dumps(metadata, separators=(",", ":"), sort_keys=True),
    }
    return AssetRecord.model_validate(candidate).model_dump()

class AssetRecord(BaseModel):
    asset_id: str
    name: str
    tenant_id: str
    owner_id: str
    provider: str
    risk_score: int | None
    region: str
    raw_metadata: str

    @field_validator("tenant_id", mode="before")
    @classmethod
    def normalize_tenant_id(cls, value):
        if value is None or not str(value).strip():
            raise ValueError("tenant_id is required")
        return str(value).strip().lower()

    @field_validator("risk_score", mode="before")
    @classmethod
    def normalize_risk_score(cls, value):
        if value is None or (isinstance(value, str) and not value.strip()):
            return None
        if isinstance(value, bool):
            raise ValueError("Risk score must be a number")
        return value

    @field_validator("risk_score")
    @classmethod
    def validate_risk_score(cls, v):
        if v is not None and v < 0:
            raise ValueError("Risk score cannot be negative")
        return v

def save_assets(conn: sqlite3.Connection, records: list[dict]) -> None:
    cur = conn.cursor()
    cur.executemany("""
        INSERT INTO cloud_assets (
            asset_id, name, tenant_id, owner_id, provider, risk_score, region, raw_metadata
        ) VALUES (
            :asset_id, :name, :tenant_id, :owner_id, :provider, :risk_score, :region, :raw_metadata
        )
        ON CONFLICT(asset_id) DO UPDATE SET
            name = excluded.name,
            tenant_id = excluded.tenant_id,
            owner_id = excluded.owner_id,
            provider = excluded.provider,
            risk_score = excluded.risk_score,
            region = excluded.region,
            raw_metadata = excluded.raw_metadata
    """, records)
    conn.commit()

def get_tenant_risk_summary(conn: sqlite3.Connection) -> list[tuple]:
    cur = conn.cursor()
    cur.execute("""
        SELECT a.tenant_id, o.department, COUNT(a.asset_id), ROUND(AVG(a.risk_score), 2)
        FROM cloud_assets a JOIN asset_owners o ON a.owner_id = o.owner_id
        GROUP BY a.tenant_id, o.department ORDER BY a.tenant_id, o.department
    """)
    return cur.fetchall()

def run_pipeline(db_path: str = DB_PATH, base_url: str = API_BASE_URL) -> None:
    conn = init_db(db_path)
    try:
        save_assets(conn, [clean_record(r) for r in fetch_all_assets(base_url)])
    finally:
        conn.close()

if __name__ == "__main__":
    run_pipeline()
    print("Pipeline finished.")

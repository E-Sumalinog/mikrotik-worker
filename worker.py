import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
import psycopg
from psycopg.rows import dict_row

load_dotenv()

DATABASE_URL = os.environ["DATABASE_URL"]
ROUTER_MODE = os.environ.get("ROUTER_MODE", "mock")
STATE_FILE = Path(os.environ.get("MOCK_ROUTER_STATE_FILE", "router_state.json"))
SIMULATE_FAILURE = os.environ.get("SIMULATE_ROUTER_FAILURE", "0") == "1"
SUSPENDED_PROFILE = os.environ.get("MIKROTIK_SUSPENDED_PROFILE", "suspended")
POLL_INTERVAL_SEC = float(os.environ.get("POLL_INTERVAL_SEC", "2"))
TELEMETRY_INTERVAL_SEC = float(os.environ.get("TELEMETRY_INTERVAL_SEC", "5"))


class MockRouterClient:
    def __init__(self, state_path: Path):
        self.state_path = state_path
        self.state = self._load_state()

    def _load_state(self) -> dict:
        if not self.state_path.exists():
            data = {"secrets": {}, "active_sessions": {}, "wan_links": []}
            self._save_state(data)
            return data
        return json.loads(self.state_path.read_text(encoding="utf-8"))

    def _save_state(self, data: dict | None = None) -> None:
        target = data if data is not None else self.state
        self.state_path.write_text(
            json.dumps(target, indent=2), encoding="utf-8"
        )

    def refresh_from_disk(self) -> dict:
        self.state = self._load_state()
        return self.state

    def tick_live_metrics(self) -> dict:
        state = self.refresh_from_disk()
        wan_links = state.get("wan_links") or []

        for wan in wan_links:
            is_up = bool(wan.get("isUp", True))
            if not is_up:
                wan["latencyMs"] = None
                wan["rxMbps"] = 0.0
                wan["txMbps"] = 0.0
                continue

            base_lat = float(wan.get("baseLatencyMs", wan.get("latencyMs") or 15))
            base_rx = float(wan.get("baseRxMbps", wan.get("rxMbps") or 80.0))
            base_tx = float(wan.get("baseTxMbps", wan.get("txMbps") or 35.0))

            wan["baseLatencyMs"] = base_lat
            wan["baseRxMbps"] = base_rx
            wan["baseTxMbps"] = base_tx

            wan["latencyMs"] = max(1, int(round(base_lat + random.uniform(-3, 5))))
            wan["rxMbps"] = round(max(0.5, base_rx * random.uniform(0.75, 1.25)), 1)
            wan["txMbps"] = round(max(0.2, base_tx * random.uniform(0.70, 1.30)), 1)

        self._save_state(state)
        return state

    def apply_action(self, action: str, payload: dict) -> None:
        self.refresh_from_disk()
        if SIMULATE_FAILURE:
            raise RuntimeError("Simulated MikroTik timeout / connection error")

        username = payload.get("pppoeUsername")
        profile = payload.get("routerProfile") or "default"
        if not username:
            raise ValueError("Missing pppoeUsername in job payload")

        secrets = self.state.setdefault("secrets", {})
        active = self.state.setdefault("active_sessions", {})

        if action == "PROVISION_PPPOE":
            secrets[username] = {
                "password": payload.get("pppoePassword") or "123456",
                "profile": profile,
                "disabled": False,
            }
        elif action == "UPDATE_SPEED":
            if username not in secrets:
                raise RuntimeError(f"PPP secret '{username}' not found")
            secrets[username]["profile"] = profile
            active.pop(username, None)
        elif action == "SUSPEND_CLIENT":
            if username in secrets:
                secrets[username]["profile"] = SUSPENDED_PROFILE
            active.pop(username, None)
        elif action == "RESTORE_CLIENT":
            if username not in secrets:
                raise RuntimeError(f"PPP secret '{username}' not found")
            secrets[username]["profile"] = profile
            secrets[username]["disabled"] = False
        else:
            raise ValueError(f"Unsupported action: {action}")

        self._save_state()


def claim_next_job(conn):
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE "RouterJob"
                SET status = 'RUNNING',
                    attempts = attempts + 1,
                    "errorMessage" = NULL
                WHERE id = (
                    SELECT id
                    FROM "RouterJob"
                    WHERE status = 'PENDING'
                    ORDER BY "createdAt" ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                RETURNING id, "clientId", action, payload, attempts
                """
            )
            return cur.fetchone()


def finish_job(conn, job_id: str, status: str, error_message: str | None = None) -> None:
    now = datetime.now(timezone.utc)
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE "RouterJob"
                SET status = %s,
                    "errorMessage" = %s,
                    "processedAt" = %s
                WHERE id = %s
                """,
                (status, error_message, now, job_id),
            )


def upsert_wan_status(cur, wan: dict, now: datetime) -> None:
    iface = wan.get("interface") or wan.get("interfaceName") or "ether1-wan"
    isp_name = wan.get("ispName") or iface
    is_up = bool(wan.get("isUp", True))
    latency_ms = wan.get("latencyMs")
    rx_mbps = wan.get("rxMbps")
    tx_mbps = wan.get("txMbps")

    cur.execute(
        """
        INSERT INTO "WanStatus" (
            id, "ispName", interface, "isUp", "latencyMs", "rxMbps", "txMbps", "checkedAt"
        )
        VALUES (gen_random_uuid()::text, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT ("ispName") DO UPDATE SET
            interface = EXCLUDED.interface,
            "isUp" = EXCLUDED."isUp",
            "latencyMs" = EXCLUDED."latencyMs",
            "rxMbps" = EXCLUDED."rxMbps",
            "txMbps" = EXCLUDED."txMbps",
            "checkedAt" = EXCLUDED."checkedAt"
        """,
        (isp_name, iface, is_up, latency_ms, rx_mbps, tx_mbps, now),
    )


def sync_live_router_state(conn, router: MockRouterClient) -> None:
    state = router.tick_live_metrics()
    active_sessions = state.get("active_sessions") or {}
    active_usernames = list(active_sessions.keys())
    wan_links = state.get("wan_links") or []
    now = datetime.now(timezone.utc)

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute('UPDATE "Client" SET "isOnline" = FALSE')
            if active_usernames:
                cur.execute(
                    """
                    UPDATE "Client"
                    SET "isOnline" = TRUE,
                        "lastSeenAt" = %s
                    WHERE "pppoeUsername" = ANY(%s)
                    """,
                    (now, active_usernames),
                )

            for wan in wan_links:
                upsert_wan_status(cur, wan, now)

    print(
        f"[TELEMETRY] {len(active_usernames)} online PPPoE session(s), {len(wan_links)} WAN link(s) synced"
    )


def run_loop() -> None:
    print(f"Starting mikrotik-worker in ROUTER_MODE={ROUTER_MODE}...")
    router = MockRouterClient(STATE_FILE)
    last_telemetry_at = 0.0

    with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
        while True:
            now_mono = time.monotonic()
            if now_mono - last_telemetry_at >= TELEMETRY_INTERVAL_SEC:
                try:
                    sync_live_router_state(conn, router)
                except Exception as exc:
                    print(f"[TELEMETRY ERROR] {exc}")
                last_telemetry_at = now_mono

            job = claim_next_job(conn)
            if not job:
                time.sleep(min(POLL_INTERVAL_SEC, 1.0))
                continue

            raw_payload = job["payload"]
            payload = (
                raw_payload
                if isinstance(raw_payload, dict)
                else json.loads(raw_payload or "{}")
            )

            try:
                router.apply_action(job["action"], payload)
                finish_job(conn, job["id"], "COMPLETED")
                print(
                    f"[COMPLETED] {job['id']} ({job['action']}) -> {payload.get('pppoeUsername')}"
                )
            except Exception as exc:
                finish_job(conn, job["id"], "FAILED", str(exc)[:500])
                print(f"[FAILED] {job['id']} ({job['action']}): {exc}")


if __name__ == "__main__":
    run_loop()
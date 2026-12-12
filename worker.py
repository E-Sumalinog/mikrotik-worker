import datetime as dt
import hashlib
import json
import os
import random
import signal
import sys
import time
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg.rows import dict_row

load_dotenv()

DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
ROUTER_MODE = os.environ.get("ROUTER_MODE", "mock").strip().lower()
MOCK_ROUTER_STATE_FILE = os.environ.get(
    "MOCK_ROUTER_STATE_FILE", "router_state.json"
).strip()
SUSPENDED_PROFILE = os.environ.get(
    "MIKROTIK_SUSPENDED_PROFILE", "suspended"
).strip()
POLL_INTERVAL_SEC = float(os.environ.get("POLL_INTERVAL_SEC", "2"))
TELEMETRY_INTERVAL_SEC = float(os.environ.get("TELEMETRY_INTERVAL_SEC", "5"))
SIMULATE_ROUTER_FAILURE = (
    os.environ.get("SIMULATE_ROUTER_FAILURE", "0").strip() == "1"
)

MIKROTIK_HOST = os.environ.get("MIKROTIK_HOST", "").strip()
MIKROTIK_PORT = int(os.environ.get("MIKROTIK_PORT", "8728"))
MIKROTIK_USER = os.environ.get("MIKROTIK_USER", "").strip()
MIKROTIK_PASSWORD = os.environ.get("MIKROTIK_PASSWORD", "")
MIKROTIK_USE_SSL = os.environ.get("MIKROTIK_USE_SSL", "0").strip() == "1"
MIKROTIK_WAN_INTERFACES = [
    value.strip()
    for value in os.environ.get("MIKROTIK_WAN_INTERFACES", "ether1").split(",")
    if value.strip()
]
MIKROTIK_PING_HOST = os.environ.get("MIKROTIK_PING_HOST", "1.1.1.1").strip()

running = True


def handle_sigterm(_signum, _frame):
    global running
    running = False


signal.signal(signal.SIGINT, handle_sigterm)
signal.signal(signal.SIGTERM, handle_sigterm)


def _as_float(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _get_username(payload):
    username = (
        payload.get("pppoeUsername") or payload.get("username") or ""
    ).strip()
    if not username:
        raise ValueError("Missing pppoeUsername in job payload")
    return username


class MockRouterClient:
    def __init__(self, state_path: str):
        self.state_path = Path(state_path)
        self._ensure_state_file()

    def _default_state(self):
        return {
            "secrets": {},
            "active_sessions": {},
            "wan_links": [
                {
                    "interface": "ether1-wan",
                    "ispName": "Simulated Fiber WAN",
                    "isUp": True,
                    "baseLatencyMs": 15,
                    "latencyMs": 15,
                    "baseRxMbps": 85.0,
                    "rxMbps": 85.0,
                    "baseTxMbps": 40.0,
                    "txMbps": 40.0,
                }
            ],
        }

    def _ensure_state_file(self):
        if not self.state_path.exists():
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            self._save_state(self._default_state())

    def _save_state(self, state):
        tmp_path = self.state_path.with_suffix(self.state_path.suffix + ".tmp")
        with tmp_path.open("w", encoding="utf-8") as file:
            json.dump(state, file, indent=2)
        os.replace(tmp_path, self.state_path)

    def refresh_from_disk(self):
        self._ensure_state_file()
        try:
            with self.state_path.open("r", encoding="utf-8") as file:
                data = json.load(file)
            if not isinstance(data, dict):
                return self._default_state()
            data.setdefault("secrets", {})
            data.setdefault("active_sessions", {})
            data.setdefault("wan_links", [])
            return data
        except (json.JSONDecodeError, OSError):
            return self._default_state()

    def apply_action(self, action, payload):
        if SIMULATE_ROUTER_FAILURE:
            raise RuntimeError(
                "Simulated MikroTik router failure (SIMULATE_ROUTER_FAILURE=1)"
            )

        state = self.refresh_from_disk()
        secrets = state.setdefault("secrets", {})
        active = state.setdefault("active_sessions", {})
        username = _get_username(payload)

        if action in {"CREATE_SECRET", "PROVISION_PPPOE"}:
            password = payload.get("pppoePassword") or "secret"
            profile = (
                payload.get("routerProfile")
                or payload.get("profile")
                or "default"
            ).strip()
            secrets[username] = {
                "password": password,
                "profile": profile,
                "disabled": False,
            }
            self._save_state(state)
            return {
                "mode": "mock",
                "action": action,
                "username": username,
                "profile": profile,
                "created": True,
            }

        secret_entry = secrets.get(username)
        if not secret_entry:
            raise ValueError(f"PPPoE secret '{username}' does not exist")

        if payload.get("pppoePassword"):
            secret_entry["password"] = payload["pppoePassword"]

        if action == "SUSPEND_CLIENT":
            secret_entry["profile"] = SUSPENDED_PROFILE
            active.pop(username, None)
            self._save_state(state)
            return {
                "mode": "mock",
                "action": action,
                "username": username,
                "profile": secret_entry["profile"],
                "sessionDropped": True,
            }

        if action == "RESTORE_CLIENT":
            target_profile = (
                payload.get("routerProfile") or "default"
            ).strip() or "default"
            secret_entry["profile"] = target_profile
            secret_entry["disabled"] = False
            self._save_state(state)
            return {
                "mode": "mock",
                "action": action,
                "username": username,
                "profile": target_profile,
                "sessionDropped": False,
            }

        if action == "UPDATE_SPEED":
            target_profile = (
                payload.get("profile")
                or payload.get("routerProfile")
                or secret_entry.get("profile")
                or "default"
            ).strip()
            secret_entry["profile"] = target_profile
            self._save_state(state)
            return {
                "mode": "mock",
                "action": action,
                "username": username,
                "profile": target_profile,
            }

        if action == "DELETE_SECRET":
            del secrets[username]
            active.pop(username, None)
            self._save_state(state)
            return {
                "mode": "mock",
                "action": action,
                "username": username,
                "deleted": True,
            }

        raise ValueError(f"Unsupported router action in mock mode: {action}")

    def tick_live_metrics(self, elapsed_sec=5.0):
        state = self.refresh_from_disk()
        for session in state.get("active_sessions", {}).values():
            session["rxMbps"] = round(
                max(0.5, _as_float(session.get("rxMbps"), 10.0) * random.uniform(0.75, 1.25)),
                1,
            )
            session["txMbps"] = round(
                max(0.2, _as_float(session.get("txMbps"), 4.0) * random.uniform(0.70, 1.30)),
                1,
            )
            session["totalRxMb"] = round(
                _as_float(session.get("totalRxMb"))
                + session["rxMbps"] * elapsed_sec / 8,
                3,
            )
            session["totalTxMb"] = round(
                _as_float(session.get("totalTxMb"))
                + session["txMbps"] * elapsed_sec / 8,
                3,
            )

        for wan in state.get("wan_links", []):
            if not wan.get("isUp", True):
                wan["latencyMs"] = None
                wan["rxMbps"] = 0.0
                wan["txMbps"] = 0.0
                continue

            base_latency = int(
                wan.get("baseLatencyMs", wan.get("latencyMs") or 15)
            )
            base_rx = _as_float(wan.get("baseRxMbps", wan.get("rxMbps")), 85.0)
            base_tx = _as_float(wan.get("baseTxMbps", wan.get("txMbps")), 40.0)
            wan["latencyMs"] = max(1, int(round(base_latency + random.uniform(-3, 5))))
            wan["rxMbps"] = round(max(0.5, base_rx * random.uniform(0.75, 1.25)), 1)
            wan["txMbps"] = round(max(0.2, base_tx * random.uniform(0.70, 1.30)), 1)

        self._save_state(state)
        return state


class LiveRouterClient:
    def __init__(self):
        if not MIKROTIK_HOST or not MIKROTIK_USER:
            raise ValueError(
                "MIKROTIK_HOST and MIKROTIK_USER are required in live mode"
            )
        try:
            from routeros_api import RouterOsApiPool
        except ImportError as exc:
            raise RuntimeError(
                "routeros-api is required for ROUTER_MODE=live"
            ) from exc

        self.pool = RouterOsApiPool(
            MIKROTIK_HOST,
            username=MIKROTIK_USER,
            password=MIKROTIK_PASSWORD,
            port=MIKROTIK_PORT,
            use_ssl=MIKROTIK_USE_SSL,
        )
        self.api = self.pool.get_api()
        self.secrets = self.api.get_resource("/ppp/secret")
        self.active = self.api.get_resource("/ppp/active")
        self.interfaces = self.api.get_resource("/interface")

    def close(self):
        self.pool.disconnect()

    def _find_secret(self, username):
        matches = self.secrets.get(name=username)
        if not matches:
            return None
        return matches[0]

    def _drop_sessions(self, username):
        sessions = self.active.get(name=username)
        for session in sessions:
            self.active.remove(**{"numbers": session["id"]})
        return len(sessions)

    def apply_action(self, action, payload):
        username = _get_username(payload)
        profile = (
            payload.get("routerProfile")
            or payload.get("profile")
            or "default"
        ).strip() or "default"
        secret = self._find_secret(username)

        if action in {"CREATE_SECRET", "PROVISION_PPPOE"}:
            password = payload.get("pppoePassword") or "secret"
            if secret:
                self.secrets.set(
                    **{
                        "numbers": secret["id"],
                        "password": password,
                        "profile": profile,
                        "disabled": "false",
                    }
                )
            else:
                self.secrets.add(
                    **{
                        "name": username,
                        "password": password,
                        "profile": profile,
                        "disabled": "false",
                    }
                )
            return {
                "mode": "live",
                "action": action,
                "username": username,
                "profile": profile,
            }

        if not secret:
            raise ValueError(f"PPPoE secret '{username}' does not exist")

        if action == "UPDATE_SPEED":
            self.secrets.set(
                **{"numbers": secret["id"], "profile": profile}
            )
            return {
                "mode": "live",
                "action": action,
                "username": username,
                "profile": profile,
            }

        if action == "SUSPEND_CLIENT":
            dropped = self._drop_sessions(username)
            self.secrets.set(
                **{
                    "numbers": secret["id"],
                    "profile": SUSPENDED_PROFILE,
                    "disabled": "false",
                }
            )
            return {
                "mode": "live",
                "action": action,
                "username": username,
                "profile": SUSPENDED_PROFILE,
                "sessionDropped": dropped,
            }

        if action == "RESTORE_CLIENT":
            self.secrets.set(
                **{
                    "numbers": secret["id"],
                    "profile": profile,
                    "disabled": "false",
                }
            )
            return {
                "mode": "live",
                "action": action,
                "username": username,
                "profile": profile,
            }

        if action == "DELETE_SECRET":
            dropped = self._drop_sessions(username)
            self.secrets.remove(**{"numbers": secret["id"]})
            return {
                "mode": "live",
                "action": action,
                "username": username,
                "deleted": True,
                "sessionDropped": dropped,
            }

        raise ValueError(f"Unsupported router action in live mode: {action}")

    def tick_live_metrics(self, elapsed_sec=5.0):
        active_rows = self.active.get()
        active_sessions = {}
        for row in active_rows:
            username = row.get("name")
            if not username:
                continue
            interface_name = row.get("interface") or ""
            rx_mbps = 0.0
            tx_mbps = 0.0
            total_rx_mb = 0.0
            total_tx_mb = 0.0

            if interface_name:
                interface_rows = self.interfaces.get(name=interface_name)
                if interface_rows:
                    interface = interface_rows[0]
                    total_rx_mb = _as_float(interface.get("rx-byte")) / 1_000_000
                    total_tx_mb = _as_float(interface.get("tx-byte")) / 1_000_000

                try:
                    traffic = self.interfaces.call(
                        "monitor-traffic",
                        {
                            "interface": interface_name,
                            "once": "",
                        },
                    )
                    if traffic:
                        rx_mbps = _as_float(traffic[0].get("rx-bits-per-second")) / 1_000_000
                        tx_mbps = _as_float(traffic[0].get("tx-bits-per-second")) / 1_000_000
                except Exception as traffic_error:
                    print(
                        f"[TELEMETRY WARNING] Could not monitor {interface_name}: {traffic_error}",
                        file=sys.stderr,
                        flush=True,
                    )

            active_sessions[username] = {
                "id": row.get("id", ""),
                "ip": row.get("address", ""),
                "uptime": row.get("uptime", ""),
                "interface": interface_name,
                "rxMbps": round(rx_mbps, 3),
                "txMbps": round(tx_mbps, 3),
                "totalRxMb": round(total_rx_mb, 3),
                "totalTxMb": round(total_tx_mb, 3),
            }

        wan_links = []
        latency_ms = None
        try:
            ping_rows = self.api.get_binary_resource("/ping").call(
                "ping",
                {"address": MIKROTIK_PING_HOST, "count": "3"},
            )
            if ping_rows:
                latency_values = [
                    _as_float(row.get("time"))
                    for row in ping_rows
                    if row.get("time") is not None
                ]
                if latency_values:
                    latency_ms = int(round(sum(latency_values) / len(latency_values)))
        except Exception as ping_error:
            print(
                f"[TELEMETRY WARNING] Ping to {MIKROTIK_PING_HOST} failed: {ping_error}",
                file=sys.stderr,
                flush=True,
            )

        for interface_name in MIKROTIK_WAN_INTERFACES:
            rows = self.interfaces.get(name=interface_name)
            if not rows:
                continue
            interface = rows[0]
            rx_mbps = 0.0
            tx_mbps = 0.0
            try:
                traffic = self.interfaces.call(
                    "monitor-traffic",
                    {"interface": interface_name, "once": ""},
                )
                if traffic:
                    rx_mbps = _as_float(traffic[0].get("rx-bits-per-second")) / 1_000_000
                    tx_mbps = _as_float(traffic[0].get("tx-bits-per-second")) / 1_000_000
            except Exception as traffic_error:
                print(
                    f"[TELEMETRY WARNING] Could not monitor {interface_name}: {traffic_error}",
                    file=sys.stderr,
                    flush=True,
                )

            wan_links.append(
                {
                    "interface": interface_name,
                    "ispName": os.environ.get("MIKROTIK_ISP_NAME", "MikroTik WAN"),
                    "isUp": interface.get("running") == "true"
                    or interface.get("running") is True,
                    "latencyMs": latency_ms,
                    "rxMbps": round(rx_mbps, 3),
                    "txMbps": round(tx_mbps, 3),
                }
            )

        return {"active_sessions": active_sessions, "wan_links": wan_links}


def claim_next_job(conn):
    with conn.transaction():
        return conn.execute(
            """
            WITH next_job AS (
                SELECT job.id, client."organizationId"
                FROM "RouterJob" AS job
                JOIN "Client" AS client ON client.id = job."clientId"
                WHERE job.status = 'PENDING'
                ORDER BY job."createdAt" ASC
                LIMIT 1
                FOR UPDATE OF job SKIP LOCKED
            )
            UPDATE "RouterJob" AS job
            SET status = 'PROCESSING',
                attempts = job.attempts + 1,
                "updatedAt" = NOW()
            FROM next_job
            WHERE job.id = next_job.id
            RETURNING job.id, job.action, job.payload, job.attempts,
                      next_job."organizationId"
            """
        ).fetchone()


def complete_job(conn, job_id, result):
    with conn.transaction():
        conn.execute(
            """
            UPDATE "RouterJob"
            SET status = 'COMPLETED',
                "processedAt" = NOW(),
                "updatedAt" = NOW(),
                "errorMessage" = NULL,
                result = %s::jsonb
            WHERE id = %s
            """,
            (json.dumps(result), job_id),
        )


def fail_job(conn, job_id, error_message):
    with conn.transaction():
        conn.execute(
            """
            UPDATE "RouterJob"
            SET status = 'FAILED',
                "processedAt" = NOW(),
                "updatedAt" = NOW(),
                "errorMessage" = %s
            WHERE id = %s
            """,
            (error_message[:1000], job_id),
        )


def finalize_delete(conn, job_id):
    with conn.transaction():
        job = conn.execute(
            """
            SELECT "clientId"
            FROM "RouterJob"
            WHERE id = %s AND action = 'DELETE_SECRET'
            """,
            (job_id,),
        ).fetchone()
        if not job:
            return
        conn.execute(
            """
            DELETE FROM "Client"
            WHERE id = %s AND "deletionRequestedAt" IS NOT NULL
            """,
            (job["clientId"],),
        )


def sync_live_router_state(conn, router, organization_id, elapsed_sec=5.0):
    state = router.tick_live_metrics(elapsed_sec=elapsed_sec)
    active_sessions = state.get("active_sessions") or {}
    wan_links = state.get("wan_links") or []
    now = dt.datetime.now(dt.timezone.utc)

    with conn.transaction():
        conn.execute(
            """
            UPDATE "Client"
            SET "isOnline" = FALSE,
                "rxMbps" = 0,
                "txMbps" = 0,
                "routerSessionId" = NULL,
                "routerIp" = NULL
            WHERE "organizationId" = %s
            """,
            (organization_id,),
        )

        for username, session in active_sessions.items():
            conn.execute(
                """
                UPDATE "Client"
                SET "isOnline" = TRUE,
                    "lastSeenAt" = %s,
                    "rxMbps" = %s,
                    "txMbps" = %s,
                    "totalRxMb" = %s,
                    "totalTxMb" = %s,
                    "routerSessionId" = %s,
                    "routerIp" = %s
                WHERE "organizationId" = %s AND "pppoeUsername" = %s
                """,
                (
                    now,
                    _as_float(session.get("rxMbps")),
                    _as_float(session.get("txMbps")),
                    _as_float(session.get("totalRxMb")),
                    _as_float(session.get("totalTxMb")),
                    str(session.get("id") or "") or None,
                    str(session.get("ip") or "") or None,
                    organization_id,
                    username,
                ),
            )

        for wan in wan_links:
            interface = wan.get("interface") or "ether1"
            isp_name = wan.get("ispName") or "WAN Uplink"
            is_up = bool(wan.get("isUp", True))
            latency_ms = wan.get("latencyMs")
            rx_mbps = _as_float(wan.get("rxMbps"))
            tx_mbps = _as_float(wan.get("txMbps"))

            updated = conn.execute(
                """
                UPDATE "WanStatus"
                SET "ispName" = %s,
                    "isUp" = %s,
                    "latencyMs" = %s,
                    "rxMbps" = %s,
                    "txMbps" = %s,
                    "checkedAt" = %s
                WHERE "organizationId" = %s AND interface = %s
                RETURNING id
                """,
                (
                    isp_name,
                    is_up,
                    latency_ms,
                    rx_mbps,
                    tx_mbps,
                    now,
                    organization_id,
                    interface,
                ),
            ).fetchone()

            if not updated:
                conn.execute(
                    """
                    INSERT INTO "WanStatus"
                        (id, "organizationId", interface, "ispName", "isUp", "latencyMs",
                         "rxMbps", "txMbps", "checkedAt")
                    VALUES
                        (gen_random_uuid()::text, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        organization_id,
                        interface,
                        isp_name,
                        is_up,
                        latency_ms,
                        rx_mbps,
                        tx_mbps,
                        now,
                    ),
                )

    print(
        f"[TELEMETRY] {len(active_sessions)} online PPPoE session(s), "
        f"{len(wan_links)} WAN link(s) synced",
        flush=True,
    )


def create_router(organization_id=None):
    if ROUTER_MODE == "mock":
        state_path = Path(MOCK_ROUTER_STATE_FILE)
        if organization_id and organization_id != "neighbor-isp-default":
            tenant_hash = hashlib.sha256(
                organization_id.encode("utf-8")
            ).hexdigest()[:16]
            state_path = state_path.with_name(
                f"{state_path.stem}-{tenant_hash}{state_path.suffix}"
            )
        return MockRouterClient(str(state_path))
    if ROUTER_MODE == "live":
        raise RuntimeError(
            "Live RouterOS mode is disabled for multi-tenant deployments; "
            "configure tenant-specific router credentials and isolation first"
        )
    raise ValueError(
        f"ROUTER_MODE='{ROUTER_MODE}' is invalid; use 'mock' or 'live'"
    )


def main():
    if not DATABASE_URL:
        print("ERROR: DATABASE_URL is not set in environment or .env", file=sys.stderr)
        sys.exit(1)

    if ROUTER_MODE != "mock":
        create_router()
    last_telemetry_at = 0.0
    print(
        f"Starting mikrotik-worker (mode={ROUTER_MODE}, "
        f"poll={POLL_INTERVAL_SEC}s, telemetry={TELEMETRY_INTERVAL_SEC}s)",
        flush=True,
    )

    try:
        while running:
            try:
                with psycopg.connect(
                    DATABASE_URL, row_factory=dict_row, autocommit=False
                ) as conn:
                    while running:
                        now_mono = time.monotonic()
                        if now_mono - last_telemetry_at >= TELEMETRY_INTERVAL_SEC:
                            elapsed = (
                                TELEMETRY_INTERVAL_SEC
                                if last_telemetry_at == 0.0
                                else now_mono - last_telemetry_at
                            )
                            try:
                                organizations = conn.execute(
                                    'SELECT id FROM "Organization"'
                                ).fetchall()
                                for organization in organizations:
                                    sync_live_router_state(
                                        conn,
                                        create_router(organization["id"]),
                                        organization["id"],
                                        elapsed_sec=elapsed,
                                    )
                            except Exception as telemetry_error:
                                print(
                                    f"[TELEMETRY ERROR] {telemetry_error}",
                                    file=sys.stderr,
                                    flush=True,
                                )
                            last_telemetry_at = time.monotonic()

                        job = claim_next_job(conn)
                        if not job:
                            time.sleep(POLL_INTERVAL_SEC)
                            continue

                        job_id = job["id"]
                        action = job["action"]
                        organization_id = job["organizationId"]
                        payload = (
                            job["payload"]
                            if isinstance(job["payload"], dict)
                            else {}
                        )
                        username = _get_username(payload)

                        try:
                            router = create_router(organization_id)
                            result = router.apply_action(
                                action=action, payload=payload
                            )
                            complete_job(conn, job_id=job_id, result=result)
                            if action == "DELETE_SECRET":
                                finalize_delete(conn, job_id)
                            print(
                                f"[COMPLETED] {job_id} ({action}) -> {username}",
                                flush=True,
                            )
                        except Exception as job_error:
                            fail_job(conn, job_id=job_id, error_message=str(job_error))
                            print(
                                f"[FAILED] {job_id} ({action}) -> {username}: "
                                f"{job_error}",
                                file=sys.stderr,
                                flush=True,
                            )
            except psycopg.OperationalError as db_error:
                print(
                    f"[DB CONNECTION ERROR] {db_error}; retrying in 3s...",
                    file=sys.stderr,
                    flush=True,
                )
                time.sleep(3)
            except Exception as loop_error:
                print(
                    f"[WORKER ERROR] {loop_error}; retrying in 2s...",
                    file=sys.stderr,
                    flush=True,
                )
                time.sleep(2)
    finally:
        if isinstance(router, LiveRouterClient):
            router.close()

    print("Worker stopped cleanly.", flush=True)


if __name__ == "__main__":
    main()

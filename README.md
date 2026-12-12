# Neighbor ISP MikroTik Worker

The worker claims queued RouterOS jobs with `FOR UPDATE SKIP LOCKED`, applies
them in mock or live mode, and synchronizes PPPoE presence and WAN telemetry.

## Setup

```powershell
python -m venv .venv
.venv\Scripts\pip install -r requirements.txt
Copy-Item .env.example .env
.venv\Scripts\python worker.py
```

## Modes

- `ROUTER_MODE=mock` uses `MOCK_ROUTER_STATE_FILE` for local development.
- Mock state files are isolated per organization.
- `ROUTER_MODE=live` is intentionally disabled for the multi-tenant worker
  until tenant-specific router credentials and isolation are implemented and
  hardware-tested.

The live adapter provisions and deletes PPPoE secrets, updates profiles,
suspends/restores subscribers, drops active sessions, and reads WAN/session
traffic counters. The RouterOS API user needs access to `/ppp`, `/interface`,
and `/ping`.

Run the mock-router lifecycle tests with:

```powershell
.venv\Scripts\python -m unittest discover -s tests -v
```

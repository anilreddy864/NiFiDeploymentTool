# NiFi Flow Deployment Tool

A lightweight, enterprise-grade web application for deploying Apache NiFi flows
across environments (DEV → QA → STAGE → PROD). Built entirely with Python on
the backend and a server-rendered, HTMX-driven UI — no Node, no React, no
SPA build step.

## Highlights

- **Environments** — register multiple NiFi + Registry pairs, store credentials
  encrypted at rest (Fernet, derived from `SECRET_KEY`), test connectivity.
- **Registry explorer** — browse buckets, flows, and versions; search/filter;
  inspect metadata; compare any two versions side-by-side.
- **Deployment wizard** — guided flow: pick source → pick target →
  review → run. Supports dry-run, deploy-to-canvas, and start-after-deploy.
- **History & rollback** — every run persisted with timestamped logs and a
  one-click rollback that stops + removes (or reverts) the deployed process
  group.
- **Premium UI** — Tailwind (CDN), HTMX, Alpine.js, glassmorphism, dark/light
  mode, sticky sidebar, toast notifications, smooth transitions.

## Tech Stack

| Layer       | Choice                                  |
| ----------- | --------------------------------------- |
| Backend     | Python 3.12, FastAPI, SQLModel          |
| HTTP client | `httpx` (async, TLS / self-signed safe) |
| Database    | SQLite                                  |
| Frontend    | Jinja2 templates · Tailwind · HTMX · Alpine.js |
| Crypto      | `cryptography` (Fernet)                 |
| Deploy      | Docker + docker-compose                 |

## Quick start

### Run locally

```bash
python -m venv .venv
. .venv/Scripts/Activate.ps1     # Windows PowerShell
# or: source .venv/bin/activate  # Linux / macOS

pip install -r requirements.txt
cp .env.example .env             # then edit SECRET_KEY
python run.py
```

Open <http://localhost:8000>.

### Run with Docker

```bash
cp .env.example .env             # set SECRET_KEY
docker compose up -d --build
```

Persistent SQLite data is stored under `./data/nifi_manager.db`.

## Configuration

See `.env.example` — every setting on `app/config.py:Settings` can be overridden
via env vars. Notable groups:

| Group     | Purpose                                                         |
| --------- | --------------------------------------------------------------- |
| `DATABASE_*` / `SQLITE_*` | Engine URL, pool, WAL/synchronous/foreign_keys PRAGMAs. |
| `HTTP_*`  | Shared timeouts + connection pool for NiFi + Registry clients.  |
| `RETRY_*` | Exponential backoff for idempotent reads.                       |
| `DEPLOY_*`| Update-request timeout, canvas walk cap, marker template/regex. |

Generate a strong `SECRET_KEY`:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

## Architecture

```text
app/
├── main.py            FastAPI app factory + lifespan (DB init)
├── config.py          Pydantic settings (all tunables)
├── database.py        SQLite engine + PRAGMAs + lightweight migrations
├── models/            SQLModel tables (Environment, Deployment, DeploymentLog)
├── services/
│   ├── crypto.py          Fernet encrypt/decrypt for stored credentials
│   ├── http_client.py     Shared httpx client + retry shim + coerce_int
│   ├── nifi_client.py     Async client for /nifi-api (token auth supported)
│   ├── registry_client.py Async client for /nifi-registry-api
│   ├── compare.py         Snapshot diff (processors / connections / PGs / CS)
│   └── deployment.py      Deployment orchestrator — fetch, import, deploy, log
├── routes/
│   ├── pages.py           Server-rendered Jinja pages
│   ├── environments.py    HTMX CRUD + connectivity probe
│   ├── registry.py        HTMX explorer (buckets/flows/versions/diff)
│   ├── deploy.py          Wizard fragments + final run endpoint
│   └── history.py         Detail + rollback
├── templates/         Jinja templates with Tailwind/HTMX/Alpine
└── static/            CSS + JS (component classes, toast wiring)
```

## How a deployment works

1. **Fetch** the `VersionedFlowSnapshot` from the source Registry.
2. **Resolve** the target registry. Three outcomes:
   - **Same registry as source** — skip the upload entirely; canvas points
     directly at the source bucket/flow/version.
   - **Reuse path** — a previous run already pushed this source version into
     the target registry (recognised via the configurable marker comment);
     reuse that existing target version instead of writing a duplicate.
   - **Push path** — push the snapshot as a brand-new version in the target
     registry.
3. _(optional)_ **Deploy** onto the target NiFi canvas:
   - Locates a NiFi-side registry client pointing at the target Registry.
   - Either upgrades an existing version-controlled PG in place, or imports a
     fresh one onto the root canvas.
4. _(optional)_ **Start** the resulting process group.
5. Every step is persisted as a `DeploymentLog` row for full auditability.

## Rollback

From **History → Details** the tool can:

- For an **in-place upgrade**: stop the PG, request a version-revert to the
  previously-deployed version, restart on success.
- For a **fresh import**: stop and delete the imported PG.
- Mark the deployment as `ROLLED_BACK`.

Registry versions are left in place — they're audit artifacts.

## Security notes

- Credentials are encrypted with a key derived from `SECRET_KEY` via SHA-256
  → Fernet. Rotate by changing `SECRET_KEY` (old creds become unrecoverable —
  re-enter them).
- `VERIFY_SSL=false` is the default to support common self-signed NiFi
  installs. Each environment can override this per-row when you create it.
- The app is intended to run behind your existing SSO/reverse proxy. No
  user accounts are stored in the DB.

## Limitations & roadmap

- No multi-user permissions yet — auth is meant to be terminated upstream.
- Deployments currently land on the **root** process group on the target NiFi
  when no existing version-controlled PG is found; picking a sub-group is a
  planned UI addition.
- Compare is structural (counts + names); a full property-level diff is on
  the backlog.

## Screenshots:

<img width="2507" height="1206" alt="image" src="https://github.com/user-attachments/assets/79c93a54-6b8d-4a06-adb6-9114558f70f7" />

<img width="2530" height="1207" alt="image" src="https://github.com/user-attachments/assets/e43ccd5d-d464-4330-8241-5738c80fa676" />

<img width="2501" height="1215" alt="image" src="https://github.com/user-attachments/assets/ca93a3fd-6a6c-402f-b148-e76dd5ec95b9" />

<img width="2492" height="1225" alt="image" src="https://github.com/user-attachments/assets/bb052bf4-779f-44f6-b209-1fad6be7c96d" />

<img width="2512" height="1212" alt="image" src="https://github.com/user-attachments/assets/ab8e6890-23b1-489d-a78e-3295205c11b4" />





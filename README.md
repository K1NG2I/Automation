# Rsuite.MVC.WMS Two-Machine Deployment (Python)

This project is now split into two APIs:

- Host API (host machine): `app.py`
  - `POST /api/prepare` for day-branch/changelog/commit/push
  - `POST /api/deploy` to trigger the server machine API remotely
  - Web dashboard at `/` with live logs including server logs
- Server API (server machine): `server_agent.py`
  - `POST /api/deploy` for pull `main` + publish + IIS restart
  - `GET /api/status/stream` for live status

## Install (both machines)

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## Run Host API (host machine)

```bash
python run.py
```

Host dashboard URL:
- `http://<host-ip>:7070`

## Run Server API (server machine)

```bash
python run_server_agent.py
```

Server API URL example:
- `http://<server-ip>:7080`

## Configure from host dashboard

In host UI (`/`), set:
- `host_path`
- `git_repo_url`
- `server_api_url`
- `server_path`
- `server_build_path`
- `iis_app_pool`
- `build_target`

When you click `Trigger Server Deploy`, host API sends server config + deploy request to server API, then mirrors server live logs back into host dashboard.

## Build EXEs (Windows)

### Host EXE
```bash
pip install pyinstaller
pyinstaller RsuiteDeployHost.spec
```

Output:
- `dist/RsuiteDeployHost.exe`

### Server EXE
```bash
pyinstaller --onefile --name RsuiteServerAgent run_server_agent.py
```

## Endpoints

Host:
- `GET /api/config`
- `POST /api/config`
- `POST /api/prepare`
- `POST /api/deploy`
- `POST /api/server/ping`
- `GET /api/status/stream`
- `GET /api/health`

Server:
- `GET /api/config`
- `POST /api/config`
- `POST /api/deploy`
- `GET /api/status/stream`
- `GET /api/health`

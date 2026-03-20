from __future__ import annotations

import asyncio
import datetime as dt
import json
import platform
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel, Field

if getattr(sys, "frozen", False):
    APP_DIR = Path(sys.executable).resolve().parent
    RESOURCE_DIR = Path(getattr(sys, "_MEIPASS", APP_DIR))
else:
    APP_DIR = Path(__file__).resolve().parent
    RESOURCE_DIR = APP_DIR

CONFIG_PATH = APP_DIR / "host_config.json"
DASHBOARD_PATH = RESOURCE_DIR / "wwwroot" / "index.html"
CHANGELOG_FILE = "changelog.json"


class HostConfig(BaseModel):
    host_path: str = Field(default="", description="Host repo path")
    git_repo_url: str = Field(default="", description="Origin URL")
    server_api_url: str = Field(default="", description="Server agent API base URL")
    server_path: str = Field(default="", description="Server machine repo path")
    server_build_path: str = Field(default="", description="Server publish output path")
    iis_app_pool: str = Field(default="", description="IIS app pool name")
    build_target: str = Field(default="", description="Relative .csproj/.sln path in server repo")


class ServerConfigPayload(BaseModel):
    server_path: str
    git_repo_url: str
    server_build_path: str
    iis_app_pool: str
    build_target: str = "."


@dataclass
class CommandResult:
    returncode: int
    stdout: str
    stderr: str


class StatusBus:
    def __init__(self) -> None:
        self._subscribers: set[asyncio.Queue[str]] = set()
        self._history: list[str] = []
        self._max_history = 400
        self._lock = asyncio.Lock()

    async def publish(self, message: str) -> None:
        timestamp = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{timestamp}] {message}"
        async with self._lock:
            self._history.append(line)
            if len(self._history) > self._max_history:
                self._history = self._history[-self._max_history :]
            for queue in list(self._subscribers):
                try:
                    queue.put_nowait(line)
                except asyncio.QueueFull:
                    pass

    async def subscribe(self) -> tuple[asyncio.Queue[str], list[str]]:
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=300)
        async with self._lock:
            self._subscribers.add(queue)
            return queue, list(self._history)

    async def unsubscribe(self, queue: asyncio.Queue[str]) -> None:
        async with self._lock:
            self._subscribers.discard(queue)


class HostService:
    def __init__(self, status: StatusBus) -> None:
        self._status = status
        self._prepare_lock = asyncio.Lock()
        self._remote_stream_task: asyncio.Task[None] | None = None
        self._remote_stream_lock = asyncio.Lock()

    def is_busy(self) -> bool:
        return self._prepare_lock.locked()

    async def run_prepare(self, cfg: HostConfig) -> None:
        if not cfg.host_path or not cfg.git_repo_url:
            raise ValueError("host_path and git_repo_url are required")

        host_path = Path(cfg.host_path)
        if not host_path.exists():
            raise ValueError(f"host_path not found: {host_path}")

        async with self._prepare_lock:
            await self._status.publish("Host prepare flow started.")
            day_branch = dt.datetime.now().strftime("%Y-%m-%d")

            await self._run_cmd(f'git remote set-url origin "{cfg.git_repo_url}"', host_path)
            await self._run_cmd("git fetch origin", host_path)
            await self._run_cmd("git checkout main", host_path)
            await self._run_cmd("git pull origin main", host_path)
            await self._run_cmd(f"git checkout -B {day_branch}", host_path)

            changed = await self._capture_cmd("git status --porcelain", host_path)
            changed_files = [line[3:] for line in changed.stdout.splitlines() if line.strip()]
            changelog = {
                "generated_at": dt.datetime.now().isoformat(),
                "branch": day_branch,
                "files": changed_files,
                "count": len(changed_files),
            }
            (host_path / CHANGELOG_FILE).write_text(json.dumps(changelog, indent=2), encoding="utf-8")
            await self._status.publish(f"Generated {CHANGELOG_FILE} with {len(changed_files)} file(s).")

            await self._run_cmd("git add -A", host_path)
            commit_msg = f"chore: daily host sync {dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
            commit = await self._capture_cmd(f'git commit -m "{commit_msg}"', host_path)
            commit_text = (commit.stdout + "\n" + commit.stderr).lower()
            if commit.returncode != 0 and "nothing to commit" in commit_text:
                await self._status.publish("No new changes to commit. Skipping push.")
            elif commit.returncode != 0:
                raise RuntimeError(commit.stderr or commit.stdout)
            else:
                await self._publish_output(commit, prefix="host")
                await self._status.publish("Committed local changes.")
                await self._run_cmd(f"git push -u origin {day_branch}", host_path)

            await self._status.publish("Host prepare flow finished.")

    async def trigger_server_deploy(self, cfg: HostConfig) -> None:
        if not cfg.server_api_url:
            raise ValueError("server_api_url is required")
        base = cfg.server_api_url.rstrip("/")
        payload = ServerConfigPayload(
            server_path=cfg.server_path,
            git_repo_url=cfg.git_repo_url,
            server_build_path=cfg.server_build_path,
            iis_app_pool=cfg.iis_app_pool,
            build_target=cfg.build_target or ".",
        )

        await self._status.publish("Sending deploy request to server API.")
        async with httpx.AsyncClient(timeout=30.0) as client:
            config_resp = await client.post(f"{base}/api/config", json=payload.model_dump())
            if config_resp.status_code >= 300:
                raise RuntimeError(f"Server config update failed: {config_resp.status_code} {config_resp.text}")

            deploy_resp = await client.post(f"{base}/api/deploy")
            if deploy_resp.status_code >= 300:
                raise RuntimeError(f"Server deploy start failed: {deploy_resp.status_code} {deploy_resp.text}")

        await self._status.publish("Server deploy requested successfully.")
        await self._ensure_remote_stream(base)

    async def ping_server(self, cfg: HostConfig) -> dict[str, Any]:
        if not cfg.server_api_url:
            raise ValueError("server_api_url is required")

        base = cfg.server_api_url.rstrip("/")
        start = dt.datetime.now()
        async with httpx.AsyncClient(timeout=10.0) as client:
            health_resp = await client.get(f"{base}/api/health")
            state_resp = await client.get(f"{base}/api/state")

        latency_ms = int((dt.datetime.now() - start).total_seconds() * 1000)
        if health_resp.status_code >= 300:
            raise RuntimeError(f"Health check failed: {health_resp.status_code} {health_resp.text}")
        if state_resp.status_code >= 300:
            raise RuntimeError(f"State check failed: {state_resp.status_code} {state_resp.text}")

        health_json = health_resp.json()
        state_json = state_resp.json()
        await self._status.publish(
            "Server ping OK: "
            f"health={health_json.get('status', 'unknown')}, "
            f"busy={state_json.get('busy')}, "
            f"latency={latency_ms}ms"
        )
        return {
            "ok": True,
            "latency_ms": latency_ms,
            "health": health_json,
            "state": state_json,
        }

    async def _ensure_remote_stream(self, base_url: str) -> None:
        async with self._remote_stream_lock:
            if self._remote_stream_task and not self._remote_stream_task.done():
                return
            self._remote_stream_task = asyncio.create_task(self._mirror_remote_logs(base_url))

    async def _mirror_remote_logs(self, base_url: str) -> None:
        stream_url = f"{base_url}/api/status/stream"
        await self._status.publish(f"Connected to remote status stream: {stream_url}")
        try:
            async with httpx.AsyncClient(timeout=None) as client:
                async with client.stream("GET", stream_url) as response:
                    if response.status_code >= 300:
                        await self._status.publish(
                            f"Remote status stream failed: {response.status_code} {await response.aread()}"
                        )
                        return
                    async for line in response.aiter_lines():
                        if line.startswith("data: "):
                            await self._status.publish(f"server: {line[6:]}")
        except Exception as exc:  # noqa: BLE001
            await self._status.publish(f"Remote status stream disconnected: {exc}")

    async def _run_cmd(self, cmd: str, cwd: Path) -> None:
        await self._status.publish(f"host$ {cmd}")
        result = await self._capture_cmd(cmd, cwd)
        await self._publish_output(result, prefix="host")
        if result.returncode != 0:
            error = result.stderr.strip() or result.stdout.strip() or "unknown error"
            await self._status.publish(f"Host command failed: {error}")
            raise RuntimeError(error)

    async def _publish_output(self, result: CommandResult, prefix: str) -> None:
        for line in result.stdout.splitlines():
            if line.strip():
                await self._status.publish(f"{prefix} stdout: {line}")
        for line in result.stderr.splitlines():
            if line.strip():
                await self._status.publish(f"{prefix} stderr: {line}")

    async def _capture_cmd(self, cmd: str, cwd: Path) -> CommandResult:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, self._capture_cmd_sync, cmd, cwd)

    def _capture_cmd_sync(self, cmd: str, cwd: Path) -> CommandResult:
        shell = ["cmd", "/c", cmd] if platform.system().lower() == "windows" else ["bash", "-lc", cmd]
        process = subprocess.Popen(
            shell,
            cwd=str(cwd),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        stdout, stderr = process.communicate()
        return CommandResult(returncode=process.returncode, stdout=stdout, stderr=stderr)


app = FastAPI(title="Rsuite Host Controller", version="2.0.0")
status_bus = StatusBus()
host_service = HostService(status_bus)


def load_config() -> HostConfig:
    if not CONFIG_PATH.exists():
        cfg = HostConfig()
        CONFIG_PATH.write_text(cfg.model_dump_json(indent=2), encoding="utf-8")
        return cfg
    return HostConfig.model_validate_json(CONFIG_PATH.read_text(encoding="utf-8"))


def save_config(cfg: HostConfig) -> None:
    CONFIG_PATH.write_text(cfg.model_dump_json(indent=2), encoding="utf-8")


@app.get("/", response_class=HTMLResponse)
async def dashboard() -> str:
    return DASHBOARD_PATH.read_text(encoding="utf-8")


@app.get("/api/config", response_model=HostConfig)
async def get_config() -> HostConfig:
    return load_config()


@app.post("/api/config", response_model=HostConfig)
async def set_config(cfg: HostConfig) -> HostConfig:
    save_config(cfg)
    await status_bus.publish("Host configuration saved.")
    return cfg


@app.get("/api/state")
async def state() -> dict[str, Any]:
    return {"busy": host_service.is_busy()}


@app.post("/api/prepare")
async def prepare() -> dict[str, Any]:
    cfg = load_config()
    if host_service.is_busy():
        raise HTTPException(status_code=409, detail="Host prepare already running")

    async def _job() -> None:
        try:
            await host_service.run_prepare(cfg)
        except Exception as exc:  # noqa: BLE001
            await status_bus.publish(f"Host prepare failed: {exc}")

    asyncio.create_task(_job())
    return {"ok": True, "message": "Host prepare started"}


@app.post("/api/deploy")
async def deploy() -> dict[str, Any]:
    cfg = load_config()

    async def _job() -> None:
        try:
            await host_service.trigger_server_deploy(cfg)
        except Exception as exc:  # noqa: BLE001
            await status_bus.publish(f"Server deploy trigger failed: {exc}")

    asyncio.create_task(_job())
    return {"ok": True, "message": "Server deploy requested"}


@app.post("/api/server/ping")
async def ping_server() -> dict[str, Any]:
    cfg = load_config()
    try:
        result = await host_service.ping_server(cfg)
        return result
    except Exception as exc:  # noqa: BLE001
        await status_bus.publish(f"Server ping failed: {exc}")
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.get("/api/status/stream")
async def stream_status() -> StreamingResponse:
    queue, history = await status_bus.subscribe()

    async def event_generator():
        try:
            for line in history:
                yield f"data: {line}\n\n"
            while True:
                line = await queue.get()
                yield f"data: {line}\n\n"
        finally:
            await status_bus.unsubscribe(queue)

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@app.get("/api/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}

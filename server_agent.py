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

from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

if getattr(sys, "frozen", False):
    APP_DIR = Path(sys.executable).resolve().parent
else:
    APP_DIR = Path(__file__).resolve().parent

CONFIG_PATH = APP_DIR / "server_config.json"


class ServerConfig(BaseModel):
    server_path: str = Field(default="", description="Server machine repo path")
    git_repo_url: str = Field(default="", description="Origin URL")
    server_build_path: str = Field(default="", description="Publish output path")
    iis_app_pool: str = Field(default="", description="IIS app pool name")
    build_target: str = Field(default=".", description="Relative .csproj/.sln path")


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


class ServerDeployer:
    def __init__(self, status: StatusBus) -> None:
        self._status = status
        self._lock = asyncio.Lock()

    def is_busy(self) -> bool:
        return self._lock.locked()

    async def run_deploy(self, cfg: ServerConfig) -> None:
        required = [cfg.server_path, cfg.git_repo_url, cfg.server_build_path, cfg.iis_app_pool]
        if any(not value for value in required):
            raise ValueError("server_path, git_repo_url, server_build_path and iis_app_pool are required")

        server_path = Path(cfg.server_path)
        if not server_path.exists():
            raise ValueError(f"server_path not found: {server_path}")

        async with self._lock:
            await self._status.publish("Server deploy flow started.")
            await self._run_cmd(f'git remote set-url origin "{cfg.git_repo_url}"', server_path)
            await self._run_cmd("git fetch origin main", server_path)

            behind = await self._capture_cmd("git rev-list --count HEAD..origin/main", server_path)
            behind_count = int((behind.stdout or "0").strip() or "0")
            await self._status.publish(f"Commits behind origin/main: {behind_count}")
            if behind_count == 0:
                await self._status.publish("No new main changes. Deploy skipped.")
                return

            await self._run_cmd("git checkout main", server_path)
            await self._run_cmd("git pull origin main", server_path)

            output_path = Path(cfg.server_build_path)
            output_path.mkdir(parents=True, exist_ok=True)
            build_target = cfg.build_target.strip() or "."
            await self._run_cmd(
                f'dotnet publish "{build_target}" -c Release -o "{output_path}"',
                server_path,
            )

            await self._restart_iis_pool(cfg.iis_app_pool)
            await self._status.publish("Server deploy flow finished successfully.")

    async def _restart_iis_pool(self, pool_name: str) -> None:
        if platform.system().lower() != "windows":
            await self._status.publish("IIS restart skipped (non-Windows system).")
            return

        ps_cmd = (
            "powershell -NoProfile -Command "
            f"\"Import-Module WebAdministration; Restart-WebAppPool -Name '{pool_name}'\""
        )
        await self._run_cmd(ps_cmd, APP_DIR)

    async def _run_cmd(self, cmd: str, cwd: Path) -> None:
        await self._status.publish(f"server$ {cmd}")
        result = await self._capture_cmd(cmd, cwd)
        await self._publish_output(result)
        if result.returncode != 0:
            error = result.stderr.strip() or result.stdout.strip() or "unknown error"
            await self._status.publish(f"Server command failed: {error}")
            raise RuntimeError(error)

    async def _publish_output(self, result: CommandResult) -> None:
        for line in result.stdout.splitlines():
            if line.strip():
                await self._status.publish(f"stdout: {line}")
        for line in result.stderr.splitlines():
            if line.strip():
                await self._status.publish(f"stderr: {line}")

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


app = FastAPI(title="Rsuite Server Agent", version="2.0.0")
status_bus = StatusBus()
deployer = ServerDeployer(status_bus)


def load_config() -> ServerConfig:
    if not CONFIG_PATH.exists():
        cfg = ServerConfig()
        CONFIG_PATH.write_text(cfg.model_dump_json(indent=2), encoding="utf-8")
        return cfg
    return ServerConfig.model_validate_json(CONFIG_PATH.read_text(encoding="utf-8"))


def save_config(cfg: ServerConfig) -> None:
    CONFIG_PATH.write_text(cfg.model_dump_json(indent=2), encoding="utf-8")


@app.get("/api/config", response_model=ServerConfig)
async def get_config() -> ServerConfig:
    return load_config()


@app.post("/api/config", response_model=ServerConfig)
async def set_config(cfg: ServerConfig) -> ServerConfig:
    save_config(cfg)
    await status_bus.publish("Server configuration saved.")
    return cfg


@app.get("/api/state")
async def state() -> dict[str, Any]:
    return {"busy": deployer.is_busy()}


@app.post("/api/deploy")
async def deploy() -> dict[str, Any]:
    if deployer.is_busy():
        raise HTTPException(status_code=409, detail="Server deploy already running")

    cfg = load_config()

    async def _job() -> None:
        try:
            await deployer.run_deploy(cfg)
        except Exception as exc:  # noqa: BLE001
            await status_bus.publish(f"Server deploy failed: {exc}")

    asyncio.create_task(_job())
    return {"ok": True, "message": "Server deploy started"}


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

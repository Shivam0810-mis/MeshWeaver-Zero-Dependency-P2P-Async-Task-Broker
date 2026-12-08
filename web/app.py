"""FastAPI adapter. Run from repo root: uvicorn web.app:app --port 8000."""

import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, List, Dict

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from meshweaver.broker import TaskValidationError
from meshweaver.core.errors import StorageError

from . import handlers
from .service import TaskService


class TaskCreate(BaseModel):
    task_name: str
    args: List[Any] = Field(default_factory=list)
    kwargs: Dict[str, Any] = Field(default_factory=dict)


def create_app(db_path="data/meshweaver_web.db", max_concurrency=2):
    os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)

    @asynccontextmanager
    async def lifespan(app):
        app.state.svc = TaskService(db_path, max_concurrency)
        await app.state.svc.start()
        yield
        await app.state.svc.stop()

    app = FastAPI(
        title="MeshWeaver Web API",
        lifespan=lifespan,
    )

    # Serve the React frontend build.
    static_dir = Path(__file__).parent / "static"
    assets_dir = static_dir / "assets"
    index_file = static_dir / "index.html"

    if index_file.exists():
        if assets_dir.exists():
            app.mount(
                "/assets",
                StaticFiles(directory=assets_dir),
                name="assets",
            )

        @app.get("/", include_in_schema=False)
        async def frontend():
            return FileResponse(index_file)

    # CORS configuration.
    origins = os.getenv(
        "MESHWEAVER_CORS_ORIGINS",
        "http://localhost:5173,http://127.0.0.1:5173",
    ).split(",")

    app.add_middleware(
        CORSMiddleware,
        allow_origins=[origin.strip() for origin in origins],
        allow_methods=["GET", "POST"],
        allow_headers=["Content-Type"],
    )

    svc = lambda: app.state.svc

    # API routes.

    @app.get("/api/health")
    async def health():
        return {
            "status": "ok",
            "python": sys.version.split()[0],
            "transport": "local in-process (TCP/P2P networking not implemented)",
            "worker_handlers": sorted(svc().worker.handlers),
        }

    @app.get("/api/handlers")
    async def list_handlers():
        return [
            {"name": name, "description": description}
            for name, (_, _version, description) in handlers.HANDLERS.items()
        ]

    @app.get("/api/dashboard/stats")
    async def stats():
        return await svc().stats()

    @app.post("/api/tasks", status_code=202)
    async def submit(body: TaskCreate):
        try:
            task_id = await svc().submit(
                body.task_name.strip(),
                body.args,
                body.kwargs,
            )
        except (ValueError, TaskValidationError) as error:
            raise HTTPException(422, str(error))
        except StorageError as error:
            raise HTTPException(500, str(error))

        return await svc().task(task_id)

    @app.get("/api/tasks")
    async def tasks():
        return await svc().tasks()

    @app.get("/api/tasks/{task_id}")
    async def task(task_id: str):
        result = await svc().task(task_id)

        if result is None:
            raise HTTPException(404, f"Task not found: {task_id}")

        return result

    @app.get("/api/workers")
    async def workers():
        return await svc().workers()

    return app


app = create_app()
    app = FastAPI(title="MeshWeaver Web API", lifespan=lifespan)
    origins = os.getenv("MESHWEAVER_CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173").split(",")
    app.add_middleware(CORSMiddleware, allow_origins=[o.strip() for o in origins], allow_methods=["GET", "POST"], allow_headers=["Content-Type"])
    svc = lambda: app.state.svc

    @app.get("/api/health")
    async def health():
        return {"status": "ok", "python": sys.version.split()[0], "transport": "local in-process (TCP/P2P networking not implemented)",
                "worker_handlers": sorted(svc().worker.handlers)}
    @app.get("/api/handlers")
    async def list_handlers():
        return [{"name": n, "description": d} for n, (_, _v, d) in handlers.HANDLERS.items()]
    @app.get("/api/dashboard/stats")
    async def stats(): return await svc().stats()
    @app.post("/api/tasks", status_code=202)
    async def submit(body: TaskCreate):
        try: tid = await svc().submit(body.task_name.strip(), body.args,body.kwargs)
        except (ValueError, TaskValidationError) as e: raise HTTPException(422, str(e))
        except StorageError as e: raise HTTPException(500, str(e))
        return await svc().task(tid)
    @app.get("/api/tasks")
    async def tasks(): return await svc().tasks()
    @app.get("/api/tasks/{task_id}")
    async def task(task_id: str):
        t = await svc().task(task_id)
        if t is None: raise HTTPException(404, f"Task not found: {task_id}")
        return t
    @app.get("/api/workers")
    async def workers(): return await svc().workers()
    return app

app = create_app()

"""FastAPI control-plane for CI loopback port allocation.

Endpoints (see README.md for executable request examples):

  POST   /jobs/allocate             take a free, physically-held port
  POST   /jobs/{id}/start           spawn a test worker on the leased port
  GET    /jobs/{id}                 current job state
  GET    /jobs/{id}/wait?states=..  long-poll until one of the states
  POST   /jobs/{id}/release         stop worker, rebind port, confirm return
  GET    /jobs                      list all jobs
  GET    /ports                     port-pool snapshot
  GET    /healthz                    service liveness

  POST   /jobs/{id}/drill/open      begin the sample-route stall drill for the
                                    job's current instance (max_stalled)
  GET    /jobs/{id}/drill           stalled/first-segment-sent counters
  POST   /jobs/{id}/drill/release   end the drill; stalled bodies complete
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from .config import settings
from .manager import (
    DrillConflict,
    DrillUnavailable,
    JobConflict,
    JobManager,
    JobNotFound,
    JobState,
    StartSpec,
    WorkerStartError,
)
from .port_pool import PortExhaustedError, PortPool, PortRebindError


class StartRequest(BaseModel):
    startup_delay: float = Field(0.0, ge=0, description="slow start: seconds before bind")
    fail_before_listen: bool = Field(False, description="worker exits non-zero without binding")
    ignore_sigterm: bool = Field(False, description="worker ignores SIGTERM (tests SIGKILL)")
    sigterm_grace: float = Field(0.0, ge=0, description="linger seconds after SIGTERM")
    no_reuseaddr: bool = Field(False, description="worker listener without SO_REUSEADDR")
    wait: bool = Field(True, description="wait for READY/FAILED before responding")
    wait_timeout: float = Field(30.0, ge=0.1, le=120.0)


class DrillOpenRequest(BaseModel):
    max_stalled: int = Field(
        1, ge=1, le=1000,
        description="how many sample responses may wait simultaneously; "
                    "requests beyond the cap are answered in full",
    )
    instance_id: str = Field(
        ..., min_length=1,
        description="instance id returned by /start; stale ids are rejected",
    )


class DrillReleaseRequest(BaseModel):
    instance_id: str = Field(
        ..., min_length=1,
        description="instance id returned by /start; stale ids are rejected",
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = PortPool(
        host=settings.bind_host,
        ports=list(settings.ports),
        rebind_timeout=settings.release_timeout,
    )
    pool.bind_all()
    app.state.pool = pool
    app.state.manager = JobManager(pool, settings)
    try:
        yield
    finally:
        # Best-effort cleanup of supervised workers on shutdown.
        manager: JobManager = app.state.manager
        for view in manager.list_jobs():
            if view["state"] not in ("RELEASING", "RELEASED"):
                try:
                    await manager.release(str(view["job_id"]))
                except Exception as exc:  # pragma: no cover
                    print(f"[app] cleanup failed for {view['job_id']}: {exc}", flush=True)
        await pool.aclose()


app = FastAPI(
    title="CI Loopback Port Allocator",
    version="1.0.0",
    description="Allocates physically-held loopback ports and supervises test HTTP workers.",
    lifespan=lifespan,
)


def _manager() -> JobManager:
    return app.state.manager


# --------------------------------------------------------------------- routes
@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/ports")
async def ports() -> dict[str, object]:
    return {"host": settings.bind_host, "ports": app.state.pool.snapshot()}


@app.post("/jobs/allocate", status_code=201)
async def allocate() -> dict[str, object]:
    try:
        job = await _manager().allocate()
    except PortExhaustedError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return job.public()


@app.post("/jobs/{job_id}/start")
async def start(job_id: str, req: StartRequest) -> dict[str, object]:
    manager = _manager()
    spec = StartSpec(
        startup_delay=req.startup_delay,
        fail_before_listen=req.fail_before_listen,
        ignore_sigterm=req.ignore_sigterm,
        sigterm_grace=req.sigterm_grace,
        no_reuseaddr=req.no_reuseaddr,
    )
    try:
        job = await manager.start(job_id, spec)
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc
    except JobConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except WorkerStartError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    if req.wait:
        try:
            job = await manager.wait_for_state(
                job_id,
                {JobState.READY, JobState.FAILED},
                req.wait_timeout,
            )
        except asyncio.TimeoutError as exc:
            raise HTTPException(status_code=504, detail=str(exc)) from exc
        if job.state is JobState.FAILED:
            raise HTTPException(
                status_code=502,
                detail={"message": "worker failed to become ready", "job": job.public()},
            )
    return job.public()


@app.get("/jobs/{job_id}")
async def get_job(job_id: str) -> dict[str, object]:
    try:
        return _manager().get(job_id).public()
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc


@app.get("/jobs/{job_id}/drill")
async def drill_status(job_id: str, instance_id: str = Query(..., min_length=1)):
    try:
        return await _manager().drill_status(job_id, instance_id)
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc
    except DrillConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except DrillUnavailable as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.post("/jobs/{job_id}/drill/open")
async def drill_open(job_id: str, req: DrillOpenRequest) -> dict[str, object]:
    try:
        return await _manager().open_drill(job_id, req.instance_id, req.max_stalled)
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc
    except DrillConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except DrillUnavailable as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.post("/jobs/{job_id}/drill/release")
async def drill_release(job_id: str, req: DrillReleaseRequest) -> dict[str, object]:
    try:
        return await _manager().release_drill(job_id, req.instance_id)
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc
    except DrillConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except DrillUnavailable as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.get("/jobs/{job_id}/wait")
async def wait_job(
    job_id: str,
    states: str = Query(
        "READY,FAILED,RELEASED",
        description="comma-separated target states",
    ),
    timeout: float = Query(30.0, ge=0.1, le=300.0),
) -> dict[str, object]:
    wanted: set[JobState] = set()
    for name in states.split(","):
        name = name.strip().upper()
        if not name:
            continue
        try:
            wanted.add(JobState(name))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"unknown state {name}") from exc
    try:
        job = await _manager().wait_for_state(job_id, wanted, timeout)
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc
    except asyncio.TimeoutError as exc:
        raise HTTPException(status_code=504, detail=str(exc)) from exc
    return job.public()


@app.post("/jobs/{job_id}/release")
async def release(job_id: str) -> dict[str, object]:
    try:
        job = await _manager().release(job_id)
    except JobNotFound as exc:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}") from exc
    except PortRebindError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    return job.public()


@app.get("/jobs")
async def list_jobs() -> dict[str, object]:
    return {"jobs": _manager().list_jobs()}

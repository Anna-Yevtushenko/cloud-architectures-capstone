import asyncio
import json
import os
import threading
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Query, Response
from pydantic import BaseModel

LOGICAL_SHARD_ID = os.getenv("LOGICAL_SHARD_ID", "shard-1")
REPLICA_ID = os.getenv("REPLICA_ID", "shard-1-leader")
REPLICA_ROLE = os.getenv("REPLICA_ROLE", "leader")
SHARD_URL = os.getenv("SHARD_URL", "http://127.0.0.1:8001")
COORDINATOR_URL = os.getenv("COORDINATOR_URL", "http://127.0.0.1:8000")
LEADER_URL = os.getenv("LEADER_URL", "")
DATA_DIR = Path(os.getenv("DATA_DIR", "/var/lib/shard"))
STATE_PATH = DATA_DIR / "state.json"
EVENT_LOG_PATH = DATA_DIR / "events.jsonl"
SYNC_INTERVAL_SECONDS = float(os.getenv("SYNC_INTERVAL_SECONDS", "1"))

# records[tableName][key] = {value, version, deleted}
records: dict[str, dict[str, dict[str, Any]]] = {}
last_applied_offset = 0
state_lock = threading.Lock()


class Record(BaseModel):
    key: str
    value: dict[str, Any]


def persist_state() -> None:
    """Atomically persist the materialized state and its applied log offset."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    temporary_path = STATE_PATH.with_suffix(".tmp")
    payload = {"lastAppliedOffset": last_applied_offset, "records": records}
    with temporary_path.open("w", encoding="utf-8") as state_file:
        json.dump(payload, state_file, separators=(",", ":"))
        state_file.flush()
        os.fsync(state_file.fileno())
    os.replace(temporary_path, STATE_PATH)


def load_state() -> None:
    global records, last_applied_offset

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if not STATE_PATH.exists():
        return

    with STATE_PATH.open(encoding="utf-8") as state_file:
        payload = json.load(state_file)
    records = payload.get("records", {})
    last_applied_offset = int(payload.get("lastAppliedOffset", 0))


def read_events(from_offset: int) -> list[dict[str, Any]]:
    if not EVENT_LOG_PATH.exists():
        return []

    events = []
    with EVENT_LOG_PATH.open(encoding="utf-8") as event_log:
        for line in event_log:
            if line.strip():
                event = json.loads(line)
                if int(event["offset"]) >= from_offset:
                    events.append(event)
    return events


def append_event(event: dict[str, Any]) -> None:
    """Append and fsync an event before mutating the leader's local state."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with EVENT_LOG_PATH.open("a", encoding="utf-8") as event_log:
        event_log.write(json.dumps(event, separators=(",", ":")) + "\n")
        event_log.flush()
        os.fsync(event_log.fileno())


def apply_event(event: dict[str, Any]) -> bool:
    """Apply one event exactly once. A gap is never silently accepted."""
    global last_applied_offset

    offset = int(event["offset"])
    if offset <= last_applied_offset:
        return False
    if offset != last_applied_offset + 1:
        raise ValueError(
            f"Expected offset {last_applied_offset + 1}, received {offset}"
        )

    table_name = event["tableName"]
    key = event["key"]
    version = int(event["version"])
    table_records = records.setdefault(table_name, {})

    if event["operation"] == "UPSERT":
        table_records[key] = {
            "value": event["value"],
            "version": version,
            "deleted": False,
        }
    elif event["operation"] == "DELETE":
        table_records[key] = {
            "value": None,
            "version": version,
            "deleted": True,
        }
    else:
        raise ValueError(f"Unsupported replication operation: {event['operation']}")

    last_applied_offset = offset
    return True


def restore_leader_state() -> None:
    """Replay durable events that were logged before a leader crash."""
    with state_lock:
        for event in read_events(last_applied_offset + 1):
            apply_event(event)
            persist_state()


async def register_with_coordinator() -> None:
    async with httpx.AsyncClient() as client:
        while True:
            try:
                response = await client.post(
                    f"{COORDINATOR_URL}/shards/register",
                    json={
                        "logicalShardId": LOGICAL_SHARD_ID,
                        "replicaId": REPLICA_ID,
                        "role": REPLICA_ROLE,
                        "url": SHARD_URL,
                    },
                    timeout=5.0,
                )
                response.raise_for_status()
                print(
                    f"Replica {REPLICA_ID} ({REPLICA_ROLE}) for "
                    f"{LOGICAL_SHARD_ID} registered successfully"
                )
                return
            except (httpx.RequestError, httpx.HTTPStatusError) as error:
                print(f"Registration failed: {error}. Retrying in 3 seconds...")
                await asyncio.sleep(3)


async def sync_from_leader() -> None:
    if REPLICA_ROLE != "follower" or not LEADER_URL:
        return

    with state_lock:
        from_offset = last_applied_offset + 1

    async with httpx.AsyncClient() as client:
        response = await client.get(
            f"{LEADER_URL}/replication/events",
            params={"fromOffset": from_offset},
            timeout=5.0,
        )
        response.raise_for_status()

    events = response.json()["events"]
    with state_lock:
        for event in events:
            if apply_event(event):
                # Offset is durable only after its corresponding state is durable.
                persist_state()


async def replication_loop() -> None:
    while True:
        try:
            await sync_from_leader()
        except (httpx.RequestError, httpx.HTTPStatusError, KeyError, ValueError) as error:
            print(f"Replication sync failed for {REPLICA_ID}: {error}")
        await asyncio.sleep(SYNC_INTERVAL_SECONDS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    load_state()
    if REPLICA_ROLE == "leader":
        restore_leader_state()

    await register_with_coordinator()
    replication_task = None
    if REPLICA_ROLE == "follower":
        replication_task = asyncio.create_task(replication_loop())

    try:
        yield
    finally:
        if replication_task is not None:
            replication_task.cancel()
            with suppress(asyncio.CancelledError):
                await replication_task


app = FastAPI(title="Shard Service", lifespan=lifespan)


def require_leader() -> None:
    if REPLICA_ROLE != "leader":
        raise HTTPException(405, "Writes are accepted only by the shard leader")


def make_event(operation: str, table_name: str, key: str, value: Any) -> dict[str, Any]:
    next_offset = last_applied_offset + 1
    return {
        "logicalShardId": LOGICAL_SHARD_ID,
        "offset": next_offset,
        "version": next_offset,
        "operation": operation,
        "tableName": table_name,
        "key": key,
        "value": value,
    }


@app.post("/tables/{tableName}/records", status_code=201)
def create_record(tableName: str, record: Record):
    require_leader()
    with state_lock:
        current = records.get(tableName, {}).get(record.key)
        if current is not None and not current["deleted"]:
            raise HTTPException(409, "Record already exists")

        event = make_event("UPSERT", tableName, record.key, record.value)
        append_event(event)
        apply_event(event)
        persist_state()
        return {"message": "Record created", "version": event["version"]}


@app.get("/tables/{tableName}/records/{key}")
def read_record(tableName: str, key: str):
    with state_lock:
        entry = records.get(tableName, {}).get(key)
        if entry is None or entry["deleted"]:
            raise HTTPException(404, "Record not found")
        return {"key": key, "value": entry["value"], "version": entry["version"]}


@app.head("/tables/{tableName}/records/{key}")
def record_exists(tableName: str, key: str):
    with state_lock:
        entry = records.get(tableName, {}).get(key)
        if entry is None or entry["deleted"]:
            raise HTTPException(404, "Record not found")
    return Response(status_code=200)


@app.delete("/tables/{tableName}/records/{key}", status_code=204)
def delete_record(tableName: str, key: str):
    require_leader()
    with state_lock:
        entry = records.get(tableName, {}).get(key)
        if entry is None or entry["deleted"]:
            raise HTTPException(404, "Record not found")

        event = make_event("DELETE", tableName, key, None)
        append_event(event)
        apply_event(event)
        persist_state()
    return Response(status_code=204)


@app.get("/replication/events")
def replication_events(
    fromOffset: int = Query(..., ge=1),
    limit: int = Query(1000, ge=1, le=10000),
):
    if REPLICA_ROLE != "leader":
        raise HTTPException(404, "Replication log is available only on the leader")
    with state_lock:
        events = read_events(fromOffset)[:limit]
        return {"events": events, "lastOffset": last_applied_offset}


@app.get("/replication/records/{tableName}/{key}")
def replication_record_state(tableName: str, key: str):
    """Internal read used by the Coordinator for version-aware quorum reads."""
    with state_lock:
        entry = records.get(tableName, {}).get(key)
        if entry is None:
            return {
                "key": key,
                "value": None,
                "version": 0,
                "deleted": True,
                "lastAppliedOffset": last_applied_offset,
            }
        return {
            "key": key,
            "value": entry["value"],
            "version": entry["version"],
            "deleted": entry["deleted"],
            "lastAppliedOffset": last_applied_offset,
        }

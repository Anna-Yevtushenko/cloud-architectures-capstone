
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Literal, Optional

import httpx
from fastapi import FastAPI, HTTPException, Response
from pydantic import BaseModel

from coordinator.consistent_hash import ConsistentHashRing

app = FastAPI(title="Key-Value Store API")

tables = {}
records = {}
# replica_sets[logical_shard_id][replica_id] = {url, role, ...}
replica_sets = {}
hash_ring = ConsistentHashRing(virtual_nodes=64)
REPLICATION_FACTOR = 3


class Table(BaseModel):
    name: str
    partitionKey: str


class Record(BaseModel):
    key: str
    value: dict[str, Any]

class ShardRegistration(BaseModel):
    logicalShardId: str
    replicaId: str
    role: Literal["leader", "follower"]
    url: str


def get_leader(logical_shard_id: str) -> Optional[ShardRegistration]:
    for replica in replica_sets.get(logical_shard_id, {}).values():
        if replica.role == "leader":
            return replica
    return None


def quorum_read(logical_shard_id: str, table_name: str, key: str) -> dict[str, Any]:
    replicas = list(replica_sets.get(logical_shard_id, {}).values())
    if len(replicas) != REPLICATION_FACTOR:
        raise HTTPException(503, "Replica set is incomplete")

    def read_from_replica(replica: ShardRegistration) -> dict[str, Any]:
        response = httpx.get(
            f"{replica.url}/replication/records/{table_name}/{key}",
            timeout=5.0,
        )
        if response.status_code != 200:
            raise httpx.HTTPStatusError(
                "Replica read failed", request=response.request, response=response
            )
        return response.json()

    states = []
    with ThreadPoolExecutor(max_workers=REPLICATION_FACTOR) as executor:
        futures = [executor.submit(read_from_replica, replica) for replica in replicas]
        for future in as_completed(futures):
            try:
                states.append(future.result())
            except (httpx.RequestError, httpx.HTTPStatusError):
                # A strict R=3 quorum must not return a value from fewer replicas.
                raise HTTPException(503, "Quorum read failed: replica unavailable")

    return max(
        states,
        key=lambda state: (int(state["version"]), bool(state["deleted"])),
    )


@app.post("/tables", status_code=201, tags=["Tables"])
def create_table(table: Table):
    if table.name in tables:
        raise HTTPException(409, "Table already exists")

    tables[table.name] = table.partitionKey
    records[table.name] = {}
    return {"message": "Table created"}



@app.post(
    "/tables/{tableName}/records",
    status_code=201,
    tags=["Records"]
)
def create_record(tableName: str, record: Record):
    if tableName not in tables:
        raise HTTPException(404, "Table not found")

    routing_key = f"{tableName}:{record.key}"
    logical_shard_id = hash_ring.get_node(routing_key)

    if logical_shard_id is None:
        raise HTTPException(503, "No shards registered")

    leader = get_leader(logical_shard_id)
    if leader is None:
        raise HTTPException(503, "Shard leader unavailable")

    try:
        response = httpx.post(
            f"{leader.url}/tables/{tableName}/records",
            json=record.model_dump(),
            timeout=5.0
        )
    except httpx.RequestError:
        raise HTTPException(503, "Shard unavailable")

    if response.status_code == 409:
        raise HTTPException(409, "Record already exists")

    if response.status_code != 201:
        raise HTTPException(502, "Shard write failed")

    return {
        "message": "Record created",
        "shardId": logical_shard_id,
        "replicaId": leader.replicaId,
    }




@app.get("/tables/{tableName}/records/{key}", tags=["Records"])
def read_record(tableName: str, key: str):
    if tableName not in tables:
        raise HTTPException(404, "Table not found")

    routing_key = f"{tableName}:{key}"
    logical_shard_id = hash_ring.get_node(routing_key)

    if logical_shard_id is None:
        raise HTTPException(503, "No shards registered")

    newest_state = quorum_read(logical_shard_id, tableName, key)
    if newest_state["deleted"]:
        raise HTTPException(404, "Record not found")

    return {
        "key": key,
        "value": newest_state["value"],
        "version": newest_state["version"],
    }




@app.head("/tables/{tableName}/records/{key}", tags=["Records"])
def record_exists(tableName: str, key: str):
    if tableName not in tables:
        raise HTTPException(404, "Table not found")

    routing_key = f"{tableName}:{key}"
    logical_shard_id = hash_ring.get_node(routing_key)

    if logical_shard_id is None:
        raise HTTPException(503, "No shards registered")

    newest_state = quorum_read(logical_shard_id, tableName, key)
    if newest_state["deleted"]:
        raise HTTPException(404, "Record not found")

    return Response(status_code=200)




@app.delete(
    "/tables/{tableName}/records/{key}",
    status_code=204,
    tags=["Records"]
)
def delete_record(tableName: str, key: str):
    if tableName not in tables:
        raise HTTPException(404, "Table not found")

    routing_key = f"{tableName}:{key}"
    logical_shard_id = hash_ring.get_node(routing_key)

    if logical_shard_id is None:
        raise HTTPException(503, "No shards registered")

    leader = get_leader(logical_shard_id)
    if leader is None:
        raise HTTPException(503, "Shard leader unavailable")

    try:
        response = httpx.delete(
            f"{leader.url}/tables/{tableName}/records/{key}",
            timeout=5.0
        )
    except httpx.RequestError:
        raise HTTPException(503, "Shard unavailable")

    if response.status_code == 404:
        raise HTTPException(404, "Record not found")

    if response.status_code != 204:
        raise HTTPException(502, "Shard delete failed")

    return Response(status_code=204)




@app.post("/shards/register", status_code=201, tags=["Shards"])
def register_shard(shard: ShardRegistration):
    replica_set = replica_sets.setdefault(shard.logicalShardId, {})
    existing_leader = get_leader(shard.logicalShardId)

    if (
        shard.role == "leader"
        and existing_leader is not None
        and existing_leader.replicaId != shard.replicaId
    ):
        raise HTTPException(409, "Logical shard already has a different leader")

    replica_set[shard.replicaId] = shard
    hash_ring.add_node(shard.logicalShardId)

    return {
        "message": "Replica registered",
        "logicalShardId": shard.logicalShardId,
        "replicaId": shard.replicaId,
        "role": shard.role,
        "url": shard.url
    }


@app.get("/shards", tags=["Shards"])
def list_shards():
    return {
        "shards": [
            {
                "logicalShardId": logical_shard_id,
                "replicas": [replica.model_dump() for replica in replicas.values()],
            }
            for logical_shard_id, replicas in replica_sets.items()
        ]
    }


@app.get("/shards/lookup/{key}", tags=["Shards"])
def lookup_shard(key: str):
    logical_shard_id = hash_ring.get_node(key)

    if logical_shard_id is None:
        raise HTTPException(503, "No shards registered")

    leader = get_leader(logical_shard_id)
    if leader is None:
        raise HTTPException(503, "Shard leader unavailable")

    return {
        "key": key,
        "shardId": logical_shard_id,
        "leader": leader.model_dump(),
        "replicas": [
            replica.model_dump()
            for replica in replica_sets[logical_shard_id].values()
        ],
    }


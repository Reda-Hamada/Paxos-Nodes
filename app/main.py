import asyncio
import logging
import os
import random
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from models import AcceptRequest, LearnRequest, PrepareRequest
from paxos_node import PaxosNode

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("paxos")

MAX_RETRIES = 3
BASE_BACKOFF = 1.0
REQUEST_TIMEOUT = 5.0


@asynccontextmanager
async def lifespan(app: FastAPI):
    delay = random.randint(2, 10)
    logger.info("%s: Waiting %ds before starting Paxos rounds", NODE_NAME, delay)
    await asyncio.sleep(delay)

    app.state.paxos_running = True
    asyncio.create_task(run_paxos_loop())

    yield

    app.state.paxos_running = False
    logger.info("%s: Shutting down Paxos loop", NODE_NAME)


app = FastAPI(lifespan=lifespan)

NODE_NAME = os.environ.get("NODE_NAME", "unknown")
ALL_NODES = [n for n in os.environ.get("ALL_NODES", "").split(",") if n]
PEER_URLS = [f"http://{n}:5000" for n in ALL_NODES if n != NODE_NAME]

node = PaxosNode(node_id=NODE_NAME, peers=PEER_URLS)


@app.post("/prepare")
async def prepare(request: PrepareRequest):
    response = await node.on_prepare(request.proposal_number)
    return response


@app.post("/accept")
async def accept(request: AcceptRequest):
    response = await node.on_accept(request.proposal_number, request.value)
    return response


@app.post("/learn")
async def learn(request: LearnRequest):
    response = await node.on_learn(request.chosen_value)
    return response


@app.get("/info")
async def info():
    return node.info()


@app.get("/health")
async def health():
    return {"status": "healthy", "node": NODE_NAME}


async def send_prepare(proposal_number: int) -> tuple[bool, list[dict]]:
    body = {"proposal_number": proposal_number}
    majority = len(PEER_URLS) // 2 + 1
    promises = []

    async with httpx.AsyncClient() as client:
        tasks = [
            client.post(f"{url}/prepare", json=body, timeout=REQUEST_TIMEOUT)
            for url in PEER_URLS
        ]
        responses = await asyncio.gather(*tasks, return_exceptions=True)

    for resp in responses:
        if isinstance(resp, httpx.Response) and resp.status_code == 200:
            data = resp.json()
            if data.get("status") == "promise":
                promises.append(data)

    return len(promises) >= majority, promises


async def send_accept(proposal_number: int, value: str) -> int:
    body = {"proposal_number": proposal_number, "value": value}
    majority = len(PEER_URLS) // 2 + 1
    accepted_count = 0

    async with httpx.AsyncClient() as client:
        tasks = [
            client.post(f"{url}/accept", json=body, timeout=REQUEST_TIMEOUT)
            for url in PEER_URLS
        ]
        responses = await asyncio.gather(*tasks, return_exceptions=True)

    for resp in responses:
        if isinstance(resp, httpx.Response) and resp.status_code == 200:
            data = resp.json()
            if data.get("status") == "accepted":
                accepted_count += 1

    return accepted_count


async def send_learn(chosen_value: str) -> list[dict]:
    body = {"chosen_value": chosen_value}
    responses = []

    async with httpx.AsyncClient() as client:
        tasks = [
            client.post(f"{url}/learn", json=body, timeout=REQUEST_TIMEOUT)
            for url in PEER_URLS
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)

    for resp in results:
        if isinstance(resp, httpx.Response) and resp.status_code == 200:
            responses.append(resp.json())

    return responses


async def run_paxos_round(value: str) -> bool:
    proposal_number = await node.prepare()
    logger.info("%s: Starting round with proposal %d", NODE_NAME, proposal_number)

    ok, promises = await send_prepare(proposal_number)
    if not ok:
        logger.warning("%s: Prepare phase failed", NODE_NAME)
        return False

    chosen_value = value
    for p in promises:
        if p.get("accepted_value") is not None and p.get("accepted_number", -1) > -1:
            chosen_value = p["accepted_value"]
            break

    accepted_count = await send_accept(proposal_number, chosen_value)
    majority = len(PEER_URLS) // 2 + 1
    if accepted_count < majority:
        logger.warning(
            "%s: Accept phase failed (accepted %d/%d)",
            NODE_NAME,
            accepted_count,
            majority,
        )
        return False

    await node.learn(chosen_value)
    await send_learn(chosen_value)
    logger.info("%s: Consensus reached on '%s'", NODE_NAME, chosen_value)
    return True


async def run_paxos_loop():
    while app.state.paxos_running:
        try:
            success = await run_paxos_round(NODE_NAME)
            if success:
                break
        except Exception:
            logger.exception("%s: Round failed with exception", NODE_NAME)

        for attempt in range(MAX_RETRIES):
            backoff = BASE_BACKOFF * (2**attempt) + random.uniform(0, 0.5)
            logger.info(
                "%s: Retrying in %.2fs (attempt %d/%d)",
                NODE_NAME,
                backoff,
                attempt + 1,
                MAX_RETRIES,
            )
            await asyncio.sleep(backoff)
            try:
                success = await run_paxos_round(NODE_NAME)
                if success:
                    break
            except Exception:
                logger.exception("%s: Retry failed", NODE_NAME)
        else:
            logger.error("%s: All retries exhausted", NODE_NAME)
            break

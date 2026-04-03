# Paxos Consensus Algorithm

A distributed implementation of the Paxos consensus algorithm using FastAPI and Docker.

## Architecture

- **5-node cluster** running as independent Docker containers
- Each node acts as **Proposer**, **Acceptor**, and **Learner**
- Communication via HTTP REST API using `httpx` async client
- Automatic leader election on startup with randomized delays

## Prerequisites

- Docker & Docker Compose
- Python 3.12+ (for local development)

## Quick Start

```bash
docker-compose up --build
```

Nodes will start with random delays (2-10s) and attempt to reach consensus automatically.

## Configuration

| Variable | Description | Example |
|---|---|---|
| `NODE_NAME` | Unique identifier for this node | `node1` |
| `ALL_NODES` | Comma-separated list of all node names | `node1,node2,node3,node4,node5` |

See `.env.example` for a template.

## API Endpoints

| Method | Path | Description |
|---|---|---|
| `POST` | `/prepare` | Phase 1: Promise a proposal number |
| `POST` | `/accept` | Phase 2: Accept a proposed value |
| `POST` | `/learn` | Phase 3: Learn the chosen value |
| `GET` | `/info` | Get current node state |
| `GET` | `/health` | Health check endpoint |

### Example: Check node state

```bash
curl http://localhost:5001/info
```

### Example: Health check

```bash
curl http://localhost:5001/health
```

## Running Tests

```bash
cd app
pip install -r requirements.txt
pytest test_paxos.py -v
```

## Protocol Flow

1. **Prepare Phase**: Proposer generates a unique proposal number and broadcasts it. Acceptors promise not to accept lower-numbered proposals.
2. **Accept Phase**: If a majority promise, the proposer sends an accept request with the highest-value seen (or its own value).
3. **Learn Phase**: Once a majority accept, the chosen value is broadcast to all nodes.

If any phase fails to reach majority, the node retries with exponential backoff (up to 3 retries).

## Project Structure

```
├── app/
│   ├── main.py           # FastAPI app, HTTP handlers, Paxos round logic
│   ├── paxos_node.py     # Core PaxosNode class (proposer/acceptor/learner)
│   ├── models.py         # Pydantic request/response models
│   ├── test_paxos.py     # Pytest test suite
│   ├── Dockerfile
│   └── requirements.txt
├── docker-compose.yml
├── Dockerfile            # Root Dockerfile (alternative build)
├── requirements.txt      # Root requirements (includes pytest)
├── .dockerignore
├── .env.example
└── pyproject.toml
```

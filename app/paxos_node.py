import asyncio
import time
from typing import Optional


class PaxosNode:
    def __init__(self, node_id: str, peers: list[str]):
        self.node_id = node_id
        self.peers = peers

        # Acceptor state
        self.promised_number: int = -1
        self.accepted_number: int = -1
        self.accepted_value: Optional[str] = None

        # Learner state
        self.chosen_value: Optional[str] = None

        # Proposer state
        self.proposal_number: int = 0

        self._lock = asyncio.Lock()

    def _generate_proposal_number(self) -> int:
        return int(time.time() * 1000) * 10 + hash(self.node_id) % 10

    async def prepare(self) -> int:
        async with self._lock:
            self.proposal_number = self._generate_proposal_number()
            return self.proposal_number

    async def accept(self, value: Optional[str] = None) -> dict:
        async with self._lock:
            if value is None:
                value = self.node_id
            return {"proposal_number": self.proposal_number, "value": value}

    async def learn(self, chosen_value: str) -> dict:
        async with self._lock:
            self.chosen_value = chosen_value
            return {"chosen_value": chosen_value}

    async def on_prepare(self, proposal_number: int) -> dict:
        async with self._lock:
            if proposal_number > self.promised_number:
                self.promised_number = proposal_number
                return {
                    "status": "promise",
                    "promised_number": self.promised_number,
                    "accepted_number": self.accepted_number,
                    "accepted_value": self.accepted_value,
                }
            else:
                return {"status": "rejected", "promised_number": self.promised_number}

    async def on_accept(self, proposal_number: int, value: str) -> dict:
        async with self._lock:
            if proposal_number >= self.promised_number:
                self.promised_number = proposal_number
                self.accepted_number = proposal_number
                self.accepted_value = value
                return {
                    "status": "accepted",
                    "accepted_number": self.accepted_number,
                    "accepted_value": self.accepted_value,
                }
            else:
                return {"status": "rejected", "promised_number": self.promised_number}

    async def on_learn(self, chosen_value: str) -> dict:
        async with self._lock:
            self.chosen_value = chosen_value
            return {"status": "learned", "chosen_value": self.chosen_value}

    def info(self) -> dict:
        return {
            "node_id": self.node_id,
            "proposal_number": self.proposal_number,
            "promised_number": self.promised_number,
            "accepted_number": self.accepted_number,
            "accepted_value": self.accepted_value,
            "chosen_value": self.chosen_value,
        }

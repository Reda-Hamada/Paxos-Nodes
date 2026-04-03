import pytest

from paxos_node import PaxosNode


@pytest.fixture
def node():
    return PaxosNode(node_id="node1", peers=["http://node2:5000", "http://node3:5000"])


@pytest.fixture
def cluster():
    nodes = [PaxosNode(f"node{i}", []) for i in range(1, 4)]
    for n in nodes:
        n.peers = [
            f"http://{other.node_id}:5000"
            for other in nodes
            if other.node_id != n.node_id
        ]
    return nodes


@pytest.mark.asyncio
async def test_prepare_accepts_higher_number(node):
    resp = await node.on_prepare(10)
    assert resp["status"] == "promise"
    assert resp["promised_number"] == 10


@pytest.mark.asyncio
async def test_prepare_rejects_lower_number(node):
    await node.on_prepare(10)
    resp = await node.on_prepare(5)
    assert resp["status"] == "rejected"


@pytest.mark.asyncio
async def test_accept_when_promised(node):
    await node.on_prepare(10)
    resp = await node.on_accept(10, "value_a")
    assert resp["status"] == "accepted"
    assert resp["accepted_value"] == "value_a"


@pytest.mark.asyncio
async def test_accept_rejected_when_higher_promise(node):
    await node.on_prepare(20)
    resp = await node.on_accept(10, "value_a")
    assert resp["status"] == "rejected"


@pytest.mark.asyncio
async def test_learn_sets_chosen_value(node):
    resp = await node.on_learn("chosen_value")
    assert resp["status"] == "learned"
    assert resp["chosen_value"] == "chosen_value"
    assert node.chosen_value == "chosen_value"


@pytest.mark.asyncio
async def test_full_round_single_proposer(cluster):
    proposer = cluster[0]
    acceptors = cluster[1:]

    proposal_number = await proposer.prepare()

    promises = []
    for acc in acceptors:
        resp = await acc.on_prepare(proposal_number)
        promises.append(resp)

    promise_count = sum(1 for p in promises if p["status"] == "promise")
    assert promise_count >= len(cluster) // 2

    accept_msg = await proposer.accept("node1")
    accepts = []
    for acc in acceptors:
        resp = await acc.on_accept(accept_msg["proposal_number"], accept_msg["value"])
        accepts.append(resp)

    accepted_count = sum(1 for a in accepts if a["status"] == "accepted")
    assert accepted_count >= len(cluster) // 2

    for n in cluster:
        await n.on_learn(accept_msg["value"])
        assert n.chosen_value == "node1"


@pytest.mark.asyncio
async def test_conflicting_proposals(cluster):
    proposer_a = cluster[0]
    proposer_b = cluster[1]

    proposal_a = await proposer_a.prepare()
    promises_a = []
    for acc in cluster[1:]:
        resp = await acc.on_prepare(proposal_a)
        promises_a.append(resp)

    assert sum(1 for p in promises_a if p["status"] == "promise") >= 2

    proposal_b = await proposer_b.prepare()
    assert proposal_b > proposal_a

    promises_b = []
    for acc in cluster:
        resp = await acc.on_prepare(proposal_b)
        promises_b.append(resp)

    for acc in cluster[1:]:
        resp = await acc.on_accept(proposal_a, "node1")
        assert resp["status"] == "rejected"


@pytest.mark.asyncio
async def test_proposal_number_is_unique_across_restarts():
    node_a = PaxosNode("nodeA", [])
    node_b = PaxosNode("nodeB", [])

    num_a = await node_a.prepare()
    num_b = await node_b.prepare()

    assert num_a != num_b


@pytest.mark.asyncio
async def test_info_returns_all_fields(node):
    await node.on_prepare(5)
    await node.on_accept(5, "test")
    info = node.info()

    assert info["node_id"] == "node1"
    assert info["promised_number"] == 5
    assert info["accepted_number"] == 5
    assert info["accepted_value"] == "test"


@pytest.mark.asyncio
async def test_accept_preserves_highest_value(node):
    await node.on_prepare(10)
    await node.on_accept(10, "first_value")

    await node.on_prepare(20)
    resp = await node.on_accept(20, "second_value")
    assert resp["accepted_value"] == "second_value"

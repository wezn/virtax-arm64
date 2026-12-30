from __future__ import annotations

import asyncio
from datetime import datetime

import pytest

import virtax


def test_nodes_and_node(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        nodes = client.cluster.nodes()
        assert nodes.leader == "control-1"
        (leader,) = nodes.controls
        assert isinstance(leader, virtax.Control)
        assert leader.name == "control-1" and leader.architecture == "x86-64"
        kinds: dict[str, virtax.Member] = {member.name: member for member in nodes.members}
        match kinds["worker-1"]:
            case virtax.Worker(cpus=8, membership="serving", placement="included", health="alive", overcommit=1.5) as w:
                assert w.memory_total == 32 * virtax.GiB and w.has is not None and w.has.architecture == "x86-64"
                assert w.disk_cached == 150 * virtax.GiB
            case other:
                raise AssertionError(other)
        match kinds["ingress-1"]:
            case virtax.Ingress(at="10.0.0.21", membership="serving", architecture="x86-64"):
                pass
            case other:
                raise AssertionError(other)
        assert client.cluster.node("control-1") == leader
        assert client.cluster.node(kinds["worker-2"]) == kinds["worker-2"]
        with pytest.raises(virtax.Missing) as refused:
            client.cluster.node("worker-9")
        assert isinstance(refused.value.failure, virtax.NoSuchNode) and refused.value.failure.node == "worker-9"


def test_join_drain_leave(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        joined = client.cluster.join(virtax.Learner(kind="worker", name="worker-7", at="10.0.0.17"))
        assert isinstance(joined, virtax.Worker) and joined.name == "worker-7" and joined.membership == "serving"
        ingress = client.cluster.join(virtax.Learner(kind="ingress", name="ingress-7", at="10.0.0.27"))
        assert isinstance(ingress, virtax.Ingress) and ingress.at == "10.0.0.27"
        with pytest.raises(virtax.Conflict) as refused:
            client.cluster.leave("worker-7")
        assert isinstance(refused.value.failure, virtax.NotDrained)
        draining = client.cluster.drain("worker-7")
        assert isinstance(draining, virtax.Worker) and draining.membership == "draining"
        assert client.cluster.undrain(joined).membership == "serving"
        drained = client.cluster.drain(joined, wait=True)
        assert isinstance(drained, virtax.Worker) and drained.membership == "drained"
        assert client.cluster.leave(drained) == "worker-7"
        assert client.cluster.leave("ingress-7") == "ingress-7"
        with pytest.raises(virtax.Missing) as missing:
            client.cluster.drain("worker-9", wait=True)
        assert isinstance(missing.value.failure, virtax.NoSuchNode)


def test_exclude_include(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        excluded = client.cluster.exclude("worker-2")
        assert isinstance(excluded, virtax.Worker) and excluded.placement == "excluded"
        included = client.cluster.include("worker-2")
        assert isinstance(included, virtax.Worker) and included.placement == "included"
        with pytest.raises(virtax.Invalid) as refused:
            client.cluster.exclude("ingress-1")
        assert isinstance(refused.value.failure, virtax.NotWorker)


def test_version_pool_totals(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        version = client.cluster.version()
        assert version.build == "fake" and version.differing == () and version.raise_ is None
        pool = client.cluster.pool()
        assert pool.reserve == 256 * virtax.GiB
        (volume,) = pool.volumes
        assert volume.volume == "pool-0" and [one.node for one in volume.by] == ["worker-1", "worker-2"]
        totals = client.cluster.totals()
        assert totals.workers >= 2 and totals.cpus >= 8 and totals.pool == 64 * virtax.GiB
        assert totals.by_architecture[0].architecture == "x86-64"


def test_events_and_leadership(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        with client.cluster.leadership() as leaders:
            leader = next(iter(leaders))
            assert isinstance(leader, virtax.Control) and leader.name == "control-1"
        with client.cluster.events(node="worker-8") as events:
            client.cluster.join(virtax.Learner(kind="worker", name="worker-8", at="10.0.0.18"))
            event = next(iter(events))
            match event:
                case virtax.NodeJoined(node="worker-8", at=at, time=time):
                    assert at > 0 and isinstance(time, datetime)
                case other:
                    raise AssertionError(other)
        replayed = list(client.cluster.events(after=event.at - 1, follow=False, node="worker-8"))
        assert replayed == [event]
        client.cluster.drain("worker-8", wait=True)
        assert client.cluster.leave("worker-8") == "worker-8"


def test_asyncio_cluster(control: str) -> None:
    async def run() -> None:
        async with virtax.AsyncClient(control, proof="vk_test") as client:
            nodes = await client.cluster.nodes()
            assert nodes.leader == "control-1"
            await client.cluster.join(virtax.Learner(kind="worker", name="worker-6", at="10.0.0.16"))
            drained = await client.cluster.drain("worker-6", wait=True)
            assert isinstance(drained, virtax.Worker) and drained.membership == "drained"
            async with await client.cluster.events(after=0, follow=False, node="worker-6") as events:
                told = [event async for event in events]
            assert [type(one) for one in told][:1] == [virtax.NodeJoined]
            assert any(isinstance(one, virtax.NodeMembership) and one.to == "drained" for one in told)
            assert await client.cluster.leave("worker-6") == "worker-6"

    asyncio.run(run())


def test_following(control: str) -> None:
    from virtax._sync._following import Following

    with virtax.Client(control, proof="vk_test") as client:
        with Following(client._wire) as following:
            following.node = "worker-4"
            client.cluster.join(virtax.Learner(kind="worker", name="worker-3", at="10.0.0.13"))
            client.cluster.join(virtax.Learner(kind="worker", name="worker-4", at="10.0.0.14"))
            joined = following.next()
            assert isinstance(joined, virtax.NodeJoined) and joined.node == "worker-4"
            assert following.last == joined.at
            assert following._events is not None
            following._events.close()
            client.cluster.drain("worker-4")
            assert following.next() is None
            told = following.next()
            assert isinstance(told, virtax.NodeMembership) and told.node == "worker-4" and told.to == "draining"
        for name in ("worker-3", "worker-4"):
            client.cluster.drain(name, wait=True)
            client.cluster.leave(name)


def test_read_what_the_fake_never_says() -> None:
    from google.protobuf.timestamp_pb2 import Timestamp

    from virtax._convert import decode
    from virtax._proto.virtax.cluster import cluster_pb2 as model_pb2
    from virtax._proto.virtax.control import cluster_pb2
    from virtax._proto.virtax.machine import machine_pb2
    from virtax._types.cluster import read_event, read_member

    version = cluster_pb2.VersionAnswer(build="b1", differing=["worker-2"], rules=7)
    raised = getattr(version, "raise")
    raised.to = 8
    raised.waits_for.add(node="worker-2").applies.to = 7
    read = decode(virtax.VersionAnswer, version)
    assert read.rules == 7 and read.raise_ is not None and read.raise_.to == 8 and read.raise_.due is None
    (waits,) = read.raise_.waits_for
    assert waits.node == "worker-2" and waits.applies == virtax.Applies(from_=virtax.Rules(0), to=virtax.Rules(7))

    member = model_pb2.Member(membership=model_pb2.MEMBERSHIP_DRAINING, health=model_pb2.HEALTH_DEAD, held="no room")
    member.node.worker.name = "worker-9"
    member.overcommit.disabled = True
    member.endpoint.links.add(link="eth1", up=True)
    worker = read_member(member)
    assert isinstance(worker, virtax.Worker)
    assert worker.overcommit == "disabled" and worker.membership == "draining" and worker.health == "dead"
    assert worker.held == "no room" and worker.endpoint is not None and worker.endpoint.links[0].up
    assert worker.cpus is None and worker.has is None and worker.placement == "included"

    event = cluster_pb2.Event(at=5, time=Timestamp(seconds=60))
    event.machine_phase.machine = "mch_1"
    event.machine_phase.to = machine_pb2.PHASE_RUNNING
    match read_event(event):
        case virtax.MachinePhase(machine="mch_1", from_="stopped", to="running", at=5, time=time):
            assert time.year == 1970
        case other:
            raise AssertionError(other)
    event.changed.of = cluster_pb2.Changed.OF_NODE
    event.changed.id = "worker-9"
    event.changed.gone = True
    match read_event(event):
        case virtax.Changed(of="node", id="worker-9", gone=True):
            pass
        case other:
            raise AssertionError(other)
    assert isinstance(read_event(cluster_pb2.Event(at=6)), virtax.UnknownEvent)


def test_a_drain_waited_on_ends_when_the_worker_is_undrained_meanwhile() -> None:
    from virtax._proto.virtax.cluster import cluster_pb2 as cluster_model
    from virtax._proto.virtax.control import cluster_pb2

    from .fake import serving

    def member(membership: int) -> cluster_model.Member:
        one = cluster_model.Member(membership=membership)  # type: ignore[arg-type]
        one.node.worker.name = "worker-1"
        one.node.worker.at = "10.0.0.1"
        return one

    with serving() as (fake, at), virtax.Client(at) as client:
        fake.answer("virtax.control.cluster.Cluster/Drain", member(cluster_model.MEMBERSHIP_DRAINING))
        draining = cluster_pb2.NodeAnswer(member=member(cluster_model.MEMBERSHIP_DRAINING))
        undrained = cluster_pb2.NodeAnswer(member=member(cluster_model.MEMBERSHIP_SERVING))
        fake.answer("virtax.control.cluster.Cluster/Node", draining, undrained)
        ended = client.cluster.drain("worker-1", wait=True)
        assert isinstance(ended, virtax.Worker) and ended.membership == "serving"


def test_a_drain_waited_on_does_not_end_on_serving_before_a_read_has_shown_it_draining() -> None:
    from virtax._proto.virtax.cluster import cluster_pb2 as cluster_model
    from virtax._proto.virtax.control import cluster_pb2

    from .fake import serving

    def member(membership: int) -> cluster_pb2.NodeAnswer:
        one = cluster_model.Member(membership=membership)  # type: ignore[arg-type]
        one.node.worker.name = "worker-1"
        one.node.worker.at = "10.0.0.1"
        return cluster_pb2.NodeAnswer(member=one)

    with serving() as (fake, at), virtax.Client(at) as client:
        fake.answer("virtax.control.cluster.Cluster/Drain", member(cluster_model.MEMBERSHIP_DRAINING).member)
        # The first read is answered by a control node that has not applied the drain yet.
        fake.answer(
            "virtax.control.cluster.Cluster/Node",
            member(cluster_model.MEMBERSHIP_SERVING),
            member(cluster_model.MEMBERSHIP_DRAINING),
            member(cluster_model.MEMBERSHIP_DRAINED),
        )
        ended = client.cluster.drain("worker-1", wait=True)
        assert isinstance(ended, virtax.Worker) and ended.membership == "drained"
        assert len(fake.called("virtax.control.cluster.Cluster/Node")) == 3

"""The cluster itself: client.cluster."""

from __future__ import annotations

from virtax import _given
from virtax._common import ref
from virtax._convert import decode, encode
from virtax._ids import MachineId, NodeName
from virtax._proto.virtax.cluster import cluster_pb2 as model_pb2
from virtax._proto.virtax.control import cluster_pb2
from virtax._types.cluster import (
    Applies,
    Control,
    Event,
    Ingress,
    Learner,
    Member,
    Node,
    NodesAnswer,
    PoolAnswer,
    Totals,
    VersionAnswer,
    Worker,
    read_control,
    read_event,
    read_member,
    read_node,
    read_nodes,
)

from ._following import READ_EVERY, AsyncFollowing
from ._wire import AsyncStream, AsyncWire, Method

_CLUSTER = "virtax.control.cluster.Cluster"
JOIN = Method(_CLUSTER, "Join", cluster_pb2.JoinRequest, model_pb2.Member)
DRAIN = Method(_CLUSTER, "Drain", cluster_pb2.DrainRequest, model_pb2.Member)
EXCLUDE = Method(_CLUSTER, "Exclude", cluster_pb2.ExcludeRequest, model_pb2.Member)
INCLUDE = Method(_CLUSTER, "Include", cluster_pb2.IncludeRequest, model_pb2.Member)
LEAVE = Method(_CLUSTER, "Leave", cluster_pb2.LeaveRequest, cluster_pb2.LeaveAnswer)
NODES = Method(_CLUSTER, "Nodes", cluster_pb2.NodesRequest, cluster_pb2.NodesAnswer)
NODE = Method(_CLUSTER, "Node", cluster_pb2.NodeRequest, cluster_pb2.NodeAnswer)
UNDRAIN = Method(_CLUSTER, "Undrain", cluster_pb2.UndrainRequest, model_pb2.Member)
LEADERSHIP = Method(_CLUSTER, "Leadership", cluster_pb2.LeadershipRequest, cluster_pb2.LeadershipAnswer)
EVENTS = Method(_CLUSTER, "Events", cluster_pb2.EventsRequest, cluster_pb2.Event)
VERSION = Method(_CLUSTER, "Version", cluster_pb2.VersionRequest, cluster_pb2.VersionAnswer)
POOL = Method(_CLUSTER, "Pool", cluster_pb2.PoolRequest, cluster_pb2.PoolAnswer)
TOTALS = Method(_CLUSTER, "Totals", cluster_pb2.TotalsRequest, cluster_pb2.Totals)

NodeRef = Control | Worker | Ingress | str
"""A node, as the SDK gave it or by its name."""


def node_name(node: NodeRef, field: str) -> str:
    """The name of NODE, given as its name or as the node itself as the SDK gave it."""
    if isinstance(node, str):
        return node
    found = getattr(node, "name", None)
    if not isinstance(found, str):
        raise TypeError(f"{field} must be a node's name or a node the SDK gave, not {node!r}")
    return found


class AsyncCluster:
    """The cluster itself: its nodes, its leader, its events, the rules and build it runs, and what it has."""

    def __init__(self, wire: AsyncWire) -> None:
        self._wire = wire

    async def join(self, node: Learner, *, applies: Applies | None = None) -> Member:
        """Proposes that NODE becomes a member that learns; from then on the leader sends it every change. A node
        whose build cannot apply the agreed rules is not made a member, nor one under the name of a control node; a
        join under the name of a member already there answers that member as it is.

        `applies` is the rules the node's build can apply; when not given, what the node itself has said to the
        control nodes before it asked, and the first rules only when it has said nothing."""
        if not isinstance(node, Learner):
            raise TypeError(f"node must be a virtax.Learner, not {node!r}")
        request = cluster_pb2.JoinRequest()
        joining: model_pb2.Worker | model_pb2.Ingress
        if node.kind == "worker":
            joining = request.node.worker
        elif node.kind == "ingress":
            joining = request.node.ingress
        else:
            raise ValueError(f"node.kind: {node.kind!r} is not one of 'worker', 'ingress'")
        joining.name = _given.text("node.name", node.name)
        joining.at = _given.text("node.at", node.at)
        if applies is not None:
            encode(request.applies, applies, "applies.")
        return read_member(await self._wire.unary(JOIN, request))

    async def drain(self, node: NodeRef, *, wait: bool = False) -> Member:
        """Proposes that the worker is draining: it takes no new machines, and the leader has every machine that runs
        or is paused on it moved to another worker, a few at a time. It is drained when no machine is on it any more.
        A machine that no other worker covers stays where it is, running, and says why in its waiting; the worker
        stays draining until such machines are stopped, removed or moved.

        Given `wait=True` it answers once the worker is drained, with the worker as it is then; or, when someone has
        meanwhile undrained it, with the worker serving again, as a wait on a machine ends when someone has asked for
        something else of it. It follows the node's events from before the call is made and reads the node at each,
        and every three seconds beside them, with no time limit of its own; giving the wait up gives up only the wait,
        never the drain. A read that shows the worker serving ends the wait only once a read in it has shown the
        worker draining: before, it may be answered by a control node that has not applied the drain yet."""
        request = cluster_pb2.DrainRequest(node=node_name(node, "node"))
        if not wait:
            return read_member(await self._wire.unary(DRAIN, request))
        async with AsyncFollowing(self._wire, node=request.node) as following:
            await self._wire.unary(DRAIN, request)
            seen_draining = False
            while True:
                now = await self._member(request.node)
                if not isinstance(now, Worker) or now.membership == "drained":
                    return now
                if now.membership == "serving" and seen_draining:
                    return now
                seen_draining = seen_draining or now.membership == "draining"
                await following.next(READ_EVERY)

    async def exclude(self, node: NodeRef) -> Member:
        """Proposes that placement no longer picks the worker for a machine, whether new, waking or moving; the
        machines it has stay on it and go on running."""
        request = cluster_pb2.ExcludeRequest(node=node_name(node, "node"))
        return read_member(await self._wire.unary(EXCLUDE, request))

    async def include(self, node: NodeRef) -> Member:
        """Proposes that placement may pick the worker again."""
        request = cluster_pb2.IncludeRequest(node=node_name(node, "node"))
        return read_member(await self._wire.unary(INCLUDE, request))

    async def leave(self, node: NodeRef) -> NodeName:
        """Proposes that a drained worker, or an ingress node as it is, is no longer a member. The connections through
        an ingress node that leaves are cut, and the addresses it held are held by no node until another node's
        configuration names them. Answers the name of the node that left."""
        answer = await self._wire.unary(LEAVE, cluster_pb2.LeaveRequest(node=node_name(node, "node")))
        return NodeName(answer.left)

    async def nodes(self) -> NodesAnswer:
        """The control nodes and every member, as this node's repository has them, and which control node leads
        now."""
        return read_nodes(await self._wire.unary(NODES, cluster_pb2.NodesRequest()))

    async def _member(self, node: str) -> Member:
        """The member NODE names, as a drain reads it: a control node it cannot be, Drain having refused one."""
        answer = await self._wire.unary(NODE, cluster_pb2.NodeRequest(node=node))
        return read_member(answer.member)

    async def node(self, node: NodeRef) -> Node:
        """One node, a control node or a member."""
        return read_node(await self._wire.unary(NODE, cluster_pb2.NodeRequest(node=node_name(node, "node"))))

    async def undrain(self, node: NodeRef) -> Member:
        """Proposes that a draining or a drained worker serves again and takes new machines; the machines that have
        moved off it stay where they are."""
        request = cluster_pb2.UndrainRequest(node=node_name(node, "node"))
        return read_member(await self._wire.unary(UNDRAIN, request))

    async def leadership(self) -> AsyncStream[Control]:
        """The leader now, then each new leader as it is elected."""
        return await self._wire.stream(LEADERSHIP, cluster_pb2.LeadershipRequest(), lambda m: read_control(m.leader))

    async def events(
        self,
        *,
        after: int | None = None,
        follow: bool | None = None,
        machine: MachineId | str | None = None,
        node: NodeRef | None = None,
    ) -> AsyncStream[Event]:
        """What happens in the cluster, in order: what has happened since `after`, and then, unless it is told not to
        follow (it follows unless told), each thing as it happens. Without `after` it starts from now. Only what is
        about one machine or one node, when one is given."""
        request = cluster_pb2.EventsRequest()
        if after is not None:
            request.after = _given.uint64("after", after)
        if follow is not None:
            request.follow = _given.flag("follow", follow)
        if machine is not None:
            request.machine = ref(machine, "machine")
        if node is not None:
            request.node = node_name(node, "node")
        return await self._wire.stream(EVENTS, request, read_event)

    async def version(self) -> VersionAnswer:
        """The build of the control node that answers, so that a caller can record what it talked to and tell when
        the cluster has changed under it; and the rules the cluster applies changes by, with what holds a raise
        back."""
        return decode(VersionAnswer, await self._wire.unary(VERSION, cluster_pb2.VersionRequest()))

    async def pool(self) -> PoolAnswer:
        """Every volume of the pool in the order of their names, with how much of it is used and handed out and by
        which worker, as this node's repository has it; the workers' own disks are told with each worker."""
        return decode(PoolAnswer, await self._wire.unary(POOL, cluster_pb2.PoolRequest()))

    async def totals(self) -> Totals:
        """What the cluster as a whole has and uses, added up from this node's repository."""
        return decode(Totals, await self._wire.unary(TOTALS, cluster_pb2.TotalsRequest()))

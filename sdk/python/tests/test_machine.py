from __future__ import annotations

import asyncio
import builtins
from datetime import timedelta

import pytest

import virtax


def network(client: virtax.Client) -> str:
    """A network of the machine's own."""
    return client.network.create().id


def made(client: virtax.Client, **options: object) -> virtax.Placed:
    machine: virtax.Placed = client.machine.create(client.image.oci("docker.io/library/nginx:1.27"), **options)  # type: ignore[call-overload]
    return machine


def test_create_sized_get_list_update(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        image = client.image.oci("docker.io/library/nginx:1.27")
        assert image.says is not None and image.says.command == ("/usr/bin/nginx",)
        machine = client.machine.create(
            image,
            memory=2 * virtax.GiB,
            command=["/bin/sh"],
            env={"A": "b"},
            when_it_ends="restart",
            services=[virtax.UsesService(service="metrics", config={"every": 5})],
            name="web",
            labels={"tier": "front"},
            tags=["t"],
        )
        assert machine.shape.cpus == 1 and machine.shape.memory == 2 * virtax.GiB
        assert machine.shape.kind == "oci" and machine.phase == "running" and machine.wanted == "running"
        assert machine.needs == virtax.Needs(architecture="x86-64", interrupt_controller=None)
        match machine.shape.devices:
            case (virtax.BlockDevice(name="boot", disk=disk),):
                assert disk == image.disk
            case other:
                raise AssertionError(other)
        assert machine.inside is not None
        assert machine.inside.command == ("/bin/sh",) and machine.inside.env == {"A": "b"}
        assert machine.inside.when_it_ends == "restart"
        assert machine.inside.services == (virtax.UsesService(service="metrics", config={"every": 5}),)
        assert machine.name == "web" and machine.labels == {"tier": "front"} and machine.tags == ("t",)

        default = made(client)
        assert (default.shape.cpus, default.shape.memory) == (1, virtax.GiB)
        assert made(client, cpus=2).shape.memory == virtax.GiB

        assert client.machine.get(machine) == machine
        assert [one.id for one in client.machine.list(labels={"tier": "front"})] == [machine.id]
        assert machine.id in [one.id for one in client.machine.list(phase="running", kind="oci")]
        assert client.machine.list(kind="efi") == [] or all(
            one.shape.kind == "efi" for one in client.machine.list(kind="efi")
        )
        assert client.machine.update(machine, name="web2").name == "web2"

        try:
            client.machine.get("mch_nothere")
        except virtax.Missing as error:
            assert isinstance(error.failure, virtax.NoSuchMachine)
        else:
            raise AssertionError("not refused")


def test_create_refuses_what_it_cannot_send(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        start = virtax.FromOci(disk="dsk_x")
        with pytest.raises(TypeError, match="cpus"):
            client.machine.create(start, cpus=1.0)  # type: ignore[call-overload]
        with pytest.raises(ValueError, match="memory"):
            client.machine.create(start, memory=-1)
        with pytest.raises(TypeError, match="point"):
            client.machine.create(virtax.FromPoint(point="pnt_x", disk="dsk_x"), cpus=2)
        with pytest.raises(TypeError, match="efi"):
            client.machine.create(virtax.FromEfi(disk="dsk_x"), command=["x"])


def test_efi(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        start = client.image.efi("https://example.com/os.raw")
        machine = client.machine.create(start, cpus=2)
        assert machine.shape.kind == "efi" and machine.inside is None and machine.shape.cpus == 2


def test_lifecycle(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        machine = made(client)
        assert client.machine.pause(machine) == virtax.Wanted(machine=machine.id, wanted="paused", gently=None)
        try:
            client.machine.pause(machine)
        except virtax.Conflict as error:
            match error.failure:
                case virtax.WrongPhase(phase=phase):
                    assert phase == "paused"
                case other:
                    raise AssertionError(other) from None
        else:
            raise AssertionError("not refused")
        assert client.machine.resume(machine).wanted == "running"
        assert client.machine.hibernate(machine).wanted == "hibernated"
        assert client.machine.get(machine).on is None
        assert client.machine.wake(machine).wanted == "running"
        assert client.machine.stop(machine, force=True, grace=timedelta(seconds=3)).wanted == "stopped"
        assert client.machine.start(machine).wanted == "running"
        with pytest.raises(ValueError, match="grace"):
            client.machine.stop(machine, grace=timedelta(milliseconds=1500))


def test_move_moving_resize(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        machine = made(client, most=virtax.MostGiven(cpus=4, memory=4 * virtax.GiB))
        moved = client.machine.move(machine, to="worker-2", held_still_at_most=timedelta(milliseconds=50))
        assert moved.on == "worker-2"
        try:
            list(client.machine.moving(machine))
        except virtax.Conflict as error:
            assert isinstance(error.failure, virtax.NotMoving)
        else:
            raise AssertionError("not refused")
        assert client.machine.resize(machine, cpus=2).shape.cpus == 2
        assert client.machine.add_cpu(machine).shape.cpus == 3
        assert client.machine.remove_cpu(machine, 2).shape.cpus == 1
        assert client.machine.add_memory(machine, virtax.GiB).shape.memory == 2 * virtax.GiB
        assert client.machine.remove_memory(machine, virtax.GiB).shape.memory == virtax.GiB
        with pytest.raises(ValueError, match="cpus"):
            client.machine.remove_cpu(machine, 5)
        try:
            client.machine.resize(machine, cpus=8)
        except virtax.Invalid as error:
            match error.failure:
                case virtax.OverMost(most=most):
                    assert most == virtax.Most(cpus=4, memory=4 * virtax.GiB)
                case other:
                    raise AssertionError(other) from None
        else:
            raise AssertionError("not refused")


def test_devices(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        machine = made(client)
        net = network(client)
        extra = client.disk.create(virtax.GiB, wait=True)
        other = client.disk.create(virtax.GiB, wait=True)
        after = client.machine.add_block(machine, disk=extra, mount_at="/data")
        assert virtax.BlockDevice(name="block0", disk=extra.id, mount_at="/data") in after.shape.devices
        after = client.machine.add_device(machine, virtax.BlockDevice(disk=other.id))
        assert "block1" in [one.name for one in after.shape.devices]
        rules = (
            virtax.Rule(
                action="allow", to="10.0.0.0/8", protocol="tcp", ports=(443, virtax.PortRange(from_=8000, to=8080))
            ),
            virtax.Rule(action="deny", to="0.0.0.0/0"),
        )
        after = client.machine.add_net(machine, network=net, egress=rules, names=["db"])
        nets = [one for one in after.shape.devices if isinstance(one, virtax.NetDevice)]
        assert [(one.name, one.network, one.egress, one.names) for one in nets] == [("net0", net, rules, ("db",))]
        assert nets[0].address is not None
        after = client.machine.plug(machine, virtax.NetDevice(name="own", network=net))
        assert "own" in [one.name for one in after.shape.devices]
        after = client.machine.egress(machine, "own", False)
        assert [
            one.egress for one in after.shape.devices if isinstance(one, virtax.NetDevice) and one.name == "own"
        ] == [False]
        after = client.machine.names(machine, "own", ["api", "api.internal"])
        assert [
            one.names for one in after.shape.devices if isinstance(one, virtax.NetDevice) and one.name == "own"
        ] == [("api", "api.internal")]
        after = client.machine.unplug(machine, "own")
        assert "own" not in [one.name for one in after.shape.devices]
        try:
            client.machine.unplug(machine, "nothere")
        except virtax.Missing as error:
            assert error.failure == virtax.NoSuchDevice(name="nothere")
        else:
            raise AssertionError("not refused")
        with pytest.raises(TypeError, match=r"device\.name"):
            client.machine.plug(machine, virtax.BlockDevice(disk=other.id))
        with pytest.raises(ValueError, match="ports"):
            client.machine.egress(machine, "net0", [virtax.Rule(action="allow", to="x", ports=(1 << 33,))])


def test_capture(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        machine = made(client)
        point = client.machine.capture(machine, name="snap")
        assert point.of == machine.id and point.name == "snap"
        ready = client.machine.capture(machine, wait=True)
        assert ready.ready and ready.failed is None
        assert [one.name for one in ready.disks] == ["boot"]


def test_console(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        machine = made(client)
        with client.machine.console(machine) as console:
            assert next(console) == virtax.Chunk(bytes=b"login: ")
            console.send(virtax.Chunk(bytes=b"root\n"))
            assert next(console).bytes == b"root\n"
            console.end()


def test_remove(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        machine = made(client)
        boot = machine.shape.devices[0]
        assert isinstance(boot, virtax.BlockDevice)
        try:
            client.machine.remove(machine)
        except virtax.Conflict as error:
            assert isinstance(error.failure, virtax.WrongPhase)
        else:
            raise AssertionError("not refused")
        client.machine.stop(machine)
        assert client.machine.remove(machine) == virtax.RemovedMachine(
            removed=machine.id, left=(virtax.DiskId(boot.disk),)
        )
        assert client.disk.get(boot.disk).id == boot.disk

        machine = made(client)
        extra = client.disk.create(virtax.GiB, wait=True)
        client.machine.add_block(machine, disk=extra)
        boot = machine.shape.devices[0]
        assert isinstance(boot, virtax.BlockDevice)
        client.machine.stop(machine)
        answer = client.machine.remove(machine, disks="boot")
        assert answer == virtax.RemovedWithDisks(
            removed=machine.id, disks=(virtax.DiskId(boot.disk),), left=(extra.id,)
        )
        try:
            client.disk.get(boot.disk)
        except virtax.Missing as error:
            assert isinstance(error.failure, virtax.NoSuchDisk)
        else:
            raise AssertionError("not removed")

        machine = made(client)
        extra = client.disk.create(virtax.GiB, wait=True)
        client.machine.add_block(machine, disk=extra)
        client.machine.stop(machine)
        answer = client.machine.remove(machine, disks="all")
        assert answer.left == () and len(answer.disks) == 2


def test_asyncio(control: str) -> None:
    async def run() -> None:
        async with virtax.AsyncClient(control, proof="vk_test") as client:
            start = await client.image.oci("docker.io/library/redis:7")
            machine = await client.machine.create(start, cpus=2, most=virtax.MostGiven(cpus=4))
            assert (await client.machine.get(machine.id)).shape.cpus == 2
            assert (await client.machine.add_cpu(machine)).shape.cpus == 3
            assert (await client.machine.pause(machine)).wanted == "paused"
            console = await client.machine.console(machine)
            async with console:
                assert (await console.__anext__()).bytes == b"login: "
            try:
                async with await client.machine.moving(machine) as progress:
                    async for _ in progress:
                        pass
            except virtax.Conflict as error:
                assert isinstance(error.failure, virtax.NotMoving)
            else:
                raise AssertionError("not refused")

    asyncio.run(run())


def test_a_machine_of_more_than_64_processors_is_refused_and_nothing_is_made(control: str) -> None:
    with virtax.Client(control, proof="vk_test") as client:
        before = len(client.machine.list())
        for options in ({"cpus": 65}, {"cpus": 1, "most": virtax.MostGiven(cpus=128)}):
            with pytest.raises(virtax.Invalid) as refused:
                made(client, **options)
            asked = options.get("cpus") if "most" not in options else 128
            assert refused.value.failure == virtax.TooManyProcessors(cpus=asked), refused.value.failure  # type: ignore[arg-type]
        assert len(client.machine.list()) == before
        assert made(client, cpus=1, most=virtax.MostGiven(cpus=64)).shape.most is not None


def test_a_device_given_no_name_takes_a_name_no_other_device_has(control: str) -> None:
    """A device given no name where a machine is made takes the next free name of its kind among the names the caller
    gave the others and those given before it, in either order, blocks as nets."""
    with virtax.Client(control, proof="vk_test") as client:
        network = client.network.create().id

        def names(machine: virtax.Placed) -> builtins.list[str | None]:
            return [one.name for one in machine.shape.devices if isinstance(one, virtax.NetDevice)]

        named, unnamed = virtax.NetDevice(network=network, name="net1"), virtax.NetDevice(network=network)
        assert names(made(client, devices=[named, unnamed])) == ["net1", "net0"]
        given = virtax.NetDevice(network=network, name="net0")
        assert names(made(client, devices=[unnamed, given])) == ["net1", "net0"]
        assert names(made(client, devices=[unnamed, unnamed])) == ["net0", "net1"]
        disk, other = client.disk.create(virtax.GiB).id, client.disk.create(virtax.GiB).id

        def blocks(machine: virtax.Placed) -> builtins.list[str | None]:
            return [
                one.name for one in machine.shape.devices if isinstance(one, virtax.BlockDevice) and one.name != "boot"
            ]

        # Blocks are named as nets are: the rule is kind-blind.
        unnamed_block = virtax.BlockDevice(disk=disk)
        named_block = virtax.BlockDevice(disk=other, name="block1")
        assert blocks(made(client, devices=[named_block, unnamed_block])) == ["block1", "block0"]


def test_a_machine_from_a_point_whose_net_was_given_no_name_takes_one_given_no_name(control: str) -> None:
    """A machine from a point lines its devices up with the point's by name: a net given no name is net0 there as it
    was on the machine the point was taken of, and nothing of the point is read for it."""
    with virtax.Client(control, proof="vk_test") as client:
        network = client.network.create().id
        source = made(client, devices=[virtax.NetDevice(network=network)])
        point = client.machine.capture(source, wait=True)
        resumed = client.machine.create(client.image.point(point.id), devices=[virtax.NetDevice(network=network)])
        assert [one.name for one in resumed.shape.devices if isinstance(one, virtax.NetDevice)] == ["net0"]

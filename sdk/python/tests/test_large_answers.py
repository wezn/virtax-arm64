from __future__ import annotations

import virtax


def test_a_list_past_64_mib_is_read_whole() -> None:
    """A list of every machine is one answer: one of thousands of machines is read whole, past what any default of
    gRPC reads, up to the gibibyte every client reads."""
    from virtax._proto.virtax.cluster import cluster_pb2
    from virtax._proto.virtax.control import machine_pb2
    from virtax._proto.virtax.machine import model_pb2

    from .fake import serving

    count = 3_000
    machines = []
    for index in range(count):
        one = cluster_pb2.Placed(id=f"mch_{index:020}", name="web", on="worker-1")
        one.shape.cpus = 1
        one.shape.memory = 1 << 30
        one.shape.kind = model_pb2.KIND_OCI
        one.labels["note"] = "x" * (24 << 10)
        machines.append(one)
    answer = machine_pb2.ListAnswer(machines=machines)
    assert answer.ByteSize() > 64 << 20
    with serving() as (fake, at), virtax.Client(at) as client:
        fake.answer("virtax.control.machine.Machine/List", answer)
        assert len(client.machine.list()) == count


def test_a_request_past_what_control_reads_is_exhausted() -> None:
    """Control's tonic refuses a request past what it reads with OUT_OF_RANGE, in these words: it is exhausted, as in
    every SDK (rules/grpc tooLong). The fake is gRPC's own server, which would refuse it with a status of its own, so
    it is told to say control's."""
    import grpc

    from .fake import Failing, serving

    with serving() as (fake, at), virtax.Client(at) as client:
        fake.answer(
            "virtax.control.machine.Machine/List",
            Failing(
                grpc.StatusCode.OUT_OF_RANGE,
                "Error, decoded message length too large: found 5242890 bytes, the limit is: 4194304 bytes",
            ),
        )
        try:
            client.machine.list()
        except virtax.Exhausted:
            pass
        else:
            raise AssertionError("a request past what control reads")

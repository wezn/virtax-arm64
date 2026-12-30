"""A failure read from what the API sent: the status's code for its class, its detail for which failure it is.

The detail is the one message of the standard google.rpc.Status in the grpc-status-details-bin trailer, named after the
failure (virtax.machine.NoSuchDisk) and holding its fields; one of init's, which control passes on under init's name
(virtax.init.NoSuchUser), is read as the same message of the control API. The words of the status are the failure's
reason, for a person, and are never read to tell one failure from another.
"""

from __future__ import annotations

import importlib
import pkgutil
from collections.abc import Iterable
from functools import cache
from typing import cast

import grpc
from google.protobuf import any_pb2, descriptor_pb2, descriptor_pool, message_factory
from google.protobuf.message import DecodeError, Message

from . import _convert
from ._failures import (
    CLASSES,
    Failure,
    NotInApi,
    TimedOut,
    Unrecognized,
    VirtaxError,
    by_name,
    raised,
)

CODES = {
    grpc.StatusCode.INVALID_ARGUMENT: "invalid",
    grpc.StatusCode.PERMISSION_DENIED: "forbidden",
    grpc.StatusCode.NOT_FOUND: "missing",
    grpc.StatusCode.FAILED_PRECONDITION: "conflict",
    grpc.StatusCode.RESOURCE_EXHAUSTED: "exhausted",
    # OUT_OF_RANGE is the library's own status for a message past what one side reads, whichever side
    # (rules/grpc tooLong).
    grpc.StatusCode.OUT_OF_RANGE: "exhausted",
    grpc.StatusCode.UNAVAILABLE: "unavailable",
}

DETAILS = "grpc-status-details-bin"


@cache
def _registered() -> descriptor_pool.DescriptorPool:
    import virtax._proto.virtax as generated

    for found in pkgutil.walk_packages(generated.__path__, generated.__name__ + "."):
        if found.name.endswith("_pb2"):
            importlib.import_module(found.name)
    return descriptor_pool.Default()


@cache
def _status_type() -> type[Message]:
    proto = descriptor_pb2.FileDescriptorProto(name="virtax_sdk_status.proto", package="virtax.sdk.status")
    proto.dependency.append("google/protobuf/any.proto")
    status = proto.message_type.add(name="Status")
    status.field.add(name="code", number=1, type=descriptor_pb2.FieldDescriptorProto.TYPE_INT32)
    status.field.add(name="message", number=2, type=descriptor_pb2.FieldDescriptorProto.TYPE_STRING)
    status.field.add(
        name="details",
        number=3,
        type=descriptor_pb2.FieldDescriptorProto.TYPE_MESSAGE,
        label=descriptor_pb2.FieldDescriptorProto.LABEL_REPEATED,
        type_name=".google.protobuf.Any",
    )
    pool = descriptor_pool.DescriptorPool()
    pool.AddSerializedFile(any_pb2.DESCRIPTOR.serialized_pb)
    pool.Add(proto)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName("virtax.sdk.status.Status"))


def detail(trailers: object) -> any_pb2.Any | None:
    """The first detail of the status in TRAILERS, the call's trailing metadata, when the API sent one."""
    for key, value in cast(Iterable[tuple[object, object]], trailers or ()):
        if key == DETAILS and isinstance(value, bytes):
            try:
                status = _status_type().FromString(value)
            except DecodeError:
                return None
            details = list(getattr(status, "details"))  # noqa: B009
            if details:
                return any_pb2.Any.FromString(details[0].SerializeToString())
    return None


def detail_name(found: any_pb2.Any | None) -> str | None:
    if found is None:
        return None
    return found.type_url[found.type_url.rfind("/") + 1 :]


def failure_of(code: grpc.StatusCode, reason: str, trailers: object) -> VirtaxError:
    """The exception of the class CODE gives, holding the failure the detail names."""
    found = detail(trailers)
    name = detail_name(found)
    if code == grpc.StatusCode.DEADLINE_EXCEEDED:
        return raised(TimedOut(), reason or "the call took longer than it was given")
    if code == grpc.StatusCode.UNIMPLEMENTED:
        return raised(NotInApi(), reason or "the API does not do this yet")
    family = CODES.get(code)
    known = by_name().get(name) if name is not None else None
    if known is not None and found is not None:
        failure = _decoded(known, name or "", found)
        if failure is not None:
            return raised(failure, reason)
    fields = _fields(name, found)
    error = CLASSES[family] if family is not None else CLASSES["unavailable"]
    return error(Unrecognized(name, fields), reason or (code.name.lower().replace("_", " ") if code else ""))


@cache
def _cluster_types() -> descriptor_pool.DescriptorPool:
    """The two failures of how nodes agree that the control API passes on, declared here: the package carries nothing
    else of how a node keeps or agrees the cluster's state."""
    proto = descriptor_pb2.FileDescriptorProto(name="virtax_sdk_nodes.proto", package="virtax.cluster")
    proto.message_type.add(name="NoLeader")
    unknown = proto.message_type.add(name="OutcomeUnknown")
    unknown.field.add(name="why", number=1, type=descriptor_pb2.FieldDescriptorProto.TYPE_STRING)
    pool = descriptor_pool.DescriptorPool()
    pool.Add(proto)
    return pool


def _message_type(name: str) -> type[Message] | None:
    if name in ("virtax.cluster.NoLeader", "virtax.cluster.OutcomeUnknown"):
        return message_factory.GetMessageClass(_cluster_types().FindMessageTypeByName(name))
    pool = _registered()
    for candidate in (name, "virtax.control.inside." + name.removeprefix("virtax.init.")):
        try:
            return message_factory.GetMessageClass(pool.FindMessageTypeByName(candidate))
        except KeyError:
            continue
    return None


def _decoded(known: type[Failure], name: str, found: any_pb2.Any) -> Failure | None:
    message_type = _message_type(name)
    if message_type is None:
        return known() if not _has_fields(known) else None
    try:
        message = message_type.FromString(found.value)
    except DecodeError:
        return None
    return _convert.decode(known, message)


def _has_fields(known: type[Failure]) -> bool:
    import dataclasses

    return bool(dataclasses.fields(known)) if dataclasses.is_dataclass(known) else False


def _fields(name: str | None, found: any_pb2.Any | None) -> dict[str, object]:
    if name is None or found is None:
        return {}
    message_type = _message_type(name)
    if message_type is None:
        return {}
    try:
        message = message_type.FromString(found.value)
    except DecodeError:
        return {}
    return {field.name: value for field, value in message.ListFields()}

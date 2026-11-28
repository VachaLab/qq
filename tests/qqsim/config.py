"""
Configuration of a simulated cluster: servers, queues, nodes and timing.

A configuration is plain data. It can be built in Python or loaded from a TOML file
with the same structure (see `ClusterConfig.from_dict`).
"""

from dataclasses import dataclass, field, fields
from typing import TYPE_CHECKING, Any, Self

if TYPE_CHECKING:
    from pathlib import Path

# resources a node can have, besides boolean properties
NODE_SIZE_RESOURCES = (
    "mem",
    "gpu_mem",
    "scratch_local",
    "scratch_ssd",
    "scratch_shared",
)


@dataclass
class NodeConfig:
    """A compute node."""

    name: str
    ncpus: int = 8
    mem: str = "32gb"
    ngpus: int = 0
    gpu_mem: str | None = None
    scratch_local: str | None = "100gb"
    scratch_ssd: str | None = None
    scratch_shared: str | None = None
    # boolean node properties, reported as `resources_available.<property> = True`
    properties: list[str] = field(default_factory=list)
    # if set, only jobs from this queue can run on the node
    queue: str | None = None
    # PBS node state: free, down, offline
    state: str = "free"
    comment: str | None = None


@dataclass
class QueueConfig:
    """A queue of a batch server."""

    name: str
    # "execution" or "route"
    kind: str = "execution"
    priority: int | None = None
    enabled: bool = True
    started: bool = True
    # default resources, reported as `resources_default.<name> = <value>`
    defaults: dict[str, str] = field(default_factory=dict)
    max_walltime: str | None = None
    max_nodes: int | None = None
    # access control lists; `None` disables the list
    acl_users: list[str] | None = None
    acl_groups: list[str] | None = None
    acl_hosts: list[str] | None = None
    # destination queues of a route queue, tried in order
    destinations: list[str] = field(default_factory=list)
    from_route_only: bool = False
    comment: str | None = None


@dataclass
class ServerConfig:
    """A batch server with its queues and nodes."""

    name: str
    queues: list[QueueConfig]
    nodes: list[NodeConfig]
    default_queue: str
    # nodes are reachable as `<node>.<domain>`
    domain: str = "qqsim"


@dataclass
class Timing:
    """
    Delays (in seconds) of the simulated batch system.

    All delays are zero in the fast mode used by unit tests. The realistic mode
    makes jobs wait the way they do on a real cluster.
    """

    # minimal time a job spends queued before it can start
    queue_delay: float = 0.0
    # time between the job being marked as running and its script being started
    start_delay: float = 0.0
    # time between the script exiting and the job being completed
    end_delay: float = 0.0
    # time between SIGTERM and SIGKILL when a running job is killed
    kill_delay: float = 5.0

    @classmethod
    def fast(cls) -> Self:
        return cls()

    @classmethod
    def realistic(cls) -> Self:
        return cls(queue_delay=3.0, start_delay=2.0, end_delay=2.0, kill_delay=10.0)


@dataclass
class ClusterConfig:
    """A complete simulated cluster."""

    servers: list[ServerConfig]
    # batch system flavor; only "pbs" is supported for now
    kind: str = "pbs"
    # directories treated as shared storage (`df -l` fails for them)
    shared_roots: list[str] = field(default_factory=lambda: ["/"])
    # hosts reachable over ssh in addition to the nodes and the local machine
    extra_hosts: list[str] = field(default_factory=list)
    timing: Timing = field(default_factory=Timing.fast)

    @property
    def default_server(self) -> ServerConfig:
        return self.servers[0]

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Self:
        """
        Build a configuration from a dictionary, e.g. a parsed TOML file:

            kind = "pbs"
            shared_roots = ["/"]

            [timing]
            queue_delay = 3

            [[servers]]
            name = "pbs1.qqsim"
            default_queue = "default"

            [[servers.queues]]
            name = "default"
            max_walltime = "24:00:00"

            [[servers.nodes]]
            name = "node1"
            ncpus = 8
        """
        servers = [
            ServerConfig(
                name=s["name"],
                default_queue=s["default_queue"],
                domain=s.get("domain", "qqsim"),
                queues=[_build(QueueConfig, q) for q in s.get("queues", [])],
                nodes=[_build(NodeConfig, n) for n in s.get("nodes", [])],
            )
            for s in data["servers"]
        ]
        return cls(
            servers=servers,
            kind=data.get("kind", "pbs"),
            shared_roots=data.get("shared_roots", ["/"]),
            extra_hosts=data.get("extra_hosts", []),
            timing=_build(Timing, data.get("timing", {})),
        )

    @classmethod
    def from_toml(cls, path: Path) -> Self:
        import tomllib

        with path.open("rb") as f:
            return cls.from_dict(tomllib.load(f))


def _build[T](cls: type[T], data: dict[str, Any]) -> T:
    """Construct a dataclass from a dictionary, rejecting unknown keys."""
    known = {f.name for f in fields(cls)}  # ty: ignore[invalid-argument-type]
    if unknown := set(data) - known:
        raise ValueError(f"unknown {cls.__name__} keys: {', '.join(sorted(unknown))}")
    return cls(**data)


def default_pbs_cluster() -> ClusterConfig:
    """
    A small PBS cluster used by default.

    Server `pbs1.qqsim` has CPU nodes `node1` and `node2` and a GPU node `gpu1`, a routing
    queue `default` that sends jobs to `cpu`, and a `gpu` queue limited to the GPU node.
    Server `pbs2.qqsim` is a second server with one node, for tests of `--server`.
    `frontend.qqsim` is an additional host reachable over ssh.
    """
    return ClusterConfig(
        servers=[
            ServerConfig(
                name="pbs1.qqsim",
                default_queue="default",
                queues=[
                    QueueConfig(
                        name="default",
                        kind="route",
                        destinations=["cpu"],
                        comment="Routing queue",
                    ),
                    QueueConfig(
                        name="cpu",
                        priority=50,
                        max_walltime="168:00:00",
                        defaults={"walltime": "24:00:00"},
                        from_route_only=False,
                    ),
                    QueueConfig(
                        name="gpu",
                        priority=75,
                        max_walltime="48:00:00",
                        defaults={"walltime": "24:00:00"},
                    ),
                ],
                nodes=[
                    NodeConfig(name="node1", ncpus=8, mem="32gb", scratch_ssd="50gb"),
                    NodeConfig(name="node2", ncpus=8, mem="32gb", scratch_ssd="50gb"),
                    NodeConfig(
                        name="gpu1",
                        ncpus=16,
                        mem="64gb",
                        ngpus=2,
                        gpu_mem="16gb",
                        properties=["cuda"],
                        queue="gpu",
                    ),
                ],
            ),
            ServerConfig(
                name="pbs2.qqsim",
                default_queue="default",
                queues=[
                    QueueConfig(
                        name="default",
                        max_walltime="24:00:00",
                        defaults={"walltime": "12:00:00"},
                    )
                ],
                nodes=[NodeConfig(name="m1", ncpus=4, mem="16gb")],
            ),
        ],
        extra_hosts=["frontend.qqsim"],
    )

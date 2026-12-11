
# fault-harness

**An adversarial fault-injection and chaos-testing framework for infrastructure systems.**

`fault-harness` is designed to test the resilience of storage engines, streaming workers, replication pipelines, and distributed infrastructure by introducing controlled failures at external system boundaries.

It treats target applications as black-box processes and subjects them to deterministic and randomized failure scenarios.

## Run the WAL crash campaign

```sh
cargo run --locked -- wal-crash
```

This runs the published Rust WAL through seven cases using disposable
directories and real child-process kills. It verifies the durable prefix
after restart, repairs incomplete active tails, and checks that committed
corruption fails closed. The command prints a JSON report. It exits
nonzero when a worker, timeout, or recovery invariant fails.

Use `--timeout-ms N` to set the per-step timeout or `--worker PATH` to
run another WAL implementation. See the [scenarios and worker protocol](docs/fault-scenarios.md).

## Test a TCP interruption

The Rust library exposes `fault_harness::proxy::TcpProxy`. Start it with the source's socket address and point the test client at `proxy.local_addr()`. Both forwarding directions use the same loopback listener.

Call `proxy.set_available(false).await` to close active tunnels and close new sockets on accept without dialing the source. Call `proxy.set_available(true).await` to let the client reconnect. The outage applies to clients routed through the proxy. Call `proxy.shutdown().await` to stop the relay and close active tunnels.

```sh
cargo test --locked --test proxy
```

Process-level campaigns can run `fault_harness::proxy::run_stdio(upstream)` from a small Rust test helper. It prints its loopback address and reads `down`, `up`, and `quit` from standard input. Add the published `fault-harness` crate as a dev-dependency to build such a helper from a standalone checkout.

## Motivation

Infrastructure reliability cannot be established through successful execution alone.

Systems must also demonstrate correct behavior when:

- Connections become unavailable.
- Packets are dropped.
- Network latency increases.
- TCP connections reset unexpectedly.
- Processes terminate during active writes.
- Storage operations fail or stall.
- Memory and I/O resources become constrained.

`fault-harness` aims to reproduce these conditions and verify that applications recover without violating their correctness invariants.

## Planned capabilities

### Adversarial TCP proxy

A userspace proxy positioned between a worker and its external dependencies.

```text
        Database / Source
               |
               v
        Fault Injection Proxy
               |
               v
          Worker Process
               |
               v
          Destination
```

Capabilities:

- Bidirectional TCP forwarding.
- Configurable latency.
- Connection interruption.
- TCP resets.
- Bandwidth throttling.
- Byte-level forwarding stalls.
- Deterministic fault scheduling.
- Seeded randomized campaigns.

### Process fault injection

- Worker process supervision.
- Randomized SIGKILL.
- Controlled process termination.
- Restart orchestration.
- Repeated crash-recovery cycles.

### Linux system-level faults

- `tc netem` network impairment.
- `nftables` / firewall-based packet drops.
- cgroups v2 resource constraints.
- Memory pressure.
- I/O bandwidth restrictions.

Privileged operations will be isolated behind explicit Linux-specific drivers.

### Storage fault injection

- Partial writes.
- Short writes.
- Simulated ENOSPC.
- Synchronization delays.
- Torn-tail scenarios.
- Recovery testing.

### Integrity verification

Use BLAKE3 to compare expected source data against recovered destination data.

Validate:

- Missing records.
- Duplicate records.
- Incorrect ordering.
- Corrupted payloads.
- Incorrect resume offsets.
- Inconsistent recovery state.

## Campaign execution

```text
Start Target Worker
        |
        v
Start Proxy
        |
        v
Begin Data Transfer
        |
        v
Inject Network / Storage Fault
        |
        v
Terminate Worker
        |
        v
Restart Worker
        |
        v
Verify WAL Recovery
        |
        v
Verify Data Integrity
        |
        v
Record Campaign Result
```

## Deterministic testing

Every campaign should support reproducible configuration:

- Random seed.
- Fault type.
- Fault duration.
- Target endpoint.
- Failure probability.
- Process termination interval.
- Number of recovery iterations.

## Verification invariants

The harness will test:

1. Data integrity after recovery.
2. Correct ordering and deduplication.
3. Valid WAL recovery boundaries.
4. Correct checkpoint and resume behavior.
5. Bounded resource consumption.
6. Correct behavior under repeated interruptions.

## Intended targets

- wal-rs.
- wal-go.
- PostgreSQL CDC workers.
- MongoDB streaming workers.
- Replication engines.
- Distributed storage systems.
- Raft-based control planes.

## Development status

The deterministic WAL process-crash campaign is implemented. The TCP proxy supports connection interruption and restoration. Latency, traffic stalls, randomized campaigns, and system-level fault drivers are planned.

## License

Apache-2.0 OR MIT

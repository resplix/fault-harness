# WAL crash campaign

The harness starts a fresh worker in a disposable WAL directory for each
case. It waits for a declared barrier, kills and reaps that child, starts a
new process, and checks the durable watermark, next sequence, and exact
replayed record bytes. The harness can run the same cases against another
implementation of the worker protocol.

| Case | Confirmed records on restart |
| --- | --- |
| Before the second append | Record 0 |
| After append, before sync | Record 0. The complete second frame is still pending. |
| After sync, before acknowledgement | Records 0 and 1, despite observing only the first acknowledgement. |
| After the second acknowledgement | Records 0 and 1 |
| Incomplete header or payload in the active tail | Records 0 and 1. Recovery truncates the tail and commits record 2 on resume. |
| Corrupt payload in the confirmed prefix | Recovery rejects the log and leaves the damaged file intact. |

Torn writes and durable corruption are modeled by editing disposable WAL
files after the child exits. Process-kill cases leave the host and storage
running. Power-loss testing requires a separate storage harness.

## Worker protocol

Use `--worker PATH` to test another implementation. The harness launches
it as `PATH __wal-worker MODE DIRECTORY`. The directory starts empty and
belongs to this campaign. The protocol covers the direct child process,
and workers must keep stdout for protocol messages. Diagnostics go to
stderr. Each message is a newline-terminated JSON object with a maximum
size of 16 KiB.

Use the Rust WAL format and a 64-byte segment limit. The test payload for
sequence 0 is the ASCII string `checkpoint-000000`, followed by
`checkpoint-000001` and `checkpoint-000002` for sequences 1 and 2.

In `write` mode, write and sync sequence 0 and emit its acknowledgement.
Then run through all four barriers. Wait for the stdin line `continue`
after each barrier. At the selected barrier, the harness kills the worker.

```jsonl
{"event":"ack","sequence":0}
{"event":"barrier","phase":"before_append"}
{"event":"barrier","phase":"before_sync"}
{"event":"barrier","phase":"before_ack"}
{"event":"ack","sequence":1}
{"event":"barrier","phase":"after_ack"}
```

At `before_append`, sequence 1 has yet to be appended. At `before_sync`,
the frame has been fully appended. At `before_ack`, the commit is
durable. At `after_ack`, the worker has sent the acknowledgement.

In `replay` mode, reopen the log, emit one report, and exit successfully.
For committed corruption, emit `{"event":"corrupt"}` and exit successfully.
An unrelated worker error must exit nonzero. In `resume` mode, reopen,
append sequence 2, sync, and emit the same recovery report.

```json
{"event":"recovered","snapshot":{"durable_end":37,"next_sequence":1,"records":[{"sequence":0,"payload":[99,104,101,99,107,112,111,105,110,116,45,48,48,48,48,48,48]}]}}
```

Payloads are arrays of byte values. `durable_end` is a global exclusive
byte offset. `next_sequence` includes any complete frames that survive
outside the durable prefix. The recovered records list contains the
durable prefix in sequence order.

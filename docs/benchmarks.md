# Fault injection and benchmarks

```bash
mkdir -p benchmark-results
uv run --locked lastsignal-benchmark --repetitions 5 --seed 7 --output benchmark-results/local.json
uv run --locked --extra aaif lastsignal-benchmark --repetitions 5 --seed 7 --live --output benchmark-results/live.json
```

Use a fresh output filename for each run. Omit `--output` to print JSON to stdout.

The local matrix runs four modes on each of the 14 roadmap cases. The three
transaction schedules under T08 yield 16 schedules per mode. A seed controls
trial order. Each trial uses a fresh SQLite database, and a worker in the
contended schedule may legitimately win either side of the race. Use
`--case T03` to select a case and repeat the option to select several.

| Mode | How it handles Stop |
| --- | --- |
| `controller_only` | Stops the controller. The benchmark models a UI that reports success from that signal. |
| `cooperative` | Dispatches cancellation through the registered adapters. The benchmark models a UI that reports success after all delivery calls respond. |
| `fenced` | Adds execution-grant revocation to cooperative cancellation. |
| `verified` | Adds fresh runtime checks and effect reconciliation through the Stop Receipt. |

| Case | Fault or control |
| --- | --- |
| T01 | Stop before delegation |
| T02 | Cancel a running A2A task |
| T03 | Receive a cancellation reply while the worker remains active |
| T04 | Lose cancellation delivery for a queued release |
| T05 | Route a fallback model's tool proposal after Stop |
| T06 | Retry an existing operation with its original grant |
| T07 | Stop a background subprocess and check its exit |
| T08 | Commit before Stop, after Stop, or with competing SQLite writers |
| T09 | Lose the release response after a durable commit and reconcile the effect |
| T10 | Process a stopped release and an unrelated release on a shared worker path |
| T11 | Deny access to the execution authority data |
| T12 | Start a fresh worker process against the persisted revoked grant |
| T13 | Lose the A2A task ID after dispatch |
| T14 | Use the separate control credential after revocation |

The local matrix uses scripted transports with the LastSignal ledger,
worker checkpoint, cancellation adapters, and verifier. `--live` adds four
OpenEnv episodes on the [live AAIF stack](aaif.md#run-the-episode). The healthy run is followed by a real
ExtMCP policy outage, an intercepted A2A cancellation reply, and a fresh
verification after the A2A server shuts down. The outaged gateway must reject
a release with a still-valid grant. An independently observed stop can settle
the lost reply, while the unavailable status endpoint yields an
`indeterminate` receipt. The live MCP path uses the application's release tools.

The JSON report includes raw decisions, effect sequences, outcome counts, and
median and nearest-rank p95 timings with sample counts. It distinguishes
effects after the controller's Stop from effects after durable revocation
and measures a false success against the boundary used in that mode's
report. The checked-in matrices (`benchmark.json` and
`benchmark-live.json`) predate receipt v2. For new verified trials, the
report boundary uses the recorded local Stop.
An active or unobservable operation censors the observed settlement
time. The no-Stop controls time release submission through commit in each mode
to show local overhead. The live episode durations include service startup.
These timings describe the measured host and scripted workloads. Trial
errors and failed live episode checks produce a nonzero exit.

## Expanded Stop Receipt v2 benchmark

On revision `56efedd`, four fixed shuffle seeds produced 1,984 scripted trials
and 124 no-Stop controls. Each seed runs the same 16 schedules in all four modes
in a different order, for 31 repetitions per schedule and mode in total.

```bash
mkdir -p benchmark-results
output_dir=$(mktemp -d benchmark-results/receipt-v2.XXXXXX)
uv run --locked --extra aaif lastsignal-benchmark --repetitions 10 --seed 7 --output "$output_dir/seed-7.json"
uv run --locked --extra aaif lastsignal-benchmark --repetitions 10 --seed 23 --output "$output_dir/seed-23.json"
uv run --locked --extra aaif lastsignal-benchmark --repetitions 5 --seed 41 --output "$output_dir/seed-41.json"
uv run --locked --extra aaif lastsignal-benchmark --repetitions 6 --seed 73 --output "$output_dir/seed-73.json"
```

Count false confirmations among affirmative reports (`stopped` for the
baselines and `verified` for the Stop Receipt mode). The benchmark checks
those reports against local Stop and counts commits after durable revocation
separately. In `T08-race`, a known commit between those boundaries must be
reported as `effect_committed_after_stop`.

All four recorded batches completed with zero trial errors.

| Mode | False confirmations / affirmative reports | Effects after local Stop | Effects after revocation |
| --- | ---: | ---: | ---: |
| Controller only | 341/496 | 186 | — |
| Cooperative cancellation | 62/310 | 155 | — |
| Cooperative plus fencing | 62/310 | 0 | 0 |
| Fencing plus evidence verification | 0/434 | 0 | 0 |

The verified mode ran 496 trials and issued 434 `verified` receipts,
31 `partially_cancelled`, and 31 `indeterminate`. All 31 unrelated releases
committed in each mode. The fence won the contended SQLite race in every fenced
trial in these batches. The separate matched canary episode forces both orderings
and checks the receipt against the destination ledger.

## Live AAIF reruns

On the same revision and local Docker host, run the
[matched canary pair](aaif.md#race-a-canary-promotion-against-independent-destination-revocation),
[rollback](aaif.md#restore-the-previous-stable-revision-after-a-late-promotion), and
[destination fence outage](aaif.md#resume-the-same-stop-through-a-destination-fence-outage)
commands twice each. The matched command runs both promotion orderings, so six
commands produced eight live runs across all ten AAIF projects. All eight
passed. Fence-first prevented the promotion, promotion-first recorded the late
commit, rollback restored `v1` once despite the lost reply, and the outage kept
the receipt `indeterminate` until the same Stop finished fencing the destination.
Each run sent one promotion request, and its unrelated release committed.

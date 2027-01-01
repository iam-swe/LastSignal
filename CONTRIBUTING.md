# Contributing to LastSignal

Contributions are welcome. Please fork the repository, create a feature branch
and submit a pull request describing your changes and how you tested them.

Use Python 3.12 and `uv` from the repository root.

```bash
uv sync --locked --extra aaif
uv run --locked --extra aaif python -m unittest discover -s tests -v
```

The unit suite runs without Docker or the upstream executables. For changes to
the live stack, also run the [AAIF episode](docs/aaif.md#run-the-episode) and include
the scenario, the Stop Receipt verdict, and any failed checks in your report.
For benchmark changes, include the case IDs, seed, repetitions, and raw outcome
counts. Use `benchmark-results/` for new local reports.

Keep the cancellation request, acknowledgement, runtime observation, and
committed effect distinct in code and reports. Use ledger sequence numbers for
ordering assertions and explicit gates for race schedules.

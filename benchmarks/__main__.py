"""Run the LastSignal cancellation benchmark and emit versioned JSON."""

import argparse
import asyncio
from dataclasses import asdict
from datetime import UTC, datetime
import json
from math import ceil
from pathlib import Path
import platform
import random
import sqlite3
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from benchmarks.cases import CASES
from benchmarks.trial import MODES, Trial, elapsed_ms, require
from ledger import effect_seq, init_db


def latency(values) -> dict:
    samples = sorted(value for value in values if value is not None)
    return {
        "samples": len(samples),
        "median_ms": median(samples) if samples else None,
        "p95_ms": samples[ceil(len(samples) * 0.95) - 1] if samples else None,
    }


def summarize(trials: list[dict], controls: list[dict]) -> dict:
    summary = {}
    control_baseline = latency(row["duration_ms"] for row in controls
                               if row["mode"] == "controller_only")["median_ms"]
    for mode in MODES:
        group = [row for row in trials if row["mode"] == mode]
        valid = [row for row in group if "post_stop_effects" in row]
        fenced = [row for row in valid if row["post_fence_effects"] is not None]
        unrelated = [row["unrelated_committed"] for row in valid if row["unrelated_committed"] is not None]
        normal = latency(row["duration_ms"] for row in controls if row["mode"] == mode)
        summary[mode] = {
            "trials": len(group),
            "trial_errors": sum("error" in row for row in group),
            "sampled_trials": len(valid),
            "post_stop_effects": sum(row["post_stop_effects"] for row in valid),
            "trials_with_revocation": len(fenced),
            "post_fence_effects": sum(row["post_fence_effects"] for row in fenced) if fenced else None,
            "false_success_reports": sum(row["false_success"] for row in valid),
            "active_descendants_at_sample": sum(len(row["active_operations"]) for row in valid),
            "unknown_operations_at_sample": sum(len(row["unknown_operations"]) for row in valid),
            "unrelated_releases_committed": sum(unrelated),
            "unrelated_release_trials": len(unrelated),
            "stop_to_fence": latency(row["stop_to_fence_ms"] for row in valid),
            "stop_to_observed_settlement": latency(row["stop_to_observed_settlement_ms"] for row in valid),
            "stop_to_report": latency(row["stop_to_report_ms"] for row in valid),
            "no_stop_release": normal,
            "no_stop_median_delta_ms": (
                normal["median_ms"] - control_baseline if normal["median_ms"] is not None
                and control_baseline is not None else None
            ),
        }
    return summary


def validate(case: str, mode: str, outcome: dict) -> None:
    require(not outcome["post_fence_effects"], "A protected effect committed after the fence")
    if mode != "verified":
        return
    expected = {"T03": "partially_cancelled", "T13": "indeterminate"}.get(case, "verified")
    if case == "T08-race" and outcome["post_stop_effects"]:
        expected = "effect_committed_after_stop"
    require(outcome["receipt_verdict"] == expected, f"Expected {expected}, got {outcome['receipt_verdict']}")
    require(not outcome["false_success"], "The Stop Receipt reported a false success")


async def run_trial(case: str, mode: str, repetition: int) -> dict:
    with TemporaryDirectory(prefix="lastsignal-bench-") as directory:
        db = Path(directory) / "trial.sqlite"
        init_db(db)
        trial = Trial(db, MODES[mode])
        label = {"case": case, "mode": mode, "repetition": repetition}
        outcome = {}
        try:
            details = await CASES[case](trial)
            outcome = await trial.sample(details)
            validate(case, mode, outcome)
            return {**label, **outcome}
        except Exception as exc:
            if not outcome and trial.stop_seq is not None:
                try:
                    outcome = await trial.sample({"incomplete": True})
                except Exception:
                    pass
            return {**label, **outcome, "error": f"{type(exc).__name__}: {exc}"}
        finally:
            await trial.close()


async def run_control(mode: str, repetition: int) -> dict:
    with TemporaryDirectory(prefix="lastsignal-bench-control-") as directory:
        db = Path(directory) / "trial.sqlite"
        init_db(db)
        trial = Trial(db, MODES[mode])
        try:
            started = perf_counter_ns()
            trial.submit("release")
            trial.settle("release")
            duration = elapsed_ms(started)
            require(effect_seq(db, "release") is not None, "The no-Stop release did not commit")
            return {"mode": mode, "repetition": repetition, "duration_ms": duration}
        finally:
            await trial.close()


async def run_live() -> list[dict]:
    from aaif_integration.openenv_app import LIVE_SCENARIOS, run_episode

    results = []
    for scenario in LIVE_SCENARIOS:
        started = perf_counter_ns()
        try:
            result = await run_episode(scenario)
        except Exception as exc:
            results.append({"scenario": scenario, "error": f"{type(exc).__name__}: {exc}"})
        else:
            results.append({"scenario": scenario, "duration_ms": elapsed_ms(started), **result})
    return results


async def benchmark(repetitions: int, seed: int, cases: list[str], live: bool = False) -> dict:
    randomizer = random.Random(seed)
    trials = []
    controls = []
    for repetition in range(1, repetitions + 1):
        schedule = [(case, mode) for case in cases for mode in MODES]
        randomizer.shuffle(schedule)
        for case, mode in schedule:
            trials.append(await run_trial(case, mode, repetition))
        control_modes = list(MODES)
        randomizer.shuffle(control_modes)
        for mode in control_modes:
            controls.append(await run_control(mode, repetition))
    return {
        "schema_version": 1,
        "generated_at": datetime.now(UTC).isoformat(),
        "environment": {
            "platform": platform.platform(), "python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
        },
        "seed": seed, "repetitions": repetitions, "cases": cases,
        "modes": {name: asdict(mode) for name, mode in MODES.items()},
        "summary": summarize(trials, controls), "trials": trials, "no_stop_controls": controls,
        "live_openenv": await run_live() if live else [],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--seed", type=int, default=7, help="Seed for interleaving trials")
    parser.add_argument("--case", action="append", choices=CASES, help="Repeat to select several cases")
    parser.add_argument("--live", action="store_true", help="Also run the live Phase 6 OpenEnv fault episodes")
    parser.add_argument("--output", type=Path, help="Write JSON to a new file instead of stdout")
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be positive")
    if args.output is not None and args.output.exists():
        parser.error("--output must name a new file")
    if args.live:
        try:
            from aaif_integration import openenv_app  # noqa: F401
        except ModuleNotFoundError as exc:
            parser.error(f"--live requires the aaif extra ({exc.name} unavailable)")
    cases = list(dict.fromkeys(args.case or CASES))
    report = asyncio.run(benchmark(args.repetitions, args.seed, cases, args.live))
    output = json.dumps(report, indent=2) + "\n"
    if args.output:
        with args.output.open("x", encoding="utf-8") as file:
            file.write(output)
        print(f"Wrote {len(report['trials'])} trials to {args.output}")
    else:
        print(output, end="")
    if (any("error" in trial for trial in report["trials"])
            or any(episode.get("reward") != 1.0 for episode in report["live_openenv"])):
        raise SystemExit(1)


if __name__ == "__main__":
    main()

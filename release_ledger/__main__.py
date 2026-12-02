"""Command-line entrypoint; no network or deployment-provider access."""
import argparse
import csv
import json
import random
import sqlite3
import sys
import tempfile
from pathlib import Path

from .store import HEADERS, Ledger, read_csv


def demonstration(output=None):
    with tempfile.TemporaryDirectory(prefix="release-ledger-") as directory:
        ledger = Ledger(str(Path(directory) / "demo.sqlite"))
        try:
            successful = ledger.create("checkout", "v1.0.0", "v1.1.0")
            stages = []
            randomizer = random.Random(7301)
            for stage in (1, 5, 25, 100):
                filename = Path(directory) / f"stage-{stage}.csv"
                with filename.open("w", newline="", encoding="utf-8") as target:
                    writer = csv.DictWriter(target, fieldnames=HEADERS)
                    writer.writeheader()
                    for variant in ("baseline", "candidate"):
                        for index in range(600):
                            writer.writerow({"sample_id": f"s{stage}-{variant}-{index}", "stage": stage,
                                             "variant": variant, "status": 500 if index < (6 if variant == "baseline" else 3) else 200,
                                             "latency_ms": round(randomizer.uniform(120, 220 if variant == "baseline" else 210), 3)})
                imported = ledger.ingest(successful["id"], read_csv(filename))
                result = ledger.apply(successful["id"], imported["state"]["revision"])
                if result["evaluation"]["action"] != "promote":
                    raise ValueError("The healthy demonstration failed its expected gate.")
                stages.append({"stage": stage, **result["evaluation"]})
            final = ledger.state(successful["id"])
            failed = ledger.create("catalog", "v2.0.0", "v2.1.0")
            rows = [{"sample_id": f"bad-{variant}-{index}", "stage": 1, "variant": variant,
                     "status": 500 if index < (6 if variant == "baseline" else 72) else 200,
                     "latency_ms": 200 if variant == "baseline" else 400}
                    for variant in ("baseline", "candidate") for index in range(600)]
            imported = ledger.ingest(failed["id"], rows)
            regression = ledger.apply(failed["id"], imported["state"]["revision"])
            if final["status"] != "promoted" or regression["state"]["status"] != "aborted":
                raise ValueError("Demonstration did not reach the expected terminal states.")
            report = {"mode": "local_policy_demonstration", "passed": True,
                      "healthy": {"status": final["status"], "stable": final["stable"], "stages": stages,
                                  "audit": ledger.audit(successful["id"])},
                      "regression": {"status": regression["state"]["status"], "stable": regression["state"]["stable"],
                                     "traffic_percent": regression["state"]["traffic_percent"],
                                     "evaluation": regression["evaluation"], "audit": ledger.audit(failed["id"])}}
            if output:
                Path(output).parent.mkdir(parents=True, exist_ok=True)
                Path(output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
            return report
        finally:
            ledger.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description="Evaluate and record staged release decisions locally.")
    parser.add_argument("--database", default=".data/releases.sqlite")
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create")
    for field in ("service", "stable", "candidate"):
        create.add_argument("--" + field, required=True)
    for command in ("show", "evaluate", "audit"):
        commands.add_parser(command).add_argument("release")
    ingest = commands.add_parser("ingest")
    ingest.add_argument("release")
    ingest.add_argument("csv")
    for command in ("apply", "abort"):
        sub = commands.add_parser(command)
        sub.add_argument("release")
        sub.add_argument("--revision", required=True, type=int)
        if command == "abort":
            sub.add_argument("--reason", required=True)
    demo = commands.add_parser("demo")
    demo.add_argument("--output")
    args = parser.parse_args(argv)
    ledger = None
    try:
        if args.command == "demo":
            result = demonstration(args.output)
        else:
            ledger = Ledger(args.database)
            if args.command == "create":
                result = ledger.create(args.service, args.stable, args.candidate)
            elif args.command == "ingest":
                result = ledger.ingest(args.release, read_csv(args.csv))
            elif args.command == "show":
                result = ledger.state(args.release)
            elif args.command == "evaluate":
                result = ledger.evaluate(args.release)
            elif args.command == "audit":
                result = ledger.audit(args.release)
            else:
                result = ledger.apply(args.release, args.revision, getattr(args, "reason", None))
        print(json.dumps(result, indent=2, allow_nan=False))
        return 0
    except (ValueError, OSError, sqlite3.Error, csv.Error) as error:
        print("release-ledger: " + str(error), file=sys.stderr)
        return 2
    finally:
        if ledger:
            ledger.close()


if __name__ == "__main__":
    raise SystemExit(main())

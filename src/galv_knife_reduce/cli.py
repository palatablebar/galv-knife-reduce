"""Command-line interface for galvanizing air-knife coating shard reduction."""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Sequence

from .coordinator import GalvanizingCoordinator
from .http_api import GalvHTTPApplication, create_http_server
from .switch_adjudication.conclusion import write_verdict_artifacts
from .switch_adjudication.simulator import default_candidate_policy


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="galv-knife-reduce",
        description="Hot-dip galvanizing air-knife coating shard aggregation and dross gate CLI",
    )
    parser.add_argument(
        "--db",
        default=os.environ.get("GALV_DB_PATH", ":memory:"),
        help="SQLite database path (defaults to :memory: or GALV_DB_PATH)",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser(
        "demo",
        help="Run end-to-end synthetic galvanizing pipeline and parity diagnostic",
    )

    bench_parser = subparsers.add_parser(
        "bench",
        help="Run throughput, P95 latency, and tracemalloc O(N) memory benchmark",
    )
    bench_parser.add_argument("--items", type=int, default=480, help="Number of gauge frames")
    bench_parser.add_argument("--batches", type=int, default=10, help="Target batch count")

    subparsers.add_parser(
        "fault-replay",
        aliases=["fuzz"],
        help="Run five-regime parity plus concurrency, retraction, and rollback fault replay",
    )

    adjudicate_parser = subparsers.add_parser(
        "adjudicate",
        aliases=["verdict", "switch-verdict", "grade-switch", "switch-adjudicate"],
        help="Replay the thin-edge incident and adjudicate fast/long/adaptive grade-switch procedures",
    )
    adjudicate_parser.add_argument(
        "--output",
        default="reports/grade_switch_verdict.json",
        help="Path for the machine-readable verdict JSON (use '' to skip)",
    )
    adjudicate_parser.add_argument(
        "--conclusion",
        default="docs/SWITCH_ADJUDICATION_CONCLUSION.md",
        help="Path for the human-readable conclusion Markdown (use '' to skip)",
    )
    adjudicate_parser.add_argument(
        "--no-artifacts",
        action="store_true",
        help="Do not write verdict JSON/Markdown conclusion files",
    )

    shadow_parser = subparsers.add_parser(
        "shadow-trial",
        aliases=["canary-trial", "shadow"],
        help="Run the candidate thin-edge policy on an isolated shadow channel",
    )
    shadow_parser.add_argument("--coils", type=int, default=5)
    shadow_parser.add_argument("--zones", type=int, default=6)
    shadow_parser.add_argument("--frames-per-zone", type=int, default=4)

    serve_parser = subparsers.add_parser(
        "serve",
        help="Start standard-library ThreadingHTTPServer for galvanizing API",
    )
    serve_parser.add_argument("--host", default="0.0.0.0", help="Bind host address")
    serve_parser.add_argument("--port", type=int, default=8000, help="Bind TCP port")

    return parser


def run_cli(argv: Sequence[str] | None = None, stdout_stream: object | None = None) -> int:
    """Execute CLI command and emit structured JSON output."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    out = sys.stdout if stdout_stream is None else stdout_stream

    coordinator = GalvanizingCoordinator(db_path=args.db)
    try:
        if args.command == "demo":
            result = coordinator.run_demo()
            print(json.dumps(result, ensure_ascii=False, indent=2), file=out)
            return 0 if result.get("parity_passed") else 1

        if args.command == "bench":
            items = max(48, int(args.items))
            batches = max(1, int(args.batches))
            batch_size = max(1, items // batches)
            result = coordinator.run_benchmark(items=items, batch_size=batch_size)
            print(json.dumps(result, ensure_ascii=False, indent=2), file=out)
            return 0

        if args.command in ("fault-replay", "fuzz"):
            result = coordinator.run_fault_replay()
            print(json.dumps(result, ensure_ascii=False, indent=2), file=out)
            return 0 if result.get("passed") else 1

        if args.command in (
            "adjudicate", "verdict", "switch-verdict", "grade-switch", "switch-adjudicate",
        ):
            report = coordinator.run_switch_acceptance()
            payload = report.to_dict()
            if not args.no_artifacts:
                written = write_verdict_artifacts(
                    report.verdict,
                    json_path=args.output or None,
                    markdown_path=args.conclusion or None,
                )
                payload["conclusion_artifacts"] = written
            print(json.dumps(payload, ensure_ascii=False, indent=2), file=out)
            return 0 if report.passed else 1

        if args.command in ("shadow-trial", "canary-trial", "shadow"):
            intake = coordinator._intake
            frames = intake.generate_synthetic_coil_frames(
                num_coils=max(1, args.coils),
                zones_per_coil=max(2, args.zones),
                frames_per_zone=max(1, args.frames_per_zone),
                include_anomalies=True,
                base_ts_ms=1_700_000_100_000,
            )
            watermark_ms = max(f.ts_ms for f in frames) + 100
            result = coordinator.run_shadow_trial(
                default_candidate_policy(), frames, watermark_ms
            )
            print(json.dumps(result, ensure_ascii=False, indent=2), file=out)
            return 0 if result.get("live_isolation", {}).get("isolated") and result.get("isolated") else 1

        if args.command == "serve":
            app = GalvHTTPApplication(coordinator)
            server = create_http_server(app, host=args.host, port=int(args.port))
            banner = {
                "status": "listening",
                "host": args.host,
                "port": int(args.port),
                "db": args.db,
                "routes": [r["path"] for r in app.ROUTES],
            }
            print(json.dumps(banner, ensure_ascii=False), file=out, flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                server.server_close()
            return 0

        parser.error(f"unsupported command: {args.command}")
        return 2
    finally:
        coordinator.close()


def main() -> None:
    raise SystemExit(run_cli())


if __name__ == "__main__":
    main()

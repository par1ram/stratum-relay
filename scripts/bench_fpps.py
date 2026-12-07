"""Measure acknowledged ingestion and replay in a disposable local FPPS journal."""
import argparse
import json
from pathlib import Path
import math
import subprocess
import tempfile
import time

START = 1_704_067_200  # 2024-01-01 UTC


def encode(value):
    return json.dumps(value, separators=(",", ":")).encode() + b"\n"


def request(proc, data):
    proc.stdin.write(data)
    proc.stdin.flush()
    reply = proc.stdout.readline()
    if not reply:
        raise RuntimeError(f"FPPS process exited with status {proc.wait()}")
    return json.loads(reply)


def run(args, workdir):
    journal = workdir / "shares.wal"
    fixture = workdir / "input.ndjson"
    with fixture.open("wb") as file:
        for first in range(0, args.events, args.batch_size):
            rows = [
                dict(id=f"relay-1/{i}", account=f"user-{i % 1024}", pool=f"pool-{(i // 1024) % 10}",
                     submitted_at=START+i//args.rate, difficulty="65536.125",
                     outcome="rejected" if i % 100 == 0 else "accepted")
                for i in range(first, min(first + args.batch_size, args.events))
            ]
            file.write(encode({"ingest": rows}))

    command = [str(args.binary.resolve()), "fpps", str(journal)]
    durations, peak_rss_kib, count = [], 0, 0
    with fixture.open("rb") as file, subprocess.Popen(
            command + ["session"], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        assert request(proc, encode({"next": 0}))["transaction"] is None
        start = time.perf_counter()
        for i, batch in enumerate(file):
            rows = min(args.batch_size, args.events - count)
            due = start + (count + rows) / args.rate
            time.sleep(max(0, due-time.perf_counter()))
            before = time.perf_counter()
            assert request(proc, batch) == {"changed": rows}
            end = time.perf_counter()
            durations.append(end - before)
            count += rows
            if i % 50 == 0 or count == args.events:
                rss = subprocess.check_output(["ps", "-o", "rss=", "-p", str(proc.pid)])
                peak_rss_kib = max(peak_rss_kib, int(rss))
        elapsed = end - start
        before = time.perf_counter()
        minutes = request(proc, encode({"minutes": "2024-01-01"}))
        query_elapsed = time.perf_counter() - before
        expected = args.events - (args.events + 99) // 100
        assert sum(row["accepted"] for row in minutes) == expected
        proc.stdin.close()
        assert proc.wait() == 0

    before = time.perf_counter()
    first = json.loads(subprocess.check_output(command + ["next", "0"]))
    startup = time.perf_counter() - before
    assert first["cursor"] == 1
    print(json.dumps(dict(events=count, accounts=1024, pools=10,
                          target_events_s=args.rate, batch_size=args.batch_size,
                          confirmed_events_s=round(count/elapsed), duration_s=round(elapsed, 3),
                          batch_response_p99_ms=round(sorted(durations)[math.ceil(.99*len(durations))-1]*1000, 2),
                          journal_bytes=journal.stat().st_size, writer_peak_sampled_rss_mib=round(peak_rss_kib/1024,1),
                          live_minutes_query_ms=round(query_elapsed*1000),
                          warm_cache_reopen_and_first_batch_s=round(startup, 3)), indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=1_000_000)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--rate", type=int, default=25_000)
    parser.add_argument("--binary", type=Path, default=Path("target/release/stratum-relay"))
    opts = parser.parse_args()
    if not (0 < opts.batch_size <= 8192 and 0 < opts.events <= opts.rate*86400):
        parser.error("expected a positive rate, 1..8192 rows per batch and at most one day of input")
    with tempfile.TemporaryDirectory(prefix="fpps-bench-") as tmp:
        run(opts, Path(tmp))

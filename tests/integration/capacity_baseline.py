#!/usr/bin/env python3
"""Baseline транзакций на одном штатном PostgreSQL."""

from pathlib import Path
import argparse
import os
import statistics
import tempfile
import time

from local_cluster import execute, report, require
from workspace_tmp import temporary_root


def main(prefix):
    if os.geteuid() == 0:
        raise SystemExit("Запускайте PostgreSQL от владельца стенда")
    with tempfile.TemporaryDirectory(prefix="p101-base-", dir=temporary_root()) as directory:
        root = Path(directory)
        data = root / "data"
        binary = prefix / "bin"
        require(execute([binary / "initdb", "-D", data, "-A", "trust", "--no-locale"]))
        require(execute([binary / "pg_ctl", "-D", data, "-l", root / "postgres.log", "-w", "start",
                         "-o", f"-c listen_addresses= -c unix_socket_directories={root} "
                               "-c dynamic_shared_memory_type=mmap -c synchronous_commit=on -c fsync=on"]))
        try:
            def sql(*statements):
                args = [binary / "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", root, "-d", "postgres"]
                for item in statements:
                    args.extend(("-c", item))
                return require(execute(args)).splitlines()

            sql("CREATE TABLE accounts(id bigint PRIMARY KEY,amount smallint)",
                "CREATE TABLE accounts_aux(id bigint PRIMARY KEY)",
                "INSERT INTO accounts VALUES(1,100),(2,100)")
            first = "SELECT amount FROM accounts WHERE id=1"
            for count in (10, 100):
                writes, reads = [], []
                clock = time.monotonic()
                for i in range(count):
                    start = time.monotonic()
                    if i % 2 == 0:
                        result = sql("BEGIN", first, "UPDATE accounts SET amount=amount-1 WHERE id=1",
                                     "UPDATE accounts SET amount=amount+1 WHERE id=2", first, "COMMIT")
                    else:
                        result = sql("BEGIN", "UPDATE accounts SET amount=amount+1 WHERE id=1",
                                     "UPDATE accounts SET amount=amount-1 WHERE id=2",
                                     "INSERT INTO accounts_aux VALUES(1)", "DELETE FROM accounts_aux WHERE id=1",
                                     "COMMIT")
                    assert result[-1] == "COMMIT"
                    writes.append((time.monotonic()-start)*1000)
                    start = time.monotonic()
                    assert sql(first) == ["99" if i % 2 == 0 else "100"]
                    reads.append((time.monotonic()-start)*1000)
                duration = time.monotonic() - clock
                assert sql("SELECT amount FROM accounts ORDER BY id") == ["100", "100"]
                report("postgres_baseline", n=count, seconds=duration, tps=count/duration,
                       median_ms=statistics.median(writes), read_median_ms=statistics.median(reads),
                       p95_ms=sorted(writes)[94] if count == 100 else None,
                       p99_ms=sorted(writes)[98] if count == 100 else None)
        finally:
            require(execute([binary / "pg_ctl", "-D", data, "-w", "stop", "-m", "fast"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prefix", type=lambda path: Path(path).resolve())
    main(parser.parse_args().prefix)

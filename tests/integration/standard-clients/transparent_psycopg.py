"""Штатный psycopg с параметрами и обычной явной фиксацией."""

import os

import psycopg

try:
    with psycopg.connect() as conn:
        if os.environ.get("P10_READ") == "1":
            assert conn.execute("SELECT amount FROM accounts WHERE id=%s", (1,), prepare=True).fetchone() == (100,)
            assert conn.execute("UPDATE accounts SET amount=amount+%s WHERE id=%s", (0, 1)).rowcount == 1
            conn.commit()
            print("SELECT 100 / UPDATE / COMMIT", psycopg.__version__)
            raise SystemExit(0)
        result = conn.execute("INSERT INTO accounts(id,shard,amount) VALUES(%s,%s,%s)", (int(os.environ.get("P10_ROW_ID", "51")), 2, 4))
        print("STATEMENT", result.rowcount, flush=True)
        conn.commit()
        print(result.statusmessage, "COMMIT", psycopg.__version__, psycopg.pq.version())
except psycopg.Error as err:
    print("SQLSTATE", err.sqlstate)
    raise SystemExit(2)

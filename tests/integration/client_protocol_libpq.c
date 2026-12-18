/* Наблюдает фактические command tags и ReadyForQuery через libpq. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <libpq-fe.h>

static long
microseconds(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    return now.tv_sec * 1000000L + now.tv_nsec / 1000;
}

static long
run(PGconn *conn, const char *query, ExecStatusType expected)
{
    long begin = microseconds();
    PGresult *result = PQexec(conn, query);
    long elapsed = microseconds() - begin;

    if (!result || PQresultStatus(result) != expected)
    {
        const char *state = result ? PQresultErrorField(result, PG_DIAG_SQLSTATE) : NULL;

        printf("error=%s tx=%d\n", state ? state : "connection", PQtransactionStatus(conn));
        PQclear(result);
        PQfinish(conn);
        exit(2);
    }
    if (expected == PGRES_TUPLES_OK)
        printf("id=%s tx=%d\n", PQgetvalue(result, 0, 0), PQtransactionStatus(conn));
    else
        printf("tag=%s tx=%d\n", PQcmdStatus(result), PQtransactionStatus(conn));
    PQclear(result);
    return elapsed;
}

int
main(int argc, char **argv)
{
    PGconn *conn;
    PGresult *result;
    const char *state;
    long connect, registration, admission = 0, statements = 0, final;
    char query[256];
    const char *insert = "INSERT INTO public.accounts(id,shard,amount,note) VALUES(1,7,4,'p9')";

    if (argc != 3 || strlen(argv[1]) != 32 || strspn(argv[1], "0123456789abcdef") != 32 ||
        (strcmp(argv[2], "implicit") != 0 && strcmp(argv[2], "explicit") != 0))
        return 1;
    setvbuf(stdout, NULL, _IOLBF, 0);
    connect = microseconds();
    conn = PQconnectdb("");
    connect = microseconds() - connect;
    if (PQstatus(conn) != CONNECTION_OK)
    {
        PQfinish(conn);
        return 3;
    }
    printf("libpq=%d\n", PQlibVersion());
    snprintf(query, sizeof(query), "SELECT mmdb_client.register_transaction('%s','%064d')", argv[1], 1);
    registration = run(conn, query, PGRES_TUPLES_OK);
    if (strcmp(argv[2], "implicit") == 0)
    {
        snprintf(query, sizeof(query), "/*mmdb:key=%s*/ %s", argv[1], insert);
        final = run(conn, query, PGRES_COMMAND_OK);
    }
    else
    {
        snprintf(query, sizeof(query), "/*mmdb:key=%s*/ BEGIN", argv[1]);
        admission = run(conn, query, PGRES_COMMAND_OK);
        statements = run(conn, insert, PGRES_COMMAND_OK);
        statements += run(conn, "UPDATE public.accounts SET amount=5 WHERE id=1", PGRES_COMMAND_OK);
        final = run(conn, "COMMIT", PGRES_COMMAND_OK);
    }
    /* Повтор того же физического соединения после полученного ответа. */
    result = PQexec(conn, "BEGIN");
    state = result ? PQresultErrorField(result, PG_DIAG_SQLSTATE) : NULL;
    if (!state || strcmp(state, "22023") != 0 || PQtransactionStatus(conn) != PQTRANS_IDLE)
    {
        PQclear(result);
        PQfinish(conn);
        return 4;
    }
    printf("reuse=%s tx=%d\n", state, PQtransactionStatus(conn));
    printf("connect_us=%ld registration_us=%ld begin_us=%ld statements_us=%ld final_query_us=%ld\n",
           connect, registration, admission, statements, final);
    PQclear(result);
    PQfinish(conn);
    return 0;
}

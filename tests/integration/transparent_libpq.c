/* Проверка штатных API libpq без ключа MMDB. */
#include <arpa/inet.h>
#include <stdint.h>
#include <poll.h>
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <libpq-fe.h>

static void
check(PGconn *conn, PGresult *r, ExecStatusType want, const char *tag)
{
    if (!r || PQresultStatus(r) != want || (tag && strcmp(PQcmdStatus(r), tag)))
    {
        const char *state = r ? PQresultErrorField(r, PG_DIAG_SQLSTATE) : NULL;

        fprintf(stderr, "%s %s tx=%d %s\n", r ? PQresStatus(PQresultStatus(r)) : "empty",
                state ? state : "-", PQtransactionStatus(conn), PQerrorMessage(conn));
        PQclear(r);
        PQfinish(conn);
        exit(2);
    }
    if (tag)
        printf("%s\n", PQcmdStatus(r));
    PQclear(r);
}

/* Отрицательный контроль: штатный wire sequence с разнесёнными Bind и Execute. */
static int
wire_io(int fd, void *buf, size_t size, int sending)
{
    char *p = buf;

    while (size)
    {
        struct pollfd event = {fd, sending ? POLLOUT : POLLIN, 0};
        ssize_t moved;

        if (poll(&event, 1, 8000) <= 0)
            return 0;
        moved = sending ? write(fd, p, size) : read(fd, p, size);
        if (moved <= 0)
            return 0;
        p += moved;
        size -= moved;
    }
    return 1;
}

static int
wire_send(int fd, char tag, const char *content, size_t size)
{
    uint32_t length = htonl(size + 4);

    return wire_io(fd, &tag, 1, 1) && wire_io(fd, &length, 4, 1) &&
        (!size || wire_io(fd, (void *) content, size, 1));
}

static int
wire_receive(int fd, char *tag, char *body, size_t capacity)
{
    uint32_t length;

    if (!wire_io(fd, tag, 1, 0) || !wire_io(fd, &length, 4, 0))
        return 0;
    length = ntohl(length);
    if (length < 4 || length - 4 >= capacity)
        return 0;
    body[length - 4] = '\0';
    return length == 4 || wire_io(fd, body, length - 4, 0);
}

static int
stale_portal(PGconn *conn)
{
    char tag, body[2048];
    const char parse[] = "\0SELECT amount FROM accounts WHERE id=1\0\0";
    const char bind[] = "old\0\0\0\0\0\0\0";
    const char execute[] = "old\0\0\0\0";
    int fd = PQsocket(conn);
    int rejected = 0;

    if (PQsslInUse(conn))
        return 9;
    check(conn, PQexec(conn, "BEGIN READ ONLY"), PGRES_COMMAND_OK, "BEGIN");
    if (!wire_send(fd, 'P', parse, sizeof(parse)) ||
        !wire_send(fd, 'B', bind, sizeof(bind)) ||
        !wire_send(fd, 'H', NULL, 0) ||
        !wire_receive(fd, &tag, body, sizeof(body)) || tag != '1' ||
        !wire_receive(fd, &tag, body, sizeof(body)) || tag != '2')
        return 10;
    puts("bound");
    if (getchar() == EOF || !wire_send(fd, 'E', execute, sizeof(execute)) ||
        !wire_send(fd, 'S', NULL, 0))
        return 11;
    do
    {
        if (!wire_receive(fd, &tag, body, sizeof(body)) || tag == 'D' || tag == 'C')
            return 12;
        if (tag == 'E')
            for (char *field = body; *field; field += strlen(field) + 1)
                if (!strcmp(field, "C57P03"))
                    rejected = 1;
    } while (tag != 'Z');
    if (!rejected || *body != 'E')
        return 13;
    puts("57P03");
    return 0;
}

int
main(int argc, char **argv)
{
    PGconn *conn;
    const char *values[] = {"13", "2", "8", "длинный текст", NULL};
    const char *insert = "INSERT INTO accounts(id,shard,amount,note,enabled) VALUES($1,$2,$3,$4,$5)";

    if (argc != 2)
        return 1;
    setvbuf(stdout, NULL, _IOLBF, 0);
    conn = PQconnectdb("");
    if (PQstatus(conn) != CONNECTION_OK)
    {
        fprintf(stderr, "%s", PQerrorMessage(conn));
        return 2;
    }
    if (strcmp(argv[1], "params") == 0)
    {
        uint32_t id[2] = {0, htonl(11)}, shard = htonl(2);
        const char body[] = {0, (char) 0xff, 'x'};
        const char *binary[] = {(const char *) id, (const char *) &shard, NULL, "текст", body};
        const int lengths[] = {8, 4, 0, 10, 3};
        const int formats[] = {1, 1, 0, 0, 1};

        check(conn, PQexecParams(conn, "INSERT INTO accounts(id,shard,amount,note,body) VALUES($1,$2,$3,$4,$5)",
                                  5, NULL, binary, lengths, formats, 0), PGRES_COMMAND_OK, "INSERT 0 1");
    }
    else if (strcmp(argv[1], "prepared") == 0)
    {
        const char *update[] = {"1", "13"};
        const char *remove[] = {"17", "2"};

        check(conn, PQprepare(conn, "txn_insert", insert, 5, NULL), PGRES_COMMAND_OK, NULL);
        puts("prepared");
        check(conn, PQexec(conn, "BEGIN"), PGRES_COMMAND_OK, "BEGIN");
        check(conn, PQexecPrepared(conn, "txn_insert", 5, values, NULL, NULL, 0), PGRES_COMMAND_OK, "INSERT 0 1");
        values[0] = "14";
        check(conn, PQexecPrepared(conn, "txn_insert", 5, values, NULL, NULL, 0), PGRES_COMMAND_OK, "INSERT 0 1");
        check(conn, PQexecParams(conn, "UPDATE accounts SET amount=amount-$1 WHERE id=$2", 2, NULL,
                                  update, NULL, NULL, 0), PGRES_COMMAND_OK, "UPDATE 1");
        check(conn, PQexecParams(conn, "INSERT INTO accounts_aux(id,shard) VALUES($1,$2)", 2, NULL,
                                  remove, NULL, NULL, 0), PGRES_COMMAND_OK, "INSERT 0 1");
        check(conn, PQexecParams(conn, "DELETE FROM accounts_aux WHERE id=$1 AND shard=$2", 2, NULL,
                                  remove, NULL, NULL, 0), PGRES_COMMAND_OK, "DELETE 1");
        check(conn, PQexecParams(conn, "COMMIT", 0, NULL, NULL, NULL, NULL, 0), PGRES_COMMAND_OK, "COMMIT");
        puts("first");
        if (getchar() == EOF)
            return 3;
        values[0] = "15";
        check(conn, PQexecPrepared(conn, "txn_insert", 5, values, NULL, NULL, 0), PGRES_COMMAND_OK, "INSERT 0 1");
        check(conn, PQexec(conn, "DISCARD ALL"), PGRES_COMMAND_OK, "DISCARD ALL");
    }
    else if (strcmp(argv[1], "stale-portal") == 0)
    {
        int rc = stale_portal(conn);

        PQfinish(conn);
        return rc;
    }
    else if (strcmp(argv[1], "read") == 0)
    {
        const char *params[] = {"1"};
        const char *sql = "SELECT amount FROM accounts WHERE id=$1";

        check(conn, PQexec(conn, "BEGIN READ ONLY"), PGRES_COMMAND_OK, "BEGIN");
        check(conn, PQexecParams(conn, sql, 1, NULL, params, NULL, NULL, 0),
              PGRES_TUPLES_OK, "SELECT 1");
        check(conn, PQprepare(conn, "txn_select", sql, 1, NULL), PGRES_COMMAND_OK, NULL);
        for (int i = 0; i < 2; i++)
        {
            PGresult *r = PQexecPrepared(conn, "txn_select", 1, params, NULL, NULL, 0);

            if (PQresultStatus(r) != PGRES_TUPLES_OK || PQntuples(r) != 1 ||
                strcmp(PQgetvalue(r, 0, 0), "100"))
                return 8;
            check(conn, r, PGRES_TUPLES_OK, "SELECT 1");
        }
        check(conn, PQexec(conn, "COMMIT"), PGRES_COMMAND_OK, "COMMIT");
    }

    else if (strcmp(argv[1], "flush") == 0)
    {
        if (!PQenterPipelineMode(conn) ||
            !PQsendQueryParams(conn, insert, 5, NULL, values, NULL, NULL, 0) ||
            !PQsendFlushRequest(conn) || PQflush(conn) != 0)
            return 4;
        check(conn, PQgetResult(conn), PGRES_COMMAND_OK, "INSERT 0 1");
        puts("before-sync");
        if (getchar() == EOF || !PQpipelineSync(conn))
            return 5;
        /* Первый NULL разделяет результаты команд в pipeline. */
        for (int i = 0; i < 2; ++i)
        {
            PGresult *r = PQgetResult(conn);

            if (r)
            {
                check(conn, r, PGRES_PIPELINE_SYNC, NULL);
                if (PQtransactionStatus(conn) != PQTRANS_IDLE)
                    return 7;
                puts("after-sync");
                PQfinish(conn);
                return 0;
            }
        }
        return 6;
    }
    else
        return 1;
    if (PQtransactionStatus(conn) != PQTRANS_IDLE)
        return 7;
    PQfinish(conn);
    return 0;
}

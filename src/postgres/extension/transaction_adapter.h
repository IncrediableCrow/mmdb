/* Внутренний adapter P5. Режим probe доступен только в выделенной базе. */
#include "access/mmdb_hooks.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "libpq/libpq-be.h"
#include "libpq/protocol.h"
#include "miscadmin.h"
#include "storage/lock.h"
#include "utils/guc.h"
#include "utils/timestamp.h"

#include <poll.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

StaticAssertDecl(MMDB_CORE_HOOK_ABI == MMDB_HOOK_ABI, "Несовместимый hook ABI");

static char *probe_database;
static char *adapter_socket;
static int adapter_fd = -1;
static int readiness_fd = -1;
static bool begun;
typedef struct P5TransactionContext
{
	char id[65];
	char generation[97];
	uint64 grant;
	uint64 epoch;
	uint64 member;
	uint64 floor;
	FullTransactionId xid;
} P5TransactionContext;

static P5TransactionContext transaction;
#if MMDB_CLIENT_TRIAL
static char p9_key[33];
static bool p91_automatic;
static bool p101_read_trial;
static int p101_read_target;
#endif

#if MMDB_HOOK_ABI >= 2
#include "writeset_collector.h"
static bool apply_needs_durable_commit;

static void
adapter_check_durability(void)
{
	if (!enableFsync || !XLogIsNeeded() || RecoveryInProgress())
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("MMDB: PostgreSQL вне профиля долговечности")));
}
#endif

#if MMDB_ORIGIN_TRIAL && MMDB_HOOK_ABI >= 2
static void adapter_wait(short events, TimestampTz deadline);
static void adapter_read_line(char *line, size_t capacity, TimestampTz deadline);
#include "origin_commit.h"
#endif
#if MMDB_CLIENT_TRIAL
static void adapter_connect(TimestampTz deadline);
#if MMDB_TRANSPARENT_TRIAL
static bool p91_session_stmt(Node *node);
static bool p91_transaction_options(const TransactionStmt *control);
static void p91_automatic_key(void);
static int p101_select_target(Node *node);
static void p101_start_read(void);
static void p101_lock_read_target(void);
#endif
#include "client_trial.h"
#endif

static void
adapter_cleanup(void)
{
#if MMDB_CLIENT_TRIAL
	p9_key[0] = '\0';
	p91_automatic = false;
#endif
#if MMDB_HOOK_ABI >= 2
	writeset = NULL;
	p6_writing_metadata = false;
	p6_metadata_applied = p6_metadata_prefix = InvalidOid;
	p6_target = 0;
	apply_needs_durable_commit = false;
#endif
#if MMDB_ORIGIN_TRIAL && MMDB_HOOK_ABI >= 2
	origin_phase = ORIGIN_OFF;
	origin_nested = false;
#endif
	if (readiness_fd >= 0)
		close(readiness_fd);
	if (adapter_fd >= 0)
		close(adapter_fd);
	readiness_fd = adapter_fd = -1;
	begun = false;
	memset(&transaction, 0, sizeof(transaction));
}

static void
adapter_xact(XactEvent event, void *arg)
{
	#if MMDB_ORIGIN_TRIAL && MMDB_HOOK_ABI >= 2
	if (event == XACT_EVENT_PRE_COMMIT && origin_phase != ORIGIN_OFF)
	{
#if MMDB_CLIENT_TRIAL
		MemoryContext prior = CurrentMemoryContext;
		PG_TRY();
		{
			origin_prepare();
		}
		PG_CATCH();
		{
			if (origin_phase != ORIGIN_DECISION_PENDING && origin_phase != ORIGIN_UNKNOWN && origin_phase < ORIGIN_COMMIT)
				PG_RE_THROW();
			MemoryContextSwitchTo(prior);
			FlushErrorState();
			p9_reply_error("P9/1 UNKNOWN");
		}
		PG_END_TRY();
#else
		origin_prepare();
#endif
	}
	if (event == XACT_EVENT_COMMIT && origin_phase == ORIGIN_LOCAL_PENDING)
	{
		origin_phase = ORIGIN_LOCAL_COMMITTED;
#if MMDB_CLIENT_TRIAL
		if (p9_key[0])
		{
			/* Передаём только идентичность и socket. Здесь ожидания нет. */
			p9_completed = transaction;
			p9_completion_fd = adapter_fd;
			adapter_fd = -1;
		}
#endif
	}
	if (event == XACT_EVENT_ABORT && origin_phase != ORIGIN_OFF && origin_phase != ORIGIN_ABORT)
		origin_phase = origin_phase >= ORIGIN_DECISION_PENDING ?
			ORIGIN_RECONCILIATION_REQUIRED : ORIGIN_LOCAL_ATTEMPT_FAILED;
#endif
	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT)
		adapter_cleanup();
}

static void
adapter_wait(short events, TimestampTz deadline)
{
	for (;;)
	{
		struct pollfd fd = {.fd = adapter_fd, .events = events};
		long ms;
		int rc;

		CHECK_FOR_INTERRUPTS();
		ms = TimestampDifferenceMilliseconds(GetCurrentTimestamp(), deadline);
		if (ms <= 0)
			ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
							errmsg("MMDB: исход локального запроса неизвестен")));
		rc = poll(&fd, 1, Min(ms, 50));
		if (rc > 0 && (fd.revents & events))
			return;
		if ((rc < 0 && errno != EINTR) || (rc > 0 && (fd.revents & (POLLERR | POLLHUP | POLLNVAL))))
			ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("MMDB: adapter недоступен")));
	}
}

static void
adapter_read_line(char *line, size_t capacity, TimestampTz deadline)
{
	for (size_t i = 0; i < capacity - 1; i++)
	{
		adapter_wait(POLLIN, deadline);
		if (recv(adapter_fd, &line[i], 1, 0) != 1)
			ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("MMDB: ответ adapter не подтверждён")));
		if (line[i] == '\n')
		{
			line[i] = '\0';
			return;
		}
	}
	ereport(ERROR, (errmsg("MMDB: ответ adapter превышает лимит")));
}

static void
adapter_connect(TimestampTz deadline)
{
	struct sockaddr_un addr = {.sun_family = AF_UNIX};
	int error;
	socklen_t error_size = sizeof(error);

	if (!adapter_socket || !*adapter_socket || strlen(adapter_socket) >= sizeof(addr.sun_path))
		ereport(ERROR, (errmsg("MMDB: локальный adapter не настроен")));
	strlcpy(addr.sun_path, adapter_socket, sizeof(addr.sun_path));
	adapter_fd = socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
	if (adapter_fd < 0 || (connect(adapter_fd, (struct sockaddr *) &addr, sizeof(addr)) < 0 && errno != EINPROGRESS))
		ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("MMDB: adapter недоступен")));
	adapter_wait(POLLOUT, deadline);
	if (getsockopt(adapter_fd, SOL_SOCKET, SO_ERROR, &error, &error_size) != 0 || error != 0)
		ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("MMDB: adapter недоступен")));
}

typedef struct LocalReadiness
{
	char generation[97];
	uint64 recovery, floor, epoch, member;
} LocalReadiness;

static bool
adapter_readiness(LocalReadiness *e)
{
	struct stat info;
	char path[MAXPGPATH];
	char local[232] = {0};
	int64 postmaster_start;
	int used = 0;
	ssize_t n;

	if (snprintf(path, sizeof(path), "%s/mmdb-readiness", DataDir) >= sizeof(path))
		ereport(ERROR, (errmsg("MMDB: путь к readiness превышает лимит")));
	readiness_fd = open(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
	if (readiness_fd < 0 || fstat(readiness_fd, &info) < 0 || !S_ISREG(info.st_mode) ||
		info.st_uid != geteuid() || (info.st_mode & 0077) || flock(readiness_fd, LOCK_SH | LOCK_NB) < 0)
		return false;
	n = read(readiness_fd, local, sizeof(local) - 1);
	if (n <= 0 || sscanf(local, "P5/1 %96s " UINT64_FORMAT " " UINT64_FORMAT " " UINT64_FORMAT " "
					  UINT64_FORMAT " " INT64_FORMAT "%n",
					  e->generation, &e->recovery, &e->floor, &e->epoch, &e->member, &postmaster_start, &used) != 6 ||
		used + 1 != n || local[used] != '\n' ||
		!e->recovery || !e->epoch || !e->member || postmaster_start != PgStartTime)
		return false;
	return true;
}

#if MMDB_CLIENT_TRIAL
static void
adapter_release_admission_guard(void)
{
	if (readiness_fd >= 0)
		close(readiness_fd);
	readiness_fd = -1;
}

/* FRESH возвращает подсказку applied RSM без Raft barrier и без GRANT.
 * До получения подсказки не держим flock, необходимый completion.
 */
static bool
adapter_wait_auto_guard(LocalReadiness *e, const char *nonce, TimestampTz deadline)
{
	for (;;)
	{
		char request[240];
		char reply[96];
		uint64 floor;
		int used = 0;
		long ms;
		int length;

		CHECK_FOR_INTERRUPTS();
		ms = TimestampDifferenceMilliseconds(GetCurrentTimestamp(), deadline);
		if (ms <= 50)
			p9_reply_error("P9/1 NOT_READY");
		length = snprintf(request, sizeof(request), "P9/1 FRESH %s %s %s %ld\n",
						  p9_database, p9_principal, nonce, Min(ms - 50, 2500L));
		adapter_connect(deadline);
		if (send(adapter_fd, request, length, MSG_NOSIGNAL) != length)
			ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
							errmsg("MMDB: запрос свежести допуска не отправлен")));
		adapter_read_line(reply, sizeof(reply), deadline);
		close(adapter_fd);
		adapter_fd = -1;
		if (strcmp(reply, "P9/1 INVALID") == 0 || strcmp(reply, "P9/1 LEGACY") == 0)
		{
			if (!adapter_readiness(e))
				p9_reply_error("P9/1 NOT_READY");
			return false;
		}
		if (sscanf(reply, "P9/1 FRESH " UINT64_FORMAT "%n", &floor, &used) != 1 || reply[used])
			p9_reply_error(reply);
		if (adapter_readiness(e) && e->floor == floor)
			return true;
		adapter_release_admission_guard();
		pg_usleep(25000L);
	}
}
#endif

static void
adapter_admit(void)
{
	LocalReadiness e;
	char reply[256] = {0};
	char nonce[33];
	unsigned char random[16];
	char request[240];
	size_t length;
	TimestampTz deadline = GetCurrentTimestamp() + INT64CONST(4000000);

#if MMDB_CLIENT_TRIAL
	bool continuous;
	bool wait_started = false;

retry_admission:
	continuous = false;
	if (!pg_strong_random(random, sizeof(random)))
		ereport(ERROR, (errmsg("MMDB P9: не удалось создать nonce допуска")));
	hex_encode((const char *) random, sizeof(random), nonce);
	nonce[32] = '\0';
	if (p91_automatic)
	{
		/* Simple Query вызывает frontend hook раньше start_xact_command.
		 * PqMsg_Bind уже может иметь действующий statement timeout.
		 */
		if (!wait_started && StatementTimeout > 0 &&
			(StatementTimeout < TransactionTimeout || TransactionTimeout == 0) &&
			!get_timeout_active(STATEMENT_TIMEOUT))
			enable_timeout_after(STATEMENT_TIMEOUT, StatementTimeout);
		wait_started = true;
		continuous = adapter_wait_auto_guard(&e, nonce, deadline);
	}
	else if (!adapter_readiness(&e))
		p9_reply_error("P9/1 NOT_READY");
	origin_phase = ORIGIN_GRANTED;
	if (p91_automatic)
	{
		memcpy(p9_key, nonce, sizeof(p9_key));
		length = snprintf(request, sizeof(request), "P9/1 AUTO %s %s %s\n", p9_database, p9_principal, nonce);
	}
	else
		length = snprintf(request, sizeof(request), "P9/1 CLAIM %s %s %s %s\n", p9_database, p9_principal, p9_key, nonce);
#else
	if (!adapter_readiness(&e))
		ereport(ERROR, (errcode(ERRCODE_CANNOT_CONNECT_NOW), errmsg("MMDB: локальная готовность недоступна")));
#if MMDB_ORIGIN_TRIAL && MMDB_HOOK_ABI >= 2
	{
		const char *key = origin_key();

		if (key)
		{
			memcpy(nonce, key, sizeof(nonce));
			origin_phase = ORIGIN_GRANTED;
		}
	}
	if (origin_phase == ORIGIN_OFF)
#endif
	{
		if (!pg_strong_random(random, sizeof(random)))
			ereport(ERROR, (errmsg("MMDB: не удалось создать identity попытки")));
		hex_encode((const char *) random, sizeof(random), nonce);
		nonce[32] = '\0';
	}
	length = snprintf(request, sizeof(request), "P5/1 ADMIT %s\n", nonce);
#endif
	adapter_connect(deadline);
	if (send(adapter_fd, request, length, MSG_NOSIGNAL) != length)
		ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("MMDB: запрос admission не подтверждён")));

	adapter_read_line(reply, sizeof(reply), deadline);
#if MMDB_CLIENT_TRIAL
	if (continuous && strcmp(reply, "P9/1 NOT_READY") == 0)
	{
		/* Согласованный отрицательный результат не выдал GRANT.
		 * Не используем заново nonce уже отклонённого intent.
		 */
		close(adapter_fd);
		adapter_fd = -1;
		adapter_release_admission_guard();
		origin_phase = ORIGIN_OFF;
		goto retry_admission;
	}
	if (strncmp(reply, "P9/1 ", 5) == 0)
		p9_reply_error(reply);
#endif
	{
		char echoed[33];
		int end = 0;

		if (sscanf(reply, "P5/1 GRANT %32s %64s " UINT64_FORMAT " " UINT64_FORMAT
				   " " UINT64_FORMAT " %96s " UINT64_FORMAT "%n",
				   echoed, transaction.id, &transaction.grant, &transaction.epoch,
				   &transaction.member, transaction.generation, &transaction.floor, &end) != 7 ||
			reply[end] || strcmp(nonce, echoed) || strlen(transaction.id) != 64 ||
			strspn(transaction.id, "0123456789abcdef") != 64 || !transaction.grant ||
			e.epoch != transaction.epoch || e.member != transaction.member || strcmp(e.generation, transaction.generation) ||
			e.floor != transaction.floor)
			ereport(ERROR, (errmsg("MMDB: несовместимые grant и readiness")));
	}

	/* Подтверждение probe позволяет остановиться после проверки, до StartTransactionCommand. */
	length = snprintf(request, sizeof(request), "P5/1 START %s", nonce);
	adapter_wait(POLLOUT, deadline);
	request[length] = '\n';
	if (send(adapter_fd, request, length + 1, MSG_NOSIGNAL) != length + 1)
		ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("MMDB: старт попытки не подтверждён")));
	request[length] = '\0';
	adapter_read_line(reply, sizeof(reply), deadline);
	if (strcmp(request, reply))
		ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("MMDB: несовместимый ответ старта")));

}

static bool
adapter_managed(void)
{
#if MMDB_ORIGIN_TRIAL && MMDB_HOOK_ABI >= 2
	/* Отдельный worker в локальном trial применяет уже согласованное решение. */
	if (MyProcPort && MyProcPort->raddr.addr.ss_family == AF_UNIX && MyProcPort->user_name &&
		strcmp(MyProcPort->user_name, "mmdb_apply_worker") == 0)
		return false;
#endif
	return probe_database && *probe_database && MyProcPort &&
		strcmp(probe_database, MyProcPort->database_name) == 0;
}

static void adapter_started(void);

static void
adapter_begin_attempt(void)
{
	PG_TRY();
	{
		adapter_admit();
#if MMDB_TRANSPARENT_TRIAL
		/* В Extended Parse уже мог открыть команду только для каталогов. */
		if (IsTransactionState())
			adapter_started();
#endif
	}
	PG_CATCH();
	{
		adapter_cleanup();
		PG_RE_THROW();
	}
	PG_END_TRY();
}

static void
adapter_frontend(int message, const char *query)
{
#if MMDB_CLIENT_TRIAL
	bool managed = adapter_managed();
	p9_frontend(message, query, managed);

	if (!managed || message != PqMsg_Query)
		return;
	if (adapter_fd < 0 && (p9_key[0] || p91_automatic))
		adapter_begin_attempt();
#if MMDB_TRANSPARENT_TRIAL
	if (IsTransactionState() && !IsAbortedTransactionBlockState())
		p101_lock_read_target();
#endif
#else
	bool allowed_dml = false;
	if (!adapter_managed())
		return;
	if (message == PqMsg_Terminate || message == PqMsg_Sync)
		return;
	/* Роль fixture проверяет тот же xact lock без SQL replay и без GRANT. */
	if (message == PqMsg_Query && MyProcPort->user_name &&
		strcmp(MyProcPort->user_name, "mmdb_replay_probe") == 0 &&
		(!strcmp(query, "BEGIN") || !strcmp(query, "ROLLBACK") ||
		 !strcmp(query, "SELECT pg_catalog.pg_advisory_xact_lock(1296909378, 5)")))
		return;
#if MMDB_HOOK_ABI >= 2
	p6_target = query && p6_active() ? p6_dml(query) : 0;
	allowed_dml = p6_target != 0;
#endif
	if (message != PqMsg_Query ||
		(!allowed_dml && strcmp(query, "BEGIN") && strcmp(query, "ROLLBACK") && strcmp(query, "COMMIT") &&
		 strcmp(query, "SELECT 1") && strcmp(query, "SELECT pg_catalog.pg_current_xact_id()") &&
		 strcmp(query, "SELECT pg_catalog.pg_sleep(1)") && strcmp(query, "SELECT 1/0")))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("MMDB: путь SQL вне профильного probe")));
	if (adapter_fd < 0 && strcmp(query, "ROLLBACK"))
		adapter_begin_attempt();
#endif
}

static void
adapter_started(void)
{
	LOCKTAG tag;

	if (adapter_fd < 0)
	{
#if MMDB_TRANSPARENT_TRIAL
		p101_lock_read_target();
#endif
		return;
	}
	if (begun)
	{
#if MMDB_HOOK_ABI >= 2
		p6_check_target();
#endif
#if MMDB_TRANSPARENT_TRIAL
	p101_lock_read_target();
#endif
#if MMDB_TRANSPARENT_TRIAL
		p101_lock_read_target();
#endif
		return;
	}
#if MMDB_CLIENT_TRIAL
	p9_authorize(true);
#endif
	/* Одинаковый advisory xact lock используется origin и будущим replay. */
	SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, 0x4d4d4442, 5, 2);
	(void) LockAcquire(&tag, ExclusiveLock, false, false);
	begun = true;
#if MMDB_ORIGIN_TRIAL && MMDB_HOOK_ABI >= 2
	if (origin_phase == ORIGIN_GRANTED)
	{
		/* FullTransactionId привязан до первого управляемого statement. */
		transaction.xid = GetTopFullTransactionId();
		origin_phase = ORIGIN_EXECUTING;
	}
#endif
#if MMDB_HOOK_ABI >= 2
	if (p6_active())
		p6_init();
	p6_check_target();
#endif
#if MMDB_ORIGIN_TRIAL && MMDB_HOOK_ABI >= 2
	if (origin_phase == ORIGIN_EXECUTING)
		return;
#endif
	close(readiness_fd);
	readiness_fd = -1;
}

static void
adapter_pre_wal(FullTransactionId xid)
{
#if MMDB_HOOK_ABI >= 2
	if (apply_needs_durable_commit)
		adapter_check_durability();
#endif
	if (adapter_fd < 0)
		return;
	if (!begun)
		ereport(ERROR, (errmsg("MMDB: отсутствует начатая попытка")));
#if MMDB_ORIGIN_TRIAL && MMDB_HOOK_ABI >= 2
	if (origin_phase != ORIGIN_OFF)
	{
		if (origin_phase != ORIGIN_LOCAL_PENDING || origin_nested || !FullTransactionIdEquals(xid, transaction.xid))
			ereport(ERROR, (errmsg("MMDB P7: исходный COMMIT не авторизован")));
		adapter_check_durability();
		return;
	}
#endif
	transaction.xid = xid;
#if MMDB_HOOK_ABI >= 2
	if (writeset)
		p6_finish_probe(xid);
#endif
	/* Профиль не предлагает решений и не подтверждает durable apply. */
	ereport(DEBUG1, (errmsg("MMDB: pre-WAL probe, FullTransactionId " UINT64_FORMAT,
							U64FromFullTransactionId(transaction.xid))));
}

#if MMDB_TRANSPARENT_TRIAL
#include "transparent_trial.h"
#endif

static void
adapter_init(void)
{
	if (!process_shared_preload_libraries_in_progress)
		return;
	DefineCustomStringVariable("mmdb.probe_database", "Изолированная база P5.", NULL,
							   &probe_database, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("mmdb.adapter_socket", "Локальный IPC socket P5.", NULL,
							   &adapter_socket, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	mmdb_frontend_hook = adapter_frontend;
	mmdb_started_hook = adapter_started;
	mmdb_pre_wal_hook = adapter_pre_wal;
#if MMDB_CLIENT_TRIAL
	if (probe_database && *probe_database && adapter_socket && *adapter_socket)
	{
#if MMDB_TRANSPARENT_TRIAL
		mmdb_transaction_complete_hook = p9_complete;
		DefineCustomBoolVariable("mmdb.read_trial", "Изолированный профиль чтения P10.1.", NULL,
								 &p101_read_trial, false, PGC_POSTMASTER, 0, NULL, NULL, NULL);
		mmdb_extended_hook = p91_extended;
		p101_previous_run = ExecutorRun_hook;
		ExecutorRun_hook = p101_executor_run;
#else
		mmdb_simple_complete_hook = p9_complete;
#endif
		register_label_provider("mmdb9", p9_label);
	}
#endif
#if MMDB_HOOK_ABI >= 2
	DefineCustomBoolVariable("mmdb.collect_probe_qualify", "Контроли изолированного collector.", NULL,
							 &collect_probe_qualify, false, PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("mmdb.collect_probe", "Изолированная проверка collector.", NULL,
							 &collect_probe, false, PGC_POSTMASTER, 0, NULL, NULL, NULL);
	mmdb_row_hook = p6_capture;
	previous_analyze = post_parse_analyze_hook;
	post_parse_analyze_hook = p6_analyze;
#endif
#if MMDB_ORIGIN_TRIAL && MMDB_HOOK_ABI >= 2
	RegisterSubXactCallback(origin_subxact, NULL);
#endif
	RegisterXactCallback(adapter_xact, NULL);
}

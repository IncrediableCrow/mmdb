/* Клиентский API доступен только в отдельной сборке P9. */
#include "access/genam.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_database.h"
#include "catalog/pg_shseclabel.h"
#include "commands/seclabel.h"
#include "utils/fmgroids.h"

typedef enum P9Service { P9_NONE, P9_REGISTER, P9_LOOKUP, P9_CAPABILITIES } P9Service;
static P9Service p9_service;
static char p9_principal[33];
static char p9_database[64];
static Oid p9_authenticated;
static P5TransactionContext p9_completed;
static int p9_completion_fd = -1;

static bool
p9_database_label(const char *value)
{
	return *value && strlen(value) < sizeof(p9_database) &&
		strlen(value) == strspn(value, "abcdefghijklmnopqrstuvwxyz0123456789_-");
}

static void
p9_label(const ObjectAddress *object, const char *label)
{
	Relation rel;
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple tuple;
	char *old;

	if (!superuser() || (object->classId != AuthIdRelationId && object->classId != DatabaseRelationId))
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("MMDB P9: требуется доверенный provisioning")));
	if (!label || (object->classId == AuthIdRelationId ? !origin_hex(label, 32) : !p9_database_label(label)))
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("MMDB P9: несовместимая стабильная identity")));
	/* Один label соответствует одному объекту в локальном каталоге. */
	rel = table_open(SharedSecLabelRelationId, ShareRowExclusiveLock);
	old = GetSecurityLabel(object, "mmdb9");
	if (old && strcmp(old, label) != 0)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("MMDB P9: стабильная identity неизменяема")));
	ScanKeyInit(&key, Anum_pg_shseclabel_classoid, BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(object->classId));
	scan = systable_beginscan(rel, InvalidOid, false, NULL, 1, &key);
	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
	{
		Form_pg_shseclabel row = (Form_pg_shseclabel) GETSTRUCT(tuple);
		TupleDesc desc = RelationGetDescr(rel);
		bool null;
		Datum provider;
		Datum stored;

		if (row->objoid == object->objectId)
			continue;
		provider = heap_getattr(tuple, Anum_pg_shseclabel_provider, desc, &null);
		if (null || strcmp(TextDatumGetCString(provider), "mmdb9") != 0)
			continue;
		stored = heap_getattr(tuple, Anum_pg_shseclabel_label, desc, &null);
		if (!null && strcmp(TextDatumGetCString(stored), label) == 0)
			ereport(ERROR, (errcode(ERRCODE_DUPLICATE_OBJECT), errmsg("MMDB P9: стабильная identity уже занята")));
	}
	systable_endscan(scan);
	table_close(rel, NoLock);
}

static void
p9_authorize(bool compare)
{
	Oid auth = GetAuthenticatedUserId();
	ObjectAddress role = {AuthIdRelationId, auth, 0};
	ObjectAddress db = {DatabaseRelationId, MyDatabaseId, 0};
	char *principal;
	char *database;

	if (!MyProcPort || (!MMDB_TRANSPARENT_TRIAL && MyProcPort->raddr.addr.ss_family != AF_UNIX) ||
		!MyClientConnectionInfo.authn_id ||
		MyClientConnectionInfo.auth_method != uaSCRAM || auth != GetSessionUserId() || auth != GetUserId())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("MMDB P9: требуется аутентифицированная локальная сессия")));
	principal = GetSecurityLabel(&role, "mmdb9");
	database = GetSecurityLabel(&db, "mmdb9");
	if (!principal || !origin_hex(principal, 32) || !database || !p9_database_label(database) ||
		(compare && (auth != p9_authenticated || strcmp(principal, p9_principal) || strcmp(database, p9_database))))
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("MMDB P9: scope сессии не подтверждён")));
	p9_authenticated = auth;
	strlcpy(p9_principal, principal, sizeof(p9_principal));
	strlcpy(p9_database, database, sizeof(p9_database));
	pfree(principal);
	pfree(database);
}

static void
p9_reply_error(const char *reply)
{
	if (strcmp(reply, "P9/1 DUPLICATE") == 0)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE), errmsg("MMDB P9: ключ уже использован, проверьте исходную транзакцию")));
	if (strcmp(reply, "P9/1 PRINCIPAL") == 0)
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("MMDB P9: scope не разрешён")));
	if (strcmp(reply, "P9/1 CONFLICT") == 0)
		ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("MMDB P9: ключ связан с другим intent")));
	if (strcmp(reply, "P9/1 MISSING") == 0 || strcmp(reply, "P9/1 INVALID") == 0)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("MMDB P9: требуется зарегистрированный ключ")));
	if (strcmp(reply, "P9/1 NOT_READY") == 0)
		ereport(ERROR, (errcode(ERRCODE_CANNOT_CONNECT_NOW), errmsg("MMDB P9: поколение пока недоступно для допуска")));
	if (strcmp(reply, "P9/1 ADMISSION") == 0)
		ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE), errmsg("MMDB P9: допуск недоступен")));
	ereport(ERROR, (errcode(ERRCODE_T_R_STATEMENT_COMPLETION_UNKNOWN), errmsg("MMDB P9: исход транзакции неизвестен")));
}

static P9Service
p9_service_stmt(Node *node)
{
	SelectStmt *select;
	ResTarget *target;
	FuncCall *call;
	const char *name;
	int nargs;
	P9Service selected;

	if (!IsA(node, SelectStmt))
		return P9_NONE;
	select = castNode(SelectStmt, node);
	if (select->op != SETOP_NONE || list_length(select->targetList) != 1 || select->fromClause || select->whereClause ||
		select->intoClause || select->withClause || select->sortClause || select->distinctClause || select->groupClause ||
		select->havingClause || select->windowClause || select->lockingClause || select->limitCount || select->limitOffset)
		return P9_NONE;
	target = linitial_node(ResTarget, select->targetList);
	if (!IsA(target->val, FuncCall))
		return P9_NONE;
	call = castNode(FuncCall, target->val);
	if (list_length(call->funcname) != 2 || strcmp(strVal(linitial(call->funcname)), "mmdb_client") || call->over ||
		call->agg_order || call->agg_filter || call->agg_star || call->agg_distinct || call->agg_within_group || call->func_variadic)
		return P9_NONE;
	name = strVal(lsecond(call->funcname));
	if (strcmp(name, "register_transaction") == 0)
		selected = P9_REGISTER, nargs = 2;
	else if (strcmp(name, "transaction_status") == 0)
		selected = P9_LOOKUP, nargs = 1;
	else if (strcmp(name, "transaction_capabilities") == 0)
		selected = P9_CAPABILITIES, nargs = 0;
	else
		return P9_NONE;
	if (list_length(call->args) != nargs)
		return P9_NONE;
	foreach_ptr(Node, arg, call->args)
		if (!IsA(arg, A_Const) || castNode(A_Const, arg)->isnull || !IsA(&castNode(A_Const, arg)->val, String))
			return P9_NONE;
	return selected;
}

static void
p9_frontend(int message, const char *query, bool managed)
{
	const char *prefix = "/*mmdb:key=";
	bool keyed;
	List *raw;
	Node *node;
	TransactionStmt *control = NULL;

	p9_service = P9_NONE;
	if (p9_completion_fd >= 0)
	{
		close(p9_completion_fd);
		p9_completion_fd = -1;
		memset(&p9_completed, 0, sizeof(p9_completed));
	}
	if (managed)
	{
		p6_target = 0;
		p101_read_target = 0;
	}
	if (message != PqMsg_Query)
	{
#if MMDB_TRANSPARENT_TRIAL
		if (message == PqMsg_Parse || message == PqMsg_Bind || message == PqMsg_Describe ||
			message == PqMsg_Execute || message == PqMsg_Close)
			return;
#endif
		if (managed && message != PqMsg_Terminate && message != PqMsg_Sync && message != PqMsg_Flush)
			p6_reject("P9 поддерживает Simple Query");
		return;
	}
	if (!probe_database || !*probe_database)
		return;
	raw = raw_parser(query, RAW_PARSE_DEFAULT);
	if (!raw)
		return;
	if (list_length(raw) != 1)
	{
		if (managed)
			p6_reject("P9 требует один statement на сообщение");
		return;
	}
	node = linitial_node(RawStmt, raw)->stmt;
	p9_service = p9_service_stmt(node);
	if (p9_service != P9_NONE)
	{
		if (IsTransactionBlock() || adapter_fd >= 0)
			ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION), errmsg("MMDB P9: служебный API требует idle-сессию")));
		return;
	}
	if (!managed)
		return;
	keyed = strncmp(query, prefix, strlen(prefix)) == 0;
#if MMDB_TRANSPARENT_TRIAL
	if (!keyed && p91_session_stmt(node))
		return;
	if (!keyed && p101_read_trial && (p101_read_target = p101_select_target(node)) != 0)
	{
		p101_start_read();
		return;
	}
#endif
	if (IsA(node, TransactionStmt))
	{
		control = castNode(TransactionStmt, node);
		if (
#if MMDB_TRANSPARENT_TRIAL
			!p91_transaction_options(control) ||
#else
			control->options ||
#endif
			control->chain || (control->kind != TRANS_STMT_BEGIN &&
			control->kind != TRANS_STMT_COMMIT && control->kind != TRANS_STMT_ROLLBACK))
			p6_reject("P9: неподдерживаемая команда транзакции");
	}
	else if (!keyed && (strcmp(query, "SELECT 1") == 0 || strcmp(query, "SELECT 1;") == 0))
		return;
	p6_target = p6_dml(query);
	if (!control && !p6_target)
		p6_reject("P9: SQL вне подтверждённого профиля");
	if (adapter_fd >= 0)
	{
		if (keyed || (control && control->kind == TRANS_STMT_BEGIN))
			ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION), errmsg("MMDB P9: ключ активной попытки неизменяем")));
		return;
	}
	if (control && control->kind != TRANS_STMT_BEGIN && !keyed)
		return;
#if MMDB_TRANSPARENT_TRIAL
	if (!keyed)
	{
		if (!control && !IsAbortedTransactionBlockState())
		{
			if (IsTransactionState() && XactReadOnly)
				ereport(ERROR, (errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
								errmsg("MMDB: запись в транзакции READ ONLY")));
			p91_automatic_key();
		}
		return;
	}
#endif
	if (!keyed || (control && control->kind != TRANS_STMT_BEGIN) || !collect_probe)
		p9_reply_error("P9/1 MISSING");
	query += strlen(prefix);
	if (strspn(query, "0123456789abcdef") != 32 || strncmp(query + 32, "*/", 2) != 0)
		p9_reply_error("P9/1 INVALID");
	if (!p9_authenticated || p9_authenticated != GetAuthenticatedUserId())
		p9_reply_error("P9/1 PRINCIPAL");
	memcpy(p9_key, query, 32);
	p9_key[32] = '\0';
}

static text *
p9_service_call(P9Service expected, const char *key, const char *intent)
{
	char frame[260], reply[300];
	TimestampTz deadline = GetCurrentTimestamp() + INT64CONST(4000000);

	if (p9_service != expected)
		p9_reply_error("P9/1 PRINCIPAL");
	p9_service = P9_NONE;
	p9_authorize(false);
	if (expected == P9_CAPABILITIES)
		return cstring_to_text("{\"protocol\":\"simple\",\"explicit\":true,\"implicit\":true,\"trial\":true,\"distributed_transaction_processing\":false}");
	if (!origin_hex(key, 32) || (expected == P9_REGISTER && !origin_hex(intent, 64)))
		p9_reply_error("P9/1 INVALID");
	if (expected == P9_REGISTER)
		snprintf(frame, sizeof(frame), "P9/1 REGISTER %s %s %s %s\n", p9_database, p9_principal, key, intent);
	else
		snprintf(frame, sizeof(frame), "P9/1 LOOKUP %s %s %s\n", p9_database, p9_principal, key);
	PG_TRY();
	{
		adapter_connect(deadline);
		origin_write_frame(frame, strlen(frame), deadline);
		adapter_read_line(reply, sizeof(reply), deadline);
	}
	PG_FINALLY();
	{
		if (adapter_fd >= 0)
			close(adapter_fd);
		adapter_fd = -1;
	}
	PG_END_TRY();
	if (expected == P9_REGISTER && strncmp(reply, "P9/1 REGISTERED ", 16) == 0 && origin_hex(reply + 16, 64))
		return cstring_to_text(reply + 16);
	if (expected == P9_LOOKUP && strncmp(reply, "P9/1 OUTCOME ", 13) == 0)
		return cstring_to_text(reply + 13);
	p9_reply_error(reply);
	return NULL;
}

static void
p9_complete(void)
{
	char frame[150], reply[150], expected[150];
	TimestampTz deadline = GetCurrentTimestamp() + INT64CONST(6000000);
	bool confirmed = false;
	MemoryContext prior = CurrentMemoryContext;

	if (p9_completion_fd < 0)
		return;
	adapter_fd = p9_completion_fd;
	p9_completion_fd = -1;
	snprintf(frame, sizeof(frame), "P9/1 COMPLETE %s " UINT64_FORMAT "\n",
			 p9_completed.id, U64FromFullTransactionId(p9_completed.xid));
	snprintf(expected, sizeof(expected), "P9/1 ACK %s " UINT64_FORMAT,
			 p9_completed.id, U64FromFullTransactionId(p9_completed.xid));
	memset(&p9_completed, 0, sizeof(p9_completed));
	PG_TRY();
	{
		origin_write_frame(frame, strlen(frame), deadline);
		adapter_read_line(reply, sizeof(reply), deadline);
		confirmed = strcmp(reply, expected) == 0;
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(prior);
		FlushErrorState();
		confirmed = false;
	}
	PG_END_TRY();
	close(adapter_fd);
	adapter_fd = -1;
	if (!confirmed)
		p9_reply_error("P9/1 UNKNOWN");
}

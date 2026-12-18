/* Trusted IPC принадлежит одной верхнеуровневой транзакции. */

static bool p101_snapshot_covers(Snapshot snapshot, const LocalReadiness *e);
static void p122a_pause(const char *phase);
static int64 p122a_snapshot_cut;

static void
p122d_ipc(const char *request, char *reply, size_t size, bool open_new)
{
	int previous = adapter_fd;
	TimestampTz deadline = GetCurrentTimestamp() + INT64CONST(3000000);

	adapter_fd = p122d_fd;
	PG_TRY();
	{
		if (open_new)
			adapter_connect(deadline);
		if (send(adapter_fd, request, strlen(request), MSG_NOSIGNAL) != strlen(request))
			ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
							errmsg("MMDB execution: ошибка IPC")));
		adapter_read_line(reply, size, deadline);
	}
	PG_FINALLY();
	{
		p122d_fd = adapter_fd;
		adapter_fd = previous;
	}
	PG_END_TRY();
}

static void
p122d_open(void)
{
	char request[160], reply[256];
	int used = 0;
 char capture_id[65];
 int fields;

	if (p122d_fd >= 0)
		return;
	if (!p122a_exact || !p101_read_trial)
		p6_reject("execution требует exact read trial");
	if (p122e_commit)
  snprintf(request, sizeof(request), "P9/1 EXEC_OPEN_SPLIT %s %s " INT64_FORMAT "\n",
           p9_database,p9_principal,PgStartTime);
 else
  snprintf(request, sizeof(request), "P9/1 EXEC_OPEN %s %s\n",p9_database,p9_principal);
	PG_TRY();
	{
		p122d_ipc(request, reply, sizeof(reply), true);
  fields = sscanf(reply, "P9/1 EXEC_READY %u " UINT64_FORMAT " " UINT64_FORMAT
      " " UINT64_FORMAT " " UINT64_FORMAT " %96s " UINT64_FORMAT "%n",
      &p122d_domain, &p122d_allocation, &p122d_runtime, &p122d_origin.member,
      &p122d_origin.epoch, p122d_origin.generation, &p122d_origin.floor, &used);
  if (fields != 7 || p122d_domain < 1 || p122d_domain > 2 || !p122d_allocation ||
      !p122d_runtime || !p122d_origin.member || !p122d_origin.epoch ||
      (p122e_commit ? reply[used]!=' ' || !origin_hex(reply+used+1,64) : reply[used]!='\0'))
   ereport(ERROR, (errcode(ERRCODE_CANNOT_CONNECT_NOW),
       errmsg("MMDB execution: согласованный домен недоступен")));
  if (p122e_commit)
  {
   strlcpy(capture_id, reply+used+1, sizeof(capture_id));
   strlcpy(transaction.id,capture_id,sizeof(transaction.id));
   strlcpy(transaction.generation,p122d_origin.generation,sizeof(transaction.generation));
   transaction.grant=p122d_allocation;
   transaction.member=p122d_origin.member;
   transaction.epoch=p122d_origin.epoch;
   transaction.floor=p122d_origin.floor;
  }
	}
	PG_CATCH();
	{
		if (p122d_fd >= 0)
			close(p122d_fd);
		p122d_fd = -1;
		PG_RE_THROW();
	}
	PG_END_TRY();
}

#include "utils/fmgroids.h"

/* Только доказуемое равенство native bigint PK одной heap relation.
 * Даже пустой результат зависит от проверенного ключа. */
static bool
p122e_point_key(QueryDesc *query, Index relation, Oid primary, int64 *key)
{
 PlannedStmt *stmt = query->plannedstmt;
 Plan *plan = stmt->planTree;
 Scan *scan;
 List *quals;
 OpExpr *eq;
 Node *var;
 Node *arg;
 Var *column;
 Datum value;
 Oid type;

 if (stmt->subplans || stmt->rowMarks || !OidIsValid(primary))
  return false;
 if (IsA(plan, ModifyTable))
  plan = outerPlan(plan);
 if (!plan || plan->initPlan || outerPlan(plan) || innerPlan(plan))
  return false;
 if (IsA(plan, IndexScan))
 {
  IndexScan *idx = (IndexScan *) plan;

  if (idx->indexid != primary || plan->qual)
   return false;
  quals = idx->indexqualorig;
 }
 else if (IsA(plan, SeqScan))
  quals = plan->qual;
 else
  return false;
 scan = (Scan *) plan;
 if (scan->scanrelid != relation || list_length(quals) != 1 ||
     !IsA(linitial(quals), OpExpr))
  return false;
 eq = linitial_node(OpExpr, quals);
 if (list_length(eq->args) != 2 || (eq->opfuncid != F_INT8EQ && eq->opfuncid != F_INT84EQ))
  return false;
 var = linitial(eq->args);
 arg = lsecond(eq->args);
 if (!IsA(var, Var))
  return false;
 column = (Var *) var;
 if (column->varno != relation || column->varattno != 1 || column->vartype != INT8OID)
  return false;
 if (IsA(arg, Const))
 {
  Const *literal = (Const *) arg;

  if (literal->constisnull)
   return false;
  value = literal->constvalue;
  type = literal->consttype;
 }
 else if (IsA(arg, Param))
 {
  Param *p = (Param *) arg;
  ParamListInfo params = query->params;
  ParamExternData *entry;

  if (p->paramkind != PARAM_EXTERN || !params || params->paramFetch ||
      p->paramid < 1 || p->paramid > params->numParams)
   return false;
  entry = &params->params[p->paramid - 1];
  if (entry->isnull || entry->ptype != p->paramtype)
   return false;
  value = entry->value;
  type = entry->ptype;
 }
 else
  return false;
 if (eq->opfuncid == F_INT8EQ && type == INT8OID)
  *key = DatumGetInt64(value);
 else if (eq->opfuncid == F_INT84EQ && type == INT4OID)
  *key = DatumGetInt32(value);
 else
  return false;
 return true;
}

/* Bind и Execute могут разделять уже начатую transaction command.
 * До первого фактического ExecutorRun collector обязан быть готов. */
static void
p122e_start_capture(void)
{
 if (!begun)
 {
  if (!FullTransactionIdIsValid(p122d_xid))
   p122d_xid = GetTopFullTransactionId();
  transaction.xid = p122d_xid;
  begun = true;
  origin_phase = ORIGIN_EXECUTING;
  p6_init();
 }
 if (!writeset || !FullTransactionIdEquals(GetTopFullTransactionIdIfAny(), transaction.xid))
  p6_reject("не подтверждён collector управляемого statement");
}

/* Только development fault control. Файл принадлежит одноразовому PGDATA. */
static bool
p122e_fixture_without_capture(void)
{
	char path[MAXPGPATH];

	if (!application_name || strcmp(application_name, "p122e-missing-capture"))
		return false;
	return snprintf(path, sizeof(path), "%s/p122e-missing-capture.hold", DataDir) < sizeof(path) &&
		access(path, F_OK) == 0;
}

static bool
p122d_snapshot(QueryDesc *query)
{
	LocalReadiness initial, after;
	char request[96], reply[96];
 Index position = 0, accounts = 0;
 Oid primary = InvalidOid;
 int64 key = 0;
 bool point;
	Snapshot snapshot = query->snapshot;
	unsigned int relations = 0;
	uint64 runtime, floor, cut;
	int used = 0;
	bool have_guard = adapter_readiness(&initial);
	bool verified;
	TimestampTz start = GetCurrentTimestamp();

	p101_close_readiness();
	if (!have_guard || !IsMVCCSnapshot(snapshot) ||
		initial.member != p122d_origin.member || initial.epoch != p122d_origin.epoch ||
		strcmp(initial.generation, p122d_origin.generation))
		return false;
	if (p101_snapshot_covers(snapshot, &initial))
		cut = initial.floor;
	else if (p122e_commit && p122a_snapshot_cut >= 0 &&
			 (uint64) p122a_snapshot_cut > initial.floor)
		cut = (uint64) p122a_snapshot_cut;
	else
		return false;
	/* Финальный rtable включает relations из подзапросов плана.
	 * Даже пустой результат или UPDATE 0 сохраняет dependency. */
	foreach_ptr(RangeTblEntry, entry, query->plannedstmt->rtable)
	{
		position++;
		switch (entry->rtekind)
		{
			case RTE_RELATION:
			{
				Relation rel = table_open(entry->relid, AccessShareLock);
				int id = p6_check_relation(rel);

				if (id == 1)
    {
     accounts = position;
     primary = RelationGetPrimaryKeyIndex(rel, false);
    }
    table_close(rel, NoLock);
    relations |= 1U << (id - 1);
				break;
			}
			case RTE_SUBQUERY:
			case RTE_JOIN:
			case RTE_VALUES:
			case RTE_RESULT:
				break;
			default:
				p6_reject("не подтверждены зависимости чтения execution");
		}
	}
	if (!relations)
		return false;
 if (p122e_commit)
  p122e_start_capture();
	point = p122e_commit && relations == 1 && p122e_point_key(query, accounts, primary, &key);
 if (point)
  snprintf(request, sizeof(request), "READ_KEY " UINT64_FORMAT " " INT64_FORMAT "\n", cut, key);
 else
  snprintf(request, sizeof(request), "READ_CUT " UINT64_FORMAT " %u\n", cut, relations);
	p122d_ipc(request, reply, sizeof(reply), false);
	p122a_pause("p122e-after-authority-reply");
	/* Строки пользователя ещё не обработаны. При задержке публикации
	 * guard ждём только применимый exact cut в исходном бюджете IPC. */
	do
	{
		have_guard = adapter_readiness(&after);
		p101_close_readiness();
		if (!p122e_commit || cut == initial.floor || !have_guard ||
			after.floor >= cut || after.member != initial.member ||
			after.epoch != initial.epoch || after.recovery != initial.recovery ||
			strcmp(after.generation, initial.generation) ||
			strncmp(reply, "P9/1 EXEC_READ ", 15) ||
			GetCurrentTimestamp() >= start + INT64CONST(3000000))
			break;
		CHECK_FOR_INTERRUPTS();
		pg_usleep(10000L);
	} while (true);
	verified = have_guard && after.member == initial.member && after.epoch == initial.epoch &&
		after.recovery == initial.recovery && after.floor == cut &&
		strcmp(after.generation, initial.generation) == 0 &&
		sscanf(reply, "P9/1 EXEC_READ " UINT64_FORMAT " " UINT64_FORMAT "%n",
			   &runtime, &floor, &used) == 2 && !reply[used] &&
		runtime == p122d_runtime && floor == cut;
	if (verified && point)
  elog(LOG, "MMDB execution read key: allocation=" UINT64_FORMAT " floor=" UINT64_FORMAT " key=" INT64_FORMAT,
       p122d_allocation, floor, key);
 else if (verified)
  elog(LOG, "MMDB execution read cut: allocation=" UINT64_FORMAT
			 " floor=" UINT64_FORMAT " relation_mask=%u", p122d_allocation, floor, relations);
	return verified;
}

static void
p122d_after_abort(ResourceReleasePhase phase, bool is_commit, bool is_top_level, void *arg)
{
	char frame[64];
	int length;

	if (phase != RESOURCE_RELEASE_AFTER_LOCKS || is_commit || !is_top_level ||
		!p122d_abort_seen || CurrentResourceOwner != TopTransactionResourceOwner || p122d_fd < 0)
		return;
	length = snprintf(frame, sizeof(frame), "AFTER_ABORT " UINT64_FORMAT "\n", p122d_allocation);
	/* При неопределённой доставке домен остаётся закрытым для нового допуска. */
	(void) send(p122d_fd, frame, length, MSG_NOSIGNAL | MSG_DONTWAIT);
	close(p122d_fd);
	p122d_fd = -1;
	p122d_abort_seen = false;
	p122d_xid = InvalidFullTransactionId;
}

static void
p122e_prepare(void)
{
 char request[96], reply[192];
 uint64 predecessor, grant, prior_index = 0;
 int used = 0;
 bool pending;
 const P6WriteSet *material;
 char hex[65], prior_digest[65];
 MemoryContext prior=CurrentMemoryContext;

 if (!FullTransactionIdIsNormal(p122d_xid) || !FullTransactionIdEquals(p122d_xid,transaction.xid))
  p6_reject("не подтверждён original XID");
 material=p6_finalize(&transaction,p122d_xid);
 hex_encode((const char *)material->digest,sizeof(material->digest),hex);
 hex[64]='\0';
 elog(LOG,"MMDB split-floor capture: allocation=" UINT64_FORMAT " xid=" UINT64_FORMAT " floor=" UINT64_FORMAT " digest=%s",
      p122d_allocation,U64FromFullTransactionId(p122d_xid),transaction.floor,hex);

 /* Slot согласовывается до SPI и до захвата prefix. */
 snprintf(request,sizeof(request),"FINALIZE " UINT64_FORMAT "\n",U64FromFullTransactionId(p122d_xid));
 p122d_ipc(request,reply,sizeof(reply),false);
 pending = strncmp(reply, "P9/1 FINALIZED_B ", 17) == 0;
 if ((pending ?
      sscanf(reply,"P9/1 FINALIZED_B " UINT64_FORMAT " " UINT64_FORMAT " " UINT64_FORMAT " %64[0-9a-f]%n",
             &grant,&predecessor,&prior_index,prior_digest,&used) != 4 ||
      strlen(prior_digest) != 64 || prior_index > PG_INT64_MAX :
      sscanf(reply,"P9/1 FINALIZED " UINT64_FORMAT " " UINT64_FORMAT "%n",
             &grant,&predecessor,&used) != 2) ||
     reply[used] || grant<=p122d_allocation || predecessor<transaction.floor)
  ereport(ERROR,(errcode(ERRCODE_CANNOT_CONNECT_NOW),errmsg("MMDB: finalization slot недоступен")));

 adapter_fd=p122d_fd;
 PG_TRY();
 {
  if (pending)
   origin_prepare_claim(predecessor,grant,true,true,prior_index,prior_digest);
  else
   origin_prepare_at(predecessor,grant,true);
  p122a_pause("p122e-after-decide");
 }
 PG_CATCH();
 {
  adapter_fd=-1;
  if (origin_phase == ORIGIN_DECISION_PENDING || origin_phase == ORIGIN_UNKNOWN ||
      origin_phase >= ORIGIN_COMMIT)
  {
   MemoryContextSwitchTo(prior);
   FlushErrorState();
   p9_reply_error("P9/1 UNKNOWN");
  }
  PG_RE_THROW();
 }
 PG_END_TRY();
}

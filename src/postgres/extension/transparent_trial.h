/* Дополнительные границы P9.1 для штатной сессии PostgreSQL. */
static bool
p91_session_stmt(Node *node)
{
	if (IsA(node, VariableShowStmt))
		return true;
	if (IsA(node, VariableSetStmt))
	{
		VariableSetStmt *set = castNode(VariableSetStmt, node);

		if (set->kind == VAR_RESET_ALL)
			return true;
		return !set->is_local && (set->kind == VAR_SET_VALUE || set->kind == VAR_RESET) &&
			set->name && (strcmp(set->name, "application_name") == 0 ||
						  strcmp(set->name, "extra_float_digits") == 0);
	}
	if (IsA(node, DiscardStmt) && castNode(DiscardStmt, node)->target == DISCARD_ALL)
	{
		if (!IsTransactionBlock() && adapter_fd < 0)
			p9_authenticated = InvalidOid;
		return true;
	}
	if (IsA(node, SelectStmt))
	{
		SelectStmt *select = castNode(SelectStmt, node);
		Node *value;

		if (select->op != SETOP_NONE || select->valuesLists || select->intoClause ||
			select->fromClause || select->whereClause || select->withClause || select->lockingClause ||
			select->groupClause || select->havingClause || select->windowClause || select->sortClause ||
			select->distinctClause || select->limitOffset || select->limitCount ||
			list_length(select->targetList) != 1)
			return false;
		value = linitial_node(ResTarget, select->targetList)->val;
		return value && IsA(value, A_Const);
	}
	return false;
}

static bool
p91_transaction_options(const TransactionStmt *control)
{
	if (control->options && control->kind != TRANS_STMT_BEGIN)
		return false;
	foreach_ptr(DefElem, option, control->options)
	{
		A_Const *value = castNode(A_Const, option->arg);

		if (strcmp(option->defname, "transaction_read_only") == 0 &&
			IsA(&value->val, Integer) && (intVal(&value->val) == 0 || (p101_read_trial && intVal(&value->val) == 1)))
			continue;
		if (strcmp(option->defname, "transaction_isolation") == 0 &&
			IsA(&value->val, String) && strcmp(strVal(&value->val), "read committed") == 0)
			continue;
		return false;
	}
	return true;
}

static void
p101_prepare_principal(void)
{
	int target = p6_target;

	if (!collect_probe)
		p6_reject("прозрачный профиль не включён в тестовой базе");

	/* Первая команда может требовать чтения меток до пользовательского снимка. */
	if (!IsTransactionState())
	{
		MemoryContext prior = CurrentMemoryContext;

		StartTransactionCommand();
		p9_authorize(false);
		CommitTransactionCommand();
		MemoryContextSwitchTo(prior);
		p6_target = target;
	}
	else
		p9_authorize(false);
}

static void
p91_automatic_key(void)
{
	p101_prepare_principal();
	p91_automatic = true;
}

static bool
p101_column(Node *node, bool allow_star)
{
	ColumnRef *column;
	Node *field;

	if (!node || !IsA(node, ColumnRef))
		return false;
	column = castNode(ColumnRef, node);
	if (list_length(column->fields) != 1)
		return false;
	field = linitial(column->fields);
	return IsA(field, String) || (allow_star && IsA(field, A_Star));
}

static int
p101_select_target(Node *node)
{
	SelectStmt *s;
	RangeVar *relation;

	if (!IsA(node, SelectStmt))
		return 0;
	s = castNode(SelectStmt, node);
	if (s->op != SETOP_NONE || s->valuesLists || s->intoClause ||
		s->withClause || s->lockingClause || s->groupClause || s->havingClause ||
		s->windowClause || s->distinctClause || s->limitOffset ||
		(s->limitCount && !p6_input_expression(s->limitCount)) ||
		!p6_where(s->whereClause) || list_length(s->fromClause) != 1 ||
		!IsA(linitial(s->fromClause), RangeVar))
		return 0;
	foreach_ptr(ResTarget, target, s->targetList)
		if (target->indirection || !p101_column(target->val, true))
			return 0;
	foreach_ptr(SortBy, sort, s->sortClause)
		if (sort->useOp || !p101_column(sort->node, false))
			return 0;
	relation = linitial_node(RangeVar, s->fromClause);
	if (relation->catalogname || relation->alias ||
		(relation->schemaname && strcmp(relation->schemaname, "public")))
		return 0;
	return p6_relation_id(relation->relname);
}

static void
p101_close_readiness(void)
{
	if (readiness_fd >= 0)
		close(readiness_fd);
	readiness_fd = -1;
}

static bool
p101_read_barrier(LocalReadiness *e, TimestampTz deadline)
{
	char request[320];
	char reply[96];
	int length;
	volatile bool ready = false;

	if (!adapter_readiness(e))
		return false;
	PG_TRY();
	{
		length = snprintf(request, sizeof(request), "P9/1 READ %s %s %032d " UINT64_FORMAT " %s\n",
						  p9_database, p9_principal, 0, e->floor, e->generation);
		adapter_connect(deadline);
		if (send(adapter_fd, request, length, MSG_NOSIGNAL) != length)
			ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("MMDB: запрос read barrier не подтверждён")));
		adapter_read_line(reply, sizeof(reply), deadline);
		if (strcmp(reply, "P9/1 READ_DRAINING") == 0)
			ereport(ERROR, (errcode(ERRCODE_CANNOT_CONNECT_NOW),
							errmsg("MMDB: участник выполняет drain")));
		if (strcmp(reply, "P9/1 READ_UNAVAILABLE") == 0)
			ereport(ERROR, (errcode(ERRCODE_CANNOT_CONNECT_NOW),
							errmsg("MMDB: отсутствует подтверждение quorum для чтения")));
		ready = strcmp(reply, "P9/1 READ_READY") == 0;
	}
	PG_FINALLY();
	{
		if (adapter_fd >= 0)
			close(adapter_fd);
		adapter_fd = -1;
	}
	PG_END_TRY();
	return ready;
}

static void
p101_lock_read_target(void)
{
	if (!p101_read_target)
		return;
	p6_target = p101_read_target;
	p101_read_target = 0;
	p6_lock_target(AccessShareLock);
	p6_target = 0;
}

static void
p101_start_read(void)
{
	LocalReadiness e;
	TimestampTz deadline;

	if (IsAbortedTransactionBlockState())
		return;
	if (adapter_fd < 0 && IsTransactionBlock() && !XactReadOnly)
	{
		p91_automatic_key();
		return;
	}
	if (adapter_fd >= 0)
		return;
	p101_prepare_principal();
	deadline = GetCurrentTimestamp() + INT64CONST(3000000);
	for (;;)
	{
		volatile bool ready = false;

		PG_TRY();
		{
			ready = p101_read_barrier(&e, deadline);
		}
		PG_FINALLY();
		{
			p101_close_readiness();
		}
		PG_END_TRY();
		if (ready)
			return;
		CHECK_FOR_INTERRUPTS();
		if (GetCurrentTimestamp() >= deadline)
			ereport(ERROR, (errcode(ERRCODE_CANNOT_CONNECT_NOW),
							errmsg("MMDB: согласованная позиция чтения недоступна")));
		pg_usleep(25000L);
	}
}

static bool
p101_managed_plan(QueryDesc *query)
{
	if (query->operation != CMD_SELECT || !adapter_managed())
		return false;
	foreach_ptr(RangeTblEntry, entry, query->plannedstmt->rtable)
		if (entry->rtekind == RTE_RELATION)
		{
			char *name = get_rel_name(entry->relid);

			if (name && p6_relation_id(name))
			{
				Relation rel = table_open(entry->relid, AccessShareLock);

				p6_check_relation(rel);
				table_close(rel, NoLock);
				return true;
			}
		}
	return false;
}

static bool
p101_snapshot_covers(Snapshot snapshot, const LocalReadiness *e)
{
	Relation rel = table_openrv(makeRangeVar("mmdb_apply", "prefix", -1), AccessShareLock);
	TupleDesc desc = RelationGetDescr(rel);
	TableScanDesc scan;
	TupleTableSlot *slot;
	bool valid = false;

	if (desc->natts != 7 || TupleDescAttr(desc, 3)->atttypid != INT8OID ||
		TupleDescAttr(desc, 4)->atttypid != INT8OID ||
		TupleDescAttr(desc, 5)->atttypid != TEXTOID || TupleDescAttr(desc, 6)->atttypid != INT8OID)
		p6_reject("несовместимая схема локального prefix");
	scan = table_beginscan(rel, snapshot, 0, NULL);
	slot = table_slot_create(rel, NULL);
	if (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		slot_getallattrs(slot);
		if (!slot->tts_isnull[3] && !slot->tts_isnull[4] && !slot->tts_isnull[5] && !slot->tts_isnull[6])
			valid = DatumGetInt64(slot->tts_values[3]) == e->member &&
				DatumGetInt64(slot->tts_values[4]) == e->epoch &&
				!strcmp(TextDatumGetCString(slot->tts_values[5]), e->generation) &&
				DatumGetInt64(slot->tts_values[6]) >= e->floor;
		valid = valid && !table_scan_getnextslot(scan, ForwardScanDirection, slot);
	}
	ExecDropSingleTupleTableSlot(slot);
	table_endscan(scan);
	table_close(rel, AccessShareLock);
	return valid;
}

static ExecutorRun_hook_type p101_previous_run;

static void
p101_run_next(QueryDesc *query, ScanDirection direction, uint64 count)
{
	if (p101_previous_run)
		p101_previous_run(query, direction, count);
	else
		standard_ExecutorRun(query, direction, count);
}

static void
p101_executor_run(QueryDesc *query, ScanDirection direction, uint64 count)
{
	LocalReadiness e;

	if (!p101_read_trial || !p101_managed_plan(query) || (adapter_fd >= 0 && begun))
	{
		p101_run_next(query, direction, count);
		return;
	}
	if (XactIsoLevel != XACT_READ_COMMITTED || !p6_search_path())
		p6_reject("несовместимый контекст чтения");
	PG_TRY();
	{
		/* Проверяется именно закреплённый снимок портала, в том числе после Flush. */
		if (!p101_read_barrier(&e, GetCurrentTimestamp() + INT64CONST(3000000)) ||
			!p101_snapshot_covers(query->snapshot, &e))
			ereport(ERROR, (errcode(ERRCODE_CANNOT_CONNECT_NOW),
							errmsg("MMDB: snapshot не видит согласованную позицию чтения")));
		p101_run_next(query, direction, count);
	}
	PG_FINALLY();
	{
		p101_close_readiness();
	}
	PG_END_TRY();
}

static bool
p91_builtin_parameter(Oid type)
{
	switch (type)
	{
		case InvalidOid:
		case UNKNOWNOID:
		case INT2OID:
		case INT4OID:
		case INT8OID:
		case BOOLOID:
		case TEXTOID:
		case VARCHAROID:
		case BYTEAOID:
		case UUIDOID:
			return true;
		default:
			return false;
	}
}

static void
p91_extended(int message, const RawStmt *raw, const Oid *types, int ntypes)
{
	Node *node;

	if (!adapter_managed() || !raw)
		return;
	node = raw->stmt;
	if (IsA(node, TransactionStmt))
	{
		TransactionStmt *control = castNode(TransactionStmt, node);

		if (!p91_transaction_options(control) || control->chain || (control->kind != TRANS_STMT_BEGIN &&
			control->kind != TRANS_STMT_COMMIT && control->kind != TRANS_STMT_ROLLBACK))
			p6_reject("неподдерживаемая транзакционная команда");
		if (control->kind == TRANS_STMT_BEGIN && adapter_fd >= 0)
			p6_reject("BEGIN внутри управляемой попытки");
		return;
	}
	if (p91_session_stmt(node))
		return;
	p6_target = p101_read_trial ? p101_select_target(node) : 0;
	if (p6_target)
	{
		int target = p6_target;

		p6_target = 0;
		for (int i = 0; i < ntypes; i++)
			if (!p91_builtin_parameter(types[i]))
				p6_reject("неподдерживаемый тип параметра");
		if (message == PqMsg_Parse)
		{
			p6_target = target;
			p6_lock_target(AccessShareLock);
			p6_target = 0;
		}
		else
		{
			p101_start_read();
			if (p91_automatic && adapter_fd < 0)
				adapter_begin_attempt();
			p101_read_target = target;
			/* Bind после отдельного Sync откроет команду через adapter_started. */
			if (IsTransactionState())
				p101_lock_read_target();
		}
		return;
	}
	p6_target = p6_dml_node(node);
	if (!p6_target)
		p6_reject("Extended Query вне подтверждённого SQL-профиля");
	for (int i = 0; i < ntypes; i++)
		if (!p91_builtin_parameter(types[i]))
			p6_reject("неподдерживаемый тип параметра");
	if (IsAbortedTransactionBlockState())
		return;
	if (message == PqMsg_Parse)
	{
		/* Подготовка не исполняет DML. Защищаем описание до анализа. */
		p6_lock_target(AccessShareLock);
		return;
	}
	/* Bind предшествует декодированию параметров и PortalStart. */
	if (adapter_fd < 0)
	{
		if (XactReadOnly)
			ereport(ERROR, (errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
							errmsg("MMDB: запись в транзакции READ ONLY")));
		p91_automatic_key();
		adapter_begin_attempt();
	}
	else
		p6_check_target();
}

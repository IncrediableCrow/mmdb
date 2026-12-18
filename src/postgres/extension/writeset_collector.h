/* Материал ограниченного профиля P6. Используется только внутри adapter. */
#include "access/detoast.h"
#include "access/genam.h"
#include "access/table.h"
#include "access/tableam.h"
#include "catalog/namespace.h"
#include "catalog/pg_am_d.h"
#include "catalog/pg_collation_d.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_namespace_d.h"
#include "catalog/pg_opfamily_d.h"
#include "catalog/pg_type_d.h"
#include "executor/executor.h"
#include "mb/pg_wchar.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "parser/analyze.h"
#include "parser/parser.h"
#include "parser/parsetree.h"
#include "utils/memutils.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/relcache.h"
#include "utils/snapmgr.h"
#include "utils/uuid.h"

#define P6_MAX_BYTES 4096
#define P6_MAX_EVENTS 64
#define P6_MAX_VALUE 2048
#define P6_MAX_SCRATCH_BYTES (16 * 1024)
#define P6_XID_OFFSET (4 + 64 + 3 * 8)

static bool collect_probe;
static bool collect_probe_qualify;
static int p6_target;
static post_parse_analyze_hook_type previous_analyze;

static const struct
{
	const char *name;
	Oid type;
	uint8 code;
	bool required;
} p6_columns[] = {
	{"id", INT8OID, 3, true},
	{"shard", INT4OID, 2, true},
	{"amount", INT2OID, 1, false},
	{"enabled", BOOLOID, 4, false},
	{"note", TEXTOID, 5, false},
	{"body", BYTEAOID, 6, false},
	{"token", UUIDOID, 7, false},
};

typedef struct P6WriteSet
{
	MemoryContext arena;
	MemoryContext scratch;
	P5TransactionContext binding;
	Size scratch_peak;
	Size top_peak;
	FullTransactionId xid;
	size_t used;
	size_t count_offset;
	uint16 count;
	bool finalized;
	uint8 digest[PG_SHA256_DIGEST_LENGTH];
	uint8 bytes[P6_MAX_BYTES];
} P6WriteSet;

static P6WriteSet *writeset;
static bool p6_writing_metadata;
static Oid p6_metadata_applied, p6_metadata_prefix;

static bool
p6_own_metadata(Oid oid)
{
	return p6_writing_metadata && (oid == p6_metadata_applied || oid == p6_metadata_prefix);
}

static void
p6_reject(const char *reason)
{
	ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					errmsg("MMDB P6: %s", reason)));
}

static bool
p6_active(void)
{
#if MMDB_CLIENT_TRIAL
	return collect_probe && p9_key[0];
#else
	return collect_probe && MyProcPort &&
		MyProcPort->raddr.addr.ss_family == AF_UNIX &&
		MyProcPort->user_name &&
		strcmp(MyProcPort->user_name, "mmdb_collect_probe") == 0;
#endif
}

static int
p6_relation_id(const char *name)
{
	if (strcmp(name, "accounts") == 0)
		return 1;
	if (strcmp(name, "accounts_aux") == 0)
		return 2;
	return 0;
}

static int
p6_check_relation(Relation rel)
{
	int			id = p6_relation_id(RelationGetRelationName(rel));
	char	   *ns = get_namespace_name(RelationGetNamespace(rel));
	TupleDesc	desc = RelationGetDescr(rel);
	List	   *indexes;
	Relation	index;
	int			key_count = id == 2 ? 2 : 1;

	if (!id || !ns || strcmp(ns, "public"))
		p6_reject("таблица отсутствует в registry");
	pfree(ns);
	if (rel->rd_rel->relkind != RELKIND_RELATION ||
		rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
		rel->rd_rel->relam != HEAP_TABLE_AM_OID ||
		rel->rd_rel->relispartition || rel->rd_rel->relhassubclass ||
		has_superclass(RelationGetRelid(rel)) ||
		rel->rd_rel->relhastriggers || rel->rd_rel->relhasrules ||
		rel->rd_rel->relrowsecurity || rel->rd_rel->relchecks ||
		desc->natts != lengthof(p6_columns) || GetDatabaseEncoding() != PG_UTF8)
		p6_reject("несовместимый профиль таблицы");

	for (int i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(desc, i);

		if (attr->attisdropped || attr->attidentity || attr->attgenerated ||
			attr->atthasdef || attr->atthasmissing ||
			attr->atttypmod != -1 || attr->atttypid != p6_columns[i].type ||
			attr->attnotnull != p6_columns[i].required ||
			strcmp(NameStr(attr->attname), p6_columns[i].name) ||
			attr->attcollation != (attr->atttypid == TEXTOID ? C_COLLATION_OID : InvalidOid))
			p6_reject("несовместимое описание столбца");
	}

	indexes = RelationGetIndexList(rel);
	if (list_length(indexes) != 1 || linitial_oid(indexes) != RelationGetPrimaryKeyIndex(rel, false))
		p6_reject("требуется только primary key из registry");
	index = index_open(linitial_oid(indexes), AccessShareLock);
	if (index->rd_rel->relam != BTREE_AM_OID ||
		index->rd_index->indnkeyatts != key_count || index->rd_index->indnatts != key_count ||
		!index->rd_index->indisvalid || !index->rd_index->indisready ||
		!index->rd_index->indimmediate ||
		RelationGetIndexExpressions(index) || RelationGetIndexPredicate(index))
		p6_reject("несовместимый primary key");
	for (int i = 0; i < key_count; i++)
	{
		if (index->rd_index->indkey.values[i] != i + 1 ||
			index->rd_indoption[i] != 0 ||
			index->rd_opcintype[i] != p6_columns[i].type ||
			index->rd_opfamily[i] != INTEGER_BTREE_FAM_OID)
			p6_reject("несовместимый столбец primary key");
	}
	index_close(index, AccessShareLock);
	list_free(indexes);
	return id;
}

static bool
p6_input_expression(Node *node)
{
	return node && (IsA(node, A_Const) || (MMDB_TRANSPARENT_TRIAL && IsA(node, ParamRef)));
}

static bool
p6_column(Node *node, const char *name)
{
	List *fields;

	if (!node || !IsA(node, ColumnRef))
		return false;
	fields = castNode(ColumnRef, node)->fields;
	return list_length(fields) == 1 && IsA(linitial(fields), String) &&
		strcmp(strVal(linitial(fields)), name) == 0;
}

static const char *
p6_comparison(Node *node)
{
	A_Expr	   *expr;

	if (!node || !IsA(node, A_Expr))
		return NULL;
	expr = castNode(A_Expr, node);
	if (expr->kind != AEXPR_OP || list_length(expr->name) != 1 ||
		strcmp(strVal(linitial(expr->name)), "=") ||
		!p6_input_expression(expr->rexpr))
		return NULL;
	if (p6_column(expr->lexpr, "id"))
		return "id";
	return p6_column(expr->lexpr, "shard") ? "shard" : NULL;
}

static bool
p6_where(Node *node)
{
	if (!node)
		return true;
	if (MMDB_TRANSPARENT_TRIAL && IsA(node, BoolExpr))
	{
		BoolExpr *conjunction = castNode(BoolExpr, node);
		const char *a;
		const char *b;

		if (conjunction->boolop != AND_EXPR || list_length(conjunction->args) != 2)
			return false;
		a = p6_comparison(linitial(conjunction->args));
		b = p6_comparison(lsecond(conjunction->args));
		return a && b && strcmp(a, b) != 0;
	}
	return p6_comparison(node) != NULL;
}

static bool
p6_assignment(ResTarget *target)
{
	A_Expr *expr;
	const char *op;

	if (target->indirection)
		return false;
	if (p6_input_expression(target->val))
		return true;
	if (!MMDB_TRANSPARENT_TRIAL || strcmp(target->name, "amount") || !IsA(target->val, A_Expr))
		return false;
	expr = castNode(A_Expr, target->val);
	if (expr->kind != AEXPR_OP || list_length(expr->name) != 1)
		return false;
	op = strVal(linitial(expr->name));
	return (strcmp(op, "-") == 0 || strcmp(op, "+") == 0) &&
		p6_column(expr->lexpr, target->name) && p6_input_expression(expr->rexpr);
}

static int
p6_dml_node(Node *node)
{
	RangeVar *relation;

	if (IsA(node, InsertStmt))
	{
		InsertStmt *insert = castNode(InsertStmt, node);
		SelectStmt *values;

		if (insert->withClause || insert->onConflictClause || insert->returningClause ||
			insert->override != OVERRIDING_NOT_SET || !insert->selectStmt || !IsA(insert->selectStmt, SelectStmt))
			return 0;
		values = castNode(SelectStmt, insert->selectStmt);
		if (!values->valuesLists || values->op != SETOP_NONE ||
			values->sortClause || values->limitCount || values->limitOffset ||
			values->lockingClause || values->withClause)
			return 0;
		foreach_ptr(List, row, values->valuesLists)
			foreach_ptr(Node, value, row)
				if (!p6_input_expression(value))
					return 0;
		foreach_ptr(ResTarget, target, insert->cols)
			if (target->indirection)
				return 0;
		relation = insert->relation;
	}
	else if (IsA(node, UpdateStmt))
	{
		UpdateStmt *update = castNode(UpdateStmt, node);

		if (update->withClause || update->fromClause || update->returningClause ||
			!p6_where(update->whereClause))
			return 0;
		foreach_ptr(ResTarget, target, update->targetList)
			if (!p6_assignment(target))
				return 0;
		relation = update->relation;
	}
	else if (IsA(node, DeleteStmt))
	{
		DeleteStmt *delete_stmt = castNode(DeleteStmt, node);

		if (delete_stmt->withClause || delete_stmt->usingClause ||
			delete_stmt->returningClause || !p6_where(delete_stmt->whereClause))
			return 0;
		relation = delete_stmt->relation;
	}
	else
		return 0;

	if (relation->catalogname || relation->alias ||
		(relation->schemaname ? strcmp(relation->schemaname, "public") != 0 : !MMDB_TRANSPARENT_TRIAL))
		return 0;
	return p6_relation_id(relation->relname);
}

static int
p6_dml(const char *query)
{
	List *raw = raw_parser(query, RAW_PARSE_DEFAULT);

	return list_length(raw) == 1 ? p6_dml_node(linitial_node(RawStmt, raw)->stmt) : 0;
}

static bool
p6_search_path(void)
{
	const char *path = GetConfigOption("search_path", false, false);

	return strcmp(path, "pg_catalog") == 0 ||
		(MMDB_TRANSPARENT_TRIAL &&
		 (strcmp(path, "pg_catalog,public") == 0 || strcmp(path, "pg_catalog, public") == 0));
}

static void
p6_lock_target(LOCKMODE mode)
{
	RangeVar *name;
	Relation rel;

	if (p6_target == 0)
		return;
	if (XactIsoLevel != XACT_READ_COMMITTED || !p6_search_path())
		p6_reject("несовместимый контекст выполнения");

	/* Проверяем типы до parse analysis, который может вызвать typinput. */
	name = makeRangeVar("public", p6_target == 1 ? "accounts" : "accounts_aux", -1);
	rel = table_openrv(name, mode);
	p6_check_relation(rel);
	table_close(rel, NoLock);
}

static void
p6_check_target(void)
{
	if (p6_target && !writeset)
		p6_reject("collector отсутствует");
	p6_lock_target(RowExclusiveLock);
}

#if MMDB_TRANSPARENT_TRIAL
static bool
p6_operator_check(Node *node, void *context)
{
	if (!node)
		return false;
	if (IsA(node, OpExpr) &&
		get_func_namespace(get_opcode(castNode(OpExpr, node)->opno)) != PG_CATALOG_NAMESPACE)
		p6_reject("требуются встроенные операторы PostgreSQL");
	return expression_tree_walker(node, p6_operator_check, context);
}
#endif

static void
p6_analyze(ParseState *state, Query *query, JumbleState *jumble)
{
	if ((writeset || (MMDB_TRANSPARENT_TRIAL && p6_target)) && query->resultRelation)
	{
		RangeTblEntry *entry = rt_fetch(query->resultRelation, query->rtable);
		Relation rel;

		if (entry->rtekind == RTE_RELATION && p6_own_metadata(entry->relid))
		{
			if (previous_analyze)
				previous_analyze(state, query, jumble);
			return;
		}

		if (entry->rtekind != RTE_RELATION ||
			GetCurrentTransactionNestLevel() != 1 || XactIsoLevel != XACT_READ_COMMITTED ||
			!p6_search_path())
			p6_reject("несовместимый контекст выполнения");
		/* Parse analysis уже удерживает блокировку целевой relation. */
		rel = table_open(entry->relid, NoLock);
		p6_check_relation(rel);
		table_close(rel, NoLock);
#if MMDB_TRANSPARENT_TRIAL
		(void) query_tree_walker(query, p6_operator_check, NULL, QTW_IGNORE_RT_SUBQUERIES);
#endif
	}
	if (previous_analyze)
		previous_analyze(state, query, jumble);
}

static void
p6_put(const void *data, size_t size)
{
	if (!writeset || writeset->finalized)
		p6_reject("материал недоступен для изменения");
	if (size > sizeof(writeset->bytes) - writeset->used)
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("MMDB P6: превышен предел Write Set")));
	memcpy(writeset->bytes + writeset->used, data, size);
	writeset->used += size;
}

static void
p6_uint(uint64 value, int width)
{
	uint8 bytes[8];

	for (int i = width - 1; i >= 0; i--)
	{
		bytes[i] = value & 0xff;
		value >>= 8;
	}
	p6_put(bytes, width);
}

static void
p6_check_scratch(void)
{
	Size scratch = MemoryContextMemAllocated(writeset->scratch, true);

	/* Проверяем размер блоков allocator в контролируемых точках выделения. */
	if (scratch > P6_MAX_SCRATCH_BYTES)
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("MMDB P6: превышен предел scratch")));
	writeset->scratch_peak = Max(writeset->scratch_peak, scratch);
	if (collect_probe_qualify)
		writeset->top_peak = Max(writeset->top_peak,
								 MemoryContextMemAllocated(TopTransactionContext, true));
}

static void
p6_init(void)
{
	size_t length = strlen(transaction.generation);
	MemoryContext arena;

	if (writeset || !begun || !transaction.grant ||
		!length || length > 96 || !pg_verify_mbstr(PG_UTF8, transaction.generation, length, true))
		p6_reject("несовместимая идентичность collector");
	arena = AllocSetContextCreate(TopTransactionContext, "MMDB P6 collector", ALLOCSET_SMALL_SIZES);
	writeset = MemoryContextAllocZero(arena, sizeof(*writeset));
	writeset->arena = arena;
	writeset->binding = transaction;
	writeset->scratch = AllocSetContextCreate(arena,
											"MMDB P6 row scratch", ALLOCSET_SMALL_SIZES);
	if (collect_probe_qualify)
	{
		char *source = MemoryContextAlloc(writeset->scratch, 4);

		memcpy(source, "MWS\x01", 4);
		p6_put(source, 4);
		memset(source, 0xff, 4);
		if (memcmp(source, writeset->bytes, 4) == 0)
			p6_reject("материал зависит от временного источника");
		MemoryContextReset(writeset->scratch);
	}
	else
		p6_put("MWS\x01", 4);
	p6_check_scratch();
	p6_put(transaction.id, 64);
	p6_uint(transaction.grant, 8);
	p6_uint(transaction.member, 8);
	p6_uint(transaction.epoch, 8);
	p6_uint(0, 8); /* Место для FullTransactionId. */
	p6_uint(transaction.floor, 8);
	p6_uint(length, 1);
	p6_put(transaction.generation, length);
	writeset->count_offset = writeset->used;
	p6_uint(0, 2);
}

static void
p6_value(Datum datum, int type)
{
	switch (type)
	{
		case 1: p6_uint((uint16) DatumGetInt16(datum), 2); break;
		case 2: p6_uint((uint32) DatumGetInt32(datum), 4); break;
		case 3: p6_uint((uint64) DatumGetInt64(datum), 8); break;
		case 4: p6_uint(DatumGetBool(datum) ? 1 : 0, 1); break;
		case 5:
		case 6:
		{
			struct varlena *value;
			size_t size = toast_raw_datum_size(datum) - VARHDRSZ;

			if (size > P6_MAX_VALUE)
				ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
								errmsg("MMDB P6: превышен предел значения")));
			value = PG_DETOAST_DATUM_PACKED(datum);
			p6_check_scratch();
			p6_uint(size, 2);
			p6_put(VARDATA_ANY(value), size);
			break;
		}
		case 7:
			p6_put(DatumGetUUIDP(datum)->data, UUID_LEN);
			break;
		default:
			p6_reject("несовместимый тип значения");
	}
}

static void
p6_image(TupleTableSlot *slot)
{
	for (int i = 0; i < lengthof(p6_columns); i++)
	{
		bool isnull;
		Datum value = slot_getattr(slot, i + 1, &isnull);

		if (isnull && p6_columns[i].required)
			p6_reject("NULL в обязательном поле");
		p6_uint(isnull ? 0 : 1, 1);
		if (!isnull)
			p6_value(value, p6_columns[i].code);
	}
}

static void
p6_digest(const void *bytes, size_t size, uint8 result[PG_SHA256_DIGEST_LENGTH])
{
	pg_cryptohash_ctx *hash = pg_cryptohash_create(PG_SHA256);
	bool ok = hash && pg_cryptohash_init(hash) == 0 &&
		pg_cryptohash_update(hash, bytes, size) == 0 &&
		pg_cryptohash_final(hash, result, PG_SHA256_DIGEST_LENGTH) == 0;

	if (hash)
		pg_cryptohash_free(hash);
	if (!ok)
		p6_reject("ошибка fingerprint");
}

static void
p6_capture(Relation rel, CmdType operation, ItemPointer oldtid, TupleTableSlot *newslot)
{
	MemoryContext prior;
	int id;
	FullTransactionId xid;
	uint8 schema[PG_SHA256_DIGEST_LENGTH];
	const char *descriptor;

	if (!writeset || p6_own_metadata(RelationGetRelid(rel)))
		return;
	xid = GetTopFullTransactionIdIfAny();
	if ((operation != CMD_INSERT && operation != CMD_UPDATE && operation != CMD_DELETE) ||
		!begun || writeset->finalized || GetCurrentTransactionNestLevel() != 1 ||
		!FullTransactionIdIsNormal(xid) ||
		(FullTransactionIdIsValid(writeset->xid) && !FullTransactionIdEquals(xid, writeset->xid)))
		p6_reject("несовместимый контекст операции");
	if (writeset->count >= P6_MAX_EVENTS)
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("MMDB P6: превышен предел операций")));

	prior = MemoryContextSwitchTo(writeset->scratch);
	id = p6_check_relation(rel);
	writeset->xid = xid;
	descriptor = id == 1 ?
		"MWS/schema/1/public.accounts/id:i8!/shard:i4!/amount:i2/enabled:b/note:utf8:C/body:x/token:u/pk:id" :
		"MWS/schema/1/public.accounts_aux/id:i8!/shard:i4!/amount:i2/enabled:b/note:utf8:C/body:x/token:u/pk:id,shard";
	p6_digest(descriptor, strlen(descriptor), schema);
	p6_uint(id, 1);
	p6_put(schema, sizeof(schema));
	p6_uint(operation == CMD_INSERT ? 1 : operation == CMD_UPDATE ? 2 : 3, 1);
	if (operation != CMD_INSERT)
	{
		TupleTableSlot *oldslot = table_slot_create(rel, NULL);

		if (!ItemPointerIsValid(oldtid) ||
			!table_tuple_fetch_row_version(rel, oldtid, SnapshotAny, oldslot))
			p6_reject("OLD tuple недоступен");
		p6_image(oldslot);
		ExecDropSingleTupleTableSlot(oldslot);
	}
	if (operation != CMD_DELETE)
	{
		if (TupIsNull(newslot))
			p6_reject("NEW tuple недоступен");
		p6_image(newslot);
	}
	p6_check_scratch();
	writeset->count++;
	MemoryContextSwitchTo(prior);
	MemoryContextReset(writeset->scratch);
}

static const P6WriteSet *
p6_finalize(const P5TransactionContext *context, FullTransactionId xid)
{
	const P5TransactionContext *bound;
	uint64 full;

	if (!writeset)
		p6_reject("отсутствует collector");
	bound = &writeset->binding;
	if (context->grant != bound->grant || context->member != bound->member ||
		context->epoch != bound->epoch || context->floor != bound->floor ||
		strcmp(context->id, bound->id) || strcmp(context->generation, bound->generation) ||
		!FullTransactionIdEquals(context->xid, xid) ||
		(writeset->count && !FullTransactionIdEquals(writeset->xid, xid)))
		p6_reject("несовместимый transaction binding");
	if (writeset->finalized)
		return writeset;
	full = U64FromFullTransactionId(xid);
	for (int i = 0; i < 8; i++)
		writeset->bytes[P6_XID_OFFSET + i] = (full >> (56 - i * 8)) & 0xff;
	writeset->bytes[writeset->count_offset] = writeset->count >> 8;
	writeset->bytes[writeset->count_offset + 1] = writeset->count & 0xff;

	p6_digest(writeset->bytes, writeset->used, writeset->digest);
	writeset->finalized = true;
	return writeset;
}

typedef enum P6Qualification
{
	P6_FINAL_APPEND,
	P6_STALE_BINDING,
	P6_SCRATCH_OVERFLOW
} P6Qualification;

/* Проверяет отказы на существующих функциях только в изолированном probe. */
static void
p6_expect_rejection(P6Qualification check, const P5TransactionContext *context)
{
	MemoryContext prior = CurrentMemoryContext;
	volatile bool rejected = false;

	PG_TRY();
	{
		switch (check)
		{
			case P6_FINAL_APPEND:
				p6_put("x", 1);
				break;
			case P6_STALE_BINDING:
				(void) p6_finalize(context, transaction.xid);
				break;
			case P6_SCRATCH_OVERFLOW:
				(void) MemoryContextAlloc(writeset->scratch, P6_MAX_SCRATCH_BYTES + 1);
				p6_check_scratch();
				break;
		}
	}
	PG_CATCH();
	{
		ErrorData *error;
		int code = check == P6_SCRATCH_OVERFLOW ? ERRCODE_PROGRAM_LIMIT_EXCEEDED : ERRCODE_FEATURE_NOT_SUPPORTED;

		MemoryContextSwitchTo(prior);
		error = CopyErrorData();
		if (error->sqlerrcode != code)
			PG_RE_THROW();
		FlushErrorState();
		FreeErrorData(error);
		rejected = true;
	}
	PG_END_TRY();
	if (!rejected)
		p6_reject("контроль должен был отклонить операцию");
}

static void
p6_check_finalized(const P6WriteSet *result)
{
	uint8 fingerprint[PG_SHA256_DIGEST_LENGTH];
	uint8 recomputed[PG_SHA256_DIGEST_LENGTH];
	Size size = result->used;
	P5TransactionContext stale = transaction;

	memcpy(fingerprint, result->digest, sizeof(fingerprint));
	stale.grant++;
	p6_expect_rejection(P6_STALE_BINDING, &stale);
	stale = transaction;
	stale.generation[0] ^= 1;
	p6_expect_rejection(P6_STALE_BINDING, &stale);
	stale = transaction;
	stale.xid = InvalidFullTransactionId;
	if (FullTransactionIdIsValid(transaction.xid))
		p6_expect_rejection(P6_STALE_BINDING, &stale);
	p6_expect_rejection(P6_FINAL_APPEND, &transaction);
	p6_expect_rejection(P6_SCRATCH_OVERFLOW, &transaction);
	MemoryContextReset(writeset->scratch);
	p6_digest(result->bytes, result->used, recomputed);
	if (p6_finalize(&transaction, transaction.xid) != result || result->used != size ||
		memcmp(fingerprint, result->digest, sizeof(fingerprint)) ||
		memcmp(fingerprint, recomputed, sizeof(fingerprint)) ||
		memcmp(result->bytes, "MWS\x01", 4))
		p6_reject("изменился finalized Write Set");
}

static void
p6_finish_probe(FullTransactionId xid)
{
	const P6WriteSet *result = p6_finalize(&transaction, xid);
	char *material = palloc(result->used * 2 + 1);
	char digest[PG_SHA256_DIGEST_LENGTH * 2 + 1];

	hex_encode((const char *) result->bytes, result->used, material);
	material[result->used * 2] = '\0';
	hex_encode((const char *) result->digest, sizeof(result->digest), digest);
	digest[sizeof(digest) - 1] = '\0';

	if (collect_probe_qualify)
	{
		p6_check_finalized(result);
		ereport(NOTICE, (errmsg("P61 ops=%u top_sample=%zu collector_struct=%zu collector_blocks=%zu scratch_peak=%zu payload=%zu hex=%zu",
								(unsigned) result->count, result->top_peak, sizeof(*result),
								MemoryContextMemAllocated(result->arena, false), result->scratch_peak,
								result->used, result->used * 2 + 1)));
	}

	/* Только локальная проверка материала. ERROR здесь предшествует WAL COMMIT. */
	ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					errmsg("MMDB P6: изолированная проверка завершена откатом"),
					errdetail_log("MMDB P6 материал не публикуется"),
					errdetail("P6 %s %s", digest, material)));
}

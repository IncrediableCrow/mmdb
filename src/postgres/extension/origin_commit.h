#include "storage/lmgr.h"

/* Путь P7.2 компилируется только в явно собранном integration artifact. */
#include "executor/spi.h"
#include "access/xlog.h"
#include "utils/snapmgr.h"

typedef enum OriginPhase
{
	ORIGIN_OFF, ORIGIN_GRANTED, ORIGIN_EXECUTING, ORIGIN_MATERIAL_FINALIZED,
	ORIGIN_DECISION_PENDING, ORIGIN_UNKNOWN, ORIGIN_ABORT, ORIGIN_COMMIT,
	ORIGIN_LOCAL_PENDING, ORIGIN_LOCAL_COMMITTED, ORIGIN_LOCAL_ATTEMPT_FAILED, ORIGIN_RECONCILIATION_REQUIRED
} OriginPhase;

static OriginPhase origin_phase;
static bool origin_nested;

#if !MMDB_CLIENT_TRIAL
static const char *
origin_key(void)
{
	const char *name = GetConfigOption("application_name", false, false);
	const char *prefix = "mmdb-origin-";

	if (p6_active() && strncmp(name, prefix, strlen(prefix)) == 0 &&
		strlen(name + strlen(prefix)) == 32 &&
		strspn(name + strlen(prefix), "0123456789abcdef") == 32)
		return name + strlen(prefix);
	return NULL;
}
#endif

static void
origin_subxact(SubXactEvent event, SubTransactionId subid, SubTransactionId parent, void *arg)
{
	if (event == SUBXACT_EVENT_START_SUB && origin_phase != ORIGIN_OFF)
		origin_nested = true;
}

static void
origin_sql_check(int expected, int code, uint64 rows)
{
	if (code != expected || SPI_processed != rows)
		ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
						errmsg("MMDB P7: локальная проверка applied state не пройдена")));
}

static void
origin_write_frame(const char *frame, size_t length, TimestampTz deadline)
{
	while (length)
	{
		ssize_t sent;

		adapter_wait(POLLOUT, deadline);
		sent = send(adapter_fd, frame, length, MSG_NOSIGNAL);
		if (sent < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
			continue;
		if (sent <= 0)
			ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
							errmsg("MMDB P7: результат решения неизвестен")));
		length -= sent;
		frame += sent;
	}
}

static bool
origin_hex(const char *string, size_t length)
{
	return strlen(string) == length && strspn(string, "0123456789abcdef") == length;
}

static bytea *
origin_bytes(const char *hex)
{
	size_t length = strlen(hex);
	bytea *value;

	if (!length || length % 2 || !origin_hex(hex, length))
		ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION), errmsg("MMDB P7: несовместимый binding")));
	value = palloc(VARHDRSZ + length / 2);
	SET_VARSIZE(value, VARHDRSZ + length / 2);
	hex_decode(hex, length, VARDATA(value));
	return value;
}

static void
origin_prepare_claim(uint64 predecessor, uint64 final_grant, bool split, bool pending,
                     uint64 prior_index, const char *prior_digest)
{
	FullTransactionId xid = GetTopFullTransactionIdIfAny();
	TimestampTz started = GetCurrentTimestamp();
	TimestampTz deadline;
	TimestampTz finalized;
	TimestampTz validated;
	TimestampTz received;
	const P6WriteSet *material;
	uint8 logical[PG_SHA256_DIGEST_LENGTH];
	char envelope_hex[65], logical_hex[65], cluster_hex[193];
	char reply[1900], id[65], mdigest[65], ldigest[65], marker_hex[1537];
	uint64 grant, echoed_xid, sequence, index, proposal_us, lookup_us;
	int end = 0;
	int length;
	char *cluster;
	char *frame;
	bool isnull;
	bool ambiguous_origin;
	Oid types[] = {INT8OID, INT8OID, TEXTOID, INT8OID, TEXTOID, INT8OID, TEXTOID};
	Datum args[7];

	if (origin_phase != ORIGIN_EXECUTING || origin_nested ||
		GetCurrentTransactionNestLevel() != 1 || !FullTransactionIdIsNormal(xid) ||
		!FullTransactionIdEquals(xid, transaction.xid) ||
		!writeset ||
#if MMDB_TRANSPARENT_TRIAL
		(!writeset->count && !p91_automatic) ||
#else
		!writeset->count ||
#endif
		predecessor >= PG_INT64_MAX || predecessor < transaction.floor ||
		transaction.member > PG_INT64_MAX || transaction.epoch > PG_INT64_MAX ||
		!enableFsync || XactReadOnly || RecoveryInProgress())
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("MMDB P7: транзакция вне профиля origin COMMIT")));
	adapter_check_durability();

	material = p6_finalize(&transaction, xid);
	origin_phase = ORIGIN_MATERIAL_FINALIZED;
	p6_digest(material->bytes + material->count_offset, material->used - material->count_offset, logical);
	hex_encode((const char *) material->digest, sizeof(material->digest), envelope_hex);
	hex_encode((const char *) logical, sizeof(logical), logical_hex);
	envelope_hex[64] = logical_hex[64] = '\0';
	finalized = GetCurrentTimestamp();

	/* PRE_COMMIT ещё допускает snapshot/SPI. Здесь нет subtransaction,
	 * SPI_commit и пользовательских triggers на metadata relations. */
	PushActiveSnapshot(GetTransactionSnapshot());
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "MMDB P7: невозможно запустить SPI");
	origin_sql_check(SPI_OK_UTILITY,
					 SPI_execute(pending ?
							 "LOCK TABLE mmdb_apply.prefix, mmdb_apply.applied IN ROW SHARE MODE NOWAIT" :
							 "LOCK TABLE mmdb_apply.prefix, mmdb_apply.applied IN ROW SHARE MODE", false, 0), 0);
	origin_sql_check(SPI_OK_SELECT,
					 SPI_execute("SELECT c.oid,c.relname FROM pg_catalog.pg_class c "
								 "JOIN pg_catalog.pg_am a ON a.oid=c.relam "
								 "WHERE c.oid IN ('mmdb_apply.prefix'::regclass,'mmdb_apply.applied'::regclass) "
								 "AND c.relkind='r' AND c.relpersistence='p' AND a.amname='heap' "
								 "AND NOT (c.relhasrules OR c.relhastriggers OR c.relrowsecurity "
								 "OR c.relispartition OR c.relhassubclass) ORDER BY c.relname", true, 2), 2);
	p6_metadata_applied = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
	p6_metadata_prefix = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[1], SPI_tuptable->tupdesc, 1, &isnull));
	/* RowShare уже закрепил OID. Доверенный origin отдельно защищает
	 * metadata writes от Share и concurrent index DDL без новых ACL. */
	if (pending &&
		(!ConditionalLockRelationOid(p6_metadata_prefix, ShareUpdateExclusiveLock) ||
		 !ConditionalLockRelationOid(p6_metadata_applied, ShareUpdateExclusiveLock)))
		ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
						errmsg("MMDB P7: metadata lock для Variant B недоступен")));
	args[0] = Int64GetDatum(transaction.member);
	args[1] = Int64GetDatum(transaction.epoch);
	args[2] = CStringGetTextDatum(transaction.generation);
	args[3] = Int64GetDatum(predecessor);
	args[4] = CStringGetTextDatum(transaction.id);
	if (pending)
	{
		args[5] = Int64GetDatum(prior_index);
		args[6] = CStringGetTextDatum(prior_digest);
	}
	origin_sql_check(SPI_OK_SELECT,
					 SPI_execute_with_args(
						 pending ?
					 "SELECT cluster FROM mmdb_apply.prefix AS p WHERE singleton AND format=2 "
					 "AND member=$1 AND epoch=$2 AND generation=$3 AND watermark=$4 "
					 "AND (watermark=0 OR EXISTS (SELECT 1 FROM mmdb_apply.applied WHERE sequence=p.watermark "
					 "AND ($6=0 OR (decision_index=$6 AND pg_catalog.encode(fingerprint,'hex')=$7)))) "
					 "AND NOT EXISTS (SELECT 1 FROM mmdb_apply.applied WHERE global_id=$5 OR sequence=$4+1) "
					 "FOR UPDATE NOWAIT" :
					 "SELECT cluster FROM mmdb_apply.prefix AS p WHERE singleton AND format=2 "
						 "AND member=$1 AND epoch=$2 AND generation=$3 AND watermark=$4 "
						 "AND (watermark=0 OR EXISTS (SELECT 1 FROM mmdb_apply.applied WHERE sequence=p.watermark)) "
						 "AND NOT EXISTS (SELECT 1 FROM mmdb_apply.applied WHERE global_id=$5 OR sequence=$4+1) "
						 "FOR UPDATE", pending ? 7 : 5, types, args, NULL, false, 1), 1);
	cluster = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	if (!cluster || !*cluster || strlen(cluster) > 96)
		ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION), errmsg("MMDB P7: некорректный cluster")));
	length = hex_encode(cluster, strlen(cluster), cluster_hex);
	cluster_hex[length] = '\0';
	frame = palloc(2 * material->used + sizeof(cluster_hex) + 32);
	length = sprintf(frame, "P7/1 DECIDE %s ", cluster_hex);
	length += hex_encode((const char *) material->bytes, material->used, frame + length);
	frame[length++] = '\n';
	validated = GetCurrentTimestamp();

	origin_phase = ORIGIN_DECISION_PENDING;
	deadline = validated + INT64CONST(3500000);
	origin_write_frame(frame, length, deadline);
	adapter_read_line(reply, sizeof(reply), deadline);
	received = GetCurrentTimestamp();
	if (strcmp(reply, "P7/1 ABORT") == 0 || strcmp(reply, "P7/1 REVOKED") == 0 ||
  (split && strcmp(reply, "P7/1 CERTIFICATION") == 0))
	{
		origin_phase = ORIGIN_ABORT;
		ereport(ERROR, (errcode(MMDB_CLIENT_TRIAL && !split ? ERRCODE_TRANSACTION_ROLLBACK : ERRCODE_T_R_SERIALIZATION_FAILURE),
						errmsg("MMDB P7: согласованный %s", reply + 5)));
	}
	ambiguous_origin = sscanf(reply, "P7/1 COMMIT %64s " UINT64_FORMAT " " UINT64_FORMAT " " UINT64_FORMAT
							 " " UINT64_FORMAT " %64s %64s %1536s " UINT64_FORMAT " " UINT64_FORMAT "%n",
							 id, &grant, &echoed_xid, &sequence, &index, mdigest, ldigest, marker_hex,
							 &proposal_us, &lookup_us, &end) != 10 ||
		reply[end] || strcmp(id, transaction.id) || grant != final_grant ||
		echoed_xid != U64FromFullTransactionId(xid) || sequence != predecessor + 1 ||
		index <= grant || index > PG_INT64_MAX || strcmp(mdigest, envelope_hex) || strcmp(ldigest, logical_hex);
	if (ambiguous_origin)
	{
		origin_phase = ORIGIN_UNKNOWN;
		ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
						errmsg("MMDB P7: глобальное решение не подтверждено")));
	}

	origin_phase = ORIGIN_COMMIT;
	{
		Oid insert_types[] = {INT8OID, TEXTOID, INT8OID, BYTEAOID, BYTEAOID, BYTEAOID, TEXTOID};
		Datum insert_args[] = {Int64GetDatum(sequence), CStringGetTextDatum(transaction.id),
			Int64GetDatum(index), PointerGetDatum(origin_bytes(marker_hex)),
			PointerGetDatum(origin_bytes(mdigest)), PointerGetDatum(origin_bytes(ldigest)),
			CStringGetTextDatum(transaction.generation)};
		Datum update_args[] = {Int64GetDatum(sequence), Int64GetDatum(predecessor)};
		Oid update_types[] = {INT8OID, INT8OID};

		p6_writing_metadata = true;
		origin_sql_check(SPI_OK_INSERT,
						 SPI_execute_with_args("INSERT INTO mmdb_apply.applied "
											   "(sequence,global_id,decision_index,binding,fingerprint,logical_fingerprint,local_xid,local_generation,origin_commit) "
											   "VALUES($1,$2,$3,$4,$5,$6,pg_catalog.pg_current_xact_id(),$7,true)",
												   7, insert_types, insert_args, NULL, false, 0), 1);
		origin_sql_check(SPI_OK_UPDATE,
						 SPI_execute_with_args("UPDATE mmdb_apply.prefix SET watermark=$1 WHERE singleton AND watermark=$2",
											   2, update_types, update_args, NULL, false, 0), 1);
		p6_writing_metadata = false;
	}
	if (SPI_finish() != SPI_OK_FINISH)
		elog(ERROR, "MMDB P7: невозможно завершить SPI");
	PopActiveSnapshot();
	ForceSyncCommit();
	origin_phase = ORIGIN_LOCAL_PENDING;
	/* Это только инструментальная метрика, до физического commit record. */
	ereport(NOTICE, (errmsg("P72 finalize_us=" INT64_FORMAT " precheck_us=" INT64_FORMAT
							" decision_us=" INT64_FORMAT " proposal_us=" UINT64_FORMAT
							" lookup_us=" UINT64_FORMAT " metadata_us=" INT64_FORMAT,
							finalized-started, validated-finalized, received-validated,
							proposal_us, lookup_us, GetCurrentTimestamp()-received)));
}


static void
origin_prepare_at(uint64 predecessor, uint64 final_grant, bool split)
{
 origin_prepare_claim(predecessor, final_grant, split, false, 0, NULL);
}

static void
origin_prepare(void)
{
 origin_prepare_at(transaction.floor, transaction.grant, false);
}

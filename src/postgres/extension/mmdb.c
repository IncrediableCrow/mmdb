#include "postgres.h"
#include "storage/proc.h"
#include "utils/timeout.h"

#include "common/cryptohash.h"
#include "common/sha2.h"
#include "fmgr.h"
#include "storage/fd.h"
#include "utils/builtins.h"
#include "utils/pg_lsn.h"
#include "utils/resowner.h"

#include "p1_build.h"

#ifndef MMDB_CLIENT_TRIAL
#define MMDB_CLIENT_TRIAL 0
#endif
#ifndef MMDB_TRANSPARENT_TRIAL
#define MMDB_TRANSPARENT_TRIAL 0
#endif

#if MMDB_HOOK_ABI
#include "transaction_adapter.h"
#endif

#if MMDB_CLIENT_TRIAL
PG_FUNCTION_INFO_V1(mmdb_client_register);
PG_FUNCTION_INFO_V1(mmdb_client_status);
PG_FUNCTION_INFO_V1(mmdb_client_capabilities);

Datum
mmdb_client_register(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(p9_service_call(P9_REGISTER, text_to_cstring(PG_GETARG_TEXT_PP(0)), text_to_cstring(PG_GETARG_TEXT_PP(1))));
}

Datum
mmdb_client_status(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(p9_service_call(P9_LOOKUP, text_to_cstring(PG_GETARG_TEXT_PP(0)), NULL));
}

Datum
mmdb_client_capabilities(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(p9_service_call(P9_CAPABILITIES, NULL, NULL));
}
#endif

#if PG_VERSION_NUM != MMDB_PG_VERSION_NUM
#error "Несовместимые PostgreSQL server headers"
#endif

PG_MODULE_MAGIC;

PGDLLEXPORT void _PG_init(void);

static void
check_server_identity(void)
{
	FILE *server;
	pg_cryptohash_ctx *hash;
	uint8		buffer[8192];
	uint8		sum[PG_SHA256_DIGEST_LENGTH];
	char		hex[sizeof(sum) * 2 + 1];
	size_t		count;
	bool		ok;

	/* Проверяем бинарник текущего процесса, включая отличия внутри minor release. */
	server = AllocateFile("/proc/self/exe", "rb");
	if (server == NULL)
		ereport(ERROR, (errmsg("MMDB: не удалось открыть бинарник PostgreSQL")));
	hash = pg_cryptohash_create(PG_SHA256);
	ok = hash != NULL && pg_cryptohash_init(hash) == 0;
	while (ok && (count = fread(buffer, 1, sizeof(buffer), server)) != 0)
		ok = pg_cryptohash_update(hash, buffer, count) == 0;
	ok = ok && !ferror(server) && pg_cryptohash_final(hash, sum, sizeof(sum)) == 0;
	FreeFile(server);
	if (hash != NULL)
		pg_cryptohash_free(hash);
	if (!ok)
		ereport(ERROR, (errmsg("MMDB: не удалось проверить SHA256 бинарника PostgreSQL")));
	hex_encode((const char *) sum, sizeof(sum), hex);
	hex[sizeof(hex) - 1] = '\0';
	if (strcmp(hex, MMDB_SERVER_SHA256) != 0)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("MMDB: несовместимый PostgreSQL ABI (SHA256 бинарника)")));
}

void
_PG_init(void)
{
	ResourceOwner prior = CurrentResourceOwner;

	/* При shared preload ещё нет транзакции, но OpenSSL hash требует resource owner. */
	if (prior == NULL)
	{
		ResourceOwner owner = ResourceOwnerCreate(NULL, "MMDB build identity");

		CurrentResourceOwner = owner;
		PG_TRY();
		{
			check_server_identity();
		}
		PG_FINALLY();
		{
			ResourceOwnerRelease(owner, RESOURCE_RELEASE_BEFORE_LOCKS, false, true);
			ResourceOwnerRelease(owner, RESOURCE_RELEASE_LOCKS, false, true);
			ResourceOwnerRelease(owner, RESOURCE_RELEASE_AFTER_LOCKS, false, true);
			CurrentResourceOwner = prior;
			ResourceOwnerDelete(owner);
		}
		PG_END_TRY();
	}
	else
		check_server_identity();
#if MMDB_HOOK_ABI
	adapter_init();
#endif
}

PG_FUNCTION_INFO_V1(mmdb_build_info);

Datum
mmdb_build_info(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(cstring_to_text(psprintf(
		"{\"mmdb_version\":\"%s\",\"abi\":%d,\"protocol\":%d,\"hook_abi\":%d,"
		"\"architecture\":\"%s\",\"postgres_version_num\":%d,"
		"\"source_sha256\":\"%s\",\"patch_set\":\"%s\",\"server_sha256\":\"%s\",\"origin_trial\":%s,\"client_trial\":%s}",
		MMDB_VERSION, MMDB_ABI, MMDB_PROTOCOL, MMDB_HOOK_ABI, MMDB_ARCH, PG_VERSION_NUM,
		MMDB_SOURCE_SHA256, MMDB_PATCH_SET, MMDB_SERVER_SHA256, MMDB_ORIGIN_TRIAL ? "true" : "false",
		MMDB_CLIENT_TRIAL ? "true" : "false")));
}

PG_FUNCTION_INFO_V1(mmdb_capabilities);

Datum
mmdb_capabilities(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(cstring_to_text(
		"{\"diagnostics\":true,\"distributed_transaction_processing\":false}"));
}

#if MMDB_HOOK_ABI >= 2
PG_FUNCTION_INFO_V1(mmdb_apply_validate_relation);
PG_FUNCTION_INFO_V1(mmdb_apply_require_durable_commit);
PG_FUNCTION_INFO_V1(mmdb_apply_flush_observed_wal);

Datum
mmdb_apply_validate_relation(PG_FUNCTION_ARGS)
{
	Relation rel;
	int id;

	/* Проверку вызывает отдельный доверенный worker после общего xact lock. */
	#ifdef MMDB_P122D_EXECUTION_HOOK
 /* PostgreSQL 18.4 сохраняет конфликты с DDL и concurrent index
  * operations. Ordered apply и проверка OLD остаются прежними. */
 if (p122e_commit)
  rel = table_open(PG_GETARG_OID(0), ShareUpdateExclusiveLock);
 else
#endif
  rel = table_open(PG_GETARG_OID(0), ShareRowExclusiveLock);
	id = p6_check_relation(rel);
	table_close(rel, NoLock);
	PG_RETURN_INT32(id);
}

Datum
mmdb_apply_require_durable_commit(PG_FUNCTION_ARGS)
{
	adapter_check_durability();
	if (mmdb_pre_wal_hook != adapter_pre_wal || adapter_managed())
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("MMDB: требуется локальный apply backend с preloaded hooks")));
	apply_needs_durable_commit = true;
	ForceSyncCommit();
	PG_RETURN_VOID();
}

Datum
mmdb_apply_flush_observed_wal(PG_FUNCTION_ARGS)
{
	XLogRecPtr observed;
	XLogRecPtr flushed;

	adapter_check_durability();
	if (strcmp(text_to_cstring(PG_GETARG_TEXT_PP(0)), MMDB_SERVER_SHA256) != 0 ||
		mmdb_pre_wal_hook != adapter_pre_wal || adapter_managed())
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("MMDB: сборка PostgreSQL не соответствует квалификации WAL")));
	/* Вызов следует за видимым marker и успешной проверкой его xid8. */
	observed = GetXLogInsertEndRecPtr();
	XLogFlush(observed);
	flushed = GetFlushRecPtr(NULL);
	if (XLogRecPtrIsInvalid(observed) || flushed < observed)
		elog(ERROR, "MMDB: позиция WAL не подтверждена");
	PG_RETURN_LSN(flushed);
}
#endif

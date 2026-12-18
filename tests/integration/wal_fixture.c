/* Останавливает только отдельный backend изолированного P5 стенда. */
#include "postgres.h"

#include <signal.h>

#include "access/mmdb_hooks.h"
#include "access/xact.h"
#include "fmgr.h"
#include "utils/guc.h"

PG_MODULE_MAGIC;

PGDLLEXPORT void _PG_init(void);

static void (*prior_hook)(FullTransactionId);
static bool reached;

static void
stop_before_wal(FullTransactionId xid)
{
	const char *application = GetConfigOption("application_name", false, false);

	if (prior_hook)
		prior_hook(xid);
	if (!FullTransactionIdIsNormal(xid))
		return;
	if (strcmp(application, "mmdb-p5-before-wal") == 0)
		(void) raise(SIGSTOP);
	if (strcmp(application, "mmdb-p5-after-status") == 0)
		reached = true;
}

static void
stop_after_status(XactEvent event, void *arg)
{
	if (event == XACT_EVENT_COMMIT && reached)
		(void) raise(SIGSTOP);
}

void
_PG_init(void)
{
	prior_hook = mmdb_pre_wal_hook;
	mmdb_pre_wal_hook = stop_before_wal;
	RegisterXactCallback(stop_after_status, NULL);
}

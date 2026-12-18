"""Собирает отдельный WAL test binary из проверенного build tree PostgreSQL."""
import argparse
import hashlib
import json
from pathlib import Path
import shlex
import shutil
import subprocess

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("build", type=Path)
parser.add_argument("output", type=Path)
parser.add_argument("--origin-trial", action="store_true")
args = parser.parse_args()
build = args.build.resolve()
output = args.output.resolve()
if output.exists():
    raise SystemExit("Выходной каталог должен отсутствовать")

manifest = json.loads((Path(__file__).resolve().parents[2] /
                       "protocol/manifest/versions.json").read_text())
relative = "src/backend/access/transam/xact.c"
original = build / "patched" / relative
body = original.read_bytes()
patch = manifest["postgres_p6" if args.origin_trial else "postgres_p5"]
stamp = json.loads((build / "postgres-build.json").read_text())
if stamp["patch"] != patch or hashlib.sha256(body).hexdigest() != patch["files"][relative]:
    raise SystemExit("Исходник xact.c отличается от проверенного профиля")
source = body.decode()
def insert(anchor, addition, start):
    global source
    index = source.index(anchor, source.index(start))
    source = source[:index] + addition + source[index:]

helper = r'''
/* Только отдельная сборка стенда, чтение точки и SIGSTOP без SQL ERROR. */
static void
p51_cut(const char *point, FullTransactionId xid)
{
    const char *prefix = "mmdb-p51-";
    XLogRecPtr flush;
    char record[256];
    int length;

    if (!FullTransactionIdIsNormal(xid) ||
        !application_name || strncmp(application_name, prefix, strlen(prefix)) ||
        strcmp(application_name + strlen(prefix), point))
        return;
    flush = GetFlushRecPtr(NULL);
    length = snprintf(record, sizeof(record),
                      "P51 %s pid=%d xid=" UINT64_FORMAT " start=" UINT64_FORMAT " end=" UINT64_FORMAT
                      " flush=" UINT64_FORMAT " crit=%u clog=%d\n",
                      point, MyProcPid, U64FromFullTransactionId(xid), (uint64) ProcLastRecPtr,
                      (uint64) (XactLastRecEnd ? XactLastRecEnd : XactLastCommitEnd), (uint64) flush, CritSectionCount, TransactionIdDidCommit(XidFromFullTransactionId(xid)));
    if (length > 0 && length < sizeof(record) &&
        write(STDERR_FILENO, record, length) == length)
        (void) raise(SIGSTOP);
}

'''
if args.origin_trial:
    helper = helper.replace('const char *prefix = "mmdb-p51-";', '''
    const char *prefix = "mmdb-origin-0000000000000000000000000000000";
    const char *points[] = {"before-hook", "after-hook", "inserted",
                            "flushed", "status", "procarray", "unlocked"};
    char selector;''').replace(' ||\n        strcmp(application_name + strlen(prefix), point)', ''' ||
        strlen(application_name) != strlen(prefix) + 1)
        return;
    selector = application_name[strlen(prefix)];
    if (selector < '1' || selector > '7' || strcmp(points[selector - '1'], point)''')
insert("/*\n *\tRecordTransactionCommit", helper, "static void CommitTransaction(void);")
insert("\t\tif (replorigin)\n", '\t\tp51_cut("inserted", GetTopFullTransactionIdIfAny());\n\n',
       "RecordTransactionCommit(void)\n{")
insert("\n\t\t/*\n\t\t * Now we may update the CLOG",
       '\n\t\tp51_cut("flushed", GetTopFullTransactionIdIfAny());\n',
       "RecordTransactionCommit(void)\n{")
insert("\n\t}\n\telse", '\n\t\tp51_cut("status", GetTopFullTransactionIdIfAny());',
       "TransactionIdCommitTree(xid, nchildren, children);")
insert("\n\t}", '\n\t\tp51_cut("async-status", GetTopFullTransactionIdIfAny());',
       "TransactionIdAsyncCommitTree(xid, nchildren, children, XactLastRecEnd);")
for anchor, name in [
    ("\tif (!is_parallel_worker && mmdb_pre_wal_hook)", "before-hook"),
    ("\t/* Prevent cancel/die interrupt while cleaning up */", "after-hook"),
    ("\t/*\n\t * This is all post-commit cleanup.", "procarray"),
    ("\tResourceOwnerRelease(TopTransactionResourceOwner,\n\t\t\t\t\t\t RESOURCE_RELEASE_AFTER_LOCKS,", "unlocked"),
]:
    insert(anchor, f'\tp51_cut("{name}", s->fullTransactionId);\n\n', "CommitTransaction(void)\n{")
source = source.replace('#include "postgres.h"', '#include "postgres.h"\n\n#include <signal.h>\n#include <unistd.h>', 1)

def command(directory, make_args, output_name):
    lines = subprocess.check_output(["make", "-n", *make_args], cwd=directory, text=True)
    commands = [shlex.split(line) for line in lines.splitlines() if line.startswith("gcc ")]
    matches = [line for line in commands if "-o" in line and line[line.index("-o") + 1] == output_name]
    if len(matches) != 1:
        raise RuntimeError(f"Не найдена единственная команда сборки {output_name}")
    return matches[0]

output.mkdir()
prefix = output / "install"
shutil.copytree(build / "install", prefix, symlinks=True)
instrumented = output / "xact.c"
instrumented.write_text(source)
obj = output / "xact.o"
backend = build / "obj/src/backend"
transam = backend / "access/transam"
compile_args = command(transam, ["-W", str(original), "xact.o"], "xact.o")
compile_args[compile_args.index(str(original))] = str(instrumented)
compile_args[compile_args.index("-o") + 1] = str(obj)
subprocess.run(compile_args, cwd=transam, check=True)
link_args = command(backend, ["-W", "access/transam/objfiles.txt", "postgres"], "postgres")
link_args[link_args.index("access/transam/xact.o")] = str(obj)
link_args[link_args.index("-o") + 1] = str(prefix / "bin/postgres")
subprocess.run(link_args, cwd=backend, check=True)

# P5.1 использует фиксированный UPDATE. В P7 сохранён исходный origin path.
extension = output / "extension"
shutil.copytree(build / "extension", extension, ignore=shutil.ignore_patterns("*.o", "*.so", "*.bc"))
header = extension / "transaction_adapter.h"
gate = 'strcmp(query, "SELECT 1") &&'
adapter = (Path(__file__).resolve().parents[2] / "src/postgres/extension/transaction_adapter.h").read_text()
if adapter.count(gate) != 1:
    raise RuntimeError("Изменился allowlist P5")
gate_start = "\tif (message != PqMsg_Query ||"
if adapter.count(gate_start) != 1:
    raise RuntimeError("Изменилась граница allowlist P5")
checks = """\tif (message == PqMsg_Query &&
        strcmp(MyProcPort->user_name, "mmdb_replay_probe") == 0 &&
        (strcmp(query, "SELECT value FROM public.p51_marker WHERE id=1") == 0 ||
         strcmp(query, "SELECT value FROM public.p51_marker WHERE id=1 FOR UPDATE") == 0 ||
         strcmp(query, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY") == 0 ||
         strcmp(query, "ROLLBACK") == 0))
        return;
"""
adapter = adapter.replace(gate_start, checks + gate_start)
if not args.origin_trial:
    header.write_text(adapter.replace(
        gate, 'strcmp(query, "UPDATE public.p51_marker SET value=value+1 WHERE id=1") &&\n\t\t ' + gate))
identity = extension / "p1_build.h"
previous = hashlib.sha256((build / "install/bin/postgres").read_bytes()).hexdigest()
current = hashlib.sha256((prefix / "bin/postgres").read_bytes()).hexdigest()
build_header = identity.read_text()
trial_flag = '#define MMDB_ORIGIN_TRIAL ' + str(int(args.origin_trial)) + '\n'
if trial_flag not in build_header or previous != stamp["server_sha256"] or build_header.count(previous) != 1:
    raise RuntimeError("Extension и PostgreSQL не образуют проверенный профиль")
identity.write_text(build_header.replace(previous, current))
subprocess.run(["make", "all", f"PG_CONFIG={prefix / 'bin/pg_config'}"], cwd=extension, check=True)
if (prefix / "bin/pg_config").is_file():
    library = Path(subprocess.check_output([prefix / "bin/pg_config", "--pkglibdir"], text=True).strip())
    if not library.is_relative_to(prefix):
        raise RuntimeError("pg_config не указывает на тестовый prefix")
    shutil.copyfile(extension / "mmdb.so", library / "mmdb.so")

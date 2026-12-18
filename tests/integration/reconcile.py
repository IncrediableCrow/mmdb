"""Независимая сверка MWS ограниченного native workload и authoritative archive."""
import base64
import hashlib
import json
import struct
import uuid
from collections import Counter

SCHEMA = hashlib.sha256(b"MWS/schema/1/public.accounts/id:i8!/shard:i4!/amount:i2/enabled:b/note:utf8:C/body:x/token:u/pk:id").digest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def frame(raw):
    require(len(raw) >= 32 and hashlib.sha256(raw[32:]).digest() == raw[:32], "повреждённый storage frame")
    return json.loads(raw[32:])


def snapshot(read):
    # CURRENT атомарно указывает на цепочку segmented WAL; compact-state
    # перед вызовом создаёт authoritative snapshot на нужной границе.
    current = read("raft/CURRENT")
    names = frame(current)
    require(names and all(n.startswith("segment-") and n[8:].isdigit() for n in names), "неверный CURRENT")
    segment = frame(read("raft/" + names[0]))
    snap = segment["Base"]["Snapshot"]
    image = frame(base64.b64decode(snap["data"], validate=True))
    require(image["Version"] in (12, 13, 14, 15, 16), "неподдерживаемая версия snapshot")
    require(image["Index"] == snap["metadata"]["index"], "snapshot index mismatch")
    require(current == read("raft/CURRENT"), "CURRENT изменился при чтении")
    return image


def ordered_records(image, start, read):
    tx = image["Transactions"]
    floor = tx["Floor"]
    require(tx["Sequence"] == floor and not tx["Active"], "незавершённый ordered decision")
    positions = set(range(start + 1, floor + 1))
    records, archived = {}, set()

    def add(row, archive=False):
        n = row["Sequence"]
        if n not in positions or not row["Released"]:
            return
        if n in records:
            for k in ("ID", "Decision", "DecisionIndex", "Grant", "SplitFloor", "Fingerprint", "FullTransactionID"):
                require(records[n].get(k) == row.get(k), f"расхождение binding {n} {k}")
        if archive:
            archived.add(n)
        if n not in records or records[n].get("Material") is None:
            records[n] = row

    for row in tx["Records"].values():
        add(row)
    if positions != set(records) or any(r.get("RetiredMaterial") for r in records.values()):
        anchor = tx["Anchor"]["Root"]
        tip = tx["ActiveArchive"]["Delta"]["Digest"]
        through = floor + 1
        while tip and tip != anchor:
            require(len(tip) == 64 and all(c in "0123456789abcdef" for c in tip), "неверный digest")
            raw = read("outcome-archive/" + tip + ".v2-stage")
            require(hashlib.sha256(raw).hexdigest() == tip, "archive SHA256 mismatch")
            segment = json.loads(raw)
            payload = segment["Payload"]
            require(payload["Through"] < through, "непрерывность archive chain")
            through = payload["Through"]
            for row in payload["Transactions"]:
                add(row, True)
            tip = segment["Predecessor"]
        require(tip == anchor, "не достигнут authoritative archive anchor")
    require(set(records) == positions, f"отсутствуют решения: {sorted(positions - set(records))}")
    return records, archived


def row_bytes(key, amount, token):
    return struct.pack(">BqBiBh", 1, key, 1, 1, 1, amount) + b"\x00" * 3 + (b"\x01" + uuid.UUID(token).bytes if token else b"\x00")


def material(row, key, old, attempt):
    owner = row["Grant"]["Origin"]
    binding = row.get("SplitFloor") or {}
    if not binding.get("CaptureGrant"):
        binding = dict(FullTransactionID=row["FullTransactionID"], CaptureGrant=row["Grant"]["Index"], ExecutionFloor=row["RequiredWatermark"])
    require(binding["FullTransactionID"] == row["FullTransactionID"], "original XID mismatch")
    gen = owner["Generation"].encode()
    require(0 < len(gen) <= 96 and row["FullTransactionID"] > 2, "неверный binding")
    n = attempt["increments"]
    header = b"MWS\x01" + row["ID"].encode() + struct.pack(">5Q", binding["CaptureGrant"], owner["Member"], owner["Epoch"], row["FullTransactionID"], binding["ExecutionFloor"]) + bytes([len(gen)]) + gen + struct.pack(">H", n)
    values = [row_bytes(key, old[0], old[1])] + [row_bytes(key, old[0] + i, attempt["token"]) for i in range(1, n + 1)]
    return header + b"".join(b"\x01" + SCHEMA + b"\x02" + before + after for before, after in zip(values, values[1:]))


def reconcile(initial, attempts, records, archived):
    expected = dict(initial)
    remaining = {a["token"]: a for a in attempts if a["sent"]}
    require(len(remaining) == sum(a["sent"] for a in attempts), "повтор token")
    outcomes, commits = {}, Counter()
    aborts = 0
    for position, row in sorted(records.items()):
        if row["Decision"] == "ABORT":
            require(row.get("Material") is None, "ABORT содержит эффект")
            aborts += 1
            continue
        require(row["Decision"] == "COMMIT", "неизвестный decision")
        digest = bytes(row["Fingerprint"])
        member = row["Grant"]["Origin"]["Member"]
        matches = []
        for a in remaining.values():
            if a["member"] != member:
                continue
            candidate = material(row, a["key"], expected[a["key"]], a)
            if hashlib.sha256(candidate).digest() == digest:
                matches.append((a, candidate))
        require(len(matches) == 1, f"позиция {position}: нет уникального canonical MWS")
        a, raw = matches[0]
        if row.get("Material") is not None:
            require(base64.b64decode(row["Material"], validate=True) == raw, "MWS bytes mismatch")
        else:
            require(row.get("RetiredMaterial") and position in archived, "неподтверждённый retired material")
        require(a["classification"] in ("ack", "unknown"), "эффект отклонённой попытки")
        expected[a["key"]] = (expected[a["key"]][0] + a["increments"], a["token"])
        commits[member] += 1
        outcomes[a["token"]] = dict(position=position, decision_index=row["DecisionIndex"], xid=row["FullTransactionID"], digest=digest.hex(), member=member)
        del remaining[a["token"]]
    require(not any(a["classification"] == "ack" for a in remaining.values()), "ACK без authoritative COMMIT")
    return expected, dict(commits=dict(commits), ordered_aborts=aborts, committed_attempts=outcomes,
                          unknown_without_commit=[a["token"] for a in remaining.values() if a["classification"] == "unknown"])

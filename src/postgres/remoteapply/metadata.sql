-- Устанавливает владелец схемы после проверки исходного префикса.
CREATE SCHEMA mmdb_apply;
REVOKE ALL ON SCHEMA mmdb_apply FROM PUBLIC;

CREATE TABLE mmdb_apply.prefix (
    singleton boolean PRIMARY KEY CHECK (singleton),
    format smallint NOT NULL CHECK (format = 2),
    cluster text NOT NULL,
    member bigint NOT NULL CHECK (member > 0),
    epoch bigint NOT NULL CHECK (epoch > 0),
    generation text NOT NULL,
    watermark bigint NOT NULL CHECK (watermark >= 0)
);

CREATE TABLE mmdb_apply.applied (
    sequence bigint PRIMARY KEY CHECK (sequence > 0),
    global_id text NOT NULL UNIQUE CHECK (global_id ~ '^[0-9a-f]{64}$'),
    decision_index bigint NOT NULL UNIQUE CHECK (decision_index > 0),
    binding bytea NOT NULL,
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint) = 32),
    logical_fingerprint bytea NOT NULL CHECK (octet_length(logical_fingerprint) = 32),
    local_xid xid8 NOT NULL,
    local_generation text NOT NULL,
    origin_commit boolean NOT NULL
);

CREATE FUNCTION mmdb_apply.validate_relation(regclass) RETURNS integer
AS '$libdir/mmdb', 'mmdb_apply_validate_relation'
LANGUAGE C STRICT;
REVOKE ALL ON FUNCTION mmdb_apply.validate_relation(regclass) FROM PUBLIC;

CREATE FUNCTION mmdb_apply.require_durable_commit() RETURNS void
AS '$libdir/mmdb', 'mmdb_apply_require_durable_commit'
LANGUAGE C;
REVOKE ALL ON FUNCTION mmdb_apply.require_durable_commit() FROM PUBLIC;

CREATE FUNCTION mmdb_apply.flush_observed_wal(text) RETURNS pg_lsn
AS '$libdir/mmdb', 'mmdb_apply_flush_observed_wal'
LANGUAGE C STRICT;
REVOKE ALL ON FUNCTION mmdb_apply.flush_observed_wal(text) FROM PUBLIC;

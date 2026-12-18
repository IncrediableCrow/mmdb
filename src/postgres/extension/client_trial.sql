
CREATE SCHEMA mmdb_client;
GRANT USAGE ON SCHEMA mmdb_client TO PUBLIC;

CREATE FUNCTION mmdb_client.register_transaction(text,text) RETURNS text
AS 'MODULE_PATHNAME', 'mmdb_client_register'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;

CREATE FUNCTION mmdb_client.transaction_status(text) RETURNS text
AS 'MODULE_PATHNAME', 'mmdb_client_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;

CREATE FUNCTION mmdb_client.transaction_capabilities() RETURNS text
AS 'MODULE_PATHNAME', 'mmdb_client_capabilities'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

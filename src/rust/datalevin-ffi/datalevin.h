#ifndef DATALEVIN_H
#define DATALEVIN_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef enum {
    DATALEVIN_OK = 0,
    DATALEVIN_ERROR = 1,
    DATALEVIN_UNSUPPORTED = 2,
    DATALEVIN_INVALID_ARGUMENT = 3
} datalevin_status;

typedef struct {
    uint32_t code;
    const char *kind;
    const char *message;
} datalevin_error;

typedef struct {
    uint8_t *ptr;
    size_t len;
} datalevin_bytes;

typedef struct datalevin_connection datalevin_connection;
typedef struct datalevin_database datalevin_database;

/* (major << 16) | minor */
uint32_t datalevin_abi_version(void);

/* This thread's last error; never NULL. Valid until the next FFI
 * call on the same thread. */
const datalevin_error *datalevin_last_error(void);

/* Release bytes from an allocating call (matching ptr/len). */
void datalevin_free_bytes(uint8_t *ptr, size_t len);

datalevin_status datalevin_connect_remote(
    const char *addr, const char *username_or_null,
    const char *password_or_null, uint64_t timeout_ms,
    datalevin_connection **out);

/* ABI 1.1. Requires the graal feature and DATALEVIN_GRAAL_LIBRARY.
 * Open "." for dir itself or a single child name with database_open.
 * Without graal this returns DATALEVIN_UNSUPPORTED. */
datalevin_status datalevin_open_embedded(
    const char *dir, datalevin_connection **out);

void datalevin_connection_free(datalevin_connection *conn);

datalevin_status datalevin_database_open(
    datalevin_connection *conn, const char *name,
    const uint8_t *schema_nippy_or_null, size_t schema_len,
    datalevin_database **out);

void datalevin_database_free(datalevin_database *db);

datalevin_status datalevin_db_transact(
    datalevin_database *db, const uint8_t *tx_nippy, size_t tx_len,
    datalevin_bytes *out_report);

/* Transact with a caller-provided client-operation UUID (16 bytes).
 * After a ha/write-indeterminate failure, recover the preserved id
 * with datalevin_last_error_client_op_id and retry with this call
 * and the same tx bytes: the server returns the recorded outcome
 * exactly once instead of duplicating the write. */
datalevin_status datalevin_db_transact_with_op(
    datalevin_database *db, const uint8_t *tx_nippy, size_t tx_len,
    const uint8_t *client_op_id /* 16 bytes */,
    datalevin_bytes *out_report);

/* Copy the client-operation UUID preserved in this thread's last
 * error into out[16]. Returns DATALEVIN_OK only when present. */
datalevin_status datalevin_last_error_client_op_id(uint8_t *out);

datalevin_status datalevin_db_query(
    datalevin_database *db, const char *query, datalevin_bytes *out_result);

/* ABI 1.2. Inputs are a headerless Nippy vector after the database
 * in :in order. NULL with length zero means no additional inputs. */
datalevin_status datalevin_db_query_with_inputs(
    datalevin_database *db, const char *query,
    const uint8_t *inputs, size_t inputs_len, datalevin_bytes *out_result);

/* ABI 1.1. The pattern and owned result use headerless Nippy. */
datalevin_status datalevin_db_pull(
    datalevin_database *db, const uint8_t *pattern, size_t len,
    int64_t entity, datalevin_bytes *out_result);

datalevin_status datalevin_db_entity(
    datalevin_database *db, int64_t entity, datalevin_bytes *out_result);

#ifdef __cplusplus
}
#endif

#endif /* DATALEVIN_H */

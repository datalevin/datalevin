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

void datalevin_connection_free(datalevin_connection *conn);

datalevin_status datalevin_database_open(
    datalevin_connection *conn, const char *name,
    const uint8_t *schema_nippy_or_null, size_t schema_len,
    datalevin_database **out);

void datalevin_database_free(datalevin_database *db);

datalevin_status datalevin_db_transact(
    datalevin_database *db, const uint8_t *tx_nippy, size_t tx_len,
    datalevin_bytes *out_report);

datalevin_status datalevin_db_query(
    datalevin_database *db, const char *query, datalevin_bytes *out_result);

datalevin_status datalevin_db_entity(
    datalevin_database *db, int64_t entity, datalevin_bytes *out_result);

#ifdef __cplusplus
}
#endif

#endif /* DATALEVIN_H */

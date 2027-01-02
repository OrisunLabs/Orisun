#ifndef ORISUN_H
#define ORISUN_H

#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Receives the JSON response to one call. It runs once per call, on a thread that
 * belongs to the library, and must not block. The response is not
 * NUL-terminated and is freed when the callback returns.
 */
typedef void (*orisun_callback)(void *context, const char *response, size_t length);

/*
 * Starts one call and returns at once. The request is copied before the function
 * returns. Calls may overlap and may complete in any order.
 *
 * Request:  {"store": 1, "method": "read", "params": {...}}
 * Response: {"result": {...}} or {"error": {"code": "ALREADY_EXISTS", "message": "..."}}
 *
 *   open             {dir, postgres, nats_url, log_level, owner} -> {store}
 *   close            {}                                     finishes running saves and reads first
 *   close_owner      {owner}                                closes every store the owner opened
 *   ensure_boundary  {name, description, schema}            returns once the boundary is usable
 *   append           {boundary, events, consistency}        -> {position}
 *   read             {boundary, query, from_position, count, direction} -> {events}
 *   latest           {boundary, criteria}                   -> {matches, context_position}
 *   create_index     {boundary, name, fields, conditions, combinator}  returns once it is built
 *   drop_index       {boundary, name}
 *   list_indexes     {boundary}                             -> {indexes}
 *   subscribe        {boundary, subscriber_name, after_position, query} -> {subscription}
 *   next             {subscription}                         -> {event}, null once it has ended
 *   unsubscribe      {subscription}
 *
 * "open" needs no store. It uses SQLite files in dir, or PostgreSQL if the request
 * has postgres: {host, port, database, user, password, admin_schema, ssl_mode}. What
 * it leaves out comes from the ORISUN_ environment variables, then the defaults.
 * Processes that share a database should also share a NATS server, through nats_url.
 *
 * Package eventstore defines the events, queries, and
 * positions. Event data and metadata are JSON text inside a JSON string, so that a
 * binding keeps control over how numbers are parsed. Only one store may use a
 * directory at a time.
 *
 * An owner is any part of the process that can end without closing its stores, such
 * as a worker thread. The host picks a nonzero number for each and never reuses it.
 *
 * The library stays loaded until the process ends, and a process must not fork
 * after its first call.
 */
#ifndef ORISUN_BUILDING_LIBRARY /* cgo declares the function itself. */
void orisun_call(const char *request, size_t length, orisun_callback callback, void *context);
#endif

#ifdef __cplusplus
}
#endif

#endif

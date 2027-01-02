// Connects Node to the Orisun C library. Every call completes on a library thread,
// so waiting for an event never occupies one of Node's few worker threads.
#define NAPI_VERSION 8
#include <node_api.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "orisun.h"
#include "pin.h"

// One Node environment: the main thread, or a worker. Node frees the function when
// the environment ends, even while library threads still hold it, so they may use it
// only under the lock and while the environment is alive.
typedef struct {
  uint32_t id; // Owns the stores that this environment opens.
  pthread_mutex_t lock;
  bool alive;
  size_t references; // The environment, and every call the library has not answered.
  napi_threadsafe_function complete;
  size_t pending; // Used on the JavaScript thread only.
} environment;

typedef struct {
  environment *owner;
  napi_deferred deferred;
  char *response; // NULL if memory ran out.
  size_t length;
} call;

static void free_call(call *c) {
  free(c->response);
  free(c);
}

// Releases the lock and one reference.
static void leave(environment *owner) {
  bool last = --owner->references == 0;
  pthread_mutex_unlock(&owner->lock);
  if (last) {
    pthread_mutex_destroy(&owner->lock);
    free(owner);
  }
}

typedef struct {
  pthread_mutex_t lock;
  pthread_cond_t changed;
  bool done;
} signal_once;

static void on_closed(void *context, const char *response, size_t length) {
  (void)response;
  (void)length;
  signal_once *closed = context;
  pthread_mutex_lock(&closed->lock);
  closed->done = true;
  pthread_cond_signal(&closed->changed);
  pthread_mutex_unlock(&closed->lock);
}

// A worker can be stopped at any moment, and its stores would otherwise keep their
// directories locked. Waits, so that they can be opened again once it has stopped.
static void close_stores(uint32_t id) {
  signal_once closed = {PTHREAD_MUTEX_INITIALIZER, PTHREAD_COND_INITIALIZER, false};
  char request[80];
  int length = snprintf(request, sizeof request, "{\"method\":\"close_owner\",\"params\":{\"owner\":%u}}", id);
  orisun_call(request, (size_t)length, on_closed, &closed);
  pthread_mutex_lock(&closed.lock);
  while (!closed.done) pthread_cond_wait(&closed.changed, &closed.lock);
  pthread_mutex_unlock(&closed.lock);
}

// Node runs cleanup hooks in reverse order, so this one precedes the function's own.
static void end_environment(void *data) {
  environment *owner = data;
  pthread_mutex_lock(&owner->lock);
  owner->alive = false;
  pthread_mutex_unlock(&owner->lock);
  close_stores(owner->id);
  pthread_mutex_lock(&owner->lock);
  leave(owner);
}

// Runs on a library thread.
static void on_response(void *context, const char *response, size_t length) {
  call *c = context;
  environment *owner = c->owner;
  c->response = malloc(length);
  if (c->response != NULL) {
    memcpy(c->response, response, length);
    c->length = length;
  }
  pthread_mutex_lock(&owner->lock);
  if (!owner->alive || napi_call_threadsafe_function(owner->complete, c, napi_tsfn_nonblocking) != napi_ok) {
    free_call(c);
  }
  leave(owner);
}

static void settle(napi_env env, napi_value unused, void *context, void *data) {
  call *c = data;
  if (env == NULL) { // The environment is gone, and its promises with it.
    free_call(c);
    return;
  }
  napi_value text;
  if (c->response != NULL && napi_create_string_utf8(env, c->response, c->length, &text) == napi_ok) {
    napi_resolve_deferred(env, c->deferred, text);
  } else {
    napi_value message, error;
    napi_get_and_clear_last_exception(env, &error);
    napi_create_string_utf8(env, "cannot receive the Orisun response", NAPI_AUTO_LENGTH, &message);
    napi_create_error(env, NULL, message, &error);
    napi_reject_deferred(env, c->deferred, error);
  }
  // Pending calls keep the process alive; an idle store does not.
  if (--c->owner->pending == 0) napi_unref_threadsafe_function(env, c->owner->complete);
  free_call(c);
}

static napi_value start_call(napi_env env, napi_callback_info info) {
  size_t argc = 1, length;
  napi_value request, promise;
  environment *owner;
  napi_get_cb_info(env, info, &argc, &request, NULL, (void **)&owner);
  if (argc < 1 || napi_get_value_string_utf8(env, request, NULL, 0, &length) != napi_ok) {
    napi_throw_type_error(env, NULL, "the request must be a string");
    return NULL;
  }
  char *bytes = malloc(length + 1);
  call *c = calloc(1, sizeof *c);
  if (bytes == NULL || c == NULL ||
      napi_get_value_string_utf8(env, request, bytes, length + 1, &length) != napi_ok ||
      napi_create_promise(env, &c->deferred, &promise) != napi_ok) {
    free(bytes);
    free(c);
    napi_throw_error(env, NULL, "cannot start the Orisun call");
    return NULL;
  }
  c->owner = owner;
  pthread_mutex_lock(&owner->lock);
  owner->references++;
  pthread_mutex_unlock(&owner->lock);
  if (owner->pending++ == 0) napi_ref_threadsafe_function(env, owner->complete);
  orisun_call(bytes, length, on_response, c);
  free(bytes);
  return promise;
}

NAPI_MODULE_INIT() {
  static atomic_uint last_id;
  environment *owner = calloc(1, sizeof *owner);
  napi_value name, function, id;
  // Node unloads the addon when a worker stops, but a response may still arrive.
  if (owner == NULL || !orisun_pin((const void *)on_response) || pthread_mutex_init(&owner->lock, NULL) != 0 ||
      napi_create_string_utf8(env, "orisun", NAPI_AUTO_LENGTH, &name) != napi_ok ||
      napi_create_threadsafe_function(env, NULL, NULL, name, 0, 1, NULL, NULL, NULL, settle, &owner->complete) != napi_ok ||
      napi_unref_threadsafe_function(env, owner->complete) != napi_ok ||
      napi_create_function(env, "call", NAPI_AUTO_LENGTH, start_call, owner, &function) != napi_ok ||
      napi_create_uint32(env, owner->id = atomic_fetch_add(&last_id, 1) + 1, &id) != napi_ok ||
      napi_set_named_property(env, exports, "call", function) != napi_ok ||
      napi_set_named_property(env, exports, "owner", id) != napi_ok ||
      napi_add_env_cleanup_hook(env, end_environment, owner) != napi_ok) {
    napi_throw_error(env, NULL, "cannot load the Orisun addon");
    return NULL;
  }
  owner->alive = true;
  owner->references = 1;
  return exports;
}

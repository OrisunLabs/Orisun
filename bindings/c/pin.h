#ifndef ORISUN_PIN_H
#define ORISUN_PIN_H

#include <dlfcn.h>

/*
 * Keeps the shared object that contains address loaded until the process ends.
 * The Go runtime cannot stop, so unloading it, or a callback it may still use,
 * crashes the process. Returns 0 on failure.
 */
static inline int orisun_pin(const void *address) {
	Dl_info object;
	return dladdr(address, &object) != 0 && dlopen(object.dli_fname, RTLD_NOW | RTLD_NODELETE) != NULL;
}

#endif

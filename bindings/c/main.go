// Command c builds Orisun as a C library: go build -buildmode=c-shared.
package main

/*
#cgo linux CFLAGS: -D_GNU_SOURCE
#cgo linux LDFLAGS: -ldl
#define ORISUN_BUILDING_LIBRARY
#include "orisun.h"
#include "pin.h"

static inline void orisun_respond(orisun_callback callback, void *context, const char *response, size_t length) {
	callback(context, response, length);
}

static inline int orisun_pin_library(void) {
	static const char inside_library;
	return orisun_pin(&inside_library);
}
*/
import "C"

import (
	"sync"
	"unsafe"

	"github.com/OrisunLabs/Orisun/internal/library"
)

var orisun = library.New()

// Hosts unload libraries: Node does when a worker thread stops.
var pin = sync.OnceFunc(func() {
	if C.orisun_pin_library() == 0 {
		panic("orisun: cannot keep the library loaded")
	}
})

//export orisun_call
func orisun_call(request *C.char, length C.size_t, callback C.orisun_callback, context unsafe.Pointer) {
	pin()
	payload := C.GoBytes(unsafe.Pointer(request), C.int(length))
	go func() {
		response := orisun.Call(payload)
		C.orisun_respond(callback, context, (*C.char)(unsafe.Pointer(&response[0])), C.size_t(len(response)))
	}()
}

func main() {}

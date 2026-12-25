//go:build cgo && (darwin || linux || windows)

package telegram

/*
#cgo linux LDFLAGS: -ldl
#include <stdlib.h>
#include <string.h>
#ifdef _WIN32
#include <windows.h>
static void *loadTD(const char *path) {
	int count = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, path, -1, NULL, 0);
	if (!count) return NULL;
	WCHAR *wide = calloc(count, sizeof(WCHAR));
	if (!wide) return NULL;
	HMODULE lib = NULL;
	if (MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, path, -1, wide, count)) {
		lib = LoadLibraryExW(wide, NULL, LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR | LOAD_LIBRARY_SEARCH_SYSTEM32);
	}
	free(wide);
	return lib;
}
#define symbolTD GetProcAddress
#define unloadTD FreeLibrary
#else
#include <dlfcn.h>
#define loadTD(path) dlopen(path, RTLD_LOCAL | RTLD_NOW)
#define symbolTD dlsym
#define unloadTD dlclose
#endif

typedef struct {
	void *library;
	void *client;
	void (*send)(void *, const char *);
	const char *(*receive)(void *, double);
	void (*destroy)(void *);
} tdHandle;

static tdHandle *openTD(const char *path) {
	void *lib = loadTD(path);
	if (!lib) return NULL;
	void *(*create)(void) = (void *)symbolTD(lib, "td_json_client_create");
	const char *(*execute)(void *, const char *) = (void *)symbolTD(lib, "td_json_client_execute");
	tdHandle *h = calloc(1, sizeof(tdHandle));
	if (h && create && execute) {
		h->library = lib;
		h->send = (void *)symbolTD(lib, "td_json_client_send");
		h->receive = (void *)symbolTD(lib, "td_json_client_receive");
		h->destroy = (void *)symbolTD(lib, "td_json_client_destroy");
		if (h->send && h->receive && h->destroy) {
			execute(NULL, "{\"@type\":\"setLogVerbosityLevel\",\"new_verbosity_level\":0}");
			h->client = create();
			if (h->client) return h;
		}
	}
	free(h);
	unloadTD(lib);
	return NULL;
}

static void sendTD(tdHandle *h, const char *data) {
	h->send(h->client, data);
}
// Copy TDLib thread-local storage before Go can schedule another client
// on this thread, invalidating the response.
static char *receiveTD(tdHandle *h) {
	const char *response = h->receive(h->client, 0.1);
	return response ? strdup(response) : NULL;
}
static void destroyTD(tdHandle *h) {
	h->destroy(h->client);
	unloadTD(h->library);
	free(h);
}
*/
import "C"

import "unsafe"

type nativeTD struct{ handle *C.tdHandle }

func openNativeTD(path string) tdClient {
	name := C.CString(path)
	defer C.free(unsafe.Pointer(name))
	handle := C.openTD(name)
	if handle == nil {
		return nil
	}
	return nativeTD{handle}
}

func (n nativeTD) send(data []byte) {
	request := C.CString(string(data))
	defer C.free(unsafe.Pointer(request))
	C.sendTD(n.handle, request)
}

func (n nativeTD) receive() string {
	response := C.receiveTD(n.handle)
	if response == nil {
		return ""
	}
	defer C.free(unsafe.Pointer(response))
	return C.GoString(response)
}

func (n nativeTD) destroy() {
	C.destroyTD(n.handle)
}

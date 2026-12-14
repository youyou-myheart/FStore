#include "_cgo_export.h"

void fha_set_callback(fstore_fha_options *o) {
    o->callback = goFHAEvent;
}

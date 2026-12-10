#include "fstore.h"
/* This translation unit must compile as C, without any C++ dependency. */
int main(void) {
 fstore_options options={0};fstore_error error={0};fstore_client* client=0;
 options.version=FSTORE_ABI_VERSION;options.size=sizeof(options);
 return fstore_open(&options,&client,&error)==FSTORE_INVALID?0:1;
}

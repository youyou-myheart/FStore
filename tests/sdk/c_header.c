#include "fstore.h"
#include "fstore_fha.h"
/* This translation unit must compile as C, without any C++ dependency. */
int main(void) {
 fstore_options options={0};fstore_error error={0};fstore_client* client=0;
 fstore_fha_options group={0};fstore_fha* instance=0;
 group.version=FSTORE_FHA_ABI_VERSION;group.size=sizeof(group);
 if(fstore_fha_open(&group,&instance,&error)!=FSTORE_INVALID || instance)return 1;
 options.version=FSTORE_ABI_VERSION;options.size=sizeof(options);
 return fstore_open(&options,&client,&error)==FSTORE_INVALID?0:1;
}

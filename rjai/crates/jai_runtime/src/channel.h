// Private ABI shared by the VM and runtime. A Channel is a single-owner,
// serialized handle. The listener initializes the ring on INIT before the
// next step advertises it. A READY view lasts through EOF until reset/close;
// neither stepping nor testing liveness revokes an outstanding message.
#pragma once
#include <stdint.h>

// Native undefined symbols in the jai_runtime_ namespace select the runtime
// archive and its platform libraries. The compiler builds its own host copy.
#ifndef JAI_VM_CHANNEL
#define jai_channel_listen jai_runtime_channel_listen
#define jai_channel_connect jai_runtime_channel_connect
#define jai_channel_step jai_runtime_channel_step
#define jai_channel_alive jai_runtime_channel_alive
#define jai_channel_reset jai_runtime_channel_reset
#define jai_channel_close jai_runtime_channel_close
#endif
typedef struct Channel Channel;
enum { CHANNEL_ERROR = -1, CHANNEL_WAIT = 0, CHANNEL_READY = 1, CHANNEL_INIT = 2, CHANNEL_BUSY = 3 };
Channel *jai_channel_listen(const uint8_t *name, int64_t count, int64_t extent);
Channel *jai_channel_connect(const uint8_t *name, int64_t count);
int32_t jai_channel_step(Channel *channel, uint8_t **address, int64_t *extent);
int32_t jai_channel_alive(Channel *channel);
void jai_channel_reset(Channel *listener);
void jai_channel_close(Channel *channel);

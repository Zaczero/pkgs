/* Exercise the COFF/Mach-O lookup on real storage without a target SDK. */
#include "../src/hosted_blocks.h"
#include <assert.h>
#include <pthread.h>

static void *commit(void *argument) {
    ImageLookup *live = argument;
    return retire_image_block(*live) ? argument : NULL;
}

int main(void) {
    unsigned char data[64];
    ImageBlock rows[] = {{data, 8}, {data + 16, 8}, {data + 32, 4}};
    ImageDirectory first = {2, rows}, second = {1, rows + 2};
    ImageSlot slots[] = {NULL, &second, NULL, &first, NULL};
    uintptr_t begin = (uintptr_t)slots, end = begin + sizeof(slots);
    uintptr_t base = (uintptr_t)data;
    assert(!lookup_image_block(begin, begin, base).block);
    assert(!lookup_image_block(begin, end - 1, base).block);
    assert(!lookup_image_block(begin, end, base + 1).block);
    assert(!lookup_image_block(begin, end, base + 8).block);
    assert(lookup_image_block(begin, end, base + 32).extent == 4);
    ImageLookup live = lookup_image_block(begin, end, base + 16);
    assert(live.block == rows + 1 && live.extent == 8);
    ImageLookup stale = live;
    stale.extent = 7;
    assert(!retire_image_block(stale));
    pthread_t thread;
    int status = pthread_create(&thread, NULL, commit, &live);
    if (status) return 1;
    void *winner = commit(&live), *other;
    if (pthread_join(thread, &other)) return 2;
    assert(winner != other);
    assert(!lookup_image_block(begin, end, base + 16).block);
    assert(lookup_image_block(begin, end, base).extent == 8);
    second.count = -1;
    assert(!lookup_image_block(begin, end, base + 32).block);
    return 0;
}

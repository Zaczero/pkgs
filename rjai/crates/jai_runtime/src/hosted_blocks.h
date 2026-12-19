/* Private per-image directory. The linker supplies a valid mapped slot range
 * and readable directories with strictly increasing, disjoint live allocations.
 * Only the extent changes, once, to zero. No traversal of other loaded images.
 * Shape checks cannot authenticate arbitrary addresses or a corrupt mapping. */
#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>

typedef struct {
    void *base;
    int64_t extent;
} ImageBlock;

typedef struct {
    int64_t count;
    ImageBlock *rows;
} ImageDirectory;

typedef const ImageDirectory *ImageSlot;
_Static_assert(sizeof(ImageSlot) == 8 && _Alignof(ImageSlot) == 8 &&
               sizeof(ImageDirectory) == 16 && sizeof(ImageBlock) == 16,
               "unexpected image block ABI");

typedef struct {
    ImageBlock *block;
    int64_t extent;
    const char *refusal;
} ImageLookup;

static ImageLookup lookup_image_block(uintptr_t begin, uintptr_t end, uintptr_t address) {
    const ImageLookup invalid = {NULL, 0, "invalid allocation directory"};
    if (begin > end || (begin | end) % sizeof(ImageSlot)) return invalid;
    for (uintptr_t slot = begin; slot < end; slot += sizeof(ImageSlot)) {
        const ImageDirectory *directory = *(const ImageSlot *)slot;
        if (!directory) continue; /* anchor or linker padding */
        if ((uintptr_t)directory % _Alignof(ImageDirectory) || directory->count <= 0 ||
            !directory->rows || (uintptr_t)directory->rows % _Alignof(ImageBlock) ||
            (uint64_t)directory->count > (UINTPTR_MAX - (uintptr_t)directory->rows) / sizeof(ImageBlock))
            return invalid;

        /* First row strictly above address. Inspect only the preceding row. */
        size_t low = 0, high = (size_t)directory->count;
        while (low < high) {
            size_t mid = low + (high - low) / 2;
            if ((uintptr_t)directory->rows[mid].base <= address) low = mid + 1;
            else high = mid;
        }
        if (!low) continue;
        ImageBlock *block = &directory->rows[low - 1];
        uintptr_t base = (uintptr_t)block->base;
        int64_t extent = __atomic_load_n(&block->extent, __ATOMIC_RELAXED);
        if (!base || extent < 0 || (uint64_t)extent > UINTPTR_MAX - base) return invalid;
        if (address == base) {
            if (!extent) return (ImageLookup){NULL, 0, "allocation was already freed"};
            return (ImageLookup){block, extent, NULL};
        }
        if (address - base < (uint64_t)extent)
            return (ImageLookup){NULL, 0, "pointer is not the start of an allocation"};
    }
    return (ImageLookup){NULL, 0, "program data is not a heap allocation"};
}

/* A successful lookup is not a reservation. The caller excludes conflicting
 * payload access; this transition only arbitrates ownership of the row. */
static bool retire_image_block(ImageLookup live) {
    return __atomic_compare_exchange_n(&live.block->extent, &live.extent, 0, false,
                                       __ATOMIC_RELAXED, __ATOMIC_RELAXED);
}

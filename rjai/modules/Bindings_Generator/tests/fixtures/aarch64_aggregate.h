#ifndef AARCH64_AGGREGATE_H
#define AARCH64_AGGREGATE_H

typedef struct Aarch64_Record {
    float first;
    float second;
} Aarch64_Record;

void aarch64_take_value(Aarch64_Record value);
void aarch64_take_pointer(Aarch64_Record *value);

#endif

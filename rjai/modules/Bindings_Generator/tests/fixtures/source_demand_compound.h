typedef struct Demand_Compound {
    unsigned char narrowed;
    unsigned char dependent;
    int missing;
} Demand_Compound;

#define DEMAND_BASE 2
#define DEMAND_COMPOUND_HEAD(T) (T)
#define DEMAND_COMPOUND_SOURCE (DEMAND_COMPOUND_HEAD(Demand_Compound){ 257, DEMAND_BASE + 1 })
#define DEMAND_COMPOUND_EDITED (struct Demand_Compound){ 257, DEMAND_BASE + 1 }

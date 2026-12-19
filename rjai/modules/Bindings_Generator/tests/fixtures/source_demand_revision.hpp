#pragma once

#define DEMAND_BASE 2
#define DEMAND_DERIVED (DEMAND_BASE + 1)
#define DEMAND_CHAIN (DEMAND_DERIVED + 1)
#define DEMAND_CYCLE_A DEMAND_CYCLE_B
#define DEMAND_CYCLE_B DEMAND_CYCLE_A

struct Demand_Record {
    int value = DEMAND_CHAIN;
};

int demand_default(int value = DEMAND_CHAIN);

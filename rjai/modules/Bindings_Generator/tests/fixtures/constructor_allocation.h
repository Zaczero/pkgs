enum Fault_Enum { FAULT_LOW = 17, FAULT_HIGH = 41 };
struct Fault_Record {
    int numbers[3];
    enum Fault_Enum *status;
};
typedef int (*Fault_Callback)(int count);
extern int fault_function(struct Fault_Record *record, Fault_Callback callback);
#define FAULT_EXPRESSION ((int) -37 + 91)

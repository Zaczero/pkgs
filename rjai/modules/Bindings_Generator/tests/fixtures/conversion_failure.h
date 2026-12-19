typedef unsigned int Failure_Scalar;
typedef struct Failure_Record { Failure_Scalar item; } Failure_Record;
typedef enum Failure_Enum { FAILURE_ENUM_VALUE = 9 } Failure_Enum;
typedef Failure_Scalar *Failure_Pointer;
typedef Failure_Scalar Failure_Array[3];
typedef Failure_Scalar (*Failure_Function)(Failure_Scalar argument);

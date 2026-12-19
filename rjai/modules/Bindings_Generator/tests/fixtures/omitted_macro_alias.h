#define PRIVATE_VALUE 41
#define PRIVATE_ALIAS PRIVATE_VALUE
#define PUBLIC_VALUE 7
#define PUBLIC_ALIAS PUBLIC_VALUE

typedef enum Status {
    STATUS_READY = 2,
    STATUS_HIDDEN = 3,
} Status;
#define HIDDEN_ENUM_ALIAS STATUS_HIDDEN
#define VISIBLE_ENUM_ALIAS STATUS_READY

extern volatile int device_status;
enum Settings { PRESET = 3, LIMIT = 4, KEEP = 5, SAMPLE = 6 };
#define PRESET device_status
#define READ_PRESET PRESET
#define READ_CHAIN ((READ_PRESET))
#define READ_PLUS (PRESET + 1)
#define LIMIT 19
#define READ_LIMIT LIMIT
#define KEEP KEEP
#define SAMPLE(x) (x)
#define BARE_SAMPLE SAMPLE
#define EXPANDED_READY SAMPLE(STATUS_READY)
#define EXPANDED_HIDDEN SAMPLE(STATUS_HIDDEN)

#include <stdarg.h>
typedef va_list Comment_Only_List;
typedef Comment_Only_List Another_List;
typedef Another_List *Opaque_List_Pointer;
typedef va_list Replaced_List;
#define COMMENT_ONLY_LIST_ALIAS Comment_Only_List
#define COMMENT_ONLY_LIST_ALIAS_CHAIN COMMENT_ONLY_LIST_ALIAS
#define ANOTHER_LIST_ALIAS Another_List
#define OPAQUE_LIST_POINTER_ALIAS Opaque_List_Pointer
#define REPLACED_LIST_ALIAS Replaced_List

typedef unsigned int External_Flags;
typedef External_Flags (*Read_Flags)(External_Flags mask);
#define OMITTED_FLAGS_ALIAS External_Flags

typedef unsigned int Event_Code;
struct Event { Event_Code code; int signed_code; };

extern volatile int current_sensor;
enum Samples { PRIVATE_SENSOR = 3, PRIVATE_OFFSET = 4, RAW_ENUM = 2 };
#include <macro_operands.h>
#define PUBLIC_BIAS 5
#define READ_SENSOR() PRIVATE_SENSOR
#define SENSOR_VALUE READ_SENSOR()
#define SHIFT_SENSOR(by) (PRIVATE_SENSOR + (by))
#define SHIFTED_READING SHIFT_SENSOR(PUBLIC_BIAS)
#define FORWARD(PRIVATE_ARGUMENT) PRIVATE_SUM(PRIVATE_ARGUMENT)
#define ADJUSTED_VALUE FORWARD(1)
#define ADJUSTED_BIAS FORWARD(PUBLIC_BIAS)

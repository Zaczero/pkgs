#define WORD_BYTES sizeof(const unsigned long)
int plot(int stride = sizeof(float), int word = WORD_BYTES,
         int wide = (sizeof(double) - 9 > 0xffffffffU));
typedef short Word;
struct Header { char prefix; long value; };
struct Incomplete;
struct Hidden { long value; };
extern volatile short Hidden;
#define HEADER_BYTES sizeof(struct Header)
#define CAPACITY 3
#define BUFFER_BYTES (sizeof(volatile Word[CAPACITY + 1]) + HEADER_BYTES)
#define OBJECT_BYTES sizeof(Hidden + 1)
#define CALL_BYTES sizeof(plot())
#define DYNAMIC_BYTES sizeof(Word[Hidden])
#define OVERSIZE_BYTES sizeof(Word[0xffffffffffffffffULL])
#define INCOMPLETE_BYTES sizeof(struct Incomplete)
#define HIDDEN_BYTES sizeof(Hidden)

// A true left operand does not short-circuit an overloaded operator.
enum Signal { Signal_On = 1 };
int operator||(bool, Signal);
#define USER_OR (true || Signal_On)
#define BUILTIN_OR (true || (int)Signal_On)
static_assert(sizeof(USER_OR) == sizeof(int) && BUILTIN_OR, "operator selection");
#ifdef CHECK_UNSUPPORTED
extern short sample;
int unsupported(int value = sizeof(sample));
#endif

// The identical tokens select a different operator after its declaration.
enum F { A = 1, B = 2 };
int combine(int combined = A | B, int intersected = (A & B));
int operator|(F, F);
#define UNBOUND_FLAGS (A | B)
#ifdef CHECK_OVERLOAD
int overloaded(int combined = A | B);
#endif

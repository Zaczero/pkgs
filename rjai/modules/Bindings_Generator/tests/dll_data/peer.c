#ifdef STATIC_PEER
#define API
int counter = 97;
#else
#define API __declspec(dllexport)
API int counter = 13;
#endif
API int read_counter(void) { return counter; }
API void set_counter(int value) { counter = value; }

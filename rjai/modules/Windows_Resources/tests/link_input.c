#include <windows.h>

int main(void) { return GetCurrentProcessId() ? 42 : 1; }

// Compile as C11 against the target's libcurl headers.
#include <curl/curl.h>
#include <stddef.h>

_Static_assert(sizeof(curl_off_t) == 8, "transfer count");
_Static_assert(sizeof(struct curl_sockaddr) == 32, "socket address");
#ifdef _WIN32
_Static_assert(sizeof(long) == 4, "LLP64");
_Static_assert(sizeof(curl_socket_t) == 8, "SOCKET");
_Static_assert(sizeof(struct curl_waitfd) == 16, "poll record");
#else
_Static_assert(sizeof(long) == 8, "LP64");
_Static_assert(sizeof(curl_socket_t) == 4, "fd");
_Static_assert(sizeof(struct curl_waitfd) == 8, "poll record");
#endif
#ifdef __APPLE__
_Static_assert(offsetof(struct sockaddr, sa_family) == 1, "Darwin sa_len");
#endif

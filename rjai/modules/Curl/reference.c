#include <stddef.h>
#include <stdio.h>
#include <curl/curl.h>
#include <curl/websockets.h>

#define VALUE(name) printf(#name "=%lld\n", (long long)(name))
#define FIELD(type, member) \
    printf(#type "." #member ".offset=%zu\n", offsetof(type, member))

int main(void) {
    VALUE(CURL_ERROR_SIZE);
    VALUE(CURLE_OK);
    VALUE(CURLE_UNSUPPORTED_PROTOCOL);
    VALUE(CURLE_FAILED_INIT);
    VALUE(CURLE_COULDNT_CONNECT);
    VALUE(CURLE_READ_ERROR);
    VALUE(CURLE_WRITE_ERROR);
    VALUE(CURLE_OUT_OF_MEMORY);
    VALUE(CURLE_OPERATION_TIMEDOUT);
    VALUE(CURLE_SEND_ERROR);
    VALUE(CURLE_RECV_ERROR);
    VALUE(CURLE_SSL_CONNECT_ERROR);
    VALUE(CURLE_BAD_FUNCTION_ARGUMENT);

    VALUE(CURLOPT_URL);
    VALUE(CURLOPT_PORT);
    VALUE(CURLOPT_WRITEFUNCTION);
    VALUE(CURLOPT_WRITEDATA);
    VALUE(CURLOPT_READFUNCTION);
    VALUE(CURLOPT_READDATA);
    VALUE(CURLOPT_UPLOAD);
    VALUE(CURLOPT_MAIL_FROM);
    VALUE(CURLOPT_MAIL_RCPT);
    VALUE(CURLOPT_USERNAME);
    VALUE(CURLOPT_PASSWORD);
    VALUE(CURLOPT_MIMEPOST);
    VALUE(CURLOPT_TIMEOUT);
    VALUE(CURLOPT_NOSIGNAL);
    VALUE(CURLOPT_ERRORBUFFER);
    VALUE(CURLOPT_HTTPGET);
    VALUE(CURLOPT_FOLLOWLOCATION);
    VALUE(CURLOPT_HTTPHEADER);
    VALUE(CURLOPT_CONNECTTIMEOUT_MS);
    VALUE(CURLOPT_CONNECT_ONLY);
    VALUE(CURLOPT_SSL_VERIFYPEER);
    VALUE(CURLOPT_SSL_VERIFYHOST);
    VALUE(CURLOPT_USE_SSL);
    VALUE(CURLUSESSL_ALL);

    VALUE(CURLINFO_RESPONSE_CODE);
    VALUE(CURLINFO_SIZE_DOWNLOAD_T);
    VALUE(CURLINFO_ACTIVESOCKET);
    VALUE(CURLWS_TEXT);
    VALUE(CURLWS_BINARY);
    VALUE(CURLWS_CONT);
    VALUE(CURLWS_CLOSE);
    VALUE(CURLWS_PING);
    VALUE(CURLWS_PONG);
    VALUE(CURLWS_OFFSET);

    printf("sizeof(curl_slist)=%zu\n", sizeof(struct curl_slist));
    FIELD(struct curl_slist, data);
    FIELD(struct curl_slist, next);
    printf("sizeof(curl_ws_frame)=%zu\n", sizeof(struct curl_ws_frame));
    FIELD(struct curl_ws_frame, age);
    FIELD(struct curl_ws_frame, flags);
    FIELD(struct curl_ws_frame, offset);
    FIELD(struct curl_ws_frame, bytesleft);
    FIELD(struct curl_ws_frame, len);
    return 0;
}
